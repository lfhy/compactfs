package hashicorpraft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	bootstrapStateFile      = "bootstrap-state.json"
	bootstrapStateTemp      = ".bootstrap-state.tmp-"
	maxBootstrapStateBytes  = 64 << 10
	currentTermStableKey    = "CurrentTerm"
	bootstrapStateInitial   = bootstrapState("initializing")
	bootstrapStateCompleted = bootstrapState("complete")
)

var currentTermKey = []byte(currentTermStableKey)

// bootstrapMarker is a completion fence independent of bbolt. It distinguishes
// a fresh directory from one whose Raft database or snapshots disappeared.
type bootstrapMarker struct {
	Engine              string         `json:"engine"`
	FormatVersion       uint32         `json:"format_version"`
	ClusterID           string         `json:"cluster_id"`
	NodeID              string         `json:"node_id"`
	PeerNodeID          string         `json:"peer_node_id,omitempty"`
	Incarnation         string         `json:"incarnation,omitempty"`
	Epoch               uint64         `json:"epoch,omitempty"`
	GroupID             string         `json:"group_id,omitempty"`
	Generation          uint64         `json:"generation,omitempty"`
	ConfigurationSHA256 string         `json:"configuration_sha256,omitempty"`
	State               bootstrapState `json:"state"`
}

type bootstrapState string

type bootstrapDecision struct {
	// bootstrap calls upstream BootstrapCluster for this start.
	bootstrap bool
	// publishComplete atomically replaces initializing with complete only
	// after the durable configuration has been validated.
	publishComplete bool
	// pruneBootstrapLog removes the bootstrap configuration log after a
	// validated imported snapshot at the same index. The snapshot already
	// carries that configuration and the application base image; retaining
	// the log makes an empty joiner replay later commands without the base
	// image. Removing it forces upstream to install the snapshot first.
	pruneBootstrapLog bool
}

// prepareBootstrap reconciles the durable marker with the actual Raft store.
// The only recoverable half-bootstrap window is the upstream sequence that
// writes CurrentTerm=1 before the configuration log: a marker in initializing
// state with exactly that one scalar is reset to an empty store and safely
// bootstrapped again. Any other ambiguous state is rejected.
func prepareBootstrap(dir string, identity Identity, store *raftstore.Store,
	snapshots *callbackSnapshotStore, want raft.Configuration, join bool, plan *MembershipPlan, bootstrap []Member) (bootstrapDecision, error) {
	term, err := store.GetUint64(currentTermKey)
	if err != nil {
		return bootstrapDecision{}, bootstrapInconsistent("read CurrentTerm: %v", err)
	}
	lastIndex, err := store.LastIndex()
	if err != nil {
		return bootstrapDecision{}, bootstrapInconsistent("read last log index: %v", err)
	}
	snapshotList, err := snapshots.List()
	if err != nil {
		return bootstrapDecision{}, bootstrapInconsistent("list snapshots: %v", err)
	}
	// List metadata alone cannot authorize a gap. Open through the validating
	// store verifies the complete durable file, CRC, envelope, payload and
	// static configuration without invoking the application's Restore hook.
	// Like upstream recovery, a rejected newer file may fall back to an older
	// valid snapshot; only the index actually returned by Open is trusted.
	var snapshotCut uint64
	var snapshotConfiguration raft.Configuration
	var snapshotConfigurationIndex uint64
	for _, listed := range snapshotList {
		meta, reader, err := snapshots.Open(listed.ID)
		if err != nil {
			continue
		}
		if err := reader.Close(); err != nil {
			continue
		}
		// Upstream restores the first usable file in this same List order,
		// which prioritizes term before index. A later higher-index file must
		// not hide a gap after the snapshot upstream will actually restore.
		snapshotCut = meta.Index
		snapshotConfiguration = meta.Configuration
		snapshotConfigurationIndex = meta.ConfigurationIndex
		break
	}
	if err := validateDurableConfigurations(store, identity, snapshotCut, plan, bootstrap); err != nil {
		return bootstrapDecision{}, err
	}
	hasState := term > 0 || lastIndex > 0 || len(snapshotList) > 0
	if join {
		marker, present, err := loadBootstrapMarker(dir, identity)
		if err != nil {
			return bootstrapDecision{}, err
		}
		if !present {
			// A joiner has no bootstrap marker until an existing leader
			// replicates the configuration and state. Empty and crash-recovered
			// stores are both valid as long as the plan authorized this node.
			return bootstrapDecision{}, nil
		}
		if marker.State == bootstrapStateCompleted {
			if term == 0 || (lastIndex == 0 && len(snapshotList) == 0) {
				return bootstrapDecision{}, bootstrapInconsistent(
					"joined marker is complete but durable Raft state is missing: term=%d last=%d snapshots=%d",
					term, lastIndex, len(snapshotList))
			}
			return bootstrapDecision{}, nil
		}
		if marker.State != bootstrapStateInitial {
			return bootstrapDecision{}, bootstrapInconsistent("unknown marker state %q", marker.State)
		}
		return bootstrapDecision{}, nil
	}

	marker, present, err := loadBootstrapMarker(dir, identity)
	if err != nil {
		return bootstrapDecision{}, err
	}
	if !present {
		if hasState {
			return bootstrapDecision{}, bootstrapInconsistent(
				"Raft term/log/snapshot state exists without %s", bootstrapStateFile)
		}
		if err := writeBootstrapMarker(dir, identity, bootstrapStateInitial); err != nil {
			return bootstrapDecision{}, bootstrapInconsistent("publish initializing marker: %v", err)
		}
		return bootstrapDecision{bootstrap: true, publishComplete: true}, nil
	}

	switch marker.State {
	case bootstrapStateCompleted:
		if term == 0 || (lastIndex == 0 && len(snapshotList) == 0) {
			return bootstrapDecision{}, bootstrapInconsistent(
				"marker is complete but durable Raft term/log/snapshot state is missing: term=%d last=%d snapshots=%d",
				term, lastIndex, len(snapshotList))
		}
		return bootstrapDecision{}, nil

	case bootstrapStateInitial:
		if !hasState {
			return bootstrapDecision{bootstrap: true, publishComplete: true}, nil
		}
		if term == 1 && lastIndex == 0 && len(snapshotList) == 0 {
			// This is exactly the upstream BootstrapCluster crash window after
			// CurrentTerm was persisted but before the configuration log.
			if err := store.SetUint64(currentTermKey, 0); err != nil {
				return bootstrapDecision{}, bootstrapInconsistent("reset term-only bootstrap: %v", err)
			}
			checkTerm, err := store.GetUint64(currentTermKey)
			if err != nil || checkTerm != 0 {
				return bootstrapDecision{}, bootstrapInconsistent(
					"verify term-only reset: term=%d err=%v", checkTerm, err)
			}
			return bootstrapDecision{bootstrap: true, publishComplete: true}, nil
		}
		if term == 0 || lastIndex < 1 {
			return bootstrapDecision{}, bootstrapInconsistent(
				"initializing marker has ambiguous state: term=%d last=%d snapshots=%d",
				term, lastIndex, len(snapshotList))
		}
		var first raft.Log
		if err := store.GetLog(1, &first); err != nil {
			return bootstrapDecision{}, bootstrapInconsistent("read bootstrap log entry: %v", err)
		}
		if first.Index != 1 || first.Term != 1 || first.Type != raft.LogConfiguration {
			return bootstrapDecision{}, bootstrapInconsistent(
				"first durable log is not the bootstrap configuration: index=%d term=%d type=%d",
				first.Index, first.Term, first.Type)
		}
		got, err := decodeStaticConfiguration(first.Data)
		if err != nil {
			return bootstrapDecision{}, fmt.Errorf(
				"%w: decode initializing bootstrap configuration: %v", ErrConfiguration, err)
		}
		if !sameConfiguration(got, want) {
			return bootstrapDecision{}, fmt.Errorf(
				"%w: initializing bootstrap configuration does not match Options.Members",
				ErrConfiguration)
		}
		// An imported target publishes a snapshot at index 1 that carries the
		// converted application image and the same bootstrap configuration.
		// The index-1 configuration log is only a creation witness. Replaying
		// from it on an empty joining process would apply later commands
		// without that image (whose sequence does not start at 1), so prune it
		// once the snapshot and its configuration have both validated. Upstream
		// then has no log at index 1 and must InstallSnapshot before sending
		// index >= 2 to a fresh voter.
		if snapshotCut == FreshSnapshotIndex && snapshotConfigurationIndex == FreshSnapshotIndex &&
			sameConfiguration(snapshotConfiguration, want) {
			return bootstrapDecision{publishComplete: true, pruneBootstrapLog: true}, nil
		}
		// The configuration log is already durable. NewRaft will validate the
		// effective configuration again; only then is the marker completed.
		return bootstrapDecision{publishComplete: true}, nil

	default:
		return bootstrapDecision{}, bootstrapInconsistent("unknown marker state %q", marker.State)
	}
}

func loadBootstrapMarker(dir string, identity Identity) (bootstrapMarker, bool, error) {
	var zero bootstrapMarker
	path := filepath.Join(dir, bootstrapStateFile)
	raw, err := readHashiCorpRegularFile(path, maxBootstrapStateBytes)
	if errors.Is(err, os.ErrNotExist) {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, bootstrapInconsistent("read %s: %v", bootstrapStateFile, err)
	}
	var marker bootstrapMarker
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&marker); err != nil {
		return zero, false, bootstrapInconsistent("decode %s: %v", bootstrapStateFile, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return zero, false, bootstrapInconsistent("trailing %s data: %v", bootstrapStateFile, err)
	}
	if marker.Engine != identity.Engine || marker.FormatVersion != identity.FormatVersion ||
		marker.ClusterID != identity.ClusterID || marker.NodeID != identity.NodeID ||
		marker.PeerNodeID != identity.PeerNodeID || marker.Incarnation != identity.Incarnation ||
		marker.Epoch != identity.Epoch || marker.GroupID != identity.GroupID ||
		marker.Generation != identity.Generation ||
		!sameDigest(marker.ConfigurationSHA256, identity.ConfigurationSHA256) {
		return zero, false, bootstrapInconsistent(
			"%s identity engine=%q format=%d cluster=%q node=%q peer=%q incarnation=%q epoch=%d group=%q generation=%d config=%q does not match %+v",
			bootstrapStateFile, marker.Engine, marker.FormatVersion,
			marker.ClusterID, marker.NodeID, marker.PeerNodeID, marker.Incarnation,
			marker.Epoch, marker.GroupID, marker.Generation, marker.ConfigurationSHA256, identity)
	}
	if marker.State != bootstrapStateInitial && marker.State != bootstrapStateCompleted {
		return zero, false, bootstrapInconsistent("unknown %s state %q",
			bootstrapStateFile, marker.State)
	}
	return marker, true, nil
}

func writeBootstrapMarker(dir string, identity Identity, state bootstrapState) error {
	if state != bootstrapStateInitial && state != bootstrapStateCompleted {
		return fmt.Errorf("invalid bootstrap state %q", state)
	}
	marker := bootstrapMarker{
		Engine:              identity.Engine,
		FormatVersion:       identity.FormatVersion,
		ClusterID:           identity.ClusterID,
		NodeID:              identity.NodeID,
		PeerNodeID:          identity.PeerNodeID,
		Incarnation:         identity.Incarnation,
		Epoch:               identity.Epoch,
		GroupID:             identity.GroupID,
		Generation:          identity.Generation,
		ConfigurationSHA256: identity.ConfigurationSHA256,
		State:               state,
	}
	raw, err := json.Marshal(marker)
	if err != nil {
		return fmt.Errorf("encode marker: %w", err)
	}
	if len(raw) > maxBootstrapStateBytes {
		return fmt.Errorf("encoded %s is %d bytes, limit %d",
			bootstrapStateFile, len(raw), maxBootstrapStateBytes)
	}
	path := filepath.Join(dir, bootstrapStateFile)
	if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
		return fmt.Errorf("%s is %s, want regular file", bootstrapStateFile, info.Mode().Type())
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect existing marker: %w", err)
	}
	temp, err := os.CreateTemp(dir, bootstrapStateTemp)
	if err != nil {
		return fmt.Errorf("create marker temp: %w", err)
	}
	tempName := temp.Name()
	defer func() { _ = os.Remove(tempName) }()
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return fmt.Errorf("chmod marker temp: %w", err)
	}
	if _, err := temp.Write(raw); err != nil {
		_ = temp.Close()
		return fmt.Errorf("write marker temp: %w", err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return fmt.Errorf("sync marker temp: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close marker temp: %w", err)
	}
	if err := os.Rename(tempName, path); err != nil {
		return fmt.Errorf("publish marker: %w", err)
	}
	if err := utils.SyncDir(dir); err != nil {
		return fmt.Errorf("sync marker directory: %w", err)
	}
	return nil
}

func bootstrapInconsistent(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrBootstrapState, fmt.Sprintf(format, args...))
}
