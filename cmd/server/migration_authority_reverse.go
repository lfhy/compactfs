package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"

	lfhflag "github.com/lfhy/flag"
)

// migrationAuthorityReverseCommand exposes the offline operator boundary for
// converting a stopped HashiCorp target cut into a fresh weighted Authority.
// It never starts either engine, copies native databases, moves Data objects or
// authorizes serving. Members are explicitly supplied as
// "id:weight:priority" entries so the new weighted Raft configuration is
// visible to the operator and bound into the reverse manifest.
type migrationAuthorityReverseCommand struct {
	action string

	source          string
	destination     string
	quarantine      string
	clusterID       string
	nodeID          string
	peerNodeID      string
	incarnation     string
	epoch           uint64
	raftClusterID   string
	members         string
	maxBatchEntries int
	maxBatchBytes   int
	maxEntryBytes   int

	metadata          string
	authority         string
	index             string
	metadataEngine    string
	dataVolumeBytes   int64
	dataVolumeObjects int
	dataVolumeSlots   int
}

func (c *migrationAuthorityReverseCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "prepare" && args[0] != "rollback" && args[0] != "replay-native") {
		return errors.New("server migration-authority-reverse requires prepare, rollback or replay-native")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-reverse "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority_reverse"
	f.StringConfigVar(&c.source, "source", group, "source", "", "stopped HashiCorp target authority.db")
	f.StringConfigVar(&c.destination, "destination", group, "destination", "", "fresh weighted destination directory")
	f.StringConfigVar(&c.quarantine, "quarantine", group, "quarantine", "", "rollback quarantine directory")
	f.StringConfigVar(&c.clusterID, "cluster-id", group, "cluster_id", "", "optional application cluster check")
	f.StringConfigVar(&c.nodeID, "node-id", group, "node_id", "", "new weighted Authority node id")
	f.StringConfigVar(&c.peerNodeID, "peer-node-id", group, "peer_node_id", "", "new weighted Authority peer id")
	f.StringConfigVar(&c.incarnation, "incarnation", group, "incarnation", "", "new weighted Authority incarnation")
	f.Uint64ConfigVar(&c.epoch, "epoch", group, "epoch", 0, "new weighted Authority epoch")
	f.StringConfigVar(&c.raftClusterID, "raft-cluster-id", group, "raft_cluster_id", "", "new weighted Raft cluster id")
	f.StringConfigVar(&c.members, "members", group, "members", "", "comma-separated id:weight:priority voters")
	f.IntConfigVar(&c.maxBatchEntries, "max-batch-entries", group, "max_batch_entries", 0, "optional Raft genesis batch entry limit")
	f.IntConfigVar(&c.maxBatchBytes, "max-batch-bytes", group, "max_batch_bytes", 0, "optional Raft genesis batch byte limit")
	f.IntConfigVar(&c.maxEntryBytes, "max-entry-bytes", group, "max_entry_bytes", 0, "optional Raft genesis entry byte limit")
	f.StringConfigVar(&c.metadata, "metadata", group, "metadata", "", "fresh native metadata database for replay-native")
	f.StringConfigVar(&c.authority, "authority", group, "authority", "", "fresh serving Authority copy for replay-native")
	f.StringConfigVar(&c.index, "index", group, "index", "", "fresh native placement index (default <metadata>.cluster-objects.db)")
	f.StringConfigVar(&c.metadataEngine, "metadata-engine", group, "metadata_engine", "", "metadata engine for replay-native (auto/bbolt/pebble/native)")
	f.Int64ConfigVar(&c.dataVolumeBytes, "data-volume-bytes", group, "data_volume_bytes", 0, "optional replay placement data-volume byte limit")
	f.IntConfigVar(&c.dataVolumeObjects, "data-volume-objects", group, "data_volume_objects", 0, "optional replay placement data-volume object limit")
	f.IntConfigVar(&c.dataVolumeSlots, "data-volume-slots", group, "data_volume_slots", 0, "optional replay placement data-volume slot limit")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-reverse does not accept positional arguments")
	}
	if c.maxBatchEntries < 0 || c.maxBatchBytes < 0 || c.maxEntryBytes < 0 {
		return errors.New("migration-authority-reverse batch limits cannot be negative")
	}
	if c.action == "replay-native" {
		if strings.TrimSpace(c.destination) == "" || strings.TrimSpace(c.authority) == "" || strings.TrimSpace(c.metadata) == "" {
			return errors.New("migration-authority-reverse replay-native requires --destination, --authority and --metadata")
		}
		if strings.TrimSpace(c.authority) == strings.TrimSpace(c.destination) {
			return errors.New("migration-authority-reverse replay-native must copy --destination to a distinct --authority path")
		}
		for name, value := range map[string]string{
			"source": c.source, "quarantine": c.quarantine, "cluster-id": c.clusterID,
			"node-id": c.nodeID, "peer-node-id": c.peerNodeID, "incarnation": c.incarnation,
			"raft-cluster-id": c.raftClusterID, "members": c.members,
		} {
			if strings.TrimSpace(value) != "" {
				return fmt.Errorf("migration-authority-reverse replay-native does not accept --%s", name)
			}
		}
		if c.epoch != 0 || c.maxBatchEntries != 0 || c.maxBatchBytes != 0 || c.maxEntryBytes != 0 {
			return errors.New("migration-authority-reverse replay-native accepts only destination, metadata, index, engine and data-volume limits")
		}
		if c.dataVolumeBytes < 0 || c.dataVolumeObjects < 0 || c.dataVolumeSlots < 0 {
			return errors.New("migration-authority-reverse data-volume limits cannot be negative")
		}
		return nil
	}
	if c.metadata != "" || c.authority != "" || c.index != "" || c.metadataEngine != "" || c.dataVolumeBytes != 0 || c.dataVolumeObjects != 0 || c.dataVolumeSlots != 0 {
		return fmt.Errorf("migration-authority-reverse %s does not accept native replay flags", c.action)
	}
	if c.action == "prepare" {
		for name, value := range map[string]string{
			"source": c.source, "destination": c.destination, "node-id": c.nodeID,
			"peer-node-id": c.peerNodeID, "incarnation": c.incarnation,
			"raft-cluster-id": c.raftClusterID, "members": c.members,
		} {
			if strings.TrimSpace(value) == "" {
				return fmt.Errorf("migration-authority-reverse prepare requires --%s", name)
			}
		}
		if c.epoch == 0 {
			return errors.New("migration-authority-reverse prepare requires a nonzero --epoch")
		}
		if strings.TrimSpace(c.quarantine) != "" {
			return errors.New("migration-authority-reverse prepare does not accept --quarantine")
		}
	} else {
		if strings.TrimSpace(c.destination) == "" || strings.TrimSpace(c.quarantine) == "" {
			return errors.New("migration-authority-reverse rollback requires --destination and --quarantine")
		}
		for name, value := range map[string]string{
			"source": c.source, "cluster-id": c.clusterID, "node-id": c.nodeID,
			"peer-node-id": c.peerNodeID, "incarnation": c.incarnation,
			"raft-cluster-id": c.raftClusterID, "members": c.members,
		} {
			if strings.TrimSpace(value) != "" {
				return fmt.Errorf("migration-authority-reverse rollback does not accept --%s", name)
			}
		}
		if c.epoch != 0 || c.maxBatchEntries != 0 || c.maxBatchBytes != 0 || c.maxEntryBytes != 0 {
			return errors.New("migration-authority-reverse rollback accepts only destination and quarantine")
		}
	}
	return nil
}

func (c *migrationAuthorityReverseCommand) Run(...string) error {
	return c.run(os.Stdout)
}

type migrationAuthorityReverseResult struct {
	Action         string                             `json:"action"`
	Mode           string                             `json:"mode"`
	WALConverted   bool                               `json:"wal_converted"`
	NativeCopied   bool                               `json:"native_copied"`
	ServingStarted bool                               `json:"serving_started"`
	Source         string                             `json:"source,omitempty"`
	Destination    string                             `json:"destination"`
	Quarantine     string                             `json:"quarantine,omitempty"`
	Quarantined    bool                               `json:"quarantined,omitempty"`
	ManifestSHA256 string                             `json:"manifest_sha256"`
	Manifest       authority.HashiCorpReverseManifest `json:"manifest"`
}

func (c *migrationAuthorityReverseCommand) run(output io.Writer) error {
	if c.action == "replay-native" {
		return c.runReplayNative(output)
	}
	result := migrationAuthorityReverseResult{
		Action:         c.action,
		Mode:           "hashicorp-to-weighted-reverse-genesis",
		WALConverted:   true,
		NativeCopied:   false,
		ServingStarted: false,
	}
	if c.action == "prepare" {
		members, err := parseMigrationAuthorityReverseMembers(c.members)
		if err != nil {
			return err
		}
		manifest, err := authority.PrepareHashiCorpWeightedGenesisFile(
			conf.ExpandUser(c.source), conf.ExpandUser(c.destination),
			authority.HashiCorpWeightedGenesisOptions{
				ClusterID:       strings.TrimSpace(c.clusterID),
				NodeID:          strings.TrimSpace(c.nodeID),
				PeerNodeID:      strings.TrimSpace(c.peerNodeID),
				Incarnation:     strings.TrimSpace(c.incarnation),
				Epoch:           c.epoch,
				RaftClusterID:   strings.TrimSpace(c.raftClusterID),
				Members:         members,
				MaxBatchEntries: c.maxBatchEntries,
				MaxBatchBytes:   c.maxBatchBytes,
				MaxEntryBytes:   c.maxEntryBytes,
			})
		if err != nil {
			return err
		}
		validated, err := authority.ValidatePreparedHashiCorpReverseGenesis(conf.ExpandUser(c.destination))
		if err != nil {
			return err
		}
		if validated.Digest != manifest.Digest {
			return errors.New("reverse manifest changed during validation")
		}
		result.Manifest = validated
		result.Source = conf.ExpandUser(c.source)
		result.Destination = conf.ExpandUser(c.destination)
	} else {
		manifest, err := authority.QuarantineHashiCorpReverseGenesis(
			conf.ExpandUser(c.destination), conf.ExpandUser(c.quarantine))
		if err != nil {
			return err
		}
		validated, err := authority.ValidateQuarantinedHashiCorpReverseGenesis(conf.ExpandUser(c.quarantine))
		if err != nil {
			return err
		}
		if validated.Digest != manifest.Digest {
			return errors.New("quarantined reverse manifest changed during validation")
		}
		result.Manifest = validated
		result.Destination = conf.ExpandUser(c.destination)
		result.Quarantine = conf.ExpandUser(c.quarantine)
		result.Quarantined = true
	}
	result.ManifestSHA256 = result.Manifest.Digest
	return json.NewEncoder(output).Encode(result)
}

func parseMigrationAuthorityReverseMembers(raw string) ([]raft.Member, error) {
	items := strings.Split(raw, ",")
	members := make([]raft.Member, 0, len(items))
	for _, item := range items {
		item = strings.TrimSpace(item)
		fields := strings.Split(item, ":")
		if len(fields) != 3 {
			return nil, fmt.Errorf("member %q must use id:weight:priority", item)
		}
		id := strings.TrimSpace(fields[0])
		if id == "" || strings.Contains(id, " ") {
			return nil, fmt.Errorf("member id %q is invalid", id)
		}
		weight, err := strconv.ParseUint(strings.TrimSpace(fields[1]), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("member %q weight: %w", id, err)
		}
		priority, err := strconv.ParseUint(strings.TrimSpace(fields[2]), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("member %q priority: %w", id, err)
		}
		members = append(members, raft.Member{ID: id, Weight: weight, Priority: uint32(priority)})
	}
	return members, nil
}
