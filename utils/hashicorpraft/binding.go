package hashicorpraft

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// staticServer is the canonical, order-independent representation included in
// the identity configuration digest. IDs, addresses, and suffrage are all
// bound; this adapter currently admits voters only.
type staticServer struct {
	Suffrage raft.ServerSuffrage `json:"suffrage"`
	ID       string              `json:"id"`
	Address  string              `json:"address"`
}

func configurationDigest(configuration raft.Configuration) (string, error) {
	if len(configuration.Servers) == 0 || len(configuration.Servers) > 1024 {
		return "", fmt.Errorf("invalid static server count %d", len(configuration.Servers))
	}
	servers := append([]raft.Server(nil), configuration.Servers...)
	sort.Slice(servers, func(i, j int) bool { return servers[i].ID < servers[j].ID })
	canonical := make([]staticServer, len(servers))
	ids := make(map[string]struct{}, len(servers))
	addresses := make(map[string]struct{}, len(servers))
	for index, server := range servers {
		if server.Suffrage != raft.Voter || server.ID == "" || server.Address == "" {
			return "", fmt.Errorf("server %d is not a complete static voter", index)
		}
		if _, exists := ids[string(server.ID)]; exists {
			return "", fmt.Errorf("duplicate server id %q", server.ID)
		}
		if _, exists := addresses[string(server.Address)]; exists {
			return "", fmt.Errorf("duplicate server address %q", server.Address)
		}
		ids[string(server.ID)] = struct{}{}
		addresses[string(server.Address)] = struct{}{}
		canonical[index] = staticServer{
			Suffrage: server.Suffrage,
			ID:       string(server.ID),
			Address:  string(server.Address),
		}
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// StaticConfigurationSHA256 returns the canonical digest persisted in an
// engine identity for the supplied static voter set. It is read-only and
// performs the same duplicate/id/address validation used by Node.Open.
func StaticConfigurationSHA256(members []Member) (string, error) {
	if err := validateMembers(members); err != nil {
		return "", err
	}
	return configurationDigest(raftConfiguration(members))
}

func sameDigest(got, want string) bool {
	return got != "" && got == want
}

// decodeStaticConfiguration turns upstream's panic-on-malformed-data helper
// into an explicit error and rejects non-canonical/trailing bytes. The adapter
// only writes configurations produced by raft.EncodeConfiguration, so any
// alternate encoding is not accepted from disk or AppendEntries.
func decodeStaticConfiguration(data []byte) (configuration raft.Configuration, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			configuration = raft.Configuration{}
			err = fmt.Errorf("decode configuration: %v", recovered)
		}
	}()
	configuration = raft.DecodeConfiguration(data)
	if encoded := raft.EncodeConfiguration(configuration); !bytes.Equal(encoded, data) {
		return raft.Configuration{}, fmt.Errorf("configuration encoding is not canonical")
	}
	return configuration, nil
}

func validateConfigurationIdentity(configuration raft.Configuration, identity Identity) error {
	digest, err := configurationDigest(configuration)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrConfiguration, err)
	}
	if !sameDigest(digest, identity.ConfigurationSHA256) {
		return fmt.Errorf("%w: configuration digest=%s identity=%s",
			ErrConfiguration, digest, identity.ConfigurationSHA256)
	}
	return nil
}

// staticConfigurationLogStore prevents upstream Raft from persisting any
// configuration-change entry other than the exact static voter set bound in the
// durable identity. It therefore rejects a configuration delivered by an
// AppendEntries request before the in-memory configuration can adopt it.
type staticConfigurationLogStore struct {
	*raftstore.Store
	identity Identity
}

func newStaticConfigurationLogStore(store *raftstore.Store, identity Identity) *staticConfigurationLogStore {
	return &staticConfigurationLogStore{Store: store, identity: identity}
}

// validateDurableConfigurations scans the persisted log before upstream
// NewRaft. NewRaft panics when LogStore.GetLog returns an error, so validation
// cannot be implemented by rejecting reads. Scanning also catches a foreign
// historical configuration followed by a locally matching latest configuration.
func validateDurableConfigurations(store *raftstore.Store, identity Identity, snapshotCut uint64) error {
	validator := newStaticConfigurationLogStore(store, identity)
	var previous uint64
	err := store.VisitLogs(func(log *raft.Log) error {
		// Subtraction avoids overflow at MaxUint64. This also checks the
		// missing prefix before the first record; an entirely snapshot-only
		// store has no records and remains a separate valid startup path.
		if log.Index-previous > 1 && log.Index-1 > snapshotCut {
			return fmt.Errorf("%w: missing durable logs %d..%d beyond validated snapshot %d: %w",
				ErrConfiguration, previous+1, log.Index-1, snapshotCut, raft.ErrLogNotFound)
		}
		if err := validator.validate(log); err != nil {
			return fmt.Errorf("validate durable log %d: %w", log.Index, err)
		}
		previous = log.Index
		return nil
	})
	if err != nil {
		return fmt.Errorf("%w: validate durable logs: %w", ErrConfiguration, err)
	}
	return nil
}

func (s *staticConfigurationLogStore) StoreLog(log *raft.Log) error {
	if err := s.validate(log); err != nil {
		return err
	}
	return s.Store.StoreLog(log)
}

func (s *staticConfigurationLogStore) StoreLogs(logs []*raft.Log) error {
	for _, log := range logs {
		if err := s.validate(log); err != nil {
			return err
		}
	}
	return s.Store.StoreLogs(logs)
}

func (s *staticConfigurationLogStore) validate(log *raft.Log) error {
	if log == nil {
		return nil
	}
	switch log.Type {
	case raft.LogConfiguration:
		configuration, err := decodeStaticConfiguration(log.Data)
		if err != nil {
			return fmt.Errorf("%w: reject configuration log %d: %v", ErrConfiguration, log.Index, err)
		}
		if err := validateConfigurationIdentity(configuration, s.identity); err != nil {
			return fmt.Errorf("reject configuration log %d: %w", log.Index, err)
		}
	case raft.LogAddPeerDeprecated, raft.LogRemovePeerDeprecated:
		return fmt.Errorf("%w: reject deprecated membership change type %d at log %d",
			ErrConfiguration, log.Type, log.Index)
	}
	return nil
}
