package clusterruntime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

// ParseRaftMembers validates the ID@URL@weight@priority material specification.
func ParseRaftMembers(value string) ([]cluster.ConsensusMember, error) {
	if value == "" {
		return nil, nil
	}
	var members []cluster.ConsensusMember
	seenIDs, seenEndpoints := map[string]bool{}, map[string]bool{}
	var total uint64
	eligible := false
	for _, item := range strings.Split(value, ",") {
		parts := strings.Split(strings.TrimSpace(item), "@")
		if len(parts) != 4 {
			return nil, errors.New("Raft member requires ID@HTTP(S)-base-URL@weight@priority")
		}
		id := parts[0]
		if id == "" || len(id) > 128 || strings.TrimSpace(id) != id || id == "." || id == ".." || strings.ContainsAny(id, "/\\\x00\r\n\t ") {
			return nil, errors.New("invalid Raft physical member ID")
		}
		endpoint, err := conf.NormalizeBaseURL(parts[1], false)
		if err != nil {
			return nil, fmt.Errorf("Raft member %s endpoint: %w", id, err)
		}
		weight, err := strconv.ParseUint(parts[2], 10, 64)
		if err != nil || weight > 1_000_000 {
			return nil, fmt.Errorf("Raft member %s requires an unsigned integer weight", id)
		}
		priority, err := strconv.ParseUint(parts[3], 10, 32)
		if err != nil || priority > 10_000 || weight == 0 && priority != 0 {
			return nil, fmt.Errorf("Raft member %s requires an unsigned 32-bit priority", id)
		}
		if seenIDs[id] || seenEndpoints[endpoint] {
			return nil, errors.New("Raft member IDs and endpoints must be unique")
		}
		if ^uint64(0)-total < weight {
			return nil, errors.New("Raft total voting weight overflows uint64")
		}
		total += weight
		eligible = eligible || weight > 0 && priority > 0
		seenIDs[id], seenEndpoints[endpoint] = true, true
		members = append(members, cluster.ConsensusMember{ID: id, Endpoint: endpoint, Weight: weight, Priority: uint32(priority)})
	}
	if len(members) < 1 || len(members) > 31 || !eligible || total == 0 {
		return nil, errors.New("Raft initialization requires 1..31 members and a positive-weight, positive-priority candidate")
	}
	return members, nil
}

// BootstrapImages builds one initial durable voting image per physical identity.
func BootstrapImages(configs map[string]cluster.Config) (map[string][]byte, error) {
	files := make(map[string][]byte)
	for name, cfg := range configs {
		if cfg.Consensus == nil || name != cfg.ReplicaID+".json" {
			continue
		}
		if err := cfg.Validate(); err != nil {
			return nil, err
		}
		directory, err := os.MkdirTemp("", ".compactfs-raft-bootstrap-")
		if err != nil {
			return nil, err
		}
		err = initializeRaftImage(cfg, directory, "")
		var body []byte
		if err == nil {
			body, err = os.ReadFile(filepath.Join(directory, "weighted-raft.db"))
		}
		err = errors.Join(err, os.RemoveAll(directory))
		if err != nil {
			return nil, err
		}
		files[cfg.Consensus.BootstrapFile] = body
	}
	return files, nil
}

func initializeRaftImage(cfg cluster.Config, directory, journal string) error {
	members := make([]raft.Member, len(cfg.Consensus.Members))
	for i, member := range cfg.Consensus.Members {
		members[i] = raft.Member{ID: member.ID, Weight: member.Weight, Priority: member.Priority}
	}
	initial := raft.Config{Directory: directory, ClusterID: cfg.Consensus.GroupID, NodeID: cfg.ReplicaID, Members: members, MaxEntryBytes: 44 << 20, MaxBatchEntries: 32}
	if journal == "" {
		return raft.Initialize(initial)
	}
	source, err := os.Open(journal)
	if err != nil {
		return err
	}
	return errors.Join(cm.InitializeWeightedRaftFromAuthority(initial, source), source.Close())
}
