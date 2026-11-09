package cluster

import (
	"errors"
	"fmt"
	"net/url"
)

// ConsensusConfig is immutable for the lifetime of a weighted Raft group.
// Discovery supplies routes; this explicit membership supplies voting power.
type ConsensusConfig struct {
	Version       int               `json:"version"`
	GroupID       string            `json:"group_id"`
	Generation    uint64            `json:"generation"`
	Members       []ConsensusMember `json:"members"`
	BootstrapFile string            `json:"bootstrap_file,omitempty"`
}

type ConsensusMember struct {
	ID       string `json:"id"`
	Endpoint string `json:"endpoint"`
	Region   string `json:"region,omitempty"`
	Weight   uint64 `json:"weight"`
	Priority uint32 `json:"priority"`
}

func (c Config) validateConsensus() error {
	for _, endpoint := range c.MetaServers {
		if err := validConsensusEndpoint(endpoint); err != nil {
			return err
		}
	}
	if c.Consensus == nil {
		return nil
	}
	g := c.Consensus
	if g.Version != 1 || g.GroupID == "" || len(g.Members) > 31 {
		return errors.New("invalid weighted Raft group")
	}
	if c.ReplicaID == "" || c.ReplicaAccessKeyID == "" || len(c.ReplicaSecretAccessKey) < 32 {
		return errors.New("weighted Raft requires a physical replica identity")
	}
	if len(g.Members) == 0 {
		own, ok := c.Identities[c.ReplicaAccessKeyID]
		if !ok || own.Principal != c.ReplicaID || own.SecretAccessKey != c.ReplicaSecretAccessKey {
			return errors.New("local Raft replica AK/SK mismatch")
		}
		return nil
	}
	seen := map[string]bool{}
	endpoints := map[string]bool{}
	var total, eligible uint64
	for _, m := range g.Members {
		if m.ID == "" || seen[m.ID] || endpoints[m.Endpoint] || m.Weight > 1_000_000 || m.Priority > 10_000 || m.Weight == 0 && m.Priority != 0 {
			return errors.New("invalid or duplicate weighted Raft member")
		}
		if err := validConsensusEndpoint(m.Endpoint); err != nil {
			return err
		}
		seen[m.ID], endpoints[m.Endpoint] = true, true
		total += m.Weight
		if m.Priority > 0 {
			eligible += m.Weight
		}
		found := false
		for ak, identity := range c.Identities {
			if identity.Principal != m.ID {
				continue
			}
			for _, role := range identity.Roles {
				if role == "meta" {
					found = true
				}
			}
			if m.ID == c.ReplicaID && (ak != c.ReplicaAccessKeyID || identity.SecretAccessKey != c.ReplicaSecretAccessKey) {
				return errors.New("local Raft replica AK/SK mismatch")
			}
		}
		if !found {
			return fmt.Errorf("missing authenticated Raft member %s", m.ID)
		}
	}
	if !seen[c.ReplicaID] || total == 0 || eligible == 0 {
		return errors.New("weighted Raft requires local membership, voters and an eligible candidate")
	}
	return nil
}

func validConsensusEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("consensus endpoint must be an HTTP(S) service address")
	}
	return nil
}
