package cluster

import (
	"errors"
	"fmt"
	"net/url"
)

// ConsensusConfig is immutable for the lifetime of a consensus group.
// Discovery supplies routes; this explicit membership supplies voting power
// and, for HashiCorp Raft, the static transport identity.
type ConsensusConfig struct {
	Version       int                       `json:"version"`
	GroupID       string                    `json:"group_id"`
	Generation    uint64                    `json:"generation"`
	Members       []ConsensusMember         `json:"members"`
	BootstrapFile string                    `json:"bootstrap_file,omitempty"`
	Engine        string                    `json:"engine,omitempty"`
	Hashicorp     *HashicorpConsensusConfig `json:"hashicorp,omitempty"`
}

// HashicorpConsensusConfig is the deployment identity needed to open the
// optional hashicorp-raft Authority engine. Certificate material stays out of
// the cluster identity file; the paths and leaf pins are resolved by the
// command-layer assembler immediately before Authority.Open.
type HashicorpConsensusConfig struct {
	GroupID          string                     `json:"group_id"`
	Generation       uint64                     `json:"generation"`
	Bind             string                     `json:"bind"`
	Advertise        string                     `json:"advertise"`
	Members          []HashicorpConsensusMember `json:"members"`
	CAFile           string                     `json:"ca_file"`
	CertificateFile  string                     `json:"certificate_file"`
	PrivateKeyFile   string                     `json:"private_key_file"`
	ServerName       string                     `json:"server_name"`
	PeerCertificates map[string]string          `json:"peer_certificates"`
	// MembershipPlanFile optionally points at a canonical staged voter plan.
	// When set, a fresh join can start without a local static member list and
	// membership changes are authorized by the plan revision chain.
	MembershipPlanFile string `json:"membership_plan_file,omitempty"`
	JoinExisting       bool   `json:"join_existing,omitempty"`
}

type HashicorpConsensusMember struct {
	ID      string `json:"id"`
	Address string `json:"address"`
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
	engine := g.Engine
	if engine == "" {
		engine = "weighted-raft"
	}
	switch engine {
	case "weighted-raft":
		if g.Hashicorp != nil {
			return errors.New("weighted Raft cannot include HashiCorp configuration")
		}
	case "hashicorp-raft":
		h := g.Hashicorp
		if h == nil || h.GroupID != g.GroupID || h.Generation != g.Generation || h.Bind == "" || h.Advertise == "" || h.CAFile == "" || h.CertificateFile == "" || h.PrivateKeyFile == "" || h.ServerName == "" {
			return errors.New("HashiCorp Raft requires matching group, addresses and TLS files")
		}
		if len(h.Members) == 0 && h.MembershipPlanFile == "" {
			return errors.New("HashiCorp Raft requires static members or a membership plan")
		}
		if len(h.Members) > 0 && h.MembershipPlanFile == "" {
			if len(h.Members) != len(g.Members) {
				return errors.New("HashiCorp Raft static members must match the consensus group")
			}
			seen := map[string]bool{}
			addresses := map[string]bool{}
			localAddress := ""
			for _, member := range h.Members {
				if member.ID == "" || member.Address == "" || seen[member.ID] || addresses[member.Address] {
					return errors.New("invalid or duplicate HashiCorp Raft member")
				}
				seen[member.ID], addresses[member.Address] = true, true
				if member.ID == c.ReplicaID {
					localAddress = member.Address
				}
				if h.MembershipPlanFile == "" {
					if _, ok := h.PeerCertificates[member.ID]; !ok {
						return fmt.Errorf("missing HashiCorp certificate pin for %s", member.ID)
					}
				}
			}
			if h.MembershipPlanFile == "" && len(h.PeerCertificates) != len(h.Members) {
				return errors.New("HashiCorp certificate pins must match static members")
			}
			if !seen[c.ReplicaID] {
				return errors.New("HashiCorp Raft requires local static membership")
			}
			if h.Advertise != localAddress {
				return errors.New("HashiCorp advertise address must match local static member")
			}
			consensusIDs := map[string]bool{}
			var voterWeight uint64
			for index, member := range g.Members {
				if member.ID == "" || consensusIDs[member.ID] {
					return errors.New("invalid or duplicate consensus member")
				}
				consensusIDs[member.ID] = true
				if !seen[member.ID] {
					return fmt.Errorf("HashiCorp members omit consensus member %s", member.ID)
				}
				if member.Weight == 0 || member.Weight > 1_000_000 || member.Priority == 0 || member.Priority > 10_000 {
					return errors.New("HashiCorp Raft requires positive bounded voter weight and priority")
				}
				if index == 0 {
					voterWeight = member.Weight
				} else if member.Weight != voterWeight {
					return errors.New("HashiCorp Raft static voters must have equal weight")
				}
			}
			if len(consensusIDs) != len(seen) {
				return errors.New("HashiCorp and consensus member IDs must match exactly")
			}
		}
	default:
		return fmt.Errorf("unsupported consensus engine %q", g.Engine)
	}
	if c.ReplicaID == "" || c.ReplicaAccessKeyID == "" || len(c.ReplicaSecretAccessKey) < 32 {
		return errors.New("Raft requires a physical replica identity")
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
	weighted := engine == "weighted-raft"
	var total, eligible uint64
	for _, m := range g.Members {
		if m.ID == "" || seen[m.ID] || endpoints[m.Endpoint] || weighted && (m.Weight > 1_000_000 || m.Priority > 10_000 || m.Weight == 0 && m.Priority != 0) {
			return errors.New("invalid or duplicate Raft member")
		}
		if err := validConsensusEndpoint(m.Endpoint); err != nil {
			return err
		}
		seen[m.ID], endpoints[m.Endpoint] = true, true
		if weighted {
			total += m.Weight
			if m.Priority > 0 {
				eligible += m.Weight
			}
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
	if !seen[c.ReplicaID] || weighted && (total == 0 || eligible == 0) {
		return errors.New("Raft requires local membership, voters and an eligible candidate")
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
