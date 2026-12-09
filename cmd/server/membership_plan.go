package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"

	lfhflag "github.com/lfhy/flag"
)

// membershipPlanCommand authors one canonical HashiCorp Raft membership plan.
// It is an offline operator tool: it never opens Raft, never mutates a running
// cluster and does not change membership. The resulting file is passed to the
// product Meta processes and later authorizes an AddVoter/RemoveServer.
type membershipPlanCommand struct {
	config, previous, bootstrap, members, pins, identities, out string
	revision                                                    uint64
}

func (c *membershipPlanCommand) Init(args ...string) error {
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server membership-plan", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "membership_plan", "credentials", "", "existing Meta/Authority role JSON; only ClusterID and consensus group are read")
	f.Uint64ConfigVar(&c.revision, "revision", "membership_plan", "revision", 1, "plan revision; must be the immediate successor of --previous")
	f.StringConfigVar(&c.previous, "previous", "membership_plan", "previous", "", "previous canonical membership plan JSON for revision > 1")
	f.StringConfigVar(&c.bootstrap, "bootstrap", "membership_plan", "bootstrap", "", "original bootstrap voters, comma-separated ID@host:port")
	f.StringConfigVar(&c.members, "members", "membership_plan", "members", "", "target voters, comma-separated ID@host:port")
	f.StringConfigVar(&c.pins, "peer-certificates", "membership_plan", "peer_certificates", "", "target certificate pins, comma-separated ID=sha256")
	f.StringConfigVar(&c.identities, "member-identities", "membership_plan", "member_identities", "", "optional JSON array binding every voter's PeerNodeID/Incarnation/Epoch")
	f.StringConfigVar(&c.out, "out", "membership_plan", "out", "", "output membership-plan.json path")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server membership-plan does not accept positional arguments")
	}
	if strings.TrimSpace(c.config) == "" || strings.TrimSpace(c.out) == "" {
		return errors.New("server membership-plan requires --cluster-config and --out")
	}
	return nil
}

func (c *membershipPlanCommand) Run(...string) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return fmt.Errorf("load cluster config: %w", err)
	}
	if cfg.Consensus == nil || cfg.Consensus.GroupID == "" {
		return errors.New("cluster config has no consensus group")
	}
	bootstrap, err := parseMembershipVoters(c.bootstrap)
	if err != nil {
		return fmt.Errorf("bootstrap: %w", err)
	}
	members, err := parseMembershipVoters(c.members)
	if err != nil {
		return fmt.Errorf("members: %w", err)
	}
	pins := map[string]string{}
	if strings.TrimSpace(c.pins) != "" {
		for _, raw := range strings.Split(c.pins, ",") {
			parts := strings.SplitN(strings.TrimSpace(raw), "=", 2)
			if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
				return errors.New("peer certificate pin requires ID=sha256")
			}
			id := strings.TrimSpace(parts[0])
			if _, exists := pins[id]; exists {
				return fmt.Errorf("duplicate certificate pin for %s", id)
			}
			pins[id] = strings.TrimSpace(parts[1])
		}
	}
	var previous *hashicorpraft.MembershipPlan
	if strings.TrimSpace(c.previous) != "" {
		previous, err = hashicorpraft.LoadMembershipPlanFile(conf.ExpandUser(c.previous))
		if err != nil {
			return fmt.Errorf("load previous plan: %w", err)
		}
		if previous == nil {
			return fmt.Errorf("previous plan %q does not exist", c.previous)
		}
		if previous.ClusterID != cfg.ClusterID || previous.GroupID != cfg.Consensus.GroupID {
			return errors.New("previous plan does not belong to this cluster/group")
		}
	}
	planned := make([]hashicorpraft.MembershipMember, len(members))
	for i, member := range members {
		planned[i] = hashicorpraft.MembershipMember{ID: member.ID, Address: member.Address}
	}
	if strings.TrimSpace(c.identities) != "" {
		identities, err := loadMembershipPlanIdentities(conf.ExpandUser(c.identities))
		if err != nil {
			return err
		}
		byID := make(map[string]hashicorpraft.MembershipMember, len(identities))
		for _, identity := range identities {
			byID[identity.ID] = identity
		}
		if len(byID) != len(identities) {
			return errors.New("member identities contain duplicate ids")
		}
		for i := range planned {
			identity, ok := byID[planned[i].ID]
			if !ok {
				return fmt.Errorf("member identities do not cover %s", planned[i].ID)
			}
			if identity.Address != planned[i].Address {
				return fmt.Errorf("member identity address for %s differs from --members", planned[i].ID)
			}
			planned[i].PeerNodeID = identity.PeerNodeID
			planned[i].Incarnation = identity.Incarnation
			planned[i].Epoch = identity.Epoch
		}
		if len(byID) != len(planned) {
			return errors.New("member identities contain an id not present in --members")
		}
	}
	plan, err := hashicorpraft.BuildMembershipPlanWithIdentities(cfg.ClusterID, cfg.Consensus.GroupID, c.revision, previous, bootstrap, planned, pins)
	if err != nil {
		return err
	}
	if err := hashicorpraft.PublishMembershipPlanFile(conf.ExpandUser(c.out), plan); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(os.Stdout, "%s\n", raw)
	return err
}

func parseMembershipVoters(value string) ([]hashicorpraft.Member, error) {
	var result []hashicorpraft.Member
	seenID, seenAddress := map[string]bool{}, map[string]bool{}
	for _, raw := range strings.Split(value, ",") {
		parts := strings.SplitN(strings.TrimSpace(raw), "@", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return nil, errors.New("voter requires ID@host:port")
		}
		id, address := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
		if seenID[id] || seenAddress[address] {
			return nil, errors.New("voter IDs and addresses must be unique")
		}
		seenID[id], seenAddress[address] = true, true
		result = append(result, hashicorpraft.Member{ID: id, Address: address})
	}
	if len(result) == 0 {
		return nil, errors.New("at least one voter is required")
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result, nil
}

func loadMembershipPlanIdentities(path string) ([]hashicorpraft.MembershipMember, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read member identities: %w", err)
	}
	var identities []hashicorpraft.MembershipMember
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&identities); err != nil {
		return nil, fmt.Errorf("decode member identities: %w", err)
	}
	for _, identity := range identities {
		if strings.TrimSpace(identity.ID) == "" || strings.TrimSpace(identity.Address) == "" {
			return nil, errors.New("member identity requires id and address")
		}
	}
	return identities, nil
}
