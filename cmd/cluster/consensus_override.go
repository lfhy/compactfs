package clusterruntime

import (
	"errors"
	"fmt"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	lfhflag "github.com/lfhy/flag"
)

// ConsensusOverrideOptions contains the explicit command/TOML override for
// the Authority consensus engine. The identity JSON remains the source of
// cluster membership and credentials; these fields only select and complete
// the opt-in HashiCorp transport configuration.
type ConsensusOverrideOptions struct {
	Engine                    string
	HashicorpBind             string
	HashicorpAdvertise        string
	HashicorpCAFile           string
	HashicorpCertificateFile  string
	HashicorpPrivateKeyFile   string
	HashicorpServerName       string
	HashicorpMembers          string
	HashicorpPeerCertificates string
	HashicorpMembershipPlan   string
	HashicorpJoinExisting     bool
}

// BindConsensusOverrideFlags adds the shared engine flags to a real command
// schema. An empty engine preserves the identity JSON/default weighted path.
func BindConsensusOverrideFlags(flags *lfhflag.FlagSet, section string, options *ConsensusOverrideOptions) {
	flags.StringConfigVar(&options.Engine, "consensus-engine", section+".consensus", "engine", "", "共识引擎；默认沿用凭据（weighted-raft）")
	flags.StringConfigVar(&options.HashicorpBind, "hashicorp-bind", section+".consensus", "hashicorp_bind", "", "HashiCorp Raft mTLS 监听地址")
	flags.StringConfigVar(&options.HashicorpAdvertise, "hashicorp-advertise", section+".consensus", "hashicorp_advertise", "", "HashiCorp Raft mTLS 广播地址")
	flags.StringConfigVar(&options.HashicorpCAFile, "hashicorp-ca-file", section+".consensus", "hashicorp_ca_file", "", "HashiCorp Raft CA PEM")
	flags.StringConfigVar(&options.HashicorpCertificateFile, "hashicorp-certificate-file", section+".consensus", "hashicorp_certificate_file", "", "HashiCorp Raft 节点证书 PEM")
	flags.StringConfigVar(&options.HashicorpPrivateKeyFile, "hashicorp-private-key-file", section+".consensus", "hashicorp_private_key_file", "", "HashiCorp Raft 节点私钥 PEM")
	flags.StringConfigVar(&options.HashicorpServerName, "hashicorp-server-name", section+".consensus", "hashicorp_server_name", "", "HashiCorp Raft TLS server name")
	flags.StringConfigVar(&options.HashicorpMembers, "hashicorp-members", section+".consensus", "hashicorp_members", "", "静态成员，逗号分隔 ID@host:port")
	flags.StringConfigVar(&options.HashicorpPeerCertificates, "hashicorp-peer-certificates", section+".consensus", "hashicorp_peer_certificates", "", "成员证书 pin，逗号分隔 ID=sha256")
	flags.StringConfigVar(&options.HashicorpMembershipPlan, "hashicorp-membership-plan", section+".consensus", "hashicorp_membership_plan", "", "canonical HashiCorp 成员计划 JSON 文件")
	flags.BoolConfigVar(&options.HashicorpJoinExisting, "hashicorp-join-existing", section+".consensus", "hashicorp_join_existing", false, "新目录加入现有 HashiCorp 集群，不引导新集群")
}

func (o ConsensusOverrideOptions) hasDetails() bool {
	return o.HashicorpBind != "" || o.HashicorpAdvertise != "" || o.HashicorpCAFile != "" ||
		o.HashicorpCertificateFile != "" || o.HashicorpPrivateKeyFile != "" || o.HashicorpServerName != "" ||
		o.HashicorpMembers != "" || o.HashicorpPeerCertificates != "" || o.HashicorpMembershipPlan != "" || o.HashicorpJoinExisting
}

// ApplyConsensusOverride applies a command-level engine selection and
// revalidates the complete identity before any listener or Authority is
// opened. It rejects a weighted downgrade of an already HashiCorp identity.
func ApplyConsensusOverride(cfg *cluster.Config, options ConsensusOverrideOptions) error {
	if cfg == nil {
		return errors.New("nil cluster config")
	}
	if options.Engine == "" && !options.hasDetails() {
		return nil
	}
	engine := options.Engine
	if engine == "" {
		if cfg.Consensus != nil {
			engine = cfg.Consensus.Engine
		}
	}
	if engine == "" {
		engine = "weighted-raft"
	}
	if cfg.Consensus == nil {
		return errors.New("consensus engine override requires consensus membership")
	}
	current := cfg.Consensus.Engine
	if current == "" {
		current = "weighted-raft"
	}
	if current == "hashicorp-raft" && engine != current {
		return errors.New("consensus engine override cannot downgrade HashiCorp Raft")
	}
	if engine != "hashicorp-raft" {
		if options.hasDetails() {
			return errors.New("HashiCorp consensus fields require --consensus-engine=hashicorp-raft")
		}
		cfg.Consensus.Engine = engine
		return cfg.Validate()
	}

	h := cloneHashicorpConfig(cfg.Consensus.Hashicorp)
	if h == nil {
		h = &cluster.HashicorpConsensusConfig{GroupID: cfg.Consensus.GroupID, Generation: cfg.Consensus.Generation}
	}
	if options.HashicorpBind != "" {
		h.Bind = options.HashicorpBind
	}
	if options.HashicorpAdvertise != "" {
		h.Advertise = options.HashicorpAdvertise
	}
	if options.HashicorpCAFile != "" {
		h.CAFile = options.HashicorpCAFile
	}
	if options.HashicorpCertificateFile != "" {
		h.CertificateFile = options.HashicorpCertificateFile
	}
	if options.HashicorpPrivateKeyFile != "" {
		h.PrivateKeyFile = options.HashicorpPrivateKeyFile
	}
	if options.HashicorpServerName != "" {
		h.ServerName = options.HashicorpServerName
	}
	if options.HashicorpMembers != "" {
		members, err := parseHashicorpMembers(options.HashicorpMembers)
		if err != nil {
			return err
		}
		h.Members = members
	}
	if options.HashicorpPeerCertificates != "" {
		pins, err := parseHashicorpPins(options.HashicorpPeerCertificates)
		if err != nil {
			return err
		}
		h.PeerCertificates = pins
	}
	if options.HashicorpMembershipPlan != "" {
		h.MembershipPlanFile = options.HashicorpMembershipPlan
	}
	if options.HashicorpJoinExisting {
		h.JoinExisting = true
	}
	cfg.Consensus.Engine = engine
	cfg.Consensus.Hashicorp = h
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("validate consensus engine override: %w", err)
	}
	if err := validateHashicorpOverrideBootstrap(cfg, h); err != nil {
		return fmt.Errorf("validate HashiCorp consensus bootstrap: %w", err)
	}
	return nil
}

// validateHashicorpOverrideBootstrap resolves the command-layer bootstrap
// context before any listener or Authority marker is created. A plan names the
// complete voter set, but its digest is permanently bound to the static
// bootstrap set; accepting a join flag without that set would defer a definite
// configuration error until process startup. The runtime repeats these checks
// when it opens the engine.
func validateHashicorpOverrideBootstrap(cfg *cluster.Config, h *cluster.HashicorpConsensusConfig) error {
	if cfg == nil || cfg.Consensus == nil || h == nil {
		return errors.New("missing HashiCorp consensus configuration")
	}
	if h.JoinExisting && h.MembershipPlanFile == "" {
		return errors.New("join-existing requires a membership plan")
	}
	if h.MembershipPlanFile == "" {
		return nil
	}
	if len(h.Members) == 0 {
		return errors.New("membership plan requires an explicit static bootstrap set")
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(conf.ExpandUser(h.MembershipPlanFile))
	if err != nil {
		return fmt.Errorf("load membership plan: %w", err)
	}
	if plan == nil {
		return fmt.Errorf("membership plan %q does not exist", h.MembershipPlanFile)
	}
	bootstrap := make([]hashicorpraft.Member, len(h.Members))
	for i, member := range h.Members {
		bootstrap[i] = hashicorpraft.Member{ID: member.ID, Address: member.Address}
	}
	if err := hashicorpraft.ValidateMembershipPlanForBootstrap(*plan, cfg.ClusterID, h.GroupID, cfg.ReplicaID, h.Advertise, bootstrap, h.JoinExisting); err != nil {
		return err
	}
	return nil
}

func cloneHashicorpConfig(source *cluster.HashicorpConsensusConfig) *cluster.HashicorpConsensusConfig {
	if source == nil {
		return nil
	}
	clone := *source
	clone.Members = append([]cluster.HashicorpConsensusMember(nil), source.Members...)
	clone.PeerCertificates = make(map[string]string, len(source.PeerCertificates))
	for id, pin := range source.PeerCertificates {
		clone.PeerCertificates[id] = pin
	}
	return &clone
}

func parseHashicorpMembers(value string) ([]cluster.HashicorpConsensusMember, error) {
	var result []cluster.HashicorpConsensusMember
	seenID, seenAddress := map[string]bool{}, map[string]bool{}
	for _, raw := range strings.Split(value, ",") {
		parts := strings.SplitN(strings.TrimSpace(raw), "@", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" || strings.TrimSpace(parts[0]) != parts[0] || strings.ContainsAny(parts[0], "/\\\x00\r\n\t ") {
			return nil, errors.New("HashiCorp member requires ID@host:port")
		}
		if seenID[parts[0]] || seenAddress[parts[1]] {
			return nil, errors.New("HashiCorp member IDs and addresses must be unique")
		}
		seenID[parts[0]], seenAddress[parts[1]] = true, true
		result = append(result, cluster.HashicorpConsensusMember{ID: parts[0], Address: parts[1]})
	}
	if len(result) == 0 || len(result) > 31 {
		return nil, errors.New("HashiCorp consensus requires 1..31 static members")
	}
	return result, nil
}

func parseHashicorpPins(value string) (map[string]string, error) {
	result := map[string]string{}
	for _, raw := range strings.Split(value, ",") {
		parts := strings.SplitN(strings.TrimSpace(raw), "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" || strings.TrimSpace(parts[0]) != parts[0] || strings.TrimSpace(parts[1]) != parts[1] {
			return nil, errors.New("HashiCorp certificate pin requires ID=sha256")
		}
		if result[parts[0]] != "" {
			return nil, errors.New("HashiCorp certificate pins must be unique")
		}
		result[parts[0]] = parts[1]
	}
	if len(result) == 0 {
		return nil, errors.New("HashiCorp consensus requires certificate pins")
	}
	return result, nil
}
