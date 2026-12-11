package clusterruntime

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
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
	ProductionPreflight       bool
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
	flags.BoolConfigVar(&options.ProductionPreflight, "consensus-production-preflight", section+".consensus", "production_preflight", false, "生产预检：HashiCorp 显式拒绝回环、未指定和歧义监听/成员地址；不证明跨物理机部署")
}

func (o ConsensusOverrideOptions) hasDetails() bool {
	return o.HashicorpBind != "" || o.HashicorpAdvertise != "" || o.HashicorpCAFile != "" ||
		o.HashicorpCertificateFile != "" || o.HashicorpPrivateKeyFile != "" || o.HashicorpServerName != "" ||
		o.HashicorpMembers != "" || o.HashicorpPeerCertificates != "" || o.HashicorpMembershipPlan != "" || o.HashicorpJoinExisting ||
		o.ProductionPreflight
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
		if options.ProductionPreflight {
			return errors.New("production preflight requires --consensus-engine=hashicorp-raft")
		}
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
	plan, err := validateHashicorpOverrideBootstrap(cfg, h)
	if err != nil {
		return fmt.Errorf("validate HashiCorp consensus bootstrap: %w", err)
	}
	if options.ProductionPreflight {
		if err := validateHashicorpProductionConsensus(*cfg, plan); err != nil {
			return fmt.Errorf("validate HashiCorp production consensus: %w", err)
		}
	}
	return nil
}

// validateHashicorpOverrideBootstrap resolves the command-layer bootstrap
// context before any listener or Authority marker is created. A plan names the
// complete voter set, but its digest is permanently bound to the static
// bootstrap set; accepting a join flag without that set would defer a definite
// configuration error until process startup. The runtime repeats these checks
// when it opens the engine.
func validateHashicorpOverrideBootstrap(cfg *cluster.Config, h *cluster.HashicorpConsensusConfig) (*hashicorpraft.MembershipPlan, error) {
	if cfg == nil || cfg.Consensus == nil || h == nil {
		return nil, errors.New("missing HashiCorp consensus configuration")
	}
	if h.JoinExisting && h.MembershipPlanFile == "" {
		return nil, errors.New("join-existing requires a membership plan")
	}
	if h.MembershipPlanFile == "" {
		return nil, nil
	}
	if len(h.Members) == 0 {
		return nil, errors.New("membership plan requires an explicit static bootstrap set")
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(conf.ExpandUser(h.MembershipPlanFile))
	if err != nil {
		return nil, fmt.Errorf("load membership plan: %w", err)
	}
	if plan == nil {
		return nil, fmt.Errorf("membership plan %q does not exist", h.MembershipPlanFile)
	}
	bootstrap := make([]hashicorpraft.Member, len(h.Members))
	for i, member := range h.Members {
		bootstrap[i] = hashicorpraft.Member{ID: member.ID, Address: member.Address}
	}
	if err := hashicorpraft.ValidateMembershipPlanForBootstrap(*plan, cfg.ClusterID, h.GroupID, cfg.ReplicaID, h.Advertise, bootstrap, h.JoinExisting); err != nil {
		return nil, err
	}
	return plan, nil
}

// validateHashicorpProductionConsensus is an explicit operator opt-in. It
// rejects addresses that can only be local test plumbing or cannot name one
// concrete listener/member. DNS names remain symbolic and are deliberately not
// resolved, so acceptance never claims that separate physical hosts exist.
func validateHashicorpProductionConsensus(cfg cluster.Config, plan *hashicorpraft.MembershipPlan) error {
	if cfg.Consensus == nil || cfg.Consensus.Engine != "hashicorp-raft" || cfg.Consensus.Hashicorp == nil {
		return errors.New("production preflight requires a hashicorp-raft consensus identity")
	}
	if err := validateProductionServiceEndpoint("MetaServer", cfg.MetaServer); err != nil {
		return err
	}
	for index, endpoint := range cfg.MetaServers {
		if err := validateProductionServiceEndpoint(fmt.Sprintf("MetaServers[%d]", index), endpoint); err != nil {
			return err
		}
	}
	for _, member := range cfg.Consensus.Members {
		if err := validateProductionServiceEndpoint("consensus member "+member.ID, member.Endpoint); err != nil {
			return err
		}
	}
	h := cfg.Consensus.Hashicorp
	if err := validateProductionHostPort("HashiCorp bind", h.Bind); err != nil {
		return err
	}
	if err := validateProductionHostPort("HashiCorp advertise", h.Advertise); err != nil {
		return err
	}
	for _, member := range h.Members {
		if err := validateProductionHostPort("HashiCorp bootstrap member "+member.ID, member.Address); err != nil {
			return err
		}
	}
	if plan != nil {
		for _, member := range plan.Members {
			if err := validateProductionHostPort("HashiCorp planned member "+member.ID, member.Address); err != nil {
				return err
			}
		}
	}
	if err := validateHashicorpProductionTLS(cfg, plan); err != nil {
		return err
	}
	return nil
}

// validateHashicorpProductionTLS proves the configured local identity is
// usable before any listener, metadata file or Authority marker exists. It
// deliberately verifies only local material: the peer chain and pinned
// certificates are authenticated by the transport handshake. DNS resolution,
// reachability and quorum placement remain outside this static gate.
func validateHashicorpProductionTLS(cfg cluster.Config, plan *hashicorpraft.MembershipPlan) error {
	h := cfg.Consensus.Hashicorp
	if h == nil {
		return errors.New("production preflight requires a HashiCorp consensus identity")
	}
	if err := validateProductionHost("HashiCorp server name", h.ServerName); err != nil {
		return err
	}
	return validateHashicorpTLSIdentity(cfg, plan)
}

// validateHashicorpTLSIdentity proves the configured local leaf can chain to
// the configured CA, covers the configured TLS server name and permits both
// sides of mutual TLS. It deliberately does not inspect addresses, so callers
// that only need material/identity validation can reuse it without rejecting a
// loopback test deployment. Open repeats the transport/pin checks immediately
// before listening; caller-side rollout preflight uses this helper to fail
// before an operator stops or fences the source.
func validateHashicorpTLSIdentity(cfg cluster.Config, plan *hashicorpraft.MembershipPlan) error {
	if cfg.Consensus == nil || cfg.Consensus.Hashicorp == nil {
		return errors.New("HashiCorp TLS identity requires a HashiCorp consensus identity")
	}
	h := cfg.Consensus.Hashicorp
	if strings.TrimSpace(h.ServerName) == "" {
		return errors.New("HashiCorp TLS identity requires a server name")
	}
	caPEM, err := os.ReadFile(conf.ExpandUser(h.CAFile))
	if err != nil {
		return fmt.Errorf("read HashiCorp production CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return errors.New("HashiCorp production CA file contains no certificates")
	}
	certPEM, err := os.ReadFile(conf.ExpandUser(h.CertificateFile))
	if err != nil {
		return fmt.Errorf("read HashiCorp production certificate: %w", err)
	}
	keyPEM, err := os.ReadFile(conf.ExpandUser(h.PrivateKeyFile))
	if err != nil {
		return fmt.Errorf("read HashiCorp production private key: %w", err)
	}
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return fmt.Errorf("parse HashiCorp production certificate: %w", err)
	}
	if len(certificate.Certificate) == 0 {
		return errors.New("HashiCorp production certificate has no leaf")
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		return fmt.Errorf("parse HashiCorp production leaf certificate: %w", err)
	}
	intermediates := x509.NewCertPool()
	for index, der := range certificate.Certificate[1:] {
		intermediate, err := x509.ParseCertificate(der)
		if err != nil {
			return fmt.Errorf("parse HashiCorp production intermediate certificate %d: %w", index+1, err)
		}
		intermediates.AddCert(intermediate)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}}); err != nil {
		return fmt.Errorf("HashiCorp production certificate does not chain to the configured CA: %w", err)
	}
	if err := leaf.VerifyHostname(h.ServerName); err != nil {
		return fmt.Errorf("HashiCorp production certificate does not cover server name %q: %w", h.ServerName, err)
	}
	if !certificateAllowsUsage(leaf, x509.ExtKeyUsageServerAuth) || !certificateAllowsUsage(leaf, x509.ExtKeyUsageClientAuth) {
		return errors.New("HashiCorp production certificate must allow both server and client authentication")
	}
	var pinSet []string
	if plan != nil {
		pinSet = plan.PeerCertificateSet(cfg.ReplicaID)
		if len(pinSet) == 0 {
			return fmt.Errorf("HashiCorp production membership plan has no certificate pin for local member %q", cfg.ReplicaID)
		}
	} else if pin := h.PeerCertificates[cfg.ReplicaID]; pin != "" {
		pinSet = []string{pin}
	}
	if len(pinSet) == 0 {
		return fmt.Errorf("HashiCorp production preflight has no certificate pin for local member %q", cfg.ReplicaID)
	}
	fingerprint := sha256.Sum256(leaf.Raw)
	got := hex.EncodeToString(fingerprint[:])
	for _, pin := range pinSet {
		if strings.EqualFold(strings.TrimSpace(pin), got) {
			return nil
		}
	}
	return fmt.Errorf("HashiCorp production certificate does not match the pinned certificate for %q", cfg.ReplicaID)
}

func certificateAllowsUsage(leaf *x509.Certificate, want x509.ExtKeyUsage) bool {
	for _, usage := range leaf.ExtKeyUsage {
		if usage == x509.ExtKeyUsageAny || usage == want {
			return true
		}
	}
	return false
}

func validateProductionServiceEndpoint(label, endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%s must be one concrete HTTP(S) service address", label)
	}
	if err := validateProductionHostPort(label, u.Host); err != nil {
		return err
	}
	return nil
}

func validateProductionHostPort(label, address string) error {
	if address == "" || strings.TrimSpace(address) != address {
		return fmt.Errorf("%s requires an explicit host and port", label)
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || port == "" {
		return fmt.Errorf("%s must be one concrete host:port address", label)
	}
	for _, r := range port {
		if r < '0' || r > '9' {
			return fmt.Errorf("%s port must be an explicit decimal 1..65535", label)
		}
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return fmt.Errorf("%s port must be an explicit decimal 1..65535", label)
	}
	return validateProductionHost(label, host)
}

func validateProductionHost(label, host string) error {
	host = strings.TrimSpace(host)
	if host == "" || strings.Contains(host, "%") {
		return fmt.Errorf("%s requires a concrete host without a zone", label)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		addr = addr.Unmap()
		if addr.IsLoopback() {
			return fmt.Errorf("%s rejects loopback host %q", label, host)
		}
		if addr.IsUnspecified() {
			return fmt.Errorf("%s rejects unspecified host %q", label, host)
		}
		if addr.IsMulticast() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() {
			return fmt.Errorf("%s rejects non-unicast host %q", label, host)
		}
		return nil
	}
	if looksNumericHost(host) {
		return fmt.Errorf("%s rejects ambiguous numeric host %q", label, host)
	}
	canonical := strings.TrimSuffix(strings.ToLower(host), ".")
	if canonical == "localhost" || strings.HasSuffix(canonical, ".localhost") {
		return fmt.Errorf("%s rejects loopback host %q", label, host)
	}
	if !validDNSName(canonical) {
		return fmt.Errorf("%s rejects malformed DNS host %q", label, host)
	}
	return nil
}

func looksNumericHost(host string) bool {
	if host == "" {
		return false
	}
	if strings.HasPrefix(strings.ToLower(host), "0x") || strings.Contains(host, ":") {
		return true
	}
	for _, r := range host {
		if (r < '0' || r > '9') && r != '.' {
			return false
		}
	}
	return true
}

func validDNSName(name string) bool {
	if name == "" || len(name) > 253 {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
				return false
			}
		}
	}
	return true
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
