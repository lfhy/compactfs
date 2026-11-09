package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterauth"
	"github.com/lfhy/compactfs/fs/clustergateway"
	cm "github.com/lfhy/compactfs/fs/clustermeta"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

// Auth's replication generation is independent of the Meta/Data signing
// generation. Fencing changes this leadership record; ordinary STS grants keep
// the generation agreed by Meta and Data, and existing grants retain their TTL.
type authHAConfig struct {
	Version         int     `json:"version"`
	ClusterID       string  `json:"cluster_id"`
	ReplicaID       string  `json:"replica_id"`
	PeerReplicaID   string  `json:"peer_replica_id"`
	Role            cm.Role `json:"role"`
	PeerServer      string  `json:"peer_server"`
	Epoch           uint64  `json:"epoch"`
	Incarnation     string  `json:"incarnation"`
	AccessKeyID     string  `json:"access_key_id"`
	SecretAccessKey string  `json:"secret_access_key"`
}

type authHAOptions struct{ config, authorityDirectory string }

func bindAuthHAFlags(f *lfhflag.FlagSet) *authHAOptions {
	o := &authHAOptions{}
	f.StringConfigVar(&o.config, "ha-config", "auth", "ha_config", "", "可选Auth主备复制身份JSON；省略保持单Auth")
	f.StringConfigVar(&o.authorityDirectory, "authority-directory", "auth", "authority_directory", "", "Auth统一复制WAL目录；默认state路径加.authority")
	return o
}

func addAuthReplicaIdentities(auth *cluster.Config, primaryURL, standbyURL string) (map[string]authHAConfig, error) {
	if auth == nil || auth.Role != "auth" {
		return nil, errors.New("Auth role config required")
	}
	a, err := clusterBaseURL(primaryURL, false)
	if err != nil {
		return nil, err
	}
	b, err := clusterBaseURL(standbyURL, false)
	if err != nil {
		return nil, err
	}
	incarnation, err := cluster.NewSecret()
	if err != nil {
		return nil, err
	}
	if auth.Identities == nil {
		auth.Identities = make(map[string]cluster.Identity)
	}
	configs := make(map[string]authHAConfig, 2)
	for _, id := range []string{"auth-a", "auth-b"} {
		ak, err := cluster.NewSecret()
		if err != nil {
			return nil, err
		}
		sk, err := cluster.NewSecret()
		if err != nil {
			return nil, err
		}
		auth.Identities[ak] = cluster.Identity{Principal: id, SecretAccessKey: sk, Roles: []string{"meta"}}
		cfg := authHAConfig{Version: 1, ClusterID: auth.ClusterID, ReplicaID: id, Epoch: 1, Incarnation: incarnation, AccessKeyID: ak, SecretAccessKey: sk}
		if id == "auth-a" {
			cfg.Role = cm.Leader
			cfg.PeerReplicaID = "auth-b"
			cfg.PeerServer = b
		} else {
			cfg.Role = cm.Follower
			cfg.PeerReplicaID = "auth-a"
			cfg.PeerServer = a
		}
		configs[id+"-ha.json"] = cfg
	}
	return configs, nil
}

func loadAuthHAConfig(path string, identity cluster.Config) (authHAConfig, error) {
	var cfg authHAConfig
	body, err := os.ReadFile(expandUser(path))
	if err != nil {
		return cfg, err
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return cfg, errors.New("Auth HA config must contain one JSON value")
	}
	if cfg.Version != 1 || cfg.ClusterID != identity.ClusterID || cfg.ReplicaID == "" || cfg.PeerReplicaID == "" || cfg.ReplicaID == cfg.PeerReplicaID || cfg.Epoch == 0 || cfg.Incarnation == "" || (cfg.Role != cm.Leader && cfg.Role != cm.Follower) {
		return cfg, errors.New("invalid Auth HA role identity")
	}
	if _, err := clusterBaseURL(cfg.PeerServer, false); err != nil {
		return cfg, err
	}
	own, ok := identity.Identities[cfg.AccessKeyID]
	if !ok || own.Principal != cfg.ReplicaID || own.SecretAccessKey != cfg.SecretAccessKey || !identityHasRole(own, "meta") {
		return cfg, errors.New("Auth replication AK/SK not authorized by Auth bootstrap")
	}
	found := false
	for _, peer := range identity.Identities {
		if peer.Principal == cfg.PeerReplicaID && identityHasRole(peer, "meta") {
			found = true
		}
	}
	if !found {
		return cfg, errors.New("missing independent Auth peer identity")
	}
	return cfg, nil
}

func authAuthorityConfig(ha authHAConfig, state string, options *authHAOptions) cm.Config {
	directory := expandUser(options.authorityDirectory)
	if directory == "" {
		directory = state + ".authority"
	}
	return cm.Config{Directory: directory, ClusterID: ha.ClusterID, NodeID: ha.ReplicaID, PeerNodeID: ha.PeerReplicaID, Epoch: ha.Epoch, Incarnation: ha.Incarnation, Role: ha.Role}
}

func registerAuthAuthority(authority *cm.Authority, auth *clusterauth.Server) error {
	if err := authority.Register("auth", auth.Apply); err != nil {
		return err
	}
	if err := authority.RegisterWatermark("auth", auth.AppliedSequence); err != nil {
		return err
	}
	auth.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := authority.Transact(ctx, "auth", prepare)
		return err
	})
	return nil
}

type authReplicaState struct {
	Sequence uint64 `json:"sequence"`
	Digest   string `json:"digest"`
}

func authReplicaControl(authority *cm.Authority, ha authHAConfig, server func() *clusterauth.Server) cluster.RPCHandler {
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method != "authority.auth-digest" {
			return authority.HandleRPC(ctx, p, method, raw)
		}
		allowed := false
		for _, role := range p.Roles {
			allowed = allowed || role == "meta"
		}
		if !allowed || p.ID != ha.PeerReplicaID {
			return nil, cluster.Error(cluster.CodePermissionDenied, "Auth physical replica identity required")
		}
		digest, err := server().ReplicationDigest(ctx)
		if err != nil {
			return nil, err
		}
		seq, err := server().AppliedSequence(ctx)
		return authReplicaState{Sequence: seq, Digest: digest}, err
	}
}

func verifyAuthReplicaState(ctx context.Context, auth *clusterauth.Server, ha authHAConfig) error {
	local, err := auth.ReplicationDigest(ctx)
	if err != nil {
		return err
	}
	sequence, err := auth.AppliedSequence(ctx)
	if err != nil {
		return err
	}
	peer, err := cluster.DialRPC(ctx, ha.PeerServer+clusterauth.ControlPath, cluster.RPCClientConfig{ClusterID: ha.ClusterID, NodeID: clusterauth.NodeID, AccessKeyID: ha.AccessKeyID, SecretAccessKey: ha.SecretAccessKey})
	if err != nil {
		return err
	}
	defer peer.Close()
	var remote authReplicaState
	if err := peer.Call(ctx, "authority.auth-digest", struct{}{}, &remote); err != nil {
		return err
	}
	if remote.Sequence != sequence || remote.Digest != local {
		return fmt.Errorf("%w: Auth logical state differs despite WAL prefix", cm.ErrDiverged)
	}
	return nil
}

func (c *authCommand) runPairedAuth(ctx context.Context, cfg cluster.Config, state string, options *authHAOptions) (result error) {
	ha, err := loadAuthHAConfig(options.config, cfg)
	if err != nil {
		return err
	}
	authority, err := cm.Open(authAuthorityConfig(ha, state, options))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, authority.Close()) }()
	var auth *clusterauth.Server
	auth, err = clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: state, Gate: authority.Check, Other: authReplicaControl(authority, ha, func() *clusterauth.Server { return auth })})
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, auth.Close(stop))
	}()
	if err := registerAuthAuthority(authority, auth); err != nil {
		return err
	}
	peer, err := cm.NewRPCPeer(ha.PeerServer+clusterauth.ControlPath, cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: clusterauth.NodeID, AccessKeyID: ha.AccessKeyID, SecretAccessKey: ha.SecretAccessKey})
	if err != nil {
		return err
	}
	defer peer.Close()
	if err := authority.SetPeer(peer); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(c.host, strconv.Itoa(c.port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	address, err := serviceAdvertise(listener.Addr(), c.advertise)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle(clusterauth.ControlPath, auth)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := authority.Check(r.Context()); err != nil {
			http.Error(w, "Auth replica not active", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/replicaz", func(w http.ResponseWriter, _ *http.Request) {
		s := authority.Status()
		if !s.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(s)
	})
	life, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- serveClusterListener(life, listener, mux); cancel() }()
	defer func() { cancel(); result = errors.Join(result, <-done) }()
	// Expose replication before trying recovery, so either startup order works.
	for {
		err = authority.Recover(life)
		if err == nil {
			break
		}
		if errors.Is(err, cm.ErrDiverged) || errors.Is(err, cm.ErrSequence) {
			return err
		}
		select {
		case <-life.Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}
	}
	if ha.Role == cm.Follower {
		<-life.Done()
		return nil
	}
	// Activate checks exact two-sided durable/applied watermarks. Gate is kept
	// closed for followers and every indeterminate management transaction.
	if err := authority.Activate(ctx, func(_ context.Context, s cm.Status) error {
		if s.Epoch != ha.Epoch || s.Incarnation != ha.Incarnation {
			return cm.ErrDiverged
		}
		return verifyAuthReplicaState(ctx, auth, ha)
	}); err != nil {
		return err
	}
	stop := registerGatewayService(ctx, c.gatewayOptions.Gateway, c.key, clustergateway.Registration{ID: ha.ReplicaID, Kind: "auth", Role: "leader", Endpoint: address, ClusterID: cfg.ClusterID, Epoch: ha.Epoch})
	defer stop()
	fmt.Fprintf(os.Stderr, "compactfs auth replica=%s role=%s listen=%s epoch=%d signing_epoch=%d\n", ha.ReplicaID, ha.Role, listener.Addr(), ha.Epoch, cfg.AuthEpoch)
	<-life.Done()
	return nil
}

// authPromotionCommand runs while the local follower process is stopped. Its
// replacement has a fresh DB and replays the complete retained auth WAL.
type authPromotionCommand struct {
	config, state, haConfig, authorityDirectory                          string
	authorityConfig                                                      string
	fence, replacementConfig, replacementDirectory, peer, promotedServer string
	newEpoch                                                             uint64
	newIncarnation                                                       string
}

func (*authPromotionCommand) Name() string { return "promote" }
func (*authPromotionCommand) Help() string {
	return "实际fence旧Auth后提升本机备用并发布全新同步副本配置"
}
func (c *authPromotionCommand) Init(args ...string) error {
	f, info, err := serviceFlagSet("auth", 7430, args)
	if err != nil {
		return err
	}
	f.StringConfigVar(&c.config, "cluster-config", "auth", "credentials", "", "Auth bootstrap角色JSON")
	f.StringConfigVar(&c.state, "state", "auth", "state", "", "本机持久Auth数据库")
	f.StringConfigVar(&c.haConfig, "ha-config", "auth", "ha_config", "", "本机Auth HA身份JSON")
	f.StringConfigVar(&c.authorityDirectory, "authority-directory", "auth", "authority_directory", "", "本机Auth WAL；默认state加.authority")
	f.StringConfigVar(&c.authorityConfig, "authority-config", "auth", "authority_config", "", "与运行Auth相同的Meta代数配置")
	f.StringVar(&c.fence, "fence-command", "", "真实fencing命令JSON数组")
	f.StringVar(&c.replacementConfig, "replacement-config", "", "被fence旧主Auth HA身份JSON")
	f.StringVar(&c.replacementDirectory, "replacement-directory", "", "全新替换standby配置和数据库目录")
	f.StringVar(&c.peer, "peer", "", "替换standby Auth http(s)地址")
	f.StringVar(&c.promotedServer, "promoted-server", "", "新主Auth http(s)地址")
	f.Uint64Var(&c.newEpoch, "new-epoch", 0, "新Auth领导代数，默认旧值+1；独立于STS代数")
	f.StringVar(&c.newIncarnation, "new-incarnation", "", "新Auth领导incarnation，默认随机")
	if err := info.Parse(f, args); err != nil {
		return err
	}
	if len(f.Args()) != 0 || c.config == "" || c.state == "" || c.haConfig == "" || c.fence == "" || c.replacementConfig == "" || c.replacementDirectory == "" || c.peer == "" || c.promotedServer == "" {
		return errors.New("auth promote需要cluster-config/state/ha-config/fence-command/replacement-config/replacement-directory/peer/promoted-server")
	}
	if _, err := supervisorCommand(c.fence); err != nil {
		return err
	}
	return nil
}
func (c *authPromotionCommand) Run(...string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	return c.run(ctx)
}

func (c *authPromotionCommand) run(ctx context.Context) (result error) {
	cfg, err := cluster.LoadConfig(expandUser(c.config))
	if err != nil {
		return err
	}
	if c.authorityConfig != "" {
		authority, err := cluster.LoadConfig(expandUser(c.authorityConfig))
		if err != nil {
			return err
		}
		if authority.Role != "meta" || authority.ClusterID != cfg.ClusterID || authority.MetaNodeID != cfg.MetaNodeID {
			return errors.New("authority-config must belong to the same Meta cluster")
		}
		cfg.AuthEpoch, cfg.Incarnation = authority.AuthEpoch, authority.Incarnation
	}
	ha, err := loadAuthHAConfig(c.haConfig, cfg)
	if err != nil {
		return err
	}
	replacement, err := loadAuthHAConfig(c.replacementConfig, cfg)
	if err != nil {
		return err
	}
	if replacement.ReplicaID != ha.PeerReplicaID || replacement.ReplicaID == ha.ReplicaID {
		return errors.New("replacement must be the independently authenticated fenced Auth peer")
	}
	peer, err := clusterBaseURL(c.peer, false)
	if err != nil {
		return err
	}
	promoted, err := clusterBaseURL(c.promotedServer, false)
	if err != nil {
		return err
	}
	options := &authHAOptions{config: c.haConfig, authorityDirectory: c.authorityDirectory}
	authorityConfig := authAuthorityConfig(ha, expandUser(c.state), options)
	file, err := os.Open(filepath.Join(authorityConfig.Directory, "authority.db"))
	if err != nil {
		return err
	}
	status, inspect := cm.InspectRecord(file)
	if err := errors.Join(inspect, file.Close()); err != nil {
		return err
	}
	if status.ClusterID != ha.ClusterID || status.NodeID != ha.ReplicaID || status.PeerNodeID != ha.PeerReplicaID {
		return cm.ErrDiverged
	}
	resumed := status.Role == cm.Leader && status.FenceID != "" && status.Epoch >= ha.Epoch
	if resumed {
		authorityConfig.Role = status.Role
		authorityConfig.Epoch = status.Epoch
		authorityConfig.Incarnation = status.Incarnation
	} else if ha.Role != cm.Follower {
		return errors.New("only stopped Auth follower may be promoted")
	}
	authority, err := cm.Open(authorityConfig)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, authority.Close()) }()
	auth, err := clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: expandUser(c.state), Gate: authority.Check})
	if err != nil {
		return err
	}
	defer func() {
		close, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, auth.Close(close))
	}()
	if err := registerAuthAuthority(authority, auth); err != nil {
		return err
	}
	if !resumed {
		if err := authority.Recover(ctx); err != nil {
			return fmt.Errorf("validate Auth standby before fencing: %w", err)
		}
	} else {
		applied, err := auth.AppliedSequence(ctx)
		if err != nil || status.Pending || status.Applied != status.Committed || applied != status.DomainApplied["auth"] {
			return fmt.Errorf("%w: resumed Auth watermark", cm.ErrDiverged)
		}
	}
	var proof cm.FenceProof
	if resumed {
		if c.newEpoch != 0 && c.newEpoch != status.Epoch || c.newIncarnation != "" && c.newIncarnation != status.Incarnation {
			return cm.ErrDiverged
		}
		proof, err = authority.FenceProof(status.FenceID)
		if err != nil || !proof.Success || proof.OldLeaderID != replacement.ReplicaID {
			return cm.ErrFenceRequired
		}
		ha.Epoch, ha.Incarnation = status.Epoch, status.Incarnation
	} else {
		epoch := c.newEpoch
		if epoch == 0 {
			epoch = ha.Epoch + 1
		}
		incarnation := c.newIncarnation
		if incarnation == "" {
			incarnation, err = cluster.NewSecret()
			if err != nil {
				return err
			}
		}
		command, _ := supervisorCommand(c.fence)
		proof, err = authority.Promote(ctx, cm.PromoteOptions{FenceCommand: command, OldLeaderID: ha.PeerReplicaID, NewPeerNodeID: replacement.ReplicaID, Epoch: epoch, Incarnation: incarnation})
		if err != nil {
			return err
		}
		ha.Epoch, ha.Incarnation = epoch, incarnation
	}
	ha.Role, ha.PeerServer = cm.Leader, peer
	replacement.Role, replacement.PeerServer, replacement.PeerReplicaID, replacement.Epoch, replacement.Incarnation = cm.Follower, promoted, ha.ReplicaID, ha.Epoch, ha.Incarnation
	directory, err := filepath.Abs(expandUser(c.replacementDirectory))
	if err != nil {
		return err
	}
	owner := struct {
		ClusterID, ReplicaID, PeerID, FenceID, Incarnation string
		Epoch                                              uint64
	}{cfg.ClusterID, ha.ReplicaID, replacement.ReplicaID, proof.ID, ha.Incarnation, ha.Epoch}
	if err := os.Mkdir(directory, 0700); err != nil {
		if !resumed || !errors.Is(err, os.ErrExist) {
			return fmt.Errorf("replacement directory must be new: %w", err)
		}
		info, err := os.Lstat(directory)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("unsafe Auth replacement directory")
		}
		body, err := os.ReadFile(filepath.Join(directory, "promotion.json"))
		if err != nil {
			return err
		}
		expected, _ := json.Marshal(owner)
		if !bytes.Equal(bytes.TrimSpace(body), expected) {
			return errors.New("Auth replacement directory belongs to another transition")
		}
	}
	// Write the owner before reusable config files. A crash before ownership is
	// durable refuses automatic reuse instead of accepting an unrelated target.
	for _, item := range []struct {
		name  string
		value any
	}{{"promotion.json", owner}, {"auth.json", cfg}, {"ha.json", replacement}} {
		if err := writeAuthHAJSON(filepath.Join(directory, item.name), item.value); err != nil {
			return err
		}
	}
	if err := utils.SyncDir(filepath.Dir(directory)); err != nil {
		return err
	}
	if err := writeAuthHAJSON(expandUser(c.haConfig), ha); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Replica, Replacement, Directory, Fence string
		Epoch                                  uint64
		Active                                 bool
	}{ha.ReplicaID, replacement.ReplicaID, directory, proof.ID, ha.Epoch, false})
}

func writeAuthHAJSON(path string, value any) (result error) {
	if info, err := os.Lstat(path); err == nil && (!info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0) {
		return errors.New("refusing non-regular Auth HA config target")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".auth-ha-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(append(body, '\n')); err == nil {
		err = file.Sync()
	}
	if close := file.Close(); err == nil {
		err = close
	}
	if err != nil {
		return err
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}
