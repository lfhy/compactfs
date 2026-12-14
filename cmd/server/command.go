package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"

	lfhflag "github.com/lfhy/flag"
)

// Command owns the cpfs server command and its component lifetimes.
type Command struct {
	// metadataReplicaListen optionally supplies an owned listener for replica-only
	// startup, with the same owned-listener/error contract as net.Listen.
	// It is fixed before Run; nil preserves the ordinary net.Listen.
	metadataReplicaListen                                                                                        func(network, address string) (net.Listener, error)
	dataVolumeBytesText                                                                                          string
	dataVolumeBytes                                                                                              int64
	dataVolumeObjects, dataVolumeSlots                                                                           int
	gatewayOptions                                                                                               conf.GatewayOptions
	externalAuth                                                                                                 bool
	authServer, gatewayKey                                                                                       string
	port                                                                                                         int
	compression                                                                                                  *clusterCompressionOptions
	raftInit                                                                                                     *clusterRaftInitOptions
	raftInitRecovery                                                                                             *metaRaftInitCommand
	backup                                                                                                       *clusterBackupCommand
	backupProtection                                                                                             *backupProtectionCommand
	supervisor                                                                                                   *metaSupervisorCommand
	hashicorpSupervisor                                                                                          *hashicorpMetaSupervisorCommand
	maintenance                                                                                                  *maintainCommand
	namespaceBackup                                                                                              *namespaceBackupCommand
	writerlease                                                                                                  *writerleaseCommand
	migrationRollout                                                                                             *migrationRolloutCommand
	migrationFence                                                                                               *migrationFenceCommand
	deletionFence                                                                                                *deletionFenceCommand
	migrationServingRelease                                                                                      *migrationServingReleaseCommand
	servingDrain                                                                                                 *servingDrainCommand
	migrationTargetState                                                                                         *migrationTargetStateCommand
	migrationAuthority                                                                                           *migrationAuthorityCommand
	migrationAuthoritySet                                                                                        *migrationAuthoritySetCommand
	migrationAuthorityRootSet                                                                                    *migrationAuthorityRootSetCommand
	migrationAuthoritySeed                                                                                       *migrationAuthoritySeedCommand
	migrationAuthorityConversion                                                                                 *migrationAuthorityConversionCommand
	migrationNative                                                                                              *migrationNativeCommand
	migrationAuthorityFirstStart                                                                                 *migrationAuthorityFirstStartCommand
	migrationAuthorityTargetStatus                                                                               *migrationAuthorityTargetStatusCommand
	migrationAuthorityEvidence                                                                                   *migrationAuthorityEvidenceCommand
	migrationAuthorityReverse                                                                                    *migrationAuthorityReverseCommand
	membershipPlan                                                                                               *membershipPlanCommand
	membership                                                                                                   *membershipCommand
	membershipCertificate                                                                                        *membershipCertificateCommand
	membershipApprove                                                                                            *membershipApproveCommand
	snapshot                                                                                                     *snapshotCommand
	raft                                                                                                         *raftCommand
	maintenanceInterval                                                                                          time.Duration
	maintenanceGCGrace, placementPrepareTTL                                                                      time.Duration
	dataProtectionTTL, dataMinGCAge                                                                              time.Duration
	dataRequestTimeout                                                                                           time.Duration
	maintenanceGC                                                                                                bool
	allowRaftWALCompaction                                                                                       bool
	authorityControlOnly                                                                                         bool
	localExport                                                                                                  bool
	auditLog                                                                                                     string
	membershipApproval                                                                                           string
	authorityGroupCommitWindow                                                                                   time.Duration
	authorityGroupCommitCallers                                                                                  int
	authorityDeferredNativeWAL                                                                                   bool
	publishCloseCoalesceWindow                                                                                   time.Duration
	publishCloseCoalesceAuto                                                                                     bool
	rawFirst                                                                                                     bool
	rawFirstWorkers                                                                                              int
	dataWeight                                                                                                   float64
	dataDraining                                                                                                 bool
	action, directory, config, listen, advertise, publicDomain, upstream, metaServer, clusterIndex, capabilities string
	pprofListen                                                                                                  string
	pprofBlock, pprofMutex                                                                                       bool
	dataNodes                                                                                                    int
	computeNodes                                                                                                 int
	initNamespaces                                                                                               string
	initAuthServer, initAuthStandby                                                                              string
	namespaceKeys                                                                                                int
	multiUser                                                                                                    bool
	standbyServer, peerServer, authorityDirectory, fenceCommand, newPeerReplica, newIncarnation                  string
	replacementConfig, replacementDirectory, promotedServer                                                      string
	newEpoch                                                                                                     uint64
	lease, heartbeat                                                                                             time.Duration
	storage                                                                                                      *storage.Profile
	eventual                                                                                                     *eventualMetaOptions
	consensusOverride                                                                                            clusterruntime.ConsensusOverrideOptions
}

func (*Command) Name() string { return "server" }
func (*Command) Help() string {
	return "集群服务：init、meta/data/compress、supervise/supervise-hashicorp/promote、migration-rollout、migration-authority、migration-authority-set、migration-authority-reverse、migration-authority-root-set、migration-authority-first-start、migration-authority-target-status、migration-target-state、migration-authority-seed、migration-authority-conversion、migration-native、migration-authority-evidence、migration-fence、deletion-fence、drain、migration-serving-release、maintain、backup/namespace-backup、writerlease、membership/membership-plan/membership-certificate/membership-approve、snapshot、raft compact-wal"
}
func (c *Command) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server 需要 init、raft-init、meta、data、compress、gateway、supervise、supervise-hashicorp、promote、migration-rollout、migration-authority、migration-authority-set、migration-authority-reverse、migration-authority-root-set、migration-authority-first-start、migration-authority-target-status、migration-target-state、migration-authority-seed、migration-authority-conversion、migration-native、migration-authority-evidence、migration-fence、deletion-fence、drain、migration-serving-release、maintain、backup、namespace-backup、writerlease、membership、membership-plan、membership-certificate、membership-approve、snapshot 或 raft 子命令")
	}
	c.action, args = args[0], args[1:]
	if c.action == "raft-init" {
		c.raftInitRecovery = &metaRaftInitCommand{}
		return c.raftInitRecovery.Init(args...)
	}
	if c.action == "membership-plan" {
		c.membershipPlan = &membershipPlanCommand{}
		return c.membershipPlan.Init(args...)
	}
	if c.action == "membership" {
		c.membership = &membershipCommand{}
		return c.membership.Init(args...)
	}
	if c.action == "membership-certificate" {
		c.membershipCertificate = &membershipCertificateCommand{}
		return c.membershipCertificate.Init(args...)
	}
	if c.action == "membership-approve" {
		c.membershipApprove = &membershipApproveCommand{}
		return c.membershipApprove.Init(args...)
	}
	if c.action == "namespace-backup" {
		c.namespaceBackup = &namespaceBackupCommand{gatewayOptions: c.gatewayOptions}
		return c.namespaceBackup.Init(args...)
	}
	if c.action == "maintain" {
		c.maintenance = &maintainCommand{gatewayOptions: c.gatewayOptions}
		return c.maintenance.Init(args...)
	}
	if c.action == "supervise" {
		c.supervisor = &metaSupervisorCommand{gatewayOptions: c.gatewayOptions}
		return c.supervisor.Init(args...)
	}
	if c.action == "supervise-hashicorp" {
		c.hashicorpSupervisor = &hashicorpMetaSupervisorCommand{gatewayOptions: c.gatewayOptions}
		return c.hashicorpSupervisor.Init(args...)
	}
	if c.action == "backup" {
		if len(args) > 0 && (args[0] == "protect" || args[0] == "reconcile") {
			c.backupProtection = &backupProtectionCommand{gatewayOptions: c.gatewayOptions}
			return c.backupProtection.Init(args...)
		}
		c.backup = &clusterBackupCommand{gatewayOptions: c.gatewayOptions}
		return c.backup.Init(args...)
	}
	if c.action == "writerlease" {
		c.writerlease = &writerleaseCommand{gatewayOptions: c.gatewayOptions}
		return c.writerlease.Init(args...)
	}
	if c.action == "snapshot" {
		c.snapshot = &snapshotCommand{gatewayOptions: c.gatewayOptions}
		return c.snapshot.Init(args...)
	}
	if c.action == "raft" {
		c.raft = &raftCommand{gatewayOptions: c.gatewayOptions}
		return c.raft.Init(args...)
	}
	if c.action == "migration-rollout" {
		c.migrationRollout = &migrationRolloutCommand{}
		return c.migrationRollout.Init(args...)
	}
	if c.action == "migration-serving-release" {
		c.migrationServingRelease = &migrationServingReleaseCommand{}
		return c.migrationServingRelease.Init(args...)
	}
	if c.action == "migration-fence" {
		c.migrationFence = &migrationFenceCommand{}
		return c.migrationFence.Init(args...)
	}
	if c.action == "deletion-fence" {
		c.deletionFence = &deletionFenceCommand{}
		return c.deletionFence.Init(args...)
	}
	if c.action == "drain" {
		c.servingDrain = &servingDrainCommand{}
		return c.servingDrain.Init(args...)
	}
	if c.action == "migration-target-state" {
		c.migrationTargetState = &migrationTargetStateCommand{}
		return c.migrationTargetState.Init(args...)
	}
	if c.action == "migration-authority" {
		c.migrationAuthority = &migrationAuthorityCommand{}
		return c.migrationAuthority.Init(args...)
	}
	if c.action == "migration-authority-set" {
		c.migrationAuthoritySet = &migrationAuthoritySetCommand{}
		return c.migrationAuthoritySet.Init(args...)
	}
	if c.action == "migration-authority-reverse" {
		c.migrationAuthorityReverse = &migrationAuthorityReverseCommand{}
		return c.migrationAuthorityReverse.Init(args...)
	}
	if c.action == "migration-authority-root-set" {
		c.migrationAuthorityRootSet = &migrationAuthorityRootSetCommand{}
		return c.migrationAuthorityRootSet.Init(args...)
	}
	if c.action == "migration-authority-seed" {
		c.migrationAuthoritySeed = &migrationAuthoritySeedCommand{}
		return c.migrationAuthoritySeed.Init(args...)
	}
	if c.action == "migration-authority-conversion" {
		c.migrationAuthorityConversion = &migrationAuthorityConversionCommand{}
		return c.migrationAuthorityConversion.Init(args...)
	}
	if c.action == "migration-native" {
		c.migrationNative = &migrationNativeCommand{}
		return c.migrationNative.Init(args...)
	}
	if c.action == "migration-authority-first-start" {
		c.migrationAuthorityFirstStart = &migrationAuthorityFirstStartCommand{}
		return c.migrationAuthorityFirstStart.Init(args...)
	}
	if c.action == "migration-authority-target-status" {
		c.migrationAuthorityTargetStatus = &migrationAuthorityTargetStatusCommand{}
		return c.migrationAuthorityTargetStatus.Init(args...)
	}
	if c.action == "migration-authority-evidence" {
		c.migrationAuthorityEvidence = &migrationAuthorityEvidenceCommand{}
		return c.migrationAuthorityEvidence.Init(args...)
	}
	flags, err := c.flagSet()
	if err != nil {
		return err
	}
	serviceMode := c.action == "meta" || c.action == "data" || c.action == "compress"
	if serviceMode {
		originalGateway := c.gatewayOptions
		flags.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", clusterruntime.GatewayDefault(originalGateway), "接入网关")
		defaultPort := 7410
		if c.action == "data" {
			defaultPort = 7411
		}
		if c.action == "compress" {
			defaultPort = 7411
		}
		info, err := conf.NewServiceConfig(c.action, defaultPort)
		if err != nil {
			return err
		}
		if err := info.Parse(flags, args); err != nil {
			return err
		}
		if originalGateway.FromCLI {
			c.gatewayOptions.Gateway = originalGateway.Gateway
		}
		c.gatewayOptions.Gateway, err = clusterruntime.GatewayURL(c.gatewayOptions.Gateway)
		if err != nil {
			return err
		}
		c.gatewayOptions.Explicit = originalGateway.Explicit || flags.GetConfig().IsSet("cluster.gw")
		if c.action == "meta" && c.gatewayOptions.Explicit && !flags.GetConfig().IsSet("cluster.external_auth") && !conf.OptionPresent(flags, args, "external-auth") {
			c.externalAuth = true
		}
	} else if err := flags.Parse(args); err != nil {
		return err
	}
	if c.port != 0 {
		if c.port < 1 || c.port > 65535 {
			return errors.New("port 范围为 1..65535")
		}
		host, _, err := net.SplitHostPort(c.listen)
		if err != nil {
			return err
		}
		c.listen = net.JoinHostPort(host, strconv.Itoa(c.port))
	}
	if c.pprofListen != "" {
		c.pprofListen, err = normalizePprofListen(c.pprofListen)
		if err != nil {
			return err
		}
	}
	if (c.pprofBlock || c.pprofMutex) && c.pprofListen == "" {
		return errors.New("--pprof-block and --pprof-mutex require --pprof-listen")
	}
	if c.action == "meta" && (c.rawFirstWorkers < 1 || c.rawFirstWorkers > 32) {
		return errors.New("raw-first-workers 范围为 1..32")
	}
	if c.gatewayOptions.Explicit && (c.action == "data" || c.action == "compress") && c.metaServer == "" {
		c.metaServer = c.gatewayOptions.Gateway
	}
	if c.action == "init" && c.gatewayOptions.Explicit && !conf.OptionPresent(flags, args, "meta-server") {
		c.metaServer = c.gatewayOptions.Gateway
	}
	if c.compression != nil {
		if err := c.compression.validate(c.action == "compress"); err != nil {
			return err
		}
	}
	if len(flags.Args()) != 0 {
		return errors.New("server 不接受位置参数")
	}
	switch c.action {
	case "init":
		if c.directory == "" || c.dataNodes < 3 || c.dataNodes > 64 || c.computeNodes < 0 || c.computeNodes > 64 {
			return errors.New("init 需要 --directory；data-nodes 范围 3..64")
		}
		if _, err := conf.NormalizeBaseURL(c.metaServer, false); err != nil {
			return err
		}
	case "meta", "data", "compress", "promote":
		if c.config == "" || c.listen == "" {
			return errors.New("服务需要 --cluster-config 与 --listen")
		}
		if (c.action == "data" || c.action == "compress") && c.heartbeat <= 0 {
			return errors.New("heartbeat 必须为正数")
		}
		if c.action == "data" && c.dataRequestTimeout <= 0 {
			return errors.New("request-timeout 必须为正数")
		}
		if c.action == "data" && (c.dataProtectionTTL < 0 || c.dataProtectionTTL > 0 && c.dataProtectionTTL < time.Millisecond || c.dataProtectionTTL > 24*time.Hour ||
			c.dataMinGCAge < 0 || c.dataMinGCAge > 0 && c.dataMinGCAge < time.Millisecond || c.dataMinGCAge > 24*time.Hour) {
			return errors.New("protection-ttl/min-gc-age 必须为 0 或 1ms..24h")
		}
		if c.action == "meta" || c.action == "promote" {
			var err error
			if c.dataVolumeBytes, err = conf.ParseBytes(c.dataVolumeBytesText); err != nil || c.dataVolumeBytes < clusterdata.DefaultMaxObjectBytes || c.dataVolumeBytes > 1<<40 {
				return errors.New("data-volume-bytes 范围8MiB..1TiB")
			}
			if c.dataVolumeObjects < 1 || c.dataVolumeObjects > 10000 || c.dataVolumeSlots < 1 || c.dataVolumeSlots > 4096 {
				return errors.New("data-volume-objects 范围1..10000，data-volume-slots 范围1..4096")
			}
			if c.maintenanceInterval < 0 {
				return errors.New("maintenance-interval 不能为负数")
			}
			if c.maintenanceGCGrace < 0 || c.maintenanceGCGrace > 0 && c.maintenanceGCGrace < time.Millisecond || c.maintenanceGCGrace > 24*time.Hour ||
				c.placementPrepareTTL < 0 || c.placementPrepareTTL > 0 && c.placementPrepareTTL < time.Millisecond || c.placementPrepareTTL > 24*time.Hour {
				return errors.New("maintenance-gc-grace/placement-prepare-ttl 必须为 0 或 1ms..24h")
			}
			if c.lease <= 0 {
				return errors.New("node-lease 必须为正数")
			}
			if c.storage.Remote().Server != "" || c.storage.Remote().Credentials != "" {
				return errors.New("server meta 不能指定客户端 --server")
			}
			if err := c.storage.Validate(); err != nil {
				return err
			}
			if err := c.eventual.Validate(); err != nil {
				return err
			}
			size, _ := c.storage.ChunkSize()
			if size > clusterdata.DefaultMaxObjectBytes {
				return errors.New("server meta 的 chunk-size 目前最多 8MiB，与 Data 对象上限一致")
			}
		}
		if c.action == "promote" && (c.fenceCommand == "" || c.replacementConfig == "" || c.replacementDirectory == "" || c.promotedServer == "" || c.peerServer == "") {
			return errors.New("promote需要 --fence-command、--replacement-config、--replacement-directory、--promoted-server 和 --peer；隔离后重建同步standby")
		}
	case "gateway":
		if c.listen == "" || c.upstream == "" {
			return errors.New("gateway 需要 --listen 与 --upstream")
		}
		if _, err := conf.NormalizeBaseURL(c.upstream, false); err != nil {
			return err
		}
	}
	return nil
}
func (c *Command) Run(...string) (result error) {
	if c.raftInitRecovery != nil {
		return c.raftInitRecovery.Run()
	}
	if c.membershipPlan != nil {
		return c.membershipPlan.Run()
	}
	if c.membership != nil {
		return c.membership.Run()
	}
	if c.membershipCertificate != nil {
		return c.membershipCertificate.Run()
	}
	if c.membershipApprove != nil {
		return c.membershipApprove.Run()
	}
	if c.backupProtection != nil {
		return c.backupProtection.Run()
	}
	if c.namespaceBackup != nil {
		return c.namespaceBackup.Run()
	}
	if c.maintenance != nil {
		return c.maintenance.Run()
	}
	if c.supervisor != nil {
		return c.supervisor.Run()
	}
	if c.hashicorpSupervisor != nil {
		return c.hashicorpSupervisor.Run()
	}
	if c.writerlease != nil {
		return c.writerlease.Run()
	}
	if c.snapshot != nil {
		return c.snapshot.Run()
	}
	if c.raft != nil {
		return c.raft.Run()
	}
	if c.migrationRollout != nil {
		return c.migrationRollout.Run()
	}
	if c.migrationServingRelease != nil {
		return c.migrationServingRelease.Run()
	}
	if c.migrationFence != nil {
		return c.migrationFence.Run()
	}
	if c.deletionFence != nil {
		return c.deletionFence.Run()
	}
	if c.servingDrain != nil {
		return c.servingDrain.Run()
	}
	if c.migrationTargetState != nil {
		return c.migrationTargetState.Run()
	}
	if c.migrationAuthority != nil {
		return c.migrationAuthority.Run()
	}
	if c.migrationAuthoritySet != nil {
		return c.migrationAuthoritySet.Run()
	}
	if c.migrationAuthorityReverse != nil {
		return c.migrationAuthorityReverse.Run()
	}
	if c.migrationAuthorityRootSet != nil {
		return c.migrationAuthorityRootSet.Run()
	}
	if c.migrationAuthoritySeed != nil {
		return c.migrationAuthoritySeed.Run()
	}
	if c.migrationAuthorityConversion != nil {
		return c.migrationAuthorityConversion.Run()
	}
	if c.migrationNative != nil {
		return c.migrationNative.Run()
	}
	if c.migrationAuthorityFirstStart != nil {
		return c.migrationAuthorityFirstStart.Run()
	}
	if c.migrationAuthorityTargetStatus != nil {
		return c.migrationAuthorityTargetStatus.Run()
	}
	if c.migrationAuthorityEvidence != nil {
		return c.migrationAuthorityEvidence.Run()
	}
	if c.action == "backup" {
		return c.backup.Run()
	}
	if c.action == "init" {
		return c.initialize()
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if c.action == "gateway" {
		return c.runGateway(ctx)
	}
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if err := clusterruntime.ApplyConsensusOverride(&cfg, c.consensusOverride); err != nil {
		return err
	}
	if cfg.Role != c.action && !(c.action == "promote" && cfg.Role == "meta") {
		return fmt.Errorf("%s 配置不能启动 %s 服务", cfg.Role, c.action)
	}
	if c.action == "meta" && c.localExport {
		return c.runLocalExport(ctx, cfg)
	}
	if c.action == "meta" || c.action == "data" {
		diagnostics, err := c.startPprof(ctx)
		if err != nil {
			return err
		}
		if diagnostics != nil {
			defer func() { result = errors.Join(result, diagnostics.Close()) }()
		}
	}
	if c.action == "promote" {
		return c.runPromote(ctx, cfg)
	}
	if c.action == "compress" {
		return c.runCompress(ctx, cfg)
	}
	if c.action == "data" {
		return c.runData(ctx, cfg)
	}
	if c.authorityControlOnly {
		return c.runMetaAuthorityControl(ctx, cfg, c.authorityPath())
	}
	if c.eventual.enabled() {
		if _, err := c.eventual.HomeConfig(cfg); err != nil {
			return err
		}
		if c.eventual.replicaOnly {
			return (&MetadataReplicaServer{command: c, Identity: cfg}).Run(ctx)
		}
		return c.runMeta(ctx, cfg)
	}
	if cfg.Consensus != nil {
		return c.runWeightedMeta(ctx, cfg)
	}
	if cfg.ReplicaID != "" || cfg.AuthorityRole != "" {
		return c.runPairedMeta(ctx, cfg)
	}
	return c.runMeta(ctx, cfg)
}

// flagSet binds the command schema without parsing configuration or opening resources.
func (c *Command) flagSet() (*lfhflag.FlagSet, error) {
	var flags *lfhflag.FlagSet
	if c.action == "meta" || c.action == "promote" {
		var err error
		c.storage, flags, err = storage.Flags("compactfs server meta", false)
		if err != nil {
			return nil, err
		}
		c.compression = bindClusterCompressionFlags(flags, false)
		if c.action == "meta" {
			c.eventual = bindEventualMetaFlags(flags)
			flags.BoolConfigVar(&c.localExport, "local-export", "meta", "local_export", false, "把当前 storage backend 作为单机远程 namespace 服务；不启动 placement、RF3 Data 或 Meta consensus")
			flags.BoolConfigVar(&c.allowRaftWALCompaction, "allow-raft-wal-compaction", "meta.raft", "allow_wal_compaction", false, "显式允许 admin Raft WAL 前缀回收；默认关闭，不自动触发")
			flags.BoolConfigVar(&c.authorityControlOnly, "authority-control-only", "meta.authority", "control_only", false, "只启动已持有迁移 fence+operation 的 Authority 控制面，供 stopped-target rollback 恢复；默认关闭，不打开 Files/store/lease")
			flags.StringConfigVar(&c.auditLog, "audit-log", "meta.audit", "log", "", "高风险 admin 变更的追加审计日志路径；每次先 fsync intent 再执行")
			flags.DurationConfigVar(&c.authorityGroupCommitWindow, "authority-group-commit-window", "meta.authority.group_commit", "window", 0, "weighted Authority 跨调用方提案合并窗口；0关闭，最大100ms，不改变逐命令 Apply/Sync 边界")
			flags.IntConfigVar(&c.authorityGroupCommitCallers, "authority-group-commit-callers", "meta.authority.group_commit", "callers", 8, "group commit 每批最大调用方数（2..32）；仅窗口非0时生效")
			flags.BoolConfigVar(&c.authorityDeferredNativeWAL, "authority-deferred-native-wal", "meta.authority", "deferred_native_wal", false, "weighted 显式 native range/WAL range 合并本地 journal 与 applied 为单次 Authority 事务；默认关闭，不改变 Raft quorum、Apply/Sync 或确认边界")
			flags.DurationConfigVar(&c.publishCloseCoalesceWindow, "publish-close-coalesce-window", "meta.files", "publish_close_coalesce_window", 0, "可选：跨独立 session 的 scalar whole-file final 请求合并窗口；0关闭，最大5ms，项级 Lease/Fence/CAS/RF3/Sync 不变")
			flags.BoolConfigVar(&c.publishCloseCoalesceAuto, "publish-close-coalesce-auto", "meta.files", "publish_close_coalesce_auto", false, "自适应合并 scalar whole-file final：孤立请求不等待，观察到并发后才使用5ms内部窗口；与显式窗口互斥")
			flags.BoolConfigVar(&c.rawFirst, "raw-first", "meta.files", "raw_first", false, "显式启用 raw-first：写入先确认 RF3 raw 与命名空间映射，再由独立 bounded compactor 异步编码/CAS；默认关闭")
			flags.IntConfigVar(&c.rawFirstWorkers, "raw-first-workers", "meta.files", "raw_first_workers", 2, "raw-first 异步 compactor 并发数，范围 1..32")
			flags.StringConfigVar(&c.membershipApproval, "membership-approval", "meta.membership", "approval", "off", "HashiCorp 成员变更双人审批：off|required；required 时 plan/certificate/add/remove 需要两个不同 admin principal 的绑定令牌")
			clusterruntime.BindConsensusOverrideFlags(flags, "meta", &c.consensusOverride)
		}
		flags.StringConfigVar(&c.dataVolumeBytesText, "data-volume-bytes", "meta.data_volume", "bytes", "32MiB", "每个逻辑DataVolume的编码对象容量上限")
		flags.IntConfigVar(&c.dataVolumeObjects, "data-volume-objects", "meta.data_volume", "objects", 64, "每个逻辑DataVolume的唯一对象数上限")
		flags.IntConfigVar(&c.dataVolumeSlots, "data-volume-slots", "meta.data_volume", "slots", 64, "每个命名空间并行分配DataVolume的写入槽数")
		flags.StringVar(&c.clusterIndex, "cluster-index", "", "RF3 对象索引路径；默认 metadata 路径加 .cluster-objects.db")
		flags.DurationConfigVar(&c.maintenanceInterval, "maintenance-interval", "meta.maintenance", "interval", 10*time.Second, "后台副本修复与平衡间隔，0关闭")
		flags.BoolConfigVar(&c.maintenanceGC, "maintenance-gc", "meta.maintenance", "gc", false, "显式启用有界GC，须先登记所有旧备份根")
		flags.DurationConfigVar(&c.maintenanceGCGrace, "maintenance-gc-grace", "meta.maintenance", "gc_grace", 0, "GC 最短保留期；0 使用生产默认 24h，仅供隔离测试/恢复显式缩短")
		flags.DurationConfigVar(&c.placementPrepareTTL, "placement-prepare-ttl", "meta.placement", "prepare_ttl", 0, "未发布对象保护期；0 使用默认 10m，仅供隔离测试显式缩短")
		flags.DurationVar(&c.lease, "node-lease", 30*time.Second, "数据节点注册租约")
		flags.StringVar(&c.authorityDirectory, "authority-directory", "", "统一 authority WAL 目录；默认 metadata路径加.authority")
		flags.StringVar(&c.peerServer, "peer", "", "覆盖配置内同步Meta peer http(s) base URL")
	} else {
		flags = lfhflag.NewFlagSet("compactfs server "+c.action, lfhflag.ContinueOnError)
		if c.action != "init" {
			flags.ConfigFiles().Name("config").Alias("c")
		}
	}
	switch c.action {
	case "init":
		c.raftInit = bindClusterRaftInitFlags(flags)
		flags.StringVar(&c.directory, "directory", "", "输出独立角色 JSON 凭据的目录")
		flags.IntVar(&c.dataNodes, "data-nodes", 3, "预配置 Data 节点数，至少 3")
		flags.IntVar(&c.computeNodes, "compute-nodes", 1, "预配置压缩节点数，0 禁用")
		flags.BoolVar(&c.multiUser, "multi-user", false, "启用静态命名空间隔离")
		flags.StringVar(&c.initNamespaces, "namespaces", "", "逗号分隔的命名空间名称，自动启用multi-user")
		flags.IntVar(&c.namespaceKeys, "namespace-keys", 1, "每个命名空间生成的AK/SK组数，1..16")
		flags.StringVar(&c.initAuthServer, "auth-server", "http://127.0.0.1:7430", "初始Auth主节点地址")
		flags.StringVar(&c.initAuthStandby, "auth-standby-server", "", "可选备用Auth地址，生成独立HA角色凭据")
		flags.StringVar(&c.standbyServer, "standby-server", "http://127.0.0.1:7412", "meta-a/b严格同步配置中的备用Meta URL")
		flags.StringVar(&c.metaServer, "meta-server", "http://127.0.0.1:7410", "客户端和节点连接的 Meta/Gateway base URL")
	case "data", "meta", "compress", "promote":
		if c.action == "data" {
			flags.DurationConfigVar(&c.dataRequestTimeout, "request-timeout", "data", "request_timeout", 2*time.Minute, "单次数据请求的排队、传输、提交和响应总上限")
			flags.DurationConfigVar(&c.dataProtectionTTL, "protection-ttl", "data", "protection_ttl", 0, "新对象防删保护期；0 使用默认 10m，仅供隔离测试显式缩短")
			flags.DurationConfigVar(&c.dataMinGCAge, "min-gc-age", "data", "min_gc_age", 0, "Inventory/Delete 标记最小年龄；0 使用默认 10m，仅供隔离测试显式缩短")
			flags.Float64ConfigVar(&c.dataWeight, "weight", "data", "weight", 0, "放置权重，0按容量")
			flags.BoolConfigVar(&c.dataDraining, "draining", "data", "draining", false, "只读旧副本并迁出，不再放置新对象")
		}
		flags.StringConfigVar(&c.config, "cluster-config", c.action, "credentials", "", "server init 生成的本角色 JSON 凭据")
		port := "127.0.0.1:7410"
		if c.action == "data" || c.action == "compress" {
			port = "127.0.0.1:7411"
		}
		flags.StringConfigVar(&c.listen, "listen", c.action, "listen", port, "明文 HTTP/WebSocket 监听地址")
		if c.action == "meta" || c.action == "data" {
			flags.StringConfigVar(&c.pprofListen, "pprof-listen", c.action, "pprof_listen", "", "仅回环IP的诊断监听；默认关闭，不并入业务端口")
			flags.BoolConfigVar(&c.pprofBlock, "pprof-block", c.action, "pprof_block", false, "在诊断监听期间采样全部 Go block 事件；默认关闭，开销显著")
			flags.BoolConfigVar(&c.pprofMutex, "pprof-mutex", c.action, "pprof_mutex", false, "在诊断监听期间采样全部 Go mutex 竞争；默认关闭，开销显著")
		}
		if c.action == "promote" {
			flags.StringVar(&c.fenceCommand, "fence-command", "", "必须实际执行的外部fence命令JSON数组，不使用shell")
			flags.StringVar(&c.newPeerReplica, "new-peer-id", "", "替换standby的物理Replica ID")
			flags.StringVar(&c.replacementConfig, "replacement-config", "", "已隔离旧主的角色配置；验证替换standby的独立身份")
			flags.StringVar(&c.replacementDirectory, "replacement-directory", "", "全新standby目录；生成匹配新epoch的meta.json，不覆盖旧库")
			flags.StringVar(&c.promotedServer, "promoted-server", "", "替换standby连接提升后主节点的http(s) URL")
			flags.StringVar(&c.newIncarnation, "new-incarnation", "", "新authority incarnation；默认随机生成")
			flags.Uint64Var(&c.newEpoch, "new-epoch", 0, "新authority epoch；默认旧值+1")
		}
		if c.action == "data" || c.action == "compress" {
			if c.action == "compress" {
				c.compression = bindClusterCompressionFlags(flags, true)
			}
			flags.StringConfigVar(&c.directory, "directory", c.action, "directory", "", "Data 持久存储目录；默认角色配置同目录的 nodeID-data")
			flags.StringConfigVar(&c.advertise, "advertise", c.action, "advertise", "", "注册的内网 http(s) base URL；默认具体监听地址")
			flags.StringConfigVar(&c.publicDomain, "public-domain", c.action, "public_domain", "", "可选对外 base URL，裸域名默认 https")
			flags.StringConfigVar(&c.metaServer, "meta-server", c.action, "meta_server", "", "覆盖角色凭据中的 Meta/Gateway URL")
			flags.StringVar(&c.capabilities, "capabilities", "storage", "注册能力，逗号分隔；例如 storage,compress:gzip:fpga")
			flags.DurationVar(&c.heartbeat, "heartbeat", 5*time.Second, "注册和租约续期周期")
		}
	case "gateway":
		flags.StringVar(&c.listen, "listen", "127.0.0.1:7420", "HTTP/WebSocket 监听地址")
		flags.StringVar(&c.upstream, "upstream", "", "Meta 内网 http(s) base URL；/nodes 转发由 Meta 的 registry 解析")
	default:
		return nil, errors.New("server 子命令为 init、meta、data、compress、gateway、promote、migration-rollout、migration-authority、migration-authority-set、migration-authority-root-set、migration-authority-first-start、migration-authority-target-status、migration-target-state、migration-authority-seed、migration-authority-conversion、migration-native、migration-authority-evidence、migration-fence、deletion-fence、drain、migration-serving-release、backup、writerlease、snapshot 或 raft")
	}
	if c.action == "meta" || c.action == "data" || c.action == "compress" {
		flags.IntConfigVar(&c.port, "port", c.action, "port", 0, "监听端口，覆盖 listen 的端口")
		flags.StringConfigVar(&c.gatewayKey, "mesh-key", "cluster", "mesh_key", "", "网关管理共享密钥")
		if c.action == "meta" {
			flags.BoolConfigVar(&c.externalAuth, "external-auth", "cluster", "external_auth", c.gatewayOptions.Explicit, "使用独立 Auth 查验身份和签发 STS")
			flags.StringConfigVar(&c.authServer, "auth-server", "cluster", "auth_server", "", "独立 Auth 或 Gateway URL；默认 -gw")
			flags.StringConfigVar(&c.advertise, "advertise", "meta", "advertise", "", "向网关注册的 Meta 地址")
		}
	}

	return flags, nil
}
