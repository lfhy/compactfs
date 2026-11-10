package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"

	lfhflag "github.com/lfhy/flag"
)

// The owner supplies the same admission gate used by file publication. GC is
// opt-in: roots must include durable backup retention, and Freeze must cover
// its complete network sweep. Report must be bounded and must not stop this
// maintenance goroutine from observing cancellation.
type maintenanceConfig struct {
	// Pass the same mutex to handlers, background work and backup capture.
	// Its order is Serial, file Quiesce, then a short authority barrier.
	Serial   *sync.Mutex
	Store    *clusterstore.Store
	Limits   clusterstore.MaintenanceOptions
	GC       clusterstore.GCOptions
	EnableGC bool
	Report   func(operation string, result any, err error)
}

func refreshDataCapacity(directory string, node *cluster.NodeRegistration, weight float64, draining bool) error {
	if node == nil || math.IsNaN(weight) || math.IsInf(weight, 0) || weight < 0 {
		return errors.New("invalid Data capacity registration")
	}
	capacity, available, err := dataFilesystemCapacity(directory)
	if err != nil {
		return err
	}
	if available > capacity {
		return errors.New("filesystem available capacity exceeds total capacity")
	}
	node.CapacityBytes, node.UsedBytes = capacity, capacity-available
	node.Weight, node.Draining = weight, draining
	return nil
}

// Registry capacities are unsigned filesystem counters. Saturation preserves
// nonnegative placement limits on platforms whose filesystem exceeds int64.
func applyStorageCapacity(member *clusterstore.Member, node cluster.NodeRegistration) {
	if member == nil {
		return
	}
	member.Capacity = int64(min(node.CapacityBytes, uint64(math.MaxInt64)))
	free := uint64(0)
	if node.UsedBytes <= node.CapacityBytes {
		free = node.CapacityBytes - node.UsedBytes
	}
	member.FreeBytes = int64(min(free, uint64(math.MaxInt64)))
	member.Weight, member.Draining = node.Weight, node.Draining
}

type maintenanceRequest struct {
	Operation       string        `json:"operation"`
	Cursor          string        `json:"cursor,omitempty"`
	PlacementCursor string        `json:"placement_cursor,omitempty"`
	NodeID          string        `json:"node_id,omitempty"`
	MaxObjects      int           `json:"max_objects,omitempty"`
	MaxBytes        int64         `json:"max_bytes,omitempty"`
	MaxDuration     time.Duration `json:"max_duration,omitempty"`
	Grace           time.Duration `json:"grace,omitempty"`
}
type maintenanceReply struct {
	Operation   string                          `json:"operation"`
	Error       string                          `json:"error,omitempty"`
	Maintenance *clusterstore.MaintenanceReport `json:"maintenance,omitempty"`
	GC          *clusterstore.GCReport          `json:"gc,omitempty"`
}

func normalizedMaintenance(cfg maintenanceConfig) (maintenanceConfig, error) {
	if cfg.Serial == nil {
		cfg.Serial = &sync.Mutex{}
	}
	if cfg.Store == nil || cfg.Limits.Check == nil || cfg.Limits.VerifyReceipt == nil {
		return cfg, errors.New("maintenance requires store, authority gate and signed receipt verification")
	}
	if cfg.Limits.MaxObjects == 0 {
		cfg.Limits.MaxObjects = 128
	}
	if cfg.Limits.MaxBytes == 0 {
		cfg.Limits.MaxBytes = 64 << 20
	}
	if cfg.Limits.MaxDuration == 0 {
		cfg.Limits.MaxDuration = 30 * time.Second
	}
	if cfg.Limits.MaxObjects < 1 || cfg.Limits.MaxObjects > 10000 || cfg.Limits.MaxBytes < 1 || cfg.Limits.MaxBytes > 1<<40 || cfg.Limits.MaxDuration <= 0 {
		return cfg, errors.New("invalid maintenance bounds")
	}
	if cfg.GC.MaxObjects == 0 {
		cfg.GC.MaxObjects = cfg.Limits.MaxObjects
	}
	if cfg.GC.MaxBytes == 0 {
		cfg.GC.MaxBytes = cfg.Limits.MaxBytes
	}
	if cfg.GC.MaxDuration == 0 {
		cfg.GC.MaxDuration = 15 * time.Second
	}
	if cfg.GC.Grace == 0 {
		cfg.GC.Grace = 24 * time.Hour
	}
	if cfg.GC.Check == nil {
		cfg.GC.Check = cfg.Limits.Check
	}
	if cfg.EnableGC && (cfg.GC.Freeze == nil || cfg.GC.Roots == nil || cfg.GC.Validate == nil || cfg.GC.Grace <= 0 || cfg.GC.MaxObjects < 1 || cfg.GC.MaxObjects > 10000 || cfg.GC.MaxBytes < 1 || cfg.GC.MaxDuration <= 0 || cfg.GC.MaxDuration >= 5*time.Minute) {
		return cfg, errors.New("GC requires complete retention roots, generation validation and bounded publication freeze")
	}
	return cfg, nil
}

func newMaintenanceHandler(cfg maintenanceConfig) (cluster.RPCHandler, error) {
	cfg, err := normalizedMaintenance(cfg)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		var err error
		if method != "authority.maintenance" {
			return nil, cluster.Error(cluster.CodeNotFound, "unknown maintenance method")
		}
		admin := false
		for _, role := range p.Roles {
			admin = admin || role == "admin"
		}
		if !admin {
			return nil, cluster.Error(cluster.CodePermissionDenied, "admin identity required for storage maintenance")
		}
		if len(raw) > 64<<10 {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "maintenance request exceeds limit")
		}
		var request maintenanceRequest
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		var extra any
		if decoder.Decode(&request) != nil || decoder.Decode(&extra) != io.EOF {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid maintenance request")
		}
		if request.MaxObjects < 0 || request.MaxBytes < 0 || request.MaxDuration < 0 || request.Grace < 0 {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "negative maintenance limit")
		}
		if request.Operation != "repair" && request.Operation != "rebalance" && request.Operation != "gc" {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "maintenance operation must be repair, rebalance or gc")
		}
		unlock, err := acquireMaintenanceSerial(ctx, cfg.Serial)
		if err != nil {
			return nil, err
		}
		defer unlock()
		response := maintenanceReply{Operation: request.Operation}
		switch request.Operation {
		case "repair", "rebalance":
			opts := cfg.Limits
			opts.Cursor, err = decodeMaintenanceCursor(request.Cursor)
			if err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid continuation cursor")
			}
			if request.MaxObjects > 0 {
				opts.MaxObjects = min(opts.MaxObjects, request.MaxObjects)
			}
			if request.MaxBytes > 0 {
				opts.MaxBytes = min(opts.MaxBytes, request.MaxBytes)
			}
			if request.MaxDuration > 0 {
				opts.MaxDuration = min(opts.MaxDuration, request.MaxDuration)
			}
			var report clusterstore.MaintenanceReport
			if request.Operation == "repair" {
				report, err = cfg.Store.Repair(ctx, opts)
			} else {
				report, err = cfg.Store.Rebalance(ctx, opts)
			}
			report.Next = encodeMaintenanceCursor(report.Next)
			response.Maintenance = &report
		case "gc":
			if !cfg.EnableGC {
				return nil, cluster.Error(cluster.CodePermissionDenied, "GC is disabled until durable backup retention is configured")
			}
			opts := cfg.GC
			opts.PlacementCursor, err = decodeMaintenanceCursor(request.PlacementCursor)
			if err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid placement continuation cursor")
			}
			opts.NodeID, opts.Cursor = request.NodeID, request.Cursor
			if request.MaxObjects > 0 {
				opts.MaxObjects = min(opts.MaxObjects, request.MaxObjects)
			}
			if request.MaxBytes > 0 {
				opts.MaxBytes = min(opts.MaxBytes, request.MaxBytes)
			}
			if request.MaxDuration > 0 {
				opts.MaxDuration = min(opts.MaxDuration, request.MaxDuration)
			}
			if request.Grace > 0 {
				opts.Grace = max(opts.Grace, request.Grace)
			} // clients cannot weaken the minimum age
			var report clusterstore.GCReport
			report, err = cfg.Store.GC(ctx, opts)
			report.NextPlacement = encodeMaintenanceCursor(report.NextPlacement)
			response.GC = &report
		default:
			return nil, cluster.Error(cluster.CodeInvalidArgument, "maintenance operation must be repair, rebalance or gc")
		}
		if cfg.Report != nil {
			cfg.Report(request.Operation, response, err)
		}
		if err != nil {
			response.Error = err.Error()
		}
		return response, nil
	}, nil
}

func acquireMaintenanceSerial(ctx context.Context, serial *sync.Mutex) (func(), error) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if serial.TryLock() {
			return serial.Unlock, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func encodeMaintenanceCursor(key string) string {
	if key == "" {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(key))
}
func decodeMaintenanceCursor(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	if len(value) > 48<<10 {
		return "", errors.New("cursor exceeds limit")
	}
	b, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return "", err
	}
	key := string(b)
	if _, _, err := clusterstore.UnscopeKey(key); err != nil {
		return "", err
	}
	if encodeMaintenanceCursor(key) != value {
		return "", errors.New("noncanonical cursor")
	}
	return key, nil
}

// startClusterMaintenance starts at most one goroutine and returns an
// idempotent cancel-and-join closure. Zero interval explicitly disables it.
// GC stays disabled independently of repair/rebalance unless EnableGC is set.
func startClusterMaintenance(ctx context.Context, cfg maintenanceConfig, interval time.Duration) (func(), error) {
	if interval == 0 {
		return func() {}, nil
	}
	if interval < 0 {
		return nil, errors.New("maintenance interval must be nonnegative")
	}
	cfg, err := normalizedMaintenance(cfg)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var cursors [2]string
		gcOptions := cfg.GC
		for {
			for i, operation := range []string{"repair", "rebalance"} {
				unlock, err := acquireMaintenanceSerial(life, cfg.Serial)
				if err != nil {
					return
				}
				opts := cfg.Limits
				opts.Cursor = cursors[i]
				var report clusterstore.MaintenanceReport
				if i == 0 {
					report, err = cfg.Store.Repair(life, opts)
				} else {
					report, err = cfg.Store.Rebalance(life, opts)
				}
				unlock()
				cursors[i] = report.Next
				if cfg.Limits.OnResult != nil {
					cfg.Limits.OnResult(report, err)
				}
				if cfg.Report != nil {
					cfg.Report(operation, report, err)
				}
				if life.Err() != nil {
					return
				}
			}
			if cfg.EnableGC {
				unlock, err := acquireMaintenanceSerial(life, cfg.Serial)
				if err != nil {
					return
				}
				report, err := cfg.Store.GC(life, gcOptions)
				unlock()
				gcOptions.PlacementCursor, gcOptions.NodeID, gcOptions.Cursor = report.NextPlacement, report.NextNode, report.NextCursor
				if cfg.Report != nil {
					cfg.Report("gc", report, err)
				}
				if life.Err() != nil {
					return
				}
			}
			select {
			case <-life.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { cancel(); <-done }) }, nil
}

type maintainCommand struct {
	gatewayOptions                                                           conf.GatewayOptions
	config, server, operation, cursor, nodeID, placementCursor, maxBytesText string
	maxObjects                                                               int
	timeout, grace                                                           time.Duration
}

func (c *maintainCommand) Init(args ...string) error {
	f := lfhflag.NewFlagSet("compactfs server maintain", lfhflag.ContinueOnError)
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "maintenance", "credentials", "", "admin.json 身份配置")
	f.StringConfigVar(&c.server, "server", "maintenance", "server", "", "Meta/Gateway URL；默认身份配置的 meta_server")
	f.StringConfigVar(&c.operation, "operation", "maintenance", "operation", "repair", "repair、rebalance 或 gc")
	f.IntConfigVar(&c.maxObjects, "max-objects", "maintenance", "max_objects", 128, "本轮扫描的对象上限")
	f.StringConfigVar(&c.maxBytesText, "max-bytes", "maintenance", "max_bytes", "64MiB", "本轮对象字节预算")
	f.DurationConfigVar(&c.timeout, "timeout", "maintenance", "timeout", 30*time.Second, "整个RPC超时；服务端可进一步收紧")
	f.DurationConfigVar(&c.grace, "grace", "maintenance", "grace", 24*time.Hour, "GC 最小保留时间；不能小于服务端配置")
	f.StringVar(&c.cursor, "cursor", "", "上次响应中的 next 或 next_cursor")
	f.StringVar(&c.nodeID, "node-id", "", "GC 上次响应的 next_node")
	f.StringVar(&c.placementCursor, "placement-cursor", "", "GC 上次响应的 next_placement")
	originalGateway := c.gatewayOptions
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", clusterruntime.GatewayDefault(originalGateway), "接入网关")
	if err := f.Parse(args); err != nil {
		return err
	}
	if originalGateway.FromCLI {
		c.gatewayOptions.Gateway = originalGateway.Gateway
	}
	if c.server == "" && (originalGateway.Explicit || f.GetConfig().IsSet("cluster.gw")) {
		c.server, err = clusterruntime.GatewayURL(c.gatewayOptions.Gateway)
		if err != nil {
			return err
		}
	}
	if len(f.Args()) != 0 {
		return errors.New("server maintain 不接受位置参数")
	}
	if c.config == "" || c.operation != "repair" && c.operation != "rebalance" && c.operation != "gc" || c.maxObjects < 1 || c.maxObjects > 10000 || c.timeout <= 0 || c.grace <= 0 {
		return errors.New("maintain 需要admin配置、有效operation和正数扫描/时间限制")
	}
	if maximum, err := conf.ParseBytes(c.maxBytesText); err != nil || maximum <= 0 || maximum > 1<<40 {
		return errors.New("maintenance max-bytes must be in 1..1TiB")
	}
	if c.server != "" {
		_, err = conf.NormalizeBaseURL(c.server, false)
	}
	return err
}
func (c *maintainCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *maintainCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("storage maintenance requires admin credentials")
	}
	endpoint := c.server
	if endpoint == "" {
		endpoint = cfg.MetaServer
	}
	endpoint, err = clusterruntime.ControlEndpoint(endpoint)
	if err != nil {
		return err
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
	if err != nil {
		return err
	}
	defer rpc.Close()
	maximum, err := conf.ParseBytes(c.maxBytesText)
	if err != nil || maximum <= 0 || maximum > 1<<40 {
		return errors.New("invalid maintenance byte budget")
	}
	request := maintenanceRequest{Operation: c.operation, Cursor: c.cursor, NodeID: c.nodeID, PlacementCursor: c.placementCursor, MaxObjects: c.maxObjects, MaxBytes: maximum, MaxDuration: c.timeout, Grace: c.grace}
	var response maintenanceReply
	if err := rpc.Call(ctx, "authority.maintenance", request, &response); err != nil {
		return err
	}
	if err := json.NewEncoder(output).Encode(response); err != nil {
		return err
	}
	if response.Error != "" {
		return errors.New(response.Error)
	}
	return nil
}
