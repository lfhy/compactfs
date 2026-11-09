package cmd

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/codec"
	compute "github.com/lfhy/compactfs/codec/cluster"
	"github.com/lfhy/compactfs/codec/worker"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterfs"
	lfhflag "github.com/lfhy/flag"
)

const computeJobProofHeader = compute.JobProofHeader
const computeResultProofHeader = compute.ResultProofHeader

type clusterCompressionOptions struct {
	enabled                                                               bool
	codecName, workerMode, workerSocket, workerBinary, maxChunk, minBytes string
	fpgaUser, fpgaH2C, fpgaC2H                                            string
	gzipLevel, zstdLevel, concurrency, queue, workerProcs, fpgaCores      int
	timeout, rtt                                                          time.Duration
	encodeMiB, networkMiB, localMiB, ratio                                float64
	force                                                                 bool
}

func bindClusterCompressionFlags(flags *lfhflag.FlagSet, server bool) *clusterCompressionOptions {
	o := &clusterCompressionOptions{}
	flags.DurationVar(&o.timeout, "compute-timeout", 10*time.Second, "远程压缩请求上限；超时回退同算法 CPU")
	flags.IntVar(&o.concurrency, "compute-concurrency", 4, "最大并发压缩 chunk 数")
	flags.IntVar(&o.queue, "compute-queue", 16, "额外压缩排队上限")
	flags.StringVar(&o.maxChunk, "compute-max-chunk", "64MiB", "压缩服务最大 raw chunk")
	flags.Float64Var(&o.networkMiB, "compute-network-mibps", 256, "调度估计网络 MiB/s，可按实测链路调整")
	flags.DurationVar(&o.rtt, "compute-rtt", time.Millisecond, "调度估计网络 RTT")
	if server {
		flags.StringVar(&o.codecName, "codec", "gzip", "计算节点算法：gzip/lz4/zstd/minlz，或对应 fpga-* producer")
		flags.IntVar(&o.gzipLevel, "gzip-level", 1, "CPU gzip 压缩级别")
		flags.IntVar(&o.zstdLevel, "zstd-level", 1, "CPU zstd 压缩级别")
		flags.StringVar(&o.workerMode, "worker-mode", "local", "算法执行：local、auto 独立worker、external 已运行worker")
		flags.StringVar(&o.workerSocket, "worker-socket", "", "external worker Unix socket")
		flags.StringVar(&o.workerBinary, "worker-binary", "", "auto worker 二进制，默认当前程序")
		flags.IntVar(&o.workerProcs, "worker-max-procs", 4, "独立算法worker的 GOMAXPROCS")
		flags.Float64Var(&o.encodeMiB, "encode-mibps", 256, "登记每个执行槽的预计原文编码 MiB/s")
		flags.StringVar(&o.fpgaUser, "fpga-user-device", "/dev/xdma0_user", "FPGA user BAR")
		flags.StringVar(&o.fpgaH2C, "fpga-h2c-device", "/dev/xdma0_h2c_0", "FPGA H2C")
		flags.StringVar(&o.fpgaC2H, "fpga-c2h-device", "/dev/xdma0_c2h_0", "FPGA C2H")
		flags.IntVar(&o.fpgaCores, "fpga-cores", 1, "独立 FPGA 核数，1..4")
	} else {
		flags.BoolVar(&o.enabled, "remote-compression", true, "按Registry能力、排队与网络成本使用远程压缩")
		flags.Float64Var(&o.localMiB, "compute-local-mibps", 64, "调度估计本地 CPU 编码 MiB/s")
		flags.StringVar(&o.minBytes, "compute-min-bytes", "64KiB", "普通调度可发送远程的最小 chunk")
		flags.Float64Var(&o.ratio, "compute-ratio", .5, "估计 encoded/raw 比率，仅用于网络成本")
		flags.BoolVar(&o.force, "compute-force-remote", false, "明确选择可用远程计算节点，仍保留完整校验和CPU回退")
	}
	return o
}
func (o *clusterCompressionOptions) validate(server bool) error {
	if o == nil {
		return errors.New("missing compute options")
	}
	size, err := ParseBytes(o.maxChunk)
	if err != nil || size < 1 || size > 1<<30 || o.concurrency < 1 || o.concurrency > 256 || o.queue < 0 || o.queue > 4096 || o.timeout <= 0 || o.rtt < 0 {
		return errors.New("invalid compute size/concurrency/queue/timeout")
	}
	validRate := func(v float64) bool { return v > 0 && !math.IsInf(v, 0) && !math.IsNaN(v) }
	if !validRate(o.networkMiB) {
		return errors.New("compute-network-mibps must be positive")
	}
	if server {
		if !validRate(o.encodeMiB) || o.workerProcs < 1 || o.fpgaCores < 1 || o.fpgaCores > 4 {
			return errors.New("invalid compute encoder rate/worker limits")
		}
		if o.workerMode != "local" && o.workerMode != "auto" && o.workerMode != "external" {
			return errors.New("worker-mode must be local/auto/external")
		}
		if o.workerMode == "external" && o.workerSocket == "" {
			return errors.New("external worker requires --worker-socket")
		}
		if _, ok := computeWireName(o.codecName); !ok {
			return errors.New("compute requires an explicit supported wire algorithm")
		}
	} else {
		minimum, err := ParseBytes(o.minBytes)
		if err != nil || minimum < 0 || !validRate(o.localMiB) || o.ratio <= 0 || o.ratio > 1 || math.IsNaN(o.ratio) {
			return errors.New("invalid compute scheduling cost")
		}
	}
	return nil
}
func computeWireName(name string) (string, bool) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "fpga" {
		name = "fpga-gzip"
	}
	name = strings.TrimPrefix(name, "fpga-")
	switch name {
	case "gzip", "lz4", "zstd", "minlz", "raw":
		return name, true
	}
	return "", false
}

func addComputeIdentities(base cluster.Config, meta *cluster.Config, configs map[string]cluster.Config, count int) error {
	if count < 0 || count > 64 {
		return errors.New("compute-nodes range is 0..64")
	}
	for i := 1; i <= count; i++ {
		keys := cluster.NodeKeys{}
		var err error
		if keys.TokenKey, err = cluster.NewSecret(); err != nil {
			return err
		}
		if keys.SecretKey, err = cluster.NewSecret(); err != nil {
			return err
		}
		if keys.ReceiptKey, err = cluster.NewSecret(); err != nil {
			return err
		}
		cfg := base
		cfg.Role = "compress"
		cfg.NodeID = fmt.Sprintf("compute-%d", i)
		cfg.OwnKeys = &keys
		if cfg.AccessKeyID, err = cluster.NewSecret(); err != nil {
			return err
		}
		if cfg.SecretAccessKey, err = cluster.NewSecret(); err != nil {
			return err
		}
		configs[cfg.NodeID+".json"] = cfg
		meta.NodeKeys[cfg.NodeID] = keys
		meta.Identities[cfg.AccessKeyID] = cluster.Identity{Principal: cfg.NodeID, SecretAccessKey: cfg.SecretAccessKey, Roles: []string{"node", "compute"}}
	}
	return nil
}
func computeObject(j compute.Job) cluster.ObjectScope {
	return cluster.ObjectScope{ID: j.RequestID, Size: j.RawSize, Hash: j.RawHash}
}
func authorizeCompute(authority *cluster.Authority) func(*http.Request, compute.Job) error {
	return authorizeComputeWithIssuer(authority, nil)
}
func authorizeComputeWithIssuer(authority *cluster.Authority, issuer cluster.Issuer) func(*http.Request, compute.Job) error {
	return func(r *http.Request, j compute.Job) error {
		credentials, err := issueCredentials(r.Context(), authority, issuer, "meta", cluster.Grant{NamespaceID: j.NamespaceID, TargetNodeID: j.NodeID, StorageIncarnation: j.StorageIncarnation, Operation: compute.EncodeOperation, PlanID: j.RequestID, Objects: []cluster.ObjectScope{computeObject(j)}, Expires: time.Now().Add(time.Minute)})
		if err != nil {
			return err
		}
		return signComputeRequest(r, j, credentials)
	}
}
func signComputeRequest(r *http.Request, j compute.Job, credentials cluster.Credentials) error {
	if err := cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: j.NodeID, Operation: compute.EncodeOperation, Object: computeObject(j), RequestID: j.RequestID}); err != nil {
		return err
	}
	r.Header.Set(computeJobProofHeader, cluster.SignResponseProof(credentials.SecretAccessKey, compute.JobProof(j)))
	return nil
}
func verifyComputeRequest(authority *cluster.Authority, r *http.Request, j compute.Job) error {
	verified, err := authority.VerifyRequest(r, j.NodeID, compute.EncodeOperation, computeObject(j))
	if err != nil {
		return err
	}
	if verified.Claims.Grant.NamespaceID != j.NamespaceID || verified.Claims.Grant.StorageIncarnation != j.StorageIncarnation || verified.Claims.Grant.PlanID != j.RequestID || j.Operation != compute.EncodeOperation {
		return cluster.Error(cluster.CodePermissionDenied, "compute scope mismatch")
	}
	_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), j.NodeID)
	if err != nil {
		return err
	}
	return cluster.VerifyResponseProof(secret, compute.JobProof(j), r.Header.Get(computeJobProofHeader))
}

func computeResponseBytes(r *http.Request, result compute.Result, h http.Header, status int) []byte {
	return compute.ResultProof(r.Header.Get(cluster.HeaderRequestID), result, h, status)
}
func signComputeResponse(authority *cluster.Authority) func(*http.Request, compute.Result, http.Header) error {
	return func(r *http.Request, result compute.Result, h http.Header) error {
		_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), result.Job.NodeID)
		if err != nil {
			return err
		}
		h.Set(computeResultProofHeader, cluster.SignResponseProof(secret, computeResponseBytes(r, result, h, http.StatusOK)))
		return nil
	}
}
func verifyComputeResponse(authority *cluster.Authority) func(*http.Response, compute.Result) error {
	return func(r *http.Response, result compute.Result) error {
		if r.Request == nil {
			return errors.New("missing compute request")
		}
		_, secret, err := authority.VerifyCredentials(r.Request.Header.Get(cluster.HeaderAccessKey), r.Request.Header.Get(cluster.HeaderSecurityToken), result.Job.NodeID)
		if err != nil {
			return err
		}
		return cluster.VerifyResponseProof(secret, computeResponseBytes(r.Request, result, r.Header, r.StatusCode), r.Header.Get(computeResultProofHeader))
	}
}

func computeCapabilities(algorithm string, options *clusterCompressionOptions, stats compute.ServerStats) []string {
	return []string{namespaceCapability, "compute", "compute:" + algorithm, "compute:rate:" + strconv.FormatFloat(options.encodeMiB*(1<<20), 'f', 0, 64), "compute:network:" + strconv.FormatFloat(options.networkMiB*(1<<20), 'f', 0, 64), "compute:active:" + strconv.Itoa(stats.Active), "compute:queue:" + strconv.FormatInt(stats.QueueDepth, 10), "compute:concurrency:" + strconv.Itoa(stats.MaxConcurrent), "compute:rtt:" + strconv.FormatInt(int64(options.rtt), 10)}
}
func computeMember(n cluster.NodeRegistration) (compute.Member, bool) {
	m := compute.Member{NodeID: n.NodeID, StorageIncarnation: n.StorageIncarnation}
	if len(n.Endpoints) != 1 {
		return m, false
	}
	m.Endpoint = n.Endpoints[0]
	found := false
	for _, capability := range n.Capabilities {
		if capability == "compute" {
			found = true
		}
		parts := strings.Split(capability, ":")
		if len(parts) == 2 && parts[0] == "compute" {
			if wire, ok := computeWireName(parts[1]); ok && wire == parts[1] {
				m.Algorithms = append(m.Algorithms, wire)
			}
		}
		if len(parts) != 3 || parts[0] != "compute" {
			continue
		}
		switch parts[1] {
		case "rate":
			m.EncodeBytesPerSecond, _ = strconv.ParseFloat(parts[2], 64)
		case "network":
			m.NetworkBytesPerSecond, _ = strconv.ParseFloat(parts[2], 64)
		case "active":
			m.Active, _ = strconv.Atoi(parts[2])
		case "queue":
			m.QueueDepth, _ = strconv.Atoi(parts[2])
		case "concurrency":
			m.MaxConcurrent, _ = strconv.Atoi(parts[2])
		case "rtt":
			v, _ := strconv.ParseInt(parts[2], 10, 64)
			m.RoundTrip = time.Duration(v)
		}
	}
	return m, found && len(m.Algorithms) > 0
}
func newMetaCompression(authority *cluster.Authority, registry *cluster.Registry, storage *mountOptions, options *clusterCompressionOptions, issuers ...cluster.Issuer) (codec.Codec, func() error, error) {
	var issuer cluster.Issuer
	if len(issuers) > 0 {
		issuer = issuers[0]
	}
	if err := options.validate(false); err != nil {
		return nil, nil, err
	}
	cpuOptions := *storage
	name, ok := computeWireName(cpuOptions.codecName)
	if !ok {
		return nil, nil, errors.New("remote compression requires explicit wire codec")
	}
	cpuOptions.codecName = name
	local, closeLocal, err := localCodec(&cpuOptions)
	if err != nil {
		return nil, nil, err
	}
	if !options.enabled || name == "raw" {
		return local, closeLocal, nil
	}
	maximum, _ := ParseBytes(options.maxChunk)
	minimum, _ := ParseBytes(options.minBytes)
	value, err := compute.New(compute.Config{NamespaceID: storage.namespaceID, Local: local, Nodes: func() []compute.Member {
		nodes := registry.Nodes()
		members := make([]compute.Member, 0, len(nodes))
		for _, n := range nodes {
			if m, ok := computeMember(n); ok {
				members = append(members, m)
			}
		}
		return members
	}, MaxChunkBytes: maximum, MaxConcurrent: options.concurrency, QueueDepth: options.queue, RemoteTimeout: options.timeout, MinBytes: minimum, LocalBytesPerSecond: options.localMiB * (1 << 20), NetworkBytesPerSecond: options.networkMiB * (1 << 20), RoundTrip: options.rtt, EstimatedRatio: options.ratio, ForceRemote: options.force, Authorize: authorizeComputeWithIssuer(authority, issuer), VerifyResponse: verifyComputeResponse(authority)})
	if err != nil {
		_ = closeLocal()
		return nil, nil, err
	}
	return value, func() error { return errors.Join(value.Close(), closeLocal()) }, nil
}

func newComputeRPCHandler(authority *cluster.Authority, registry *cluster.Registry, options *clusterCompressionOptions, issuers ...cluster.Issuer) (cluster.RPCHandler, error) {
	var issuer cluster.Issuer
	if len(issuers) > 0 {
		issuer = issuers[0]
	}
	if err := options.validate(false); err != nil {
		return nil, err
	}
	maximum, _ := ParseBytes(options.maxChunk)
	minimum, _ := ParseBytes(options.minBytes)
	return clusterfs.NewComputeHandler(clusterfs.ComputeServerConfig{Authority: authority, Issue: issuer, Members: func() []compute.Member {
		if !options.enabled {
			return nil
		}
		nodes := registry.Nodes()
		members := make([]compute.Member, 0, len(nodes))
		for _, n := range nodes {
			if m, ok := computeMember(n); ok {
				// External clients use an explicitly advertised public entrance when
				// present; Meta's own scheduler retains the internal endpoint.
				if len(n.PublicEndpoints) > 0 {
					m.Endpoint = n.PublicEndpoints[0]
				}
				members = append(members, m)
			}
		}
		return members
	}, Policy: clusterfs.ComputePolicy{MaxChunkBytes: maximum, MaxConcurrent: options.concurrency, QueueDepth: options.queue, RemoteTimeout: options.timeout, MinBytes: minimum, LocalBytesPerSecond: options.localMiB * (1 << 20), NetworkBytesPerSecond: options.networkMiB * (1 << 20), RoundTrip: options.rtt, EstimatedRatio: options.ratio, ForceRemote: options.force}})
}

func newComputeForwarder(authority *cluster.Authority, registry *cluster.Registry, options *clusterCompressionOptions) (*compute.Forwarder, error) {
	if err := options.validate(false); err != nil {
		return nil, err
	}
	maximum, _ := ParseBytes(options.maxChunk)
	return compute.NewForwarder(compute.ForwardConfig{MaxChunkBytes: maximum, MaxConcurrent: options.concurrency, QueueDepth: options.queue, Timeout: options.timeout, Authorize: func(r *http.Request, j compute.Job) error { return verifyComputeRequest(authority, r, j) }, Resolve: func(j compute.Job) (string, error) {
		n, ok := registry.Lookup(j.NodeID)
		if !ok {
			return "", errors.New("compute lease unavailable")
		}
		m, ok := computeMember(n)
		if !ok || m.StorageIncarnation != j.StorageIncarnation {
			return "", errors.New("compute incarnation unavailable")
		}
		for _, a := range m.Algorithms {
			if a == j.Algorithm {
				return m.Endpoint, nil
			}
		}
		return "", errors.New("compute algorithm unavailable")
	}})
}

// clusterNodeHandler keeps Data object routing and compute RPC on the same
// /nodes/<id>/ namespace. The forwarded path remains authoritative; only the
// exact compute route is dispatched to the compute forwarder.
func clusterNodeHandler(data, computeHTTP http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
		if len(parts) == 5 && parts[0] == "nodes" && parts[1] != "" && parts[2] == "v1" && parts[3] == "compute" && parts[4] == "encode" {
			computeHTTP.ServeHTTP(w, r)
			return
		}
		data.ServeHTTP(w, r)
	})
}

func (c *serverCommand) runCompress(ctx context.Context, cfg cluster.Config) error {
	o := c.compression
	if err := o.validate(true); err != nil {
		return err
	}
	directory := expandUser(c.directory)
	if directory == "" {
		directory = filepath.Join(filepath.Dir(expandUser(c.config)), cfg.NodeID+"-compute")
	}
	directory, err := filepath.Abs(directory)
	if err != nil {
		return err
	}
	unlock, err := lockStorageState(filepath.Join(directory, "compute-state"))
	if err != nil {
		return err
	}
	defer unlock()
	incarnation, err := openDataIdentity(directory, cfg)
	if err != nil {
		return err
	}
	primaryOptions := &mountOptions{codecName: o.codecName, workerMode: o.workerMode, workerSocket: expandUser(o.workerSocket), workerBinary: expandUser(o.workerBinary), workerProcs: o.workerProcs, workerConcurrency: o.concurrency, workerTimeout: o.timeout, workerMaxChunk: o.maxChunk, chunkSizeText: o.maxChunk, gzipLevel: o.gzipLevel, zstdLevel: o.zstdLevel, fpgaUserDevice: o.fpgaUser, fpgaH2CDevice: o.fpgaH2C, fpgaC2HDevice: o.fpgaC2H, fpgaCores: o.fpgaCores, prediction: predictionOptions{mode: "none", sampleSize: "128KiB", ratio: .9, entropy: 7.5}}
	var deviceLock worker.DeviceLock
	defer deviceLock.Close()
	primaryOptions.fpgaOpenGuard = func() error { return deviceLock.Acquire(o.fpgaUser) }
	primary, closeCodec, err := mountCodec(primaryOptions)
	if err != nil {
		return err
	}
	defer closeCodec()
	algorithm, _ := computeWireName(o.codecName)
	gate, err := cluster.OpenPersistentGate(filepath.Join(directory, "authority-gate.json"), cfg)
	if err != nil {
		return err
	}
	revocations, err := cluster.OpenRevocationGate(filepath.Join(directory, "revocations.db"), gate)
	if err != nil {
		return err
	}
	var leaseExpires atomic.Int64
	service, err := compute.NewServer(compute.ServerConfig{NodeID: cfg.NodeID, StorageIncarnation: incarnation, Codecs: map[string]codec.Codec{algorithm: primary}, MaxChunkBytes: mustComputeSize(o.maxChunk), MaxConcurrent: o.concurrency, QueueDepth: o.queue, Timeout: o.timeout, Guard: func(ctx context.Context, fn func() error) error {
		return gate.Guard(ctx, func() error { return revocations.Guard(ctx, fn) })
	}, Authorize: func(r *http.Request, j compute.Job) error {
		if time.Now().UnixNano() >= leaseExpires.Load() {
			return cluster.Error(cluster.CodeUnavailable, "node lease expired")
		}
		if err := verifyComputeRequest(gate.Authority(), r, j); err != nil {
			return err
		}
		claims, _, err := gate.Authority().VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), cfg.NodeID)
		if err != nil {
			return err
		}
		return revocations.Check(claims.Grant)
	}, SignResponse: func(r *http.Request, result compute.Result, h http.Header) error {
		return signComputeResponse(gate.Authority())(r, result, h)
	}})
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	advertise := c.advertise
	if advertise == "" {
		host, _, err := net.SplitHostPort(listener.Addr().String())
		if err != nil {
			return err
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
			return errors.New("wildcard listener requires --advertise")
		}
		advertise = "http://" + listener.Addr().String()
	}
	advertise, err = clusterBaseURL(advertise, false)
	if err != nil {
		return err
	}
	registration := cluster.NodeRegistration{NodeID: cfg.NodeID, StorageIncarnation: incarnation, Endpoints: []string{advertise}}
	if c.publicDomain != "" {
		public, err := clusterBaseURL(c.publicDomain, true)
		if err != nil {
			return err
		}
		registration.PublicEndpoints = []string{public}
	}
	stopGateway := c.registerNodeGateway(ctx, cfg, "compute", advertise)
	defer stopGateway()
	mux := http.NewServeMux()
	mux.Handle("/v1/authority/gate", gate)
	mux.Handle("/v1/authority/revocations", revocations)
	mux.Handle(compute.EncodePath, service)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if time.Now().UnixNano() >= leaseExpires.Load() {
			http.Error(w, "compute node not registered", 503)
			return
		}
		w.WriteHeader(200)
	})
	server := newClusterHTTPServer(ctx, mux)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	life, stop := context.WithCancel(ctx)
	registered := make(chan struct{})
	go func() {
		defer close(registered)
		c.registerCompute(life, cfg, registration, service, &leaseExpires, gate)
	}()
	fmt.Fprintf(os.Stderr, "compactfs compress node=%s algorithm=%s listen=%s advertise=%s\n", cfg.NodeID, algorithm, listener.Addr(), advertise)
	select {
	case err = <-done:
	case <-ctx.Done():
		err = nil
	}
	server.beginClose()
	stop()
	<-registered
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(err, server.Shutdown(shutdown))
}
func mustComputeSize(text string) int64 { size, _ := ParseBytes(text); return size }
func (c *serverCommand) registerCompute(ctx context.Context, cfg cluster.Config, registration cluster.NodeRegistration, service *compute.Server, leaseExpires *atomic.Int64, gate *cluster.PersistentGate) {
	base := cfg.MetaServer
	if c.metaServer != "" {
		base = c.metaServer
	}
	base, err := clusterBaseURL(base, false)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	algorithm, _ := computeWireName(c.compression.codecName)
	for ctx.Err() == nil {
		client, err := cluster.DialRPC(ctx, base+"/v1/control", cfg.RPCConfig())
		if err == nil {
			method := "node.register"
			for ctx.Err() == nil {
				gateState := gate.State()
				registration.AuthorityEpoch = gateState.Epoch
				registration.AuthorityIncarnation = gateState.Incarnation
				registration.Capabilities = computeCapabilities(algorithm, c.compression, service.Stats())
				callCtx, cancel := context.WithTimeout(ctx, c.heartbeat)
				var reply cluster.NodeRegistration
				err = client.Call(callCtx, method, registration, &reply)
				cancel()
				if err != nil {
					break
				}
				leaseExpires.Store(reply.Expires.UnixNano())
				method = "node.heartbeat"
				timer := time.NewTimer(c.heartbeat)
				select {
				case <-ctx.Done():
					timer.Stop()
				case <-client.Done():
					timer.Stop()
					err = errors.New("compute registration closed")
				case <-timer.C:
				}
				if err != nil {
					break
				}
			}
			_ = client.Close()
		}
		if ctx.Err() != nil {
			return
		}
		fmt.Fprintf(os.Stderr, "compactfs compress registration retry: %v\n", err)
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
