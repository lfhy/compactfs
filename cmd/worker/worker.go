package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/codec/worker"
	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the worker CLI configuration and execution lifecycle.
type Command struct{ opts *algorithmOptions }

type algorithmOptions struct {
	socket      string
	parentFD    int
	maxProcs    int
	concurrency int
	maxChunk    string
	timeout     time.Duration
	gzipLevel   int
	zstdLevel   int
	fpgaUser    string
	fpgaH2C     string
	fpgaC2H     string
	fpgaCores   int
	prediction  storage.PredictionOptions
}

func (*Command) Name() string { return "worker" }
func (*Command) Help() string {
	return "启动独立的 gzip、lz4、zstd、FPGA 算法 worker（Unix socket）"
}

func (c *Command) Init(args ...string) error {
	config, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	o := &algorithmOptions{}
	flags := lfhflag.NewFlagSet("compactfs worker", lfhflag.ContinueOnError)
	flags.ConfigFile(config).Name("config").Alias("c")
	flags.StringConfigVar(&o.socket, "socket", "worker", "socket", "", "Unix socket 路径")
	flags.IntVar(&o.parentFD, "parent-fd", -1, "自动 worker 的父进程存活管道 FD")
	flags.IntConfigVar(&o.maxProcs, "max-procs", "worker", "max_procs", 4, "此 worker 的 GOMAXPROCS")
	flags.IntConfigVar(&o.concurrency, "concurrency", "worker", "concurrency", 4, "同时执行的 chunk 数")
	flags.StringConfigVar(&o.maxChunk, "max-chunk", "worker", "max_chunk", "64MiB", "最大解压 chunk 大小")
	flags.DurationConfigVar(&o.timeout, "timeout", "worker", "timeout", 30*time.Second, "单请求及优雅退出超时")
	flags.IntConfigVar(&o.gzipLevel, "gzip-level", "compression", "gzip_level", 1, "CPU gzip 级别")
	flags.IntConfigVar(&o.zstdLevel, "zstd-level", "compression", "zstd_level", 1, "zstd 级别")
	flags.StringConfigVar(&o.fpgaUser, "fpga-user-device", "fpga", "user", "/dev/xdma0_user", "FPGA user BAR")
	flags.StringConfigVar(&o.fpgaH2C, "fpga-h2c-device", "fpga", "h2c", "/dev/xdma0_h2c_0", "FPGA H2C")
	flags.StringConfigVar(&o.fpgaC2H, "fpga-c2h-device", "fpga", "c2h", "/dev/xdma0_c2h_0", "FPGA C2H")
	flags.IntConfigVar(&o.fpgaCores, "fpga-cores", "fpga", "cores", 1, "最多使用的独立 FPGA 核，1 到 4；多算法 worker 按当前镜像核数限制")
	o.prediction.Flags(flags, "")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 0 || o.socket == "" || o.maxProcs <= 0 || o.concurrency <= 0 || o.timeout <= 0 || (o.parentFD != -1 && o.parentFD < 3) {
		return errors.New("worker 需要 --socket；max-procs、concurrency 和 timeout 必须为正数")
	}
	o.socket = conf.ExpandUser(o.socket)
	if o.fpgaCores < 1 || o.fpgaCores > 4 {
		return errors.New("fpga-cores 必须在 1 到 4 之间")
	}
	if _, err := o.prediction.Build(); err != nil {
		return err
	}
	c.opts = o
	return nil
}

func (c *Command) Run(args ...string) error {
	if c.opts == nil {
		return errors.New("worker 参数未初始化")
	}
	o := c.opts
	maximum, err := conf.ParseBytes(o.maxChunk)
	if err != nil || maximum <= 0 {
		return fmt.Errorf("无效 worker max-chunk %q", o.maxChunk)
	}
	// Limit only this standalone algorithm process. fpga-gzip preserves the
	// scheduler setting, and the FUSE daemon keeps its own concurrency.
	runtime.GOMAXPROCS(o.maxProcs)
	gzipCodec, err := codec.NewGzip(o.gzipLevel)
	if err != nil {
		return err
	}
	zstdCodec, err := codec.NewZstd(o.zstdLevel)
	if err != nil {
		return err
	}
	lease := &worker.DeviceLock{}
	defer lease.Close()
	fpgaProfile := storage.NewCodecProfile(storage.CodecConfig{Name: "fpga", FPGAUser: o.fpgaUser, FPGAH2C: o.fpgaH2C, FPGAC2H: o.fpgaC2H, FPGACores: o.fpgaCores, OpenGuard: func() error { return lease.Acquire(o.fpgaUser) }})
	fpga, _, err := fpgaProfile.LocalCodec("fpga")
	if err != nil {
		return err
	}
	predictor, err := o.prediction.Build()
	if err != nil {
		return err
	}
	codecs, err := workerCodecs(gzipCodec, zstdCodec, fpga)
	if err != nil {
		return err
	}
	algorithm, err := worker.NewServer(worker.ServerOptions{
		Codecs:      codecs,
		Concurrency: o.concurrency, MaxChunkBytes: maximum, Timeout: o.timeout,
		Predictor: predictor,
	})
	if err != nil {
		return err
	}
	defer algorithm.Close()
	listener, err := worker.ListenUnix(o.socket)
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	if o.parentFD >= 3 {
		parent := os.NewFile(uintptr(o.parentFD), "compactfs-parent")
		defer parent.Close()
		go func() { _, _ = io.Copy(io.Discard, parent); stop() }()
	}
	server := &http.Server{Handler: algorithm, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: o.timeout, IdleTimeout: time.Minute}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	fmt.Fprintf(os.Stderr, "compactfs worker pid=%d version=%s protocol=%d socket=%s\n", os.Getpid(), worker.BuildVersion, worker.ProtocolVersion, o.socket)
	select {
	case err = <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), o.timeout)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		return err
	}
	return algorithm.Shutdown(shutdown)
}

func workerCodecs(gzipCodec, zstdCodec, fpga codec.Codec) (map[string]codec.Codec, error) {
	values := map[string]codec.Codec{"gzip": gzipCodec, "lz4": codec.LZ4{}, "zstd": zstdCodec, "raw": codec.Raw{},
		"minlz":     &codec.MinLZ{},
		"fpga-gzip": codec.Fallback{Primary: fpga, Fallback: gzipCodec}}
	if codec.MultiAlgorithmSDKAvailable {
		shared, ok := fpga.(*codec.MultiFPGA)
		if !ok {
			return nil, errors.New("multi-algorithm worker requires a shared FPGA scheduler")
		}
		for _, name := range []string{"fpga-lz4", "fpga-zstd", "fpga-minlz", "fpga-auto", "fpga-raw"} {
			value, err := shared.WithAlgorithm(strings.TrimPrefix(name, "fpga-"))
			if err != nil {
				return nil, err
			}
			values[name] = value
		}
	}
	return values, nil
}
