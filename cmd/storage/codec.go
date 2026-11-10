// Local commands share the Profile and runtime constructors in this package.
package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/codec/worker"
	"github.com/lfhy/compactfs/conf"
	fpgagzip "github.com/lfhy/fpga-gzip"
)

// OpenCodec creates the selected codec and returns its sole owner closer.
func OpenCodec(opts *Profile) (codec.Codec, func() error, error) {
	// Raw chunks need neither prediction nor a codec RPC. Historical compressed
	// refs are still read by the chunk store's built-in gzip/LZ4/zstd decoders.
	name := strings.ToLower(strings.TrimSpace(opts.codecName))
	if name == "none" || name == "raw" {
		return localCodec(opts)
	}
	if opts.workerMode == "local" {
		return localCodec(opts)
	}
	noop := func() error { return nil }
	if name == "" {
		name = "gzip"
	}
	if name == "fpga" {
		name = "fpga-gzip"
	}
	if name != "gzip" && name != "lz4" && name != "zstd" && name != "minlz" && name != "fpga-gzip" && name != "fpga-lz4" && name != "fpga-zstd" && name != "fpga-minlz" && name != "fpga-auto" && name != "fpga-raw" {
		return nil, noop, fmt.Errorf("不支持的 codec %q", opts.codecName)
	}
	maximum, err := conf.ParseBytes(opts.workerMaxChunk)
	if err != nil || maximum <= 0 || maximum > 1<<30 {
		return nil, noop, errors.New("worker-max-chunk 必须在 1 byte 和 1 GiB 之间")
	}
	chunkSize, err := conf.ParseBytes(opts.chunkSizeText)
	if err != nil || chunkSize <= 0 || chunkSize > maximum {
		return nil, noop, errors.New("chunk-size 必须为正数且不超过 worker-max-chunk")
	}
	var process *worker.Process
	socket := opts.workerSocket
	if opts.workerMode == "external" && socket == "" {
		return nil, noop, errors.New("external worker 需要 --worker-socket")
	}
	if socket == "" {
		arguments := []string{"--max-procs", strconv.Itoa(opts.workerProcs), "--concurrency", strconv.Itoa(opts.workerConcurrency),
			"--timeout", opts.workerTimeout.String(), "--max-chunk", opts.workerMaxChunk,
			"--gzip-level", strconv.Itoa(opts.gzipLevel), "--zstd-level", strconv.Itoa(opts.zstdLevel),
			"--fpga-user-device", opts.fpgaUserDevice, "--fpga-h2c-device", opts.fpgaH2CDevice, "--fpga-c2h-device", opts.fpgaC2HDevice}
		arguments = append(arguments, "--fpga-cores", strconv.Itoa(opts.fpgaCores))
		process, err = worker.StartProcess(worker.ProcessOptions{Binary: opts.workerBinary, Log: os.Stderr,
			Args: arguments, Config: opts.prediction.configuration()})
		if err != nil {
			return nil, noop, err
		}
		socket = process.Socket
	}
	client := worker.NewClient(socket, opts.workerTimeout)
	closeWorker := func() error {
		_ = client.Close()
		if process != nil {
			return process.Close()
		}
		return nil
	}
	startup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := client.Connect(startup)
	if err == nil {
		available := false
		for _, supported := range info.Codecs {
			if supported == name {
				available = true
				break
			}
		}
		if !available || chunkSize > info.MaxChunkBytes {
			err = errors.New("worker 不支持所选 codec 或 chunk 大小")
		}
	}
	if err != nil {
		_ = closeWorker()
		return nil, noop, err
	}
	return client.Codec(name), closeWorker, nil
}

func localCodec(opts *Profile) (codec.Codec, func() error, error) {
	switch strings.ToLower(strings.TrimSpace(opts.codecName)) {
	case "none", "raw":
		return codec.Raw{}, func() error { return nil }, nil
	case "zstd":
		value, err := codec.NewZstd(opts.zstdLevel)
		return value, func() error { return nil }, err
	case "lz4":
		return codec.LZ4{}, func() error { return nil }, nil
	case "minlz":
		return &codec.MinLZ{}, func() error { return nil }, nil
	case "gzip", "":
		value, err := codec.NewGzip(opts.gzipLevel)
		return value, func() error { return nil }, err
	case "fpga", "fpga-gzip":
		return localFPGACodec(opts)
	case "fpga-lz4", "fpga-zstd", "fpga-minlz", "fpga-auto", "fpga-raw":
		return localMultiFPGACodec(opts)
	default:
		return nil, func() error { return nil }, fmt.Errorf("不支持的 codec %q，可用 none、raw、gzip、lz4、zstd、minlz、fpga、fpga-lz4、fpga-zstd、fpga-minlz 或 fpga-auto", opts.codecName)
	}
}

func localMultiFPGACodec(opts *Profile) (codec.Codec, func() error, error) {
	noop := func() error { return nil }
	count := opts.fpgaCores
	if count == 0 {
		count = 1
	}
	if count < 1 || count > 4 {
		return nil, noop, errors.New("fpga-cores 必须在 1 到 4 之间")
	}
	if count > 1 && (!strings.HasSuffix(opts.fpgaH2CDevice, "_0") || !strings.HasSuffix(opts.fpgaC2HDevice, "_0")) {
		return nil, noop, errors.New("多核 FPGA 需要 channel 0 的路径")
	}
	gzipCodec, err := codec.NewGzip(opts.gzipLevel)
	if err != nil {
		return nil, noop, err
	}
	zstdCodec, err := codec.NewZstd(opts.zstdLevel)
	if err != nil {
		return nil, noop, err
	}
	options := fpgagzip.DefaultOptions()
	options.RingSlots, options.H2CSlotBytes = 4, 1<<20
	value, err := codec.NewMultiFPGA(codec.MultiFPGAOptions{
		Algorithm:  strings.TrimPrefix(strings.ToLower(opts.codecName), "fpga-"),
		UserDevice: opts.fpgaUserDevice, Cores: count, BeforeOpen: opts.fpgaOpenGuard, Options: options,
		CPU: map[string]codec.Codec{"gzip": gzipCodec, "lz4": codec.LZ4{}, "zstd": zstdCodec, "minlz": &codec.MinLZ{}, "raw": codec.Raw{}},
		OpenHardware: func(core int) (fpgagzip.Hardware, error) {
			paths := fpgagzip.DevicePaths{User: opts.fpgaUserDevice, H2C: opts.fpgaH2CDevice, C2H: opts.fpgaC2HDevice}
			if count > 1 {
				paths.H2C = strings.TrimSuffix(paths.H2C, "_0") + "_" + strconv.Itoa(core)
				paths.C2H = strings.TrimSuffix(paths.C2H, "_0") + "_" + strconv.Itoa(core)
			}
			hw, err := fpgagzip.Open(paths)
			if err != nil {
				return nil, err
			}
			if core > 0 {
				selector, ok := any(hw).(registerBankSelector)
				if !ok {
					hw.Close()
					return nil, errors.New("SDK does not support independent control banks")
				}
				if err := selector.SetRegisterBase(uint32(core) * 0x1000); err != nil {
					hw.Close()
					return nil, err
				}
			}
			return hw, nil
		},
	})
	return value, noop, err
}

type registerBankSelector interface{ SetRegisterBase(uint32) error }

func localFPGACodec(opts *Profile) (codec.Codec, func() error, error) {
	if codec.MultiAlgorithmSDKAvailable {
		updated := *opts
		updated.codecName = "fpga-gzip"
		return localMultiFPGACodec(&updated)
	}
	noop := func() error { return nil }
	count := opts.fpgaCores
	if count == 0 {
		count = 1
	}
	if count < 1 || count > 4 {
		return nil, noop, errors.New("fpga-cores 必须在 1 到 4 之间")
	}
	if count > 1 {
		if _, ok := any((*fpgagzip.Device)(nil)).(registerBankSelector); !ok {
			return nil, noop, errors.New("多核 FPGA 需要支持 SetRegisterBase 的新版 fpga-gzip SDK；当前 v0.0.2 仅支持单核")
		}
		if !strings.HasSuffix(opts.fpgaH2CDevice, "_0") || !strings.HasSuffix(opts.fpgaC2HDevice, "_0") {
			return nil, noop, errors.New("多核 FPGA 需要 channel 0 的 H2C/C2H 路径")
		}
	}
	cores := make([]*codec.FPGA, 0, count)
	for core := 0; core < count; core++ {
		core := core
		paths := fpgagzip.DevicePaths{
			User: opts.fpgaUserDevice,
			H2C:  opts.fpgaH2CDevice,
			C2H:  opts.fpgaC2HDevice,
		}
		if count > 1 {
			paths.H2C = strings.TrimSuffix(paths.H2C, "_0") + "_" + strconv.Itoa(core)
			paths.C2H = strings.TrimSuffix(paths.C2H, "_0") + "_" + strconv.Itoa(core)
		}
		options := fpgagzip.DefaultOptions()
		// Compactfs submits bounded chunks instead of long file streams. Four
		// 1 MiB slots cover the default chunk without allocating the SDK's
		// default 32 MiB H2C ring for every transaction. Keep packet framing.
		options.RingSlots = 4
		options.H2CSlotBytes = 1 << 20
		// Match the validated shell's packet size; the SDK preserves the
		// caller's GOMAXPROCS setting.
		options.C2HRequestBytes = 32 << 10
		cores = append(cores, &codec.FPGA{
			OpenHardware: func() (fpgagzip.Hardware, error) {
				if opts.fpgaOpenGuard != nil {
					if err := opts.fpgaOpenGuard(); err != nil {
						return nil, err
					}
				}
				hw, err := fpgagzip.Open(paths)
				if err != nil {
					return nil, err
				}
				if count > 1 {
					if err = any(hw).(registerBankSelector).SetRegisterBase(uint32(core) * 0x1000); err != nil {
						hw.Close()
						return nil, err
					}
				}
				return hw, nil
			},
			Options: options,
		})
	}
	if count == 1 {
		return cores[0], noop, nil
	}
	group, err := codec.NewFPGAGroup(cores...)
	return group, noop, err
}

// conf.DefaultPath is the zero-configuration config location used by every
// command. It follows the current user's home directory and does not depend
// on the process working directory.
