package codec

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

// A failed engine may have already produced bytes. They must never prefix a
// successful CPU fallback, including across a two-core/four-core image switch.
func TestMultiFPGASwitchRetainsActualFormatAndRecoversHealth(t *testing.T) {
	gzip, _ := NewGzip(1)
	zstd, _ := NewZstd(1)
	cpu := map[string]Codec{"gzip": gzip, "lz4": LZ4{}, "zstd": zstd, "minlz": &MinLZ{}, "raw": Raw{}}
	identity := FirmwareIdentity{Algorithm: "lz4", Cores: 2, Build: 1}
	probeErr := error(nil)
	broken := true
	var calls atomic.Int32
	var opened []int
	m, err := newMultiFPGA(MultiFPGAOptions{Algorithm: "auto", UserDevice: "fake", Cores: 4, CPU: cpu,
		OpenHardware: func(core int) (fpgagzip.Hardware, error) {
			opened = append(opened, core)
			return &failingHardware{}, nil
		},
	}, func(context.Context, string) (FirmwareIdentity, error) { return identity, probeErr },
		func(ctx context.Context, name string, raw []byte, dst io.Writer, _ fpgagzip.Hardware, _ fpgagzip.Options) error {
			calls.Add(1)
			if broken {
				_, _ = dst.Write([]byte("invalid partial hardware frame"))
				return errors.New("bad FPGA output")
			}
			_, err := cpu[name].Encode(ctx, raw, dst)
			return err
		})
	if err != nil {
		t.Fatal(err)
	}
	raw := bytes.Repeat([]byte("same-format fallback across bitstreams\n"), 4096)
	check := func(want string) {
		t.Helper()
		var encoded, decoded bytes.Buffer
		stats, err := m.Encode(context.Background(), raw, &encoded)
		if err != nil || stats.Name != want {
			t.Fatalf("got %+v %v want %s", stats, err, want)
		}
		format := want
		if len(format) > 5 && format[:5] == "fpga-" {
			format = format[5:]
		}
		if err := cpu[format].Decode(context.Background(), &encoded, &decoded); err != nil || !bytes.Equal(raw, decoded.Bytes()) {
			t.Fatalf("partial output escaped fallback: %v", err)
		}
	}
	check("lz4")
	check("lz4")
	check("lz4")
	if calls.Load() != 2 || len(opened) != 2 || opened[0] != 0 || opened[1] != 1 {
		t.Fatalf("did not restrict/disable the two live cores: %v %d", opened, calls.Load())
	}
	broken = false
	identity.Build = 2
	check("fpga-lz4")
	identity = FirmwareIdentity{Algorithm: "zstd", Cores: 2, Build: 3}
	check("fpga-zstd")
	probeErr = errors.New("card is switching")
	check("zstd")
	probeErr = nil
	identity = FirmwareIdentity{Algorithm: "gzip", Cores: 4, Build: 4}
	check("fpga-gzip")
	identity = FirmwareIdentity{Algorithm: "raw", Cores: 4, Build: 5}
	check("fpga-raw")
	identity = FirmwareIdentity{Algorithm: "minlz", Cores: 4, Build: 6}
	check("fpga-minlz")
	broken = true
	identity.Build = 7
	check("minlz")
	broken = false
	identity.Build = 8
	check("fpga-minlz")
	m.options.Algorithm = "lz4"
	before := calls.Load()
	check("lz4")
	if calls.Load() != before {
		t.Fatal("wrong image admitted a DMA transaction")
	}
}

type otherImageHardware struct{ failingHardware }

func (*otherImageHardware) ReadReg32(_ context.Context, offset uint32) (uint32, error) {
	if offset == 0x44 {
		return 0x434d5058, nil
	}
	if offset == 0x4c {
		return 3, nil
	}
	return 0, errors.New("unexpected register read")
}
func TestPublishedGzipSDKRejectsOtherImageBeforeDMA(t *testing.T) {
	hw := &otherImageHardware{}
	f := &FPGA{Hardware: hw, Options: fpgagzip.DefaultOptions()}
	if _, err := f.Encode(context.Background(), []byte("wrong image"), io.Discard); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if atomic.LoadInt32(&hw.writes) != 0 {
		t.Fatal("wrong image received H2C bytes")
	}
}

func TestMultiFPGAAliasesShareCoreLeases(t *testing.T) {
	gzip, _ := NewGzip(1)
	zstd, _ := NewZstd(1)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	m, err := newMultiFPGA(MultiFPGAOptions{Algorithm: "auto", UserDevice: "fake", Cores: 1,
		CPU:          map[string]Codec{"gzip": gzip, "lz4": LZ4{}, "zstd": zstd, "raw": Raw{}},
		OpenHardware: func(int) (fpgagzip.Hardware, error) { return &failingHardware{}, nil }},
		func(context.Context, string) (FirmwareIdentity, error) {
			return FirmwareIdentity{Algorithm: "gzip", Cores: 1, Build: 1}, nil
		},
		func(ctx context.Context, _ string, raw []byte, dst io.Writer, _ fpgagzip.Hardware, _ fpgagzip.Options) error {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			_, err := gzip.Encode(ctx, raw, dst)
			return err
		})
	if err != nil {
		t.Fatal(err)
	}
	alias, err := m.WithAlgorithm("gzip")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := m.Encode(context.Background(), []byte("first alias"), io.Discard); done <- err }()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = alias.Encode(ctx, []byte("must wait for shared core"), io.Discard)
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) || calls.Load() != 1 {
		t.Fatalf("aliases overlapped DMA: calls=%d err=%v", calls.Load(), err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if _, err = alias.Encode(context.Background(), []byte("released core"), io.Discard); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatal("shared lease was not released")
	}
}
