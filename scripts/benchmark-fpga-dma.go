//go:build ignore

// Benchmark bounded FPGA transactions entirely in memory. The gzip fixture
// must contain one real 4 MiB chunk. Each output is decoded and byte-compared
// outside the measured encode interval; process allocations include this check.
// Usage: go run ./scripts/benchmark-fpga-dma.go -source object.gz -output result.json
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"time"

	fastgzip "github.com/klauspost/compress/gzip"
	fpgagzip "github.com/lfhy/fpga-gzip"
)

type result struct {
	Round          int
	Slots          int
	H2C            uint64
	C2H            uint64
	InputBytes     int64
	EncodeSeconds  float64
	MiBps          float64
	AllocatedBytes uint64
	StoredBytes    int64
	SDKSeconds     float64
	FPGASecs       float64
	C2HSecs        float64
}

func main() {
	source := flag.String("source", "", "gzip fixture")
	iterations := flag.Int("iterations", 64, "chunks per test")
	rounds := flag.Int("rounds", 3, "rounds")
	output := flag.String("output", "", "report")
	flag.Parse()
	if *source == "" || *output == "" || *iterations < 1 || *rounds < 1 {
		flag.Usage()
		os.Exit(2)
	}
	runtime.GOMAXPROCS(4)
	encoded, err := os.ReadFile(*source)
	must(err)
	reader, err := fastgzip.NewReader(bytes.NewReader(encoded))
	must(err)
	raw, err := io.ReadAll(reader)
	must(err)
	must(reader.Close())
	if len(raw) != 4<<20 {
		panic("fixture must decode to 4 MiB")
	}
	paths := fpgagzip.DevicePaths{User: "/dev/xdma0_user", H2C: "/dev/xdma0_h2c_0", C2H: "/dev/xdma0_c2h_0"}
	configs := []struct {
		slots int
		h2c   uint64
	}{{8, 4 << 20}, {8, 512 << 10}, {4, 1 << 20}, {2, 4 << 20}, {8, 1 << 20}}
	rows := []result{}
	var compressed, decoded bytes.Buffer
	compressed.Grow(5 << 20)
	decoded.Grow(4 << 20)
	for round := 1; round <= *rounds; round++ {
		for _, config := range configs {
			row := result{Round: round, Slots: config.slots, H2C: config.h2c, C2H: 32 << 10}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for i := 0; i < *iterations; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				hw, err := fpgagzip.Open(paths)
				must(err)
				opts := fpgagzip.DefaultOptions()
				opts.RingSlots = config.slots
				opts.H2CSlotBytes = config.h2c
				opts.C2HRequestBytes = 32 << 10
				compressed.Reset()
				start := time.Now()
				stat, err := fpgagzip.CompressReader(ctx, bytes.NewReader(raw), uint64(len(raw)), &compressed, hw, opts, nil)
				row.EncodeSeconds += time.Since(start).Seconds()
				must(err)
				must(hw.Close())
				cancel()
				// Every transaction is independently decompressed and compared. This check
				// is outside EncodeSeconds; whole-process allocations include verification.
				reader, err := fastgzip.NewReader(bytes.NewReader(compressed.Bytes()))
				must(err)
				decoded.Reset()
				_, err = io.Copy(&decoded, reader)
				must(err)
				must(reader.Close())
				if !bytes.Equal(decoded.Bytes(), raw) {
					panic("FPGA output mismatch")
				}
				row.InputBytes += int64(len(raw))
				row.StoredBytes += int64(compressed.Len())
				row.SDKSeconds += stat.Total.Seconds()
				row.FPGASecs += stat.FPGA.Seconds()
				row.C2HSecs += stat.C2H.Seconds()
			}
			runtime.ReadMemStats(&after)
			row.AllocatedBytes = after.TotalAlloc - before.TotalAlloc
			row.MiBps = float64(row.InputBytes) / (1 << 20) / row.EncodeSeconds
			rows = append(rows, row)
			fmt.Printf("round=%d slots=%d h2c=%d MiB/s=%.2f allocated/input=%.2f\n", round, row.Slots, row.H2C, row.MiBps, float64(row.AllocatedBytes)/float64(row.InputBytes))
			data, err := json.MarshalIndent(rows, "", "  ")
			must(err)
			must(os.WriteFile(*output, append(data, '\n'), 0o600))
		}
	}
	fmt.Println("PASS", *output)
}
func must(err error) {
	if err != nil {
		panic(err)
	}
}
