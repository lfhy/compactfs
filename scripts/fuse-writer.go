//go:build ignore

// Ordinary POSIX writer for a mounted CompactFS FUSE directory. It exists so a
// coalescing A/B can drive the real kernel mount with several application
// processes, which all cross the mount daemon's single files.Client. Each
// process owns a disjoint index range, writes 4 KiB-style bodies, syncs and
// closes, and records its own measurement window. Readback runs after the
// measured window so the throughput bound does not include verification.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

type fuseResult struct {
	Action          string            `json:"action"`
	Worker          int               `json:"worker"`
	Workers         int               `json:"workers"`
	Requested       int               `json:"requested"`
	Operations      int               `json:"operations"`
	Failures        int               `json:"failures"`
	Bytes           int64             `json:"bytes"`
	Verified        int64             `json:"verified"`
	ChecksumBytes   int64             `json:"checksum_bytes,omitempty"`
	Checksum        string            `json:"checksum_sha256,omitempty"`
	CloseEINTR      int               `json:"close_eintr,omitempty"`
	MeasurementSecs float64           `json:"measurement_seconds"`
	LatenciesUS     []int64           `json:"latencies_us"`
	MeasureStartNS  int64             `json:"measure_start_unix_ns,omitempty"`
	MeasureFinishNS int64             `json:"measure_finish_unix_ns,omitempty"`
	Checks          map[string]string `json:"checks,omitempty"`
	Error           string            `json:"error,omitempty"`
}

func main() {
	root := flag.String("root", "", "mounted FUSE directory")
	prefix := flag.String("prefix", "", "unique file name prefix")
	worker := flag.Int("worker", 0, "worker index")
	workers := flag.Int("workers", 1, "worker count")
	start := flag.Int("start", 0, "first global file index")
	count := flag.Int("count", 0, "files written by this worker")
	payloadBytes := flag.Int("payload-bytes", 4096, "deterministic body size")
	salt := flag.Uint64("salt", 1, "payload domain separation")
	barrier := flag.String("barrier", "", "coordination directory")
	resultPath := flag.String("result", "", "result JSON path")
	timeout := flag.Duration("timeout", 30*time.Minute, "whole worker deadline")
	flag.Parse()

	result := fuseResult{Action: "fuse_write", Worker: *worker, Workers: *workers, Requested: *count,
		Checks: map[string]string{}, ChecksumBytes: int64(*payloadBytes) * int64(*count)}
	fail := func(err error) {
		result.Error = err.Error()
		write(result, *resultPath)
		os.Exit(1)
	}
	if *root == "" || *prefix == "" || *barrier == "" || *resultPath == "" ||
		*workers < 1 || *worker < 0 || *worker >= *workers || *count < 1 ||
		*payloadBytes < 1 || *payloadBytes > 8<<20 {
		fail(errors.New("invalid or missing fuse writer argument"))
	}
	deadline := time.Now().Add(*timeout)
	if err := readyBarrier(*barrier, *worker, deadline); err != nil {
		fail(err)
	}
	started := time.Now()
	digest := sha256.New()
	failures := 0
	var written int64
	result.LatenciesUS = make([]int64, 0, *count)
	for index := 0; index < *count; index++ {
		if time.Now().After(deadline) {
			fail(errors.New("fuse writer deadline exceeded"))
		}
		global := *start + index
		name := fmt.Sprintf("%s-%08d", *prefix, global)
		body := fusePayload(global, *payloadBytes, *salt)
		fileStart := time.Now()
		if err := writeFile(filepath.Join(*root, name), body, &result.CloseEINTR); err != nil {
			failures++
			fail(err)
		}
		result.LatenciesUS = append(result.LatenciesUS, time.Since(fileStart).Microseconds())
		_, _ = digest.Write(body)
		written += int64(len(body))
	}
	finished := time.Now()
	result.Operations = *count
	result.Failures = failures
	result.Bytes = written
	result.MeasurementSecs = finished.Sub(started).Seconds()
	result.MeasureStartNS = started.UnixNano()
	result.MeasureFinishNS = finished.UnixNano()
	result.Checksum = hex.EncodeToString(digest.Sum(nil))
	result.Checks["fuse_write"] = "O_EXCL create + Write + Sync + Close through the kernel FUSE mount"
	result.Checks["close_eintr"] = "close(2) EINTR after an explicit Sync is counted, not retried: Linux detaches " +
		"the descriptor before reporting the interrupted flush, and readback still verifies the synced bytes"
	result.Checks["fuse_readback"] = "every written file re-read and compared after the measured window"

	verified := 0
	for index := 0; index < *count; index++ {
		global := *start + index
		name := fmt.Sprintf("%s-%08d", *prefix, global)
		body := fusePayload(global, *payloadBytes, *salt)
		got, err := os.ReadFile(filepath.Join(*root, name))
		if err != nil || !bytes.Equal(got, body) {
			fail(fmt.Errorf("readback %s: %v", name, err))
		}
		verified++
	}
	result.Verified = int64(verified)
	result.Checks["bind_mount"] = "false"
	write(result, *resultPath)
}

func write(result fuseResult, path string) {
	encoded, err := json.Marshal(result)
	if err != nil {
		fmt.Fprintln(os.Stderr, "marshal:", err)
		return
	}
	if err := os.WriteFile(path, append(encoded, '\n'), 0600); err != nil {
		fmt.Fprintln(os.Stderr, "write result:", err)
	}
}

// writeFile performs the ordinary POSIX sequence. Linux may deliver a signal
// during the FUSE flush that close(2) triggers, returning EINTR even though the
// descriptor is already detached; a retry would risk closing a reused number,
// so the event is counted and the explicit Sync plus readback remain the
// evidence. Any other close error is still reported.
func writeFile(path string, body []byte, closeEINTR *int) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(body)
	syncErr := file.Sync()
	closeErr := file.Close()
	if errors.Is(closeErr, syscall.EINTR) {
		(*closeEINTR)++
		closeErr = nil
	}
	return errors.Join(writeErr, syncErr, closeErr)
}

func readyBarrier(directory string, worker int, deadline time.Time) error {
	if err := os.WriteFile(filepath.Join(directory, "ready-"+strconv.Itoa(worker)), []byte("ready\n"), 0600); err != nil {
		return err
	}
	start := filepath.Join(directory, "start")
	for {
		if _, err := os.Stat(start); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if time.Now().After(deadline) {
			return errors.New("barrier start timeout")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// fusePayload mirrors the SDK workload's deterministic body so both lanes move
// the same bytes without sharing a random source across processes.
func fusePayload(index, size int, salt uint64) []byte {
	body := make([]byte, size)
	state := salt ^ uint64(index+1)*0xd6e8feb86659fd93
	for offset := 0; offset < size; offset += 8 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		for byteIndex := 0; byteIndex < 8 && offset+byteIndex < size; byteIndex++ {
			body[offset+byteIndex] = byte(state >> (8 * byteIndex))
		}
	}
	return body
}
