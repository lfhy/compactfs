//go:build ignore

// Verify an already running native SPDK object service. This tool never starts,
// formats, stops, or cleans a service or device. Its random object prefix remains
// available for a later --resume --mode=verify after the operator restarts it.
package main

import (
	"bufio"
	"bytes"
	"context"
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/zeebo/xxh3"
)

const ownerKind = "compactfs-native-backend-verification-v1"

type ownerRecord struct {
	Kind      string `json:"kind"`
	Prefix    string `json:"prefix"`
	Identity  string `json:"storage_identity"`
	CreatedAt string `json:"created_utc"`
}

type ackRecord struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	Digest string `json:"xxh3_128"`
}

type eventRecord struct {
	Operation string `json:"operation"`
	ackRecord
}

type checkRecord struct {
	Name    string  `json:"name"`
	Passed  bool    `json:"passed"`
	Seconds float64 `json:"seconds"`
	Error   string  `json:"error,omitempty"`
}

type runReport struct {
	Kind          string        `json:"kind"`
	Mode          string        `json:"mode"`
	Argv          []string      `json:"argv"`
	Binary        string        `json:"binary"`
	BinarySHA256  string        `json:"binary_sha256"`
	GoVersion     string        `json:"go_version"`
	Directory     string        `json:"directory"`
	Socket        string        `json:"socket"`
	MaxConns      int           `json:"max_conns"`
	Timeout       string        `json:"operation_timeout"`
	Prefix        string        `json:"prefix"`
	Identity      string        `json:"storage_identity"`
	StartedAt     string        `json:"started_utc"`
	FinishedAt    string        `json:"finished_utc,omitempty"`
	Result        string        `json:"result"`
	Error         string        `json:"error,omitempty"`
	Checks        []checkRecord `json:"checks"`
	PreviousACKs  int           `json:"previous_ack_records"`
	NewACKs       int64         `json:"new_ack_records"`
	Verified      int           `json:"verified_objects"`
	VerifiedBytes int64         `json:"verified_bytes"`
	CrashBytes    int64         `json:"crash_object_bytes,omitempty"`
	LargeBytes    int64         `json:"unknown_size_object_bytes,omitempty"`
	Notes         []string      `json:"notes"`
}

type durableJournal struct {
	mu   sync.Mutex
	file *os.File
}

func openJournal(name string) (*durableJournal, error) {
	file, err := os.OpenFile(name, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err := syncDirectory(filepath.Dir(name)); err != nil {
		_ = file.Close()
		return nil, err
	}
	return &durableJournal{file: file}, nil
}

func (j *durableJournal) append(record any) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, err := j.file.Write(data); err != nil {
		return err
	}
	return j.file.Sync()
}

func (j *durableJournal) close() error { return j.file.Close() }

type verification struct {
	directory string
	owner     ownerRecord
	client    *backend.SPDK
	acks      *durableJournal
	events    *durableJournal
	newACKs   atomic.Int64
	report    runReport
	timeout   time.Duration
}

func nonce() (string, error) {
	var value [16]byte
	if _, err := crand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func syncDirectory(name string) error {
	dir, err := os.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func writeJSON(name string, value any) (err error) {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(name), ".verification-*.json")
	if err != nil {
		return err
	}
	temporary := file.Name()
	defer func() { _ = file.Close(); _ = os.Remove(temporary) }()
	if _, err = file.Write(append(data, '\n')); err != nil {
		return err
	}
	if err = file.Sync(); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.Rename(temporary, name); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(name))
}

func binaryIdentity() (string, string, error) {
	name, err := os.Executable()
	if err != nil {
		return "", "", err
	}
	file, err := os.Open(name)
	if err != nil {
		return name, "", err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, file)
	if err := errors.Join(copyErr, file.Close()); err != nil {
		return name, "", err
	}
	return name, hex.EncodeToString(hash.Sum(nil)), nil
}

func (v *verification) finish(result error) error {
	v.report.NewACKs = v.newACKs.Load()
	v.report.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	v.report.Result = "passed"
	if result != nil {
		v.report.Result = "failed"
		v.report.Error = result.Error()
	}
	name := fmt.Sprintf("report-%s-%d-%d.json", v.report.Mode, time.Now().UnixNano(), os.Getpid())
	return errors.Join(writeJSON(filepath.Join(v.directory, name), v.report), writeJSON(filepath.Join(v.directory, "report.json"), v.report))
}

func (v *verification) check(name string, operation func() error) error {
	started := time.Now()
	err := operation()
	item := checkRecord{Name: name, Passed: err == nil, Seconds: time.Since(started).Seconds()}
	if err != nil {
		item.Error = err.Error()
	}
	v.report.Checks = append(v.report.Checks, item)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	fmt.Printf("PASS %s\n", name)
	return nil
}

func (v *verification) call(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, v.timeout)
}

func digestText(value xxh3.Uint128) string { return fmt.Sprintf("%016x%016x", value.Hi, value.Lo) }

func recordBytes(key string, data []byte) ackRecord {
	return ackRecord{Key: key, Size: int64(len(data)), Digest: digestText(xxh3.Hash128(data))}
}

func (v *verification) acknowledge(record ackRecord, final bool) error {
	if err := v.events.append(eventRecord{Operation: "put", ackRecord: record}); err != nil {
		return fmt.Errorf("sync operation ACK journal: %w", err)
	}
	if !final {
		return nil
	}
	if err := v.acks.append(record); err != nil {
		return fmt.Errorf("sync retained object ACK journal: %w", err)
	}
	v.newACKs.Add(1)
	return nil
}

func (v *verification) putBytes(ctx context.Context, key string, data []byte, immutable, final bool) (ackRecord, error) {
	call, stop := v.call(ctx)
	defer stop()
	var err error
	if immutable {
		err = v.client.PutImmutable(call, key, bytes.NewReader(data), int64(len(data)))
	} else {
		err = v.client.Put(call, key, bytes.NewReader(data), int64(len(data)))
	}
	record := recordBytes(key, data)
	if err == nil {
		err = v.acknowledge(record, final)
	}
	return record, err
}

func (v *verification) delete(ctx context.Context, key string) error {
	call, stop := v.call(ctx)
	defer stop()
	if err := v.client.Delete(call, key); err != nil {
		return err
	}
	return v.events.append(eventRecord{Operation: "delete", ackRecord: ackRecord{Key: key}})
}

func hashReader(reader io.Reader) (int64, string, error) {
	hash := xxh3.New()
	n, err := io.Copy(hash, reader)
	return n, digestText(hash.Sum128()), err
}

func (v *verification) verifyOne(ctx context.Context, record ackRecord) error {
	call, stop := v.call(ctx)
	defer stop()
	reader, err := v.client.Get(call, record.Key)
	if err != nil {
		return err
	}
	n, digest, err := hashReader(reader)
	if err := errors.Join(err, reader.Close()); err != nil {
		return err
	}
	if n != record.Size || digest != record.Digest {
		return fmt.Errorf("object %s: got bytes=%d xxh3=%s want bytes=%d xxh3=%s", record.Key, n, digest, record.Size, record.Digest)
	}
	info, err := v.client.Stat(call, record.Key)
	if err != nil {
		return err
	}
	if info.Key != record.Key || info.Size != record.Size {
		return fmt.Errorf("object stat differs: %+v", info)
	}
	return nil
}

func (v *verification) absent(ctx context.Context, key string) error {
	call, stop := v.call(ctx)
	defer stop()
	if _, err := v.client.Stat(call, key); !errors.Is(err, backend.ErrNotFound) {
		return fmt.Errorf("expected missing Stat for %s, got %v", key, err)
	}
	reader, err := v.client.Get(call, key)
	if err == nil {
		_ = reader.Close()
		return fmt.Errorf("expected missing Get for %s", key)
	}
	if !errors.Is(err, backend.ErrNotFound) {
		return fmt.Errorf("expected missing Get for %s, got %v", key, err)
	}
	return nil
}

func randomPayload(size int, seed byte) []byte {
	data := make([]byte, size)
	generator := rand.NewChaCha8([32]byte{0xa7, seed})
	_, _ = generator.Read(data)
	return data
}

type sourceError struct{ err error }

func (r sourceError) Read([]byte) (int, error) { return 0, r.err }

func (v *verification) exercise(ctx context.Context) error {
	suffix, err := nonce()
	if err != nil {
		return err
	}
	prefix := v.owner.Prefix + "/exercise/" + suffix
	var retained []ackRecord
	if err := v.check("immutable-concurrent-one-winner", func() error {
		key := prefix + "/immutable"
		start := make(chan struct{})
		results := make(chan struct {
			record ackRecord
			err    error
		}, 16)
		for i := 0; i < 16; i++ {
			go func(i int) {
				<-start
				record, err := v.putBytes(ctx, key, randomPayload(64<<10, byte(i)), true, true)
				results <- struct {
					record ackRecord
					err    error
				}{record, err}
			}(i)
		}
		close(start)
		wins := 0
		var failure error
		for i := 0; i < 16; i++ {
			result := <-results
			if result.err == nil {
				wins++
				retained = append(retained, result.record)
			} else if !errors.Is(result.err, backend.ErrExists) {
				failure = errors.Join(failure, result.err)
			}
		}
		if failure != nil {
			return failure
		}
		if wins != 1 {
			return fmt.Errorf("immutable publication has %d winners, expected 1", wins)
		}
		return v.verifyOne(ctx, retained[len(retained)-1])
	}); err != nil {
		return err
	}

	mutable := prefix + "/replace"
	if err := v.check("old-stream-survives-atomic-replace", func() error {
		oldData := randomPayload(2<<20, 41)
		oldRecord, err := v.putBytes(ctx, mutable, oldData, false, false)
		if err != nil {
			return err
		}
		call, stop := v.call(ctx)
		defer stop()
		reader, err := v.client.Get(call, mutable)
		if err != nil {
			return err
		}
		defer reader.Close()
		hash := xxh3.New()
		n, err := io.CopyN(hash, reader, 64<<10)
		if err != nil {
			return err
		}
		newData := randomPayload(1<<20, 42)
		newRecord, err := v.putBytes(ctx, mutable, newData, false, false)
		if err != nil {
			return err
		}
		remaining, err := io.Copy(hash, reader)
		if err != nil {
			return err
		}
		if n+remaining != oldRecord.Size || digestText(hash.Sum128()) != oldRecord.Digest {
			return errors.New("replace changed an already opened object stream")
		}
		if err := reader.Close(); err != nil {
			return err
		}
		if err := v.verifyOne(ctx, newRecord); err != nil {
			return err
		}
		// This is the final retained representation. The two earlier ACKs are
		// in the event journal; only this version belongs in restart checks.
		if err := v.acks.append(newRecord); err != nil {
			return err
		}
		v.newACKs.Add(1)
		retained = append(retained, newRecord)
		return nil
	}); err != nil {
		return err
	}

	deleted := prefix + "/delete"
	if err := v.check("old-stream-survives-delete", func() error {
		data := randomPayload(2<<20, 43)
		record, err := v.putBytes(ctx, deleted, data, false, false)
		if err != nil {
			return err
		}
		call, stop := v.call(ctx)
		defer stop()
		reader, err := v.client.Get(call, deleted)
		if err != nil {
			return err
		}
		defer reader.Close()
		hash := xxh3.New()
		n, err := io.CopyN(hash, reader, 64<<10)
		if err != nil {
			return err
		}
		if err := v.delete(ctx, deleted); err != nil {
			return err
		}
		remaining, err := io.Copy(hash, reader)
		if err != nil {
			return err
		}
		if n+remaining != record.Size || digestText(hash.Sum128()) != record.Digest {
			return errors.New("delete changed an already opened object stream")
		}
		if err := reader.Close(); err != nil {
			return err
		}
		return v.absent(ctx, deleted)
	}); err != nil {
		return err
	}

	if err := v.check("unknown-size-stream-over-nine-MiB", func() error {
		const size = 9<<20 + 12345
		v.report.LargeBytes = size
		key := prefix + "/large-unknown-size"
		generator := rand.NewChaCha8([32]byte{71, 72, 73})
		hash := xxh3.New()
		call, stop := v.call(ctx)
		defer stop()
		if err := v.client.PutImmutable(call, key, io.TeeReader(io.LimitReader(generator, size), hash), -1); err != nil {
			return err
		}
		record := ackRecord{Key: key, Size: size, Digest: digestText(hash.Sum128())}
		if err := v.acknowledge(record, true); err != nil {
			return err
		}
		retained = append(retained, record)
		return v.verifyOne(ctx, record)
	}); err != nil {
		return err
	}

	if err := v.check("failed-upload-does-not-publish-or-replace", func() error {
		sentinel := errors.New("intentional input source failure")
		data := randomPayload(32<<10, 91)
		attempts := []struct {
			name string
			size int64
			read func() io.Reader
		}{
			{"source-error", -1, func() io.Reader { return io.MultiReader(bytes.NewReader(data), sourceError{sentinel}) }},
			{"size-short", int64(len(data) + 1), func() io.Reader { return bytes.NewReader(data) }},
			{"size-long", int64(len(data) - 1), func() io.Reader { return bytes.NewReader(data) }},
		}
		for _, attempt := range attempts {
			call, stop := v.call(ctx)
			key := prefix + "/failed-" + attempt.name
			err := v.client.PutImmutable(call, key, attempt.read(), attempt.size)
			stop()
			if err == nil {
				return fmt.Errorf("%s unexpectedly acknowledged invalid input", attempt.name)
			}
			if attempt.name == "source-error" && !errors.Is(err, sentinel) {
				return fmt.Errorf("source error was replaced: %w", err)
			}
			if err := v.absent(ctx, key); err != nil {
				return err
			}
			call, stop = v.call(ctx)
			err = v.client.Put(call, mutable, attempt.read(), attempt.size)
			stop()
			if err == nil {
				return fmt.Errorf("%s acknowledged invalid replacement", attempt.name)
			}
			if err := v.verifyOne(ctx, retained[1]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	if err := v.check("immutable-existing-is-not-replaced", func() error {
		call, stop := v.call(ctx)
		defer stop()
		if err := v.client.PutImmutable(call, mutable, bytes.NewReader([]byte("must not replace")), -1); !errors.Is(err, backend.ErrExists) {
			return fmt.Errorf("immutable collision returned %v", err)
		}
		return v.verifyOne(ctx, retained[1])
	}); err != nil {
		return err
	}

	if err := v.check("list-stat-delete-final-state", func() error {
		call, stop := v.call(ctx)
		defer stop()
		objects, err := v.client.List(call, prefix+"/")
		if err != nil {
			return err
		}
		expected := make(map[string]ackRecord, len(retained))
		for _, record := range retained {
			expected[record.Key] = record
		}
		if len(objects) != len(expected) {
			return fmt.Errorf("list has %d objects, expected %d", len(objects), len(expected))
		}
		for _, object := range objects {
			record, ok := expected[object.Key]
			if !ok || object.Size != record.Size {
				return fmt.Errorf("unexpected listed object: %+v", object)
			}
			delete(expected, object.Key)
		}
		if len(expected) != 0 {
			return errors.New("list omitted retained objects")
		}
		if err := v.client.Delete(call, deleted); !errors.Is(err, backend.ErrNotFound) {
			return fmt.Errorf("repeat Delete expected not found, got %v", err)
		}
		return nil
	}); err != nil {
		return err
	}

	return v.check("wrong-expected-identity-rejected", func() error {
		call, stop := v.call(ctx)
		defer stop()
		wrong, err := backend.NewSPDK(call, backend.SPDKConfig{Socket: v.report.Socket, ExpectedIdentity: v.owner.Identity + "-wrong"})
		if err == nil {
			_ = wrong.Close()
			return errors.New("client accepted a different expected storage identity")
		}
		if !strings.Contains(err.Error(), "identity mismatch") {
			return fmt.Errorf("wrong identity failed for another reason: %w", err)
		}
		return nil
	})
}

func (v *verification) crashWrite(ctx context.Context) error {
	const size = 4 << 20
	v.report.CrashBytes = size
	suffix, err := nonce()
	if err != nil {
		return err
	}
	prefix := v.owner.Prefix + "/crash/" + suffix
	payload := make([]byte, size)
	var seed [32]byte
	if _, err := crand.Read(seed[:]); err != nil {
		return err
	}
	generator := rand.NewChaCha8(seed)
	for i := uint64(0); ; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, _ = generator.Read(payload)
		key := fmt.Sprintf("%s/%016x", prefix, i)
		if _, err := v.putBytes(ctx, key, payload, true, true); err != nil {
			return fmt.Errorf("crash-write stopped at key %s after %d durable ACK records: %w", key, v.newACKs.Load(), err)
		}
		fmt.Printf("ACK %d %s bytes=%d\n", v.newACKs.Load(), key, size)
	}
}

func readACKs(directory string, owner ownerRecord) ([]ackRecord, error) {
	file, err := os.Open(filepath.Join(directory, "ack.jsonl"))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var records []ackRecord
	seen := make(map[string]struct{})
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 8192), 64<<10)
	for scanner.Scan() {
		var record ackRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return nil, fmt.Errorf("invalid ACK record %d: %w", len(records)+1, err)
		}
		if !strings.HasPrefix(record.Key, owner.Prefix+"/") || record.Size < 0 || len(record.Digest) != 32 {
			return nil, fmt.Errorf("invalid or foreign ACK record %d", len(records)+1)
		}
		if _, err := hex.DecodeString(record.Digest); err != nil {
			return nil, fmt.Errorf("invalid ACK digest: %w", err)
		}
		if _, duplicate := seen[record.Key]; duplicate {
			return nil, fmt.Errorf("ACK key appears more than once: %s", record.Key)
		}
		seen[record.Key] = struct{}{}
		records = append(records, record)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return records, nil
}

func (v *verification) verify(ctx context.Context, records []ackRecord) error {
	if len(records) == 0 {
		return errors.New("no retained ACK records to verify")
	}
	return v.check("all-recorded-ACKs-survive-fresh-client", func() error {
		for _, record := range records {
			if err := v.verifyOne(ctx, record); err != nil {
				return fmt.Errorf("ACK object %s: %w", record.Key, err)
			}
			v.report.Verified++
			v.report.VerifiedBytes += record.Size
		}
		return nil
	})
}

func run() (result error) {
	flags := flag.NewFlagSet("verify-native-backend", flag.ContinueOnError)
	socket := flags.String("socket", "", "already running native SPDK Unix socket")
	output := flags.String("output", "", "new owned output directory")
	resume := flags.String("resume", "", "existing output directory with this tool's owner.json")
	mode := flags.String("mode", "exercise", "exercise, crash-write (runs until failure), or verify")
	maxConns := flags.Int("max-conns", 32, "bounded native connection pool")
	timeout := flags.Duration("operation-timeout", 30*time.Second, "deadline per object operation")
	if err := flags.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *socket == "" || (*output == "") == (*resume == "") || *timeout <= 0 {
		return errors.New("need --socket, exactly one of --output/--resume, and a positive operation-timeout")
	}
	if *mode != "exercise" && *mode != "crash-write" && *mode != "verify" {
		return fmt.Errorf("unknown mode %q", *mode)
	}
	if *mode == "exercise" && *maxConns == 1 {
		return errors.New("exercise needs at least two connections for an open old stream and a concurrent mutation")
	}
	if *maxConns == 0 {
		*maxConns = 32
	}
	if *mode == "verify" && *resume == "" {
		return errors.New("verify requires --resume and previously synced ACK records")
	}
	directory := *output
	if directory == "" {
		directory = *resume
	}
	directory, err := filepath.Abs(directory)
	if err != nil {
		return err
	}
	v := &verification{directory: directory, timeout: *timeout}
	v.report = runReport{Kind: ownerKind, Mode: *mode, Argv: os.Args, GoVersion: runtime.Version(), Directory: directory, Socket: *socket, MaxConns: *maxConns, Timeout: timeout.String(), StartedAt: time.Now().UTC().Format(time.RFC3339Nano), Result: "running", Checks: make([]checkRecord, 0), Notes: []string{
		"Operator owns the service and devices; this tool does not start, format, stop, or delete backend objects.",
		"ack.jsonl contains only final retained representations; intermediate mutable and Delete ACKs are synced separately to exercise-events.jsonl.",
		"Crash-write uses fresh immutable keys and syncs each successful ACK before starting the next upload; an unacknowledged in-flight object is not assumed present or absent.",
		"Get is streamed through native CRC32C and a complete XXH3-128 hash; no whole-object download buffer or local raw/decoded cache is used.",
	}}
	ownerPath := filepath.Join(directory, "owner.json")
	if *output != "" {
		if err := os.Mkdir(directory, 0700); err != nil {
			return err // Refuse to write a report into a pre-existing, unowned path.
		}
		if err := syncDirectory(filepath.Dir(directory)); err != nil {
			return err
		}
		id, err := nonce()
		if err != nil {
			return err
		}
		v.owner = ownerRecord{Kind: ownerKind, Prefix: "native-verification/" + id, CreatedAt: v.report.StartedAt}
		if err := writeJSON(ownerPath, v.owner); err != nil {
			return err
		}
	} else {
		data, err := os.ReadFile(ownerPath)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &v.owner); err != nil {
			return err
		}
		if v.owner.Kind != ownerKind || !strings.HasPrefix(v.owner.Prefix, "native-verification/") || len(strings.TrimPrefix(v.owner.Prefix, "native-verification/")) != 32 || v.owner.Identity == "" {
			return errors.New("resume directory does not have a valid completed owner record")
		}
		if _, err := hex.DecodeString(strings.TrimPrefix(v.owner.Prefix, "native-verification/")); err != nil {
			return errors.New("resume directory has an invalid owner prefix")
		}
	}
	v.report.Prefix, v.report.Identity = v.owner.Prefix, v.owner.Identity
	defer func() {
		if failure := recover(); failure != nil {
			result = fmt.Errorf("panic: %v", failure)
		}
		result = errors.Join(result, v.finish(result))
		fmt.Printf("result=%s new_acks=%d verified=%d report=%s\n", v.report.Result, v.report.NewACKs, v.report.Verified, filepath.Join(directory, "report.json"))
	}()
	v.report.Binary, v.report.BinarySHA256, err = binaryIdentity()
	if err != nil {
		return err
	}
	var records []ackRecord
	if *resume != "" {
		records, err = readACKs(directory, v.owner)
		if err != nil {
			return err
		}
		v.report.PreviousACKs = len(records)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	v.client, err = backend.NewSPDK(ctx, backend.SPDKConfig{Socket: *socket, MaxConns: *maxConns, ExpectedIdentity: v.owner.Identity})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, v.client.Close()) }()
	v.owner.Identity = v.client.StorageIdentity()
	v.report.Identity = v.owner.Identity
	if err := writeJSON(ownerPath, v.owner); err != nil {
		return err
	}
	if *mode == "verify" {
		return v.verify(ctx, records)
	}
	v.acks, err = openJournal(filepath.Join(directory, "ack.jsonl"))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, v.acks.close()) }()
	v.events, err = openJournal(filepath.Join(directory, "exercise-events.jsonl"))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, v.events.close()) }()
	if *mode == "crash-write" {
		return v.crashWrite(ctx)
	}
	return v.exercise(ctx)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
