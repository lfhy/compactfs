//go:build ignore

// Command array_evidence exercises CompactFS's public array/backend APIs as a
// real subprocess. It performs no protocol mocking: every member is a real
// on-disk backend.Local and every operation goes through backend.Array.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

type commonFlags struct {
	members       string
	id            string
	level         string
	data          int
	parity        int
	group         int
	temp          string
	start         string
	startReady    string
	mutationStart string
	gateMember    int
}

func (c *commonFlags) bind(fs *flag.FlagSet) {
	fs.StringVar(&c.members, "members", "", "comma-separated local member paths")
	fs.StringVar(&c.id, "id", "", "array ID")
	fs.StringVar(&c.level, "level", "", "raid0/raid1/raid5/raid6/raid10/raid50/raid60/ec")
	fs.IntVar(&c.data, "data", 0, "EC data shards")
	fs.IntVar(&c.parity, "parity", 0, "EC parity shards")
	fs.IntVar(&c.group, "group", 0, "RAID50/60 group size")
	fs.StringVar(&c.temp, "temp", "", "private array spool directory")
	fs.StringVar(&c.start, "start", "", "optional marker file; wait until it exists before the mutation")
	fs.StringVar(&c.startReady, "start-ready", "", "optional marker file written immediately before waiting on --start")
	fs.StringVar(&c.mutationStart, "mutation-start", "", "optional marker file written after --start and immediately before the product call")
	fs.IntVar(&c.gateMember, "gate-member", -1, "record publication gate member index")
}

func (c commonFlags) waitStart(ctx context.Context) error {
	if c.startReady != "" {
		if err := os.WriteFile(c.startReady, []byte("ready\n"), 0o600); err != nil {
			return fmt.Errorf("write start-ready marker %q: %w", c.startReady, err)
		}
	}
	if c.start == "" {
		return nil
	}
	deadline := time.Now().Add(5 * time.Minute)
	for {
		if _, err := os.Stat(c.start); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("start marker %q timed out", c.start)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (c commonFlags) paths() ([]string, error) {
	if c.members == "" {
		return nil, errors.New("--members is required")
	}
	parts := strings.Split(c.members, ",")
	for i := range parts {
		parts[i] = filepath.Clean(strings.TrimSpace(parts[i]))
		if parts[i] == "" {
			return nil, errors.New("empty member path")
		}
	}
	return parts, nil
}

func (c commonFlags) options() (backend.ArrayOptions, error) {
	paths, err := c.paths()
	if err != nil {
		return backend.ArrayOptions{}, err
	}
	if c.id == "" || c.level == "" || c.temp == "" {
		return backend.ArrayOptions{}, errors.New("--id, --level and --temp are required")
	}
	if err := os.MkdirAll(c.temp, 0o700); err != nil {
		return backend.ArrayOptions{}, err
	}
	o := backend.ArrayOptions{ID: c.id, Level: c.level, DataShards: c.data, ParityShards: c.parity, GroupSize: c.group, TempDir: c.temp}
	for i, path := range paths {
		info, statErr := os.Stat(path)
		var b backend.Backend
		if statErr == nil && info.IsDir() {
			local, openErr := backend.NewLocal(path)
			if openErr != nil {
				return backend.ArrayOptions{}, openErr
			}
			b = local
		} else {
			b = unavailableBackend{fmt.Errorf("member %d unavailable: %w", i, statErr)}
		}
		o.Members = append(o.Members, backend.ArrayMember{ID: fmt.Sprintf("member-%02d", i+1), Backend: b})
	}
	return o, nil
}

type unavailableBackend struct{ err error }

func (b unavailableBackend) Put(context.Context, string, io.Reader, int64) error { return b.err }
func (b unavailableBackend) PutImmutable(context.Context, string, io.Reader, int64) error {
	return b.err
}
func (b unavailableBackend) Get(context.Context, string) (io.ReadCloser, error) {
	return nil, b.err
}
func (b unavailableBackend) Stat(context.Context, string) (backend.Object, error) {
	return backend.Object{}, b.err
}
func (b unavailableBackend) Delete(context.Context, string) error { return b.err }
func (b unavailableBackend) List(context.Context, string) ([]backend.Object, error) {
	return nil, b.err
}
func (b unavailableBackend) AcquireOwner(context.Context, string) (backend.OwnerLease, error) {
	return backend.OwnerLease{}, b.err
}
func (b unavailableBackend) ReleaseOwner(context.Context, string, backend.OwnerLease) error {
	return b.err
}

type mutationGate struct {
	readyPath   string
	releasePath string
	once        sync.Once
}

func (g *mutationGate) enter() {
	if g == nil {
		return
	}
	g.once.Do(func() {
		if err := os.WriteFile(g.readyPath, []byte("ready\n"), 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "write gate-ready marker: %v\n", err)
			os.Exit(3)
		}
		deadline := time.Now().Add(5 * time.Minute)
		for {
			if _, err := os.Stat(g.releasePath); err == nil {
				return
			}
			if time.Now().After(deadline) {
				fmt.Fprintln(os.Stderr, "mutation gate timed out")
				os.Exit(4)
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

type recordPublicationGate struct {
	readyPath   string
	releasePath string
	once        sync.Once
}

func (g *recordPublicationGate) enter(primary bool) {
	if g == nil {
		return
	}
	if primary {
		g.once.Do(func() {
			if err := os.WriteFile(g.readyPath, []byte("ready\n"), 0o600); err != nil {
				fmt.Fprintf(os.Stderr, "write record-gate-ready marker: %v\n", err)
				os.Exit(3)
			}
		})
	}
	deadline := time.Now().Add(5 * time.Minute)
	for {
		if _, err := os.Stat(g.releasePath); err == nil {
			return
		}
		if time.Now().After(deadline) {
			fmt.Fprintln(os.Stderr, "record publication gate timed out")
			os.Exit(4)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type gatedLocal struct {
	inner         backend.Backend
	gate          *mutationGate
	recordGate    *recordPublicationGate
	recordPrimary bool
}

func (b *gatedLocal) maybeWait(key string) {
	if b.gate != nil && strings.Contains(key, "/parts/") {
		b.gate.enter()
	}
	if b.recordGate != nil && strings.HasPrefix(key, "cpfs-array/v1/objects/") {
		b.recordGate.enter(b.recordPrimary)
	}
}

func (b *gatedLocal) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	b.maybeWait(key)
	return b.inner.Put(ctx, key, r, size)
}

func (b *gatedLocal) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	b.maybeWait(key)
	putter, ok := b.inner.(backend.ImmutablePutter)
	if !ok {
		return backend.ErrNotSupported
	}
	return putter.PutImmutable(ctx, key, r, size)
}

func (b *gatedLocal) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return b.inner.Get(ctx, key)
}

func (b *gatedLocal) Stat(ctx context.Context, key string) (backend.Object, error) {
	return b.inner.Stat(ctx, key)
}

func (b *gatedLocal) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}

func (b *gatedLocal) List(ctx context.Context, prefix string) ([]backend.Object, error) {
	return b.inner.List(ctx, prefix)
}

func (b *gatedLocal) AcquireOwner(ctx context.Context, key string) (backend.OwnerLease, error) {
	owners, ok := b.inner.(backend.ImmutableOwnerStore)
	if !ok {
		return backend.OwnerLease{}, backend.ErrNotSupported
	}
	return owners.AcquireOwner(ctx, key)
}

func (b *gatedLocal) ReleaseOwner(ctx context.Context, key string, lease backend.OwnerLease) error {
	owners, ok := b.inner.(backend.ImmutableOwnerStore)
	if !ok {
		return backend.ErrNotSupported
	}
	return owners.ReleaseOwner(ctx, key, lease)
}

func (b *gatedLocal) InspectOwner(ctx context.Context, key string) (backend.OwnerMarker, error) {
	owners, ok := b.inner.(backend.ImmutableOwnerMaintenance)
	if !ok {
		return backend.OwnerMarker{}, backend.ErrNotSupported
	}
	return owners.InspectOwner(ctx, key)
}

func (b *gatedLocal) RemoveOwnerIfUnchanged(ctx context.Context, key string, marker backend.OwnerMarker) error {
	owners, ok := b.inner.(backend.ImmutableOwnerMaintenance)
	if !ok {
		return backend.ErrNotSupported
	}
	return owners.RemoveOwnerIfUnchanged(ctx, key, marker)
}

func openArray(ctx context.Context, c commonFlags, gate *mutationGate) (*backend.Array, error) {
	return openArrayGates(ctx, c, gate, nil)
}

func openArrayGates(ctx context.Context, c commonFlags, gate *mutationGate, recordGate *recordPublicationGate) (*backend.Array, error) {
	options, err := c.options()
	if err != nil {
		return nil, err
	}
	if gate != nil || recordGate != nil {
		for i := range options.Members {
			options.Members[i].Backend = &gatedLocal{
				inner: options.Members[i].Backend, gate: gate,
				recordGate: recordGate, recordPrimary: i == c.gateMember,
			}
		}
	}
	return backend.NewExistingArray(ctx, options)
}

func readPayload(path string) ([]byte, error) {
	if path == "" {
		return nil, errors.New("--payload is required")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func classify(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, backend.ErrArrayBusy):
		return "busy"
	case errors.Is(err, backend.ErrArrayUnavailable):
		return "unavailable"
	case errors.Is(err, backend.ErrOwnerLost):
		return "owner_lost"
	case errors.Is(err, backend.ErrNotFound):
		return "not_found"
	case errors.Is(err, backend.ErrExists):
		return "exists"
	default:
		return "error"
	}
}

func emit(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		fmt.Fprintf(os.Stderr, "encode JSON: %v\n", err)
		os.Exit(5)
	}
}

func arrayWidth(c commonFlags, n int) (int, int, error) {
	switch c.level {
	case "raid0":
		return 1, 0, nil
	case "raid1":
		return n, 0, nil
	case "raid5":
		return n, 1, nil
	case "raid6":
		return n, 2, nil
	case "raid10":
		return 2, 0, nil
	case "raid50":
		return c.group, 1, nil
	case "raid60":
		return c.group, 2, nil
	case "ec":
		return n, c.parity, nil
	default:
		return 0, 0, fmt.Errorf("unsupported level %q", c.level)
	}
}

func memberPlan(c commonFlags, key string) (map[string]any, error) {
	paths, err := c.paths()
	if err != nil {
		return nil, err
	}
	width, parity, err := arrayWidth(c, len(paths))
	if err != nil {
		return nil, err
	}
	if width < 1 || len(paths)%width != 0 {
		return nil, fmt.Errorf("invalid width %d for %d members", width, len(paths))
	}
	hash := sha256.Sum256([]byte(key))
	start := (int(binary.BigEndian.Uint64(hash[:8]) % uint64(len(paths)/width))) * width
	rotation := 0
	if parity > 0 {
		rotation = int(binary.BigEndian.Uint64(hash[8:16]) % uint64(width))
	}
	indices := make([]int, width)
	for i := range indices {
		indices[i] = start + (i+rotation)%width
	}
	return map[string]any{"key": key, "group_start": start, "indices": indices, "width": width}, nil
}

func cmdPlan(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("plan", flag.ContinueOnError)
	c.bind(fs)
	payload := fs.String("payload", "", "file containing one chunk of raw content")
	if err := fs.Parse(args); err != nil {
		return err
	}
	data, err := readPayload(*payload)
	if err != nil {
		return err
	}
	key, err := chunk.Key(chunk.Hash(data))
	if err != nil {
		return err
	}
	plan, err := memberPlan(c, key)
	if err != nil {
		return err
	}
	plan["operation"] = "plan"
	plan["payload_bytes"] = len(data)
	plan["payload_sha256"] = fmt.Sprintf("%x", sha256.Sum256(data))
	plan["raw_hash"] = chunk.Hash(data)
	plan["array_key"] = key
	plan["object_record_key"] = "cpfs-array/v1/objects/" + fmt.Sprintf("%x", sha256.Sum256([]byte(key)))
	emit(plan)
	return nil
}

func cmdInit(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	c.bind(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	options, err := c.options()
	if err != nil {
		return err
	}
	array, err := backend.NewArray(ctx, options)
	if err != nil {
		emit(map[string]any{"operation": "init", "ok": false, "class": classify(err), "error": err.Error()})
		return nil
	}
	_ = array
	emit(map[string]any{"operation": "init", "ok": true, "class": "ok", "array_id": c.id, "level": c.level, "members": len(options.Members)})
	return nil
}

func cmdTree(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("tree", flag.ContinueOnError)
	c.bind(fs)
	prefix := fs.String("prefix", "", "physical backend key prefix")
	out := fs.String("json-out", "", "optional report file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	paths, err := c.paths()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	result := map[string]any{"operation": "tree", "prefix": *prefix, "members": []any{}}
	members := make([]any, 0, len(paths))
	var totalFiles int
	var totalBytes int64
	var failures []string
	for index, path := range paths {
		member := map[string]any{"index": index, "path": path, "available": false, "objects": 0, "bytes": 0, "entries": []any{}}
		info, statErr := os.Stat(path)
		if statErr != nil || !info.IsDir() {
			member["error"] = errorText(statErr)
			if statErr == nil {
				member["error"] = "not a directory"
			}
			failures = append(failures, fmt.Sprintf("member-%02d unavailable", index+1))
			members = append(members, member)
			continue
		}
		local, openErr := backend.NewLocal(path)
		if openErr != nil {
			member["error"] = openErr.Error()
			failures = append(failures, fmt.Sprintf("member-%02d: %v", index+1, openErr))
			members = append(members, member)
			continue
		}
		objects, listErr := local.List(ctx, *prefix)
		if listErr != nil {
			member["error"] = listErr.Error()
			failures = append(failures, fmt.Sprintf("member-%02d list: %v", index+1, listErr))
			members = append(members, member)
			continue
		}
		sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
		entries := make([]any, 0, len(objects))
		var memberBytes int64
		for _, object := range objects {
			reader, getErr := local.Get(ctx, object.Key)
			if getErr != nil {
				failures = append(failures, fmt.Sprintf("member-%02d %s: %v", index+1, object.Key, getErr))
				continue
			}
			h := sha256.New()
			n, copyErr := io.Copy(h, reader)
			closeErr := reader.Close()
			if copyErr == nil {
				copyErr = closeErr
			}
			if copyErr != nil {
				failures = append(failures, fmt.Sprintf("member-%02d %s: %v", index+1, object.Key, copyErr))
				continue
			}
			memberBytes += n
			entries = append(entries, map[string]any{"key": object.Key, "size": n, "sha256": hex.EncodeToString(h.Sum(nil))})
		}
		member["available"] = true
		member["objects"] = len(entries)
		member["bytes"] = memberBytes
		member["entries"] = entries
		totalFiles += len(entries)
		totalBytes += memberBytes
		members = append(members, member)
	}
	result["members"] = members
	result["files"] = totalFiles
	result["bytes"] = totalBytes
	result["ok"] = len(failures) == 0
	result["failures"] = failures
	if *out != "" {
		return writeJSON(*out, result)
	}
	emit(result)
	return nil
}

func cmdLockInspect(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("lock-inspect", flag.ContinueOnError)
	c.bind(fs)
	key := fs.String("key", "", "logical array key")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *key == "" {
		return errors.New("--key is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	array, err := openArray(ctx, c, nil)
	if err != nil {
		emit(map[string]any{"operation": "lock-inspect", "key": *key, "ok": false, "class": classify(err), "error": err.Error()})
		return nil
	}
	info, err := array.InspectMutationLock(ctx, *key)
	result := map[string]any{"operation": "lock-inspect", "key": *key, "ok": err == nil, "class": classify(err), "error": errorText(err), "lock": info}
	emit(result)
	return nil
}

func cmdLockRemove(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("lock-remove", flag.ContinueOnError)
	c.bind(fs)
	key := fs.String("key", "", "logical array key")
	fingerprint := fs.String("fingerprint", "", "exact lock fingerprint from lock-inspect")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *key == "" || *fingerprint == "" {
		return errors.New("--key and --fingerprint are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	array, err := openArray(ctx, c, nil)
	if err != nil {
		emit(map[string]any{"operation": "lock-remove", "key": *key, "ok": false, "class": classify(err), "error": err.Error()})
		return nil
	}
	err = array.RemoveMutationLock(ctx, *key, *fingerprint)
	emit(map[string]any{"operation": "lock-remove", "key": *key, "ok": err == nil, "class": classify(err), "error": errorText(err)})
	return nil
}

func chunkCodec(name string) (codec.Codec, error) {
	return chunk.CPUCodec(name)
}

func cmdChunkPut(args []string, gated bool) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("chunk-put", flag.ContinueOnError)
	c.bind(fs)
	payloadPath := fs.String("payload", "", "raw chunk payload")
	codecName := fs.String("codec", "gzip", "raw/gzip/zstd/lz4/minlz")
	ready := fs.String("ready", "", "write this marker after lock acquisition and before part publication")
	release := fs.String("release", "", "wait for this marker before part publication")
	if err := fs.Parse(args); err != nil {
		return err
	}
	data, err := readPayload(*payloadPath)
	if err != nil {
		return err
	}
	cdc, err := chunkCodec(*codecName)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var gate *mutationGate
	if gated {
		if *ready == "" || *release == "" {
			return errors.New("--ready and --release are required for gated operations")
		}
		gate = &mutationGate{readyPath: *ready, releasePath: *release}
	}
	array, err := openArray(ctx, c, gate)
	if err != nil {
		emit(map[string]any{"operation": "chunk-put", "ok": false, "class": classify(err), "error": err.Error(), "pid": os.Getpid()})
		return nil
	}
	if err := c.waitStart(ctx); err != nil {
		return err
	}
	store := &chunk.Store{Backend: array, Codec: cdc, MaxAttempts: 2}
	ref, err := store.Put(ctx, data)
	key, keyErr := chunk.Key(chunk.Hash(data))
	result := map[string]any{
		"operation": "chunk-put", "ok": err == nil, "class": classify(err), "error": errorText(err),
		"pid": os.Getpid(), "raw_hash": chunk.Hash(data), "payload_bytes": len(data),
		"payload_sha256": fmt.Sprintf("%x", sha256.Sum256(data)), "requested_codec": *codecName,
		"array_key": key, "ref": ref,
	}
	if keyErr != nil {
		result["key_error"] = keyErr.Error()
	}
	emit(result)
	return nil
}

func cmdChunkGet(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("chunk-get", flag.ContinueOnError)
	c.bind(fs)
	hashValue := fs.String("hash", "", "raw-content chunk hash")
	rawSize := fs.Int64("raw-size", -1, "raw payload size")
	storedSize := fs.Int64("stored-size", -1, "stored representation size")
	codecName := fs.String("codec", "", "stored codec")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *hashValue == "" || *rawSize < 0 || *storedSize < 0 || *codecName == "" {
		return errors.New("--hash, --raw-size, --stored-size and --codec are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	array, err := openArray(ctx, c, nil)
	if err != nil {
		emit(map[string]any{"operation": "chunk-get", "ok": false, "class": classify(err), "error": err.Error(), "pid": os.Getpid()})
		return nil
	}
	base, err := chunkCodec("raw")
	if err != nil {
		return err
	}
	store := &chunk.Store{Backend: array, Codec: base}
	ref := chunk.Ref{Hash: *hashValue, RawSize: *rawSize, StoredSize: *storedSize, Codec: *codecName}
	h := sha256.New()
	out := &countingHashWriter{h: h}
	err = store.Get(ctx, ref, out)
	emit(map[string]any{
		"operation": "chunk-get", "ok": err == nil && out.n == *rawSize, "class": classify(err),
		"error": errorText(err), "pid": os.Getpid(), "bytes": out.n,
		"sha256": hex.EncodeToString(h.Sum(nil)), "expected_raw_size": *rawSize,
	})
	return nil
}

type countingHashWriter struct {
	h hash.Hash
	n int64
}

func (w *countingHashWriter) Write(p []byte) (int, error) {
	n, err := w.h.Write(p)
	w.n += int64(n)
	return n, err
}

func cmdMutation(args []string, op string, gated, recordGate bool) error {
	c := commonFlags{}
	fs := flag.NewFlagSet(op, flag.ContinueOnError)
	c.bind(fs)
	key := fs.String("key", "", "logical array key")
	payloadPath := fs.String("payload", "", "payload file for put")
	ready := fs.String("ready", "", "write this marker after lock acquisition and before part publication")
	release := fs.String("release", "", "wait for this marker before part publication")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *key == "" {
		return errors.New("--key is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var gate *mutationGate
	var objectGate *recordPublicationGate
	if gated {
		if *ready == "" || *release == "" {
			return errors.New("--ready and --release are required for gated operations")
		}
		if recordGate {
			if c.gateMember < 0 {
				return errors.New("--gate-member is required for record publication gates")
			}
			objectGate = &recordPublicationGate{readyPath: *ready, releasePath: *release}
		} else {
			gate = &mutationGate{readyPath: *ready, releasePath: *release}
		}
	}
	array, err := openArrayGates(ctx, c, gate, objectGate)
	if err != nil {
		emit(map[string]any{"operation": op, "ok": false, "class": classify(err), "error": err.Error()})
		return nil
	}
	var data []byte
	if op == "put" || op == "put-immutable" {
		data, err = readPayload(*payloadPath)
		if err != nil {
			return err
		}
	}
	if err := c.waitStart(ctx); err != nil {
		return err
	}
	if c.mutationStart != "" {
		if err := os.WriteFile(c.mutationStart, []byte("started\n"), 0o600); err != nil {
			return fmt.Errorf("write mutation-start marker %q: %w", c.mutationStart, err)
		}
	}
	switch op {
	case "put":
		err = array.Put(ctx, *key, bytes.NewReader(data), int64(len(data)))
	case "put-immutable":
		err = array.PutImmutable(ctx, *key, bytes.NewReader(data), int64(len(data)))
	case "repair":
		err = array.Repair(ctx, *key)
	case "delete":
		err = array.Delete(ctx, *key)
	default:
		return fmt.Errorf("unsupported mutation %q", op)
	}
	emit(map[string]any{"operation": op, "key": *key, "ok": err == nil, "class": classify(err), "error": errorText(err)})
	return nil
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func cmdGet(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	c.bind(fs)
	key := fs.String("key", "", "logical array key")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *key == "" {
		return errors.New("--key is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	array, err := openArray(ctx, c, nil)
	if err != nil {
		emit(map[string]any{"operation": "get", "key": *key, "ok": false, "class": classify(err), "error": err.Error()})
		return nil
	}
	reader, err := array.Get(ctx, *key)
	if err != nil {
		emit(map[string]any{"operation": "get", "key": *key, "ok": false, "class": classify(err), "error": err.Error()})
		return nil
	}
	h := sha256.New()
	n, copyErr := io.Copy(h, reader)
	closeErr := reader.Close()
	if copyErr == nil {
		copyErr = closeErr
	}
	emit(map[string]any{"operation": "get", "key": *key, "ok": copyErr == nil, "class": classify(copyErr), "error": errorText(copyErr), "bytes": n, "sha256": hex.EncodeToString(h.Sum(nil))})
	return nil
}

func cmdVerify(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	c.bind(fs)
	prefix := fs.String("prefix", "", "logical object prefix (empty means all)")
	out := fs.String("json-out", "", "optional report file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	result := map[string]any{"operation": "verify", "prefix": *prefix, "members": c.members}
	array, err := openArray(ctx, c, nil)
	if err != nil {
		result["ok"] = false
		result["class"] = classify(err)
		result["error"] = err.Error()
		if *out != "" {
			return writeJSON(*out, result)
		}
		emit(result)
		return nil
	}
	objects, err := array.List(ctx, *prefix)
	if err != nil {
		result["ok"] = false
		result["class"] = classify(err)
		result["error"] = err.Error()
		if *out != "" {
			return writeJSON(*out, result)
		}
		emit(result)
		return nil
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	entries := make([]map[string]any, 0, len(objects))
	var failures []string
	var total int64
	for _, object := range objects {
		reader, readErr := array.Get(ctx, object.Key)
		if readErr != nil {
			failures = append(failures, object.Key+": "+readErr.Error())
			continue
		}
		h := sha256.New()
		n, copyErr := io.Copy(h, reader)
		closeErr := reader.Close()
		if copyErr == nil {
			copyErr = closeErr
		}
		if copyErr != nil {
			failures = append(failures, object.Key+": "+copyErr.Error())
			continue
		}
		total += n
		entries = append(entries, map[string]any{"key": object.Key, "size": n, "sha256": hex.EncodeToString(h.Sum(nil))})
	}
	result["ok"] = len(failures) == 0
	result["objects"] = len(objects)
	result["verified"] = len(entries)
	result["bytes"] = total
	result["entries"] = entries
	result["failures"] = failures
	if *out != "" {
		return writeJSON(*out, result)
	}
	emit(result)
	return nil
}

// cmdAuthorizeRecord is a stop-the-world recovery helper, not a product
// write path. It copies one explicitly selected CPFSAO01 record to every
// member of the key's selected group so a later Array open can agree on the
// chosen representation. The caller must first stop every writer and verify
// that the selected record is the intended authoritative version.
func cmdAuthorizeRecord(args []string) error {
	c := commonFlags{}
	fs := flag.NewFlagSet("authorize-record", flag.ContinueOnError)
	c.bind(fs)
	key := fs.String("key", "", "logical array key")
	source := fs.Int("source-member", -1, "absolute member index containing the authoritative record")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *key == "" || *source < 0 {
		return errors.New("--key and --source-member are required")
	}
	plan, err := memberPlan(c, *key)
	if err != nil {
		return err
	}
	indices, ok := plan["indices"].([]int)
	if !ok {
		return errors.New("member plan has no selected indices")
	}
	options, err := c.options()
	if err != nil {
		return err
	}
	if *source >= len(options.Members) {
		return fmt.Errorf("--source-member %d outside %d members", *source, len(options.Members))
	}
	selected := false
	for _, index := range indices {
		if index == *source {
			selected = true
			break
		}
	}
	if !selected {
		return fmt.Errorf("--source-member %d is not selected for key %q", *source, *key)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	recordKey := "cpfs-array/v1/objects/" + fmt.Sprintf("%x", sha256.Sum256([]byte(*key)))
	reader, err := options.Members[*source].Backend.Get(ctx, recordKey)
	if err != nil {
		return fmt.Errorf("read source record: %w", err)
	}
	record, readErr := io.ReadAll(io.LimitReader(reader, 64<<10+1))
	closeErr := reader.Close()
	if readErr == nil {
		readErr = closeErr
	}
	if readErr != nil {
		return fmt.Errorf("read source record: %w", readErr)
	}
	if len(record) == 0 || len(record) > 64<<10 {
		return fmt.Errorf("source record size %d outside the supported limit", len(record))
	}
	for _, index := range indices {
		if err := options.Members[index].Backend.Put(ctx, recordKey, bytes.NewReader(record), int64(len(record))); err != nil {
			return fmt.Errorf("write member %d record: %w", index, err)
		}
	}
	emit(map[string]any{
		"operation": "authorize-record", "ok": true, "class": "ok",
		"key": *key, "record_key": recordKey, "source_member": *source,
		"members": indices, "bytes": len(record),
		"sha256": fmt.Sprintf("%x", sha256.Sum256(record)),
	})
	return nil
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o600)
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: array_evidence <plan|init|tree|seed|put|put-immutable|repair|delete|get|gated-put|gated-record-put|gated-record-delete|gated-put-immutable|gated-repair|lock-inspect|lock-remove|chunk-put|gated-chunk-put|chunk-get|verify|authorize-record> [flags]")
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "plan":
		err = cmdPlan(os.Args[2:])
	case "init":
		err = cmdInit(os.Args[2:])
	case "tree":
		err = cmdTree(os.Args[2:])
	case "lock-inspect":
		err = cmdLockInspect(os.Args[2:])
	case "lock-remove":
		err = cmdLockRemove(os.Args[2:])
	case "chunk-put":
		err = cmdChunkPut(os.Args[2:], false)
	case "gated-chunk-put":
		err = cmdChunkPut(os.Args[2:], true)
	case "chunk-get":
		err = cmdChunkGet(os.Args[2:])
	case "seed":
		err = cmdMutation(os.Args[2:], "put", false, false)
	case "put", "put-immutable", "repair", "delete":
		err = cmdMutation(os.Args[2:], os.Args[1], false, false)
	case "gated-put":
		err = cmdMutation(os.Args[2:], "put", true, false)
	case "gated-record-put":
		err = cmdMutation(os.Args[2:], "put", true, true)
	case "gated-record-delete":
		err = cmdMutation(os.Args[2:], "delete", true, true)
	case "gated-put-immutable":
		err = cmdMutation(os.Args[2:], "put-immutable", true, false)
	case "gated-repair":
		err = cmdMutation(os.Args[2:], "repair", true, false)
	case "get":
		err = cmdGet(os.Args[2:])
	case "verify":
		err = cmdVerify(os.Args[2:])
	case "authorize-record":
		err = cmdAuthorizeRecord(os.Args[2:])
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = strconv.IntSize
}
