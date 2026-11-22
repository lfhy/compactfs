// Command array_legacy_writer is a test-only writer compiled against a fixed
// legacy CompactFS revision. It wraps real Local members with a deterministic
// publication gate so a newer writer can commit between the legacy writer's
// record read and its commit-record publication.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
)

// buildRevision is injected with -ldflags -X by the verification script so the
// helper binary can prove which legacy revision it was compiled against.
var buildRevision = "unknown"

func recordKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return "cpfs-array/v1/objects/" + hex.EncodeToString(sum[:])
}

type publicationGate struct {
	ready   string
	release string
	once    sync.Once
}

func (g *publicationGate) enter() {
	g.once.Do(func() {
		if err := os.WriteFile(g.ready, []byte("ready-to-publish"), 0600); err != nil {
			fmt.Fprintf(os.Stderr, "write gate marker: %v\n", err)
			os.Exit(2)
		}
		deadline := time.Now().Add(60 * time.Second)
		for {
			if _, err := os.Stat(g.release); err == nil {
				return
			}
			if time.Now().After(deadline) {
				fmt.Fprintln(os.Stderr, "publication gate timed out")
				os.Exit(2)
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

type gatedBackend struct {
	backend.Backend
	gate   *publicationGate
	record string
}

func (b *gatedBackend) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if key == b.record {
		b.gate.enter()
	}
	return b.Backend.Put(ctx, key, r, size)
}

func (b *gatedBackend) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if key == b.record {
		b.gate.enter()
	}
	putter, ok := b.Backend.(backend.ImmutablePutter)
	if !ok {
		return backend.ErrNotSupported
	}
	return putter.PutImmutable(ctx, key, r, size)
}

func main() {
	showVersion := flag.Bool("version", false, "print the injected source revision")
	firstRoot := flag.String("root1", "", "first real Local member root")
	secondRoot := flag.String("root2", "", "second real Local member root")
	arrayID := flag.String("id", "", "array identity")
	key := flag.String("key", "", "logical object key")
	payload := flag.String("payload", "", "object payload")
	gatePath := flag.String("gate", "", "marker written before commit-record publication")
	releasePath := flag.String("release", "", "file that releases the publication gate")
	flag.Parse()
	if *showVersion {
		fmt.Println(buildRevision)
		return
	}
	if *firstRoot == "" || *secondRoot == "" || *arrayID == "" || *key == "" || *payload == "" || *gatePath == "" || *releasePath == "" {
		fmt.Fprintln(os.Stderr, "all flags are required")
		os.Exit(2)
	}
	first, err := backend.NewLocal(*firstRoot)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open first local member: %v\n", err)
		os.Exit(1)
	}
	second, err := backend.NewLocal(*secondRoot)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open second local member: %v\n", err)
		os.Exit(1)
	}
	gate := &publicationGate{ready: *gatePath, release: *releasePath}
	record := recordKey(*key)
	temp, err := os.MkdirTemp("", "compactfs-legacy-array-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temporary directory: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(temp)
	spool := filepath.Join(temp, "spool")
	if err := os.MkdirAll(spool, 0700); err != nil {
		fmt.Fprintf(os.Stderr, "create spool directory: %v\n", err)
		os.Exit(1)
	}
	array, err := backend.NewArray(context.Background(), backend.ArrayOptions{
		ID:    *arrayID,
		Level: "raid1",
		Members: []backend.ArrayMember{
			{ID: "first", Backend: &gatedBackend{Backend: first, gate: gate, record: record}},
			{ID: "second", Backend: &gatedBackend{Backend: second, gate: gate, record: record}},
		},
		TempDir: spool,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "open legacy array: %v\n", err)
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := array.Put(ctx, *key, strings.NewReader(*payload), int64(len(*payload))); err != nil {
		if errors.Is(err, backend.ErrExists) {
			fmt.Fprintf(os.Stderr, "legacy writer unexpectedly reported ErrExists: %v\n", err)
		} else {
			fmt.Fprintf(os.Stderr, "legacy put: %v\n", err)
		}
		os.Exit(1)
	}
	fmt.Println("legacy-put-ok")
}
