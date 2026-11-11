package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func spdkArrayConfig(t *testing.T) (ArrayConfig, []*spdkTestServer) {
	t.Helper()
	config := ArrayConfig{ID: "spdk-array", Level: "raid0", TempDir: t.TempDir()}
	var servers []*spdkTestServer
	for i := range 2 {
		s := newSPDKTestServer(t)
		s.mu.Lock()
		s.identity = fmt.Sprintf("spdk-v1:array-member-%d", i)
		s.mu.Unlock()
		servers = append(servers, s)
		config.Members = append(config.Members, MemberConfig{ID: fmt.Sprint(i), Type: "spdk", SPDK: SPDKConfig{Socket: s.socket, MaxConns: 2, ExpectedIdentity: s.identity}})
	}
	return config, servers
}

func waitSPDKArrayClosed(t *testing.T, servers []*spdkTestServer) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		active := 0
		for _, s := range servers {
			s.mu.Lock()
			active += len(s.conns)
			s.mu.Unlock()
		}
		if active == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Array left %d SPDK connections open", active)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestArrayConfigSPDKRoundTripAndOwnedClose(t *testing.T) {
	ctx := context.Background()
	config, servers := spdkArrayConfig(t)
	a, err := config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	payload := bytes.Repeat([]byte("same Array spool and checksum over SPDK leaves"), 1000)
	for i := range 12 {
		key := fmt.Sprintf("chunks/%d", i)
		if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		if got := readArray(t, a, key); !bytes.Equal(got, payload) {
			t.Fatal("SPDK Array data mismatch")
		}
	}
	if err := a.PutImmutable(ctx, "chunks/0", bytes.NewReader(nil), 0); !errors.Is(err, ErrExists) {
		t.Fatalf("immutable conflict: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for _, member := range a.options.Members {
		if _, err := member.Backend.Stat(ctx, arrayPrefix+"superblock"); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("owned member remained usable: %v", err)
		}
	}
	waitSPDKArrayClosed(t, servers)
	files, err := os.ReadDir(config.TempDir)
	if err != nil || len(files) != 0 {
		t.Fatalf("spool ownership: files=%v err=%v", files, err)
	}
}

func TestArrayConfigSPDKOpenFailureClosesClientsBeforePublication(t *testing.T) {
	for _, failure := range []string{"duplicate identity", "pinned identity", "nonempty namespace"} {
		t.Run(failure, func(t *testing.T) {
			config, servers := spdkArrayConfig(t)
			switch failure {
			case "duplicate identity":
				config.Members[1].SPDK.ExpectedIdentity = ""
				servers[1].mu.Lock()
				servers[1].identity = servers[0].identity
				servers[1].mu.Unlock()
			case "pinned identity":
				config.Members[1].SPDK.ExpectedIdentity = "spdk-v1:wrong-store"
			case "nonempty namespace":
				servers[1].seed("foreign-object", []byte("must survive"))
			}
			if array, err := config.Open(context.Background()); err == nil {
				_ = array.Close()
				t.Fatal("accepted invalid SPDK member")
			}
			waitSPDKArrayClosed(t, servers)
			for _, s := range servers {
				s.mu.Lock()
				_, published := s.objects[arrayPrefix+"superblock"]
				s.mu.Unlock()
				if published {
					t.Fatal("failed open published an Array superblock")
				}
			}
		})
	}
}

func TestNewArrayDoesNotCloseBorrowedSPDKMembers(t *testing.T) {
	config, servers := spdkArrayConfig(t)
	options := config.options()
	for i, s := range servers {
		options.Members[i].Backend = s.backend(t, 2)
	}
	a, err := NewArray(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for _, m := range options.Members {
		if _, err := m.Backend.Stat(context.Background(), arrayPrefix+"superblock"); err != nil {
			t.Fatalf("Array closed borrowed SPDK client: %v", err)
		}
	}
}

func TestArrayConfigSPDKUnavailableMemberAllowsDegradedRead(t *testing.T) {
	ctx := context.Background()
	config, servers := spdkArrayConfig(t)
	config.Level = "raid1"
	a, err := config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("confirmed mirror survives unavailable socket")
	if err := a.PutImmutable(ctx, "chunks/object", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	config.Members[1].SPDK.Socket = filepath.Join(t.TempDir(), "unavailable.sock")
	a, err = config.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := readArray(t, a, "chunks/object"); !bytes.Equal(got, payload) {
		t.Fatal("degraded mirror data mismatch")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	waitSPDKArrayClosed(t, servers)
	config.Members[1].SPDK.Socket = servers[1].socket
	config.Members[1].SPDK.ExpectedIdentity = "spdk-v1:wrong-store"
	if a, err := config.Open(ctx); !errors.Is(err, errSPDKIdentityMismatch) {
		if a != nil {
			_ = a.Close()
		}
		t.Fatalf("identity mismatch must be fatal for existing arrays: %v", err)
	}
	waitSPDKArrayClosed(t, servers)
}

func TestArrayConfigSPDKRejectsAliasesAndInvalidOptions(t *testing.T) {
	config, _ := spdkArrayConfig(t)
	alias := filepath.Join(t.TempDir(), "socket-alias")
	if err := os.Symlink(config.Members[0].SPDK.Socket, alias); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []SPDKConfig{
		{Socket: config.Members[0].SPDK.Socket},
		{Socket: alias},
		{Socket: "/tmp/independent.sock", ExpectedIdentity: config.Members[0].SPDK.ExpectedIdentity},
		{Socket: "relative.sock"},
		{Socket: "/tmp/independent.sock", MaxConns: -1},
		{Socket: "/tmp/independent.sock", MaxConns: 1025},
	} {
		config.Members[1].SPDK = invalid
		if err := config.Validate(); err == nil {
			t.Fatalf("accepted invalid member: %+v", invalid)
		}
	}
}
