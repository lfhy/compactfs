//go:build linux

package hashicorpraft

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"
)

func TestAllVoterRequiredCapabilitiesBarrierTLS(t *testing.T) {
	base := []Capability{{Name: "authority-engine", Version: 1}, {Name: "authority-fence", Version: 1}}
	extended := append(cloneCapabilities(base), Capability{Name: "authority-fence-cross-engine", Version: 1})
	for _, tc := range []struct {
		name          string
		advertised    [][]Capability
		wantBase      bool
		malformedWire bool
	}{
		{"additional advertisements", [][]Capability{extended, extended, extended}, true, false},
		{"mixed old new advertisements", [][]Capability{extended, base, base}, true, false},
		{"missing remote capability", [][]Capability{base, base, nil}, false, false},
		{"wrong remote version", [][]Capability{base, base, {{Name: "authority-engine", Version: 2}, {Name: "authority-fence", Version: 1}}}, false, false},
		{"duplicate remote name", [][]Capability{base, base, {base[0], base[0], base[1]}}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			ca := newTestAuthority(t)
			ids := []string{"cap-0", "cap-1", "cap-2"}
			listeners := []*net.TCPListener{transportFactoryListener(t), transportFactoryListener(t), transportFactoryListener(t)}
			members := make([]Member, len(ids))
			certificates := make([]tls.Certificate, len(ids))
			pins := make(map[string]string, len(ids))
			for i, id := range ids {
				certificates[i], pins[id] = ca.issue(t, id)
				members[i] = Member{ID: id, Address: listeners[i].Addr().String()}
			}
			nodes := make([]*Node, len(ids))
			for i, id := range ids {
				index := i
				secure := secureConfig(t, ca, certificates[i], pins)
				secure.Listen = func(string, string) (net.Listener, error) { return listeners[index], nil }
				capabilities := tc.advertised[i]
				if tc.malformedWire && i == 2 {
					capabilities = base
				}
				node, err := Open(Options{Dir: t.TempDir(), ClusterID: "cap-cluster", NodeID: id, PeerNodeID: "raft:cap-cluster",
					Incarnation: "cap-incarnation", Epoch: 4, GroupID: "cap-group", Generation: 3, Bind: members[i].Address, Members: members,
					SecureTransport: secure, Capabilities: capabilities, HeartbeatTimeout: 100 * time.Millisecond, ElectionTimeout: 100 * time.Millisecond,
					LeaderLease: 50 * time.Millisecond, Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				nodes[i] = node
				t.Cleanup(func() { _ = node.Close() })
				// Inject a malformed peer advertisement before transport startup;
				// ordinary production Open still rejects duplicate configuration.
				if tc.malformedWire && i == 2 {
					node.opts.Capabilities = cloneCapabilities(tc.advertised[i])
				}
				if err := node.Start(ctx, bootstrapTestHooks()); err != nil {
					t.Fatal(err)
				}
			}
			var leader *Node
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) && leader == nil {
				for _, node := range nodes {
					if node.Status().State == "Leader" {
						leader = node
						break
					}
				}
				if leader == nil {
					time.Sleep(10 * time.Millisecond)
				}
			}
			if leader == nil {
				t.Fatal("real mTLS voters did not elect")
			}
			if err := leader.ReadBarrier(ctx); err != nil {
				t.Fatal(err)
			}
			term := leader.Status().Term
			err := leader.AllVoterRequiredCapabilitiesBarrier(ctx, term, base)
			if tc.wantBase && err != nil {
				t.Fatalf("required base rejected: %v", err)
			}
			if !tc.wantBase && !errors.Is(err, ErrCapabilityMismatch) {
				t.Fatalf("invalid advertisement accepted: %v", err)
			}
			if err := leader.AllVoterCapabilityBarrier(ctx, term, base); !errors.Is(err, ErrCapabilityMismatch) {
				t.Fatalf("exact API changed: %v", err)
			}
			if tc.name == "mixed old new advertisements" {
				if err := leader.AllVoterRequiredCapabilitiesBarrier(ctx, term, extended); !errors.Is(err, ErrCapabilityMismatch) {
					t.Fatalf("missing new capability accepted: %v", err)
				}
			}
			if tc.wantBase {
				for _, invalid := range [][]Capability{nil, {base[0], base[0]}, {{Name: base[0].Name, Version: 0}}} {
					if err := leader.AllVoterRequiredCapabilitiesBarrier(ctx, term, invalid); !errors.Is(err, ErrCapabilityMismatch) {
						t.Fatalf("invalid requirement accepted: %v", err)
					}
				}
			}
		})
	}
}
