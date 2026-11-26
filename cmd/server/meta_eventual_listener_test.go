package server

import (
	"context"
	"errors"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
)

// The test owns the parent until all actual server Runs have joined. It never
// Accepts: stopped replicas can queue TCP connections, but cannot serve HTTP or
// acknowledge replication. Every Run exclusively owns a FileListener duplicate.
type metadataReplicaRetainedListener struct {
	parent   *net.TCPListener
	acquired chan net.Listener
}

func newMetadataReplicaRetainedListener(t *testing.T) *metadataReplicaRetainedListener {
	t.Helper()
	parent, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	owner := &metadataReplicaRetainedListener{parent: parent, acquired: make(chan net.Listener, 4)}
	// Register before any service cleanup, so Runs join before parent release.
	t.Cleanup(func() {
		if err := parent.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	})
	return owner
}
func (o *metadataReplicaRetainedListener) listen(network, address string) (net.Listener, error) {
	if network != "tcp" || address != o.parent.Addr().String() {
		return nil, errors.New("retained metadata replica listener identity mismatch")
	}
	file, err := o.parent.File()
	if err != nil {
		return nil, err
	}
	listener, listenErr := net.FileListener(file)
	closeErr := file.Close()
	if listenErr != nil || closeErr != nil {
		if listener != nil {
			closeErr = errors.Join(closeErr, listener.Close())
		}
		return nil, errors.Join(listenErr, closeErr)
	}
	o.acquired <- listener
	return listener, nil
}

func metadataReplicaAssertStorageReleased(t *testing.T, command *Command) {
	t.Helper()
	unlock, err := utils.LockState(command.storage.MetadataPath())
	if err != nil {
		t.Fatalf("joined replica retained writer lock: %v", err)
	}
	unlock()
	selection, err := command.storage.MetadataOptions()
	if err != nil {
		t.Fatal(err)
	}
	engine, err := meta.Open(selection)
	if err != nil {
		t.Fatalf("joined replica retained native engine: %v", err)
	}
	if err = engine.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataReplicaRetainedListenerRestartAndOwnership(t *testing.T) {
	command, cfg := metadataReplicaTestCommand(t)
	owner := newMetadataReplicaRetainedListener(t)
	address := owner.parent.Addr().String()
	command.listen = address
	command.metadataReplicaListen = owner.listen
	endpoint := "http://" + address
	readyTransport := &http.Transport{}
	readyClient := &http.Client{Transport: readyTransport, Timeout: time.Second}
	t.Cleanup(readyTransport.CloseIdleConnections)
	for round := 0; round < 2; round++ {
		service := startBackupService(t, (&MetadataReplicaServer{command: command, Identity: cfg}).Run)
		var child net.Listener
		select {
		case child = <-owner.acquired:
		case err := <-service.done:
			service.done <- err
			t.Fatalf("actual replica returned before acquiring retained listener: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("actual replica did not use listener factory")
		}
		eventualMetaRuntimeWaitHTTP(t, readyClient, endpoint+"/healthz", http.StatusOK)
		rpcConfig, err := command.eventual.RPCConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		rpcConfig.MaxMessageBytes = replica.EventualRPCMessageBytes
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		rpc, err := cluster.DialRPC(ctx, endpoint+"/v1/control", rpcConfig)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		home, err := command.eventual.HomeConfig(cfg)
		if err != nil {
			_ = rpc.Close()
			t.Fatal(err)
		}
		ctx, cancel = context.WithTimeout(context.Background(), time.Second)
		var status replica.EventualStatus
		err = rpc.Call(ctx, "eventual.status", replica.EventualHome{Domain: home.Domain, HomeIncarnation: home.HomeIncarnation, HomeEpoch: home.HomeEpoch}, &status)
		cancel()
		if err != nil {
			_ = rpc.Close()
			t.Fatal(err)
		}
		if status.ReplicaID != command.eventual.replicaID {
			t.Fatalf("actual authenticated replica identity=%q", status.ReplicaID)
		}
		service.stop(t)
		select {
		case <-rpc.Done():
		case <-time.After(time.Second):
			t.Fatal("joined replica retained accepted WebSocket")
		}
		_ = rpc.Close()
		// The actual server closes its duplicate, not the shared parent socket.
		_ = child.(*net.TCPListener).SetDeadline(time.Now().Add(100 * time.Millisecond))
		if conn, err := child.Accept(); !errors.Is(err, net.ErrClosed) {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatalf("joined replica retained child listener: %v", err)
		}
		if other, err := net.Listen("tcp", address); !errors.Is(err, syscall.EADDRINUSE) {
			if other != nil {
				_ = other.Close()
			}
			t.Fatalf("offline parent released reserved address: %v", err)
		}
		metadataReplicaAssertStorageReleased(t, command)
		transport := &http.Transport{DisableKeepAlives: true}
		client := &http.Client{Transport: transport, Timeout: 100 * time.Millisecond}
		response, err := client.Get(endpoint + "/healthz")
		transport.CloseIdleConnections()
		if response != nil {
			_ = response.Body.Close()
		}
		if err == nil {
			t.Fatal("offline parent socket produced an HTTP ACK")
		}
	}
	if err := owner.parent.Close(); err != nil {
		t.Fatal(err)
	}
	rebound, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("closed owner and joined children retained address: %v", err)
	}
	if err = rebound.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataReplicaNilListenerFactoryKeepsNetListen(t *testing.T) {
	command, cfg := metadataReplicaTestCommand(t)
	owner := newMetadataReplicaRetainedListener(t)
	command.listen = owner.parent.Addr().String()
	if command.metadataReplicaListen != nil {
		t.Fatal("fixture unexpectedly installed listener factory")
	}
	// With nil the original listener call must reject the occupied parent port.
	err := (&MetadataReplicaServer{command: command, Identity: cfg}).Run(context.Background())
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("nil listener factory error=%v want original net.Listen EADDRINUSE", err)
	}
	metadataReplicaAssertStorageReleased(t, command)
}
