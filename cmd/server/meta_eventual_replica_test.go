package server

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
)

const metadataReplicaTestSecret = "0123456789abcdef0123456789abcdef"

func metadataReplicaTestCommand(t *testing.T) (*Command, cluster.Config) {
	t.Helper()
	profile, flags, err := storage.Flags("metadata-replica-test", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--metadata", filepath.Join(t.TempDir(), "metadata"), "--metadata-engine", meta.EngineNative}); err != nil {
		t.Fatal(err)
	}
	options := parseEventualMetaOptions(t, "--meta-consistency=eventual", "--replica-only", "--replica-id=replica-copy", "--replica-timeout=1s")
	cfg := cluster.Config{Role: "meta", ClusterID: "replica-runtime-test", MetaNodeID: "meta", Incarnation: "home-incarnation", AuthEpoch: 7, ReplicaAccessKeyID: "home", ReplicaSecretAccessKey: metadataReplicaTestSecret, Identities: map[string]cluster.Identity{
		"home":   {Principal: "home-source", SecretAccessKey: metadataReplicaTestSecret, Roles: []string{"meta"}},
		"client": {Principal: "client", SecretAccessKey: metadataReplicaTestSecret, Roles: []string{"client"}},
	}}
	return &Command{storage: profile, eventual: options, listen: backupFreeAddress(t)}, cfg
}

func TestMetadataReplicaServerAuthenticatedStreamCancelAndReopen(t *testing.T) {
	command, cfg := metadataReplicaTestCommand(t)
	homeConfig, err := command.eventual.HomeConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	base, err := meta.Open(meta.Options{Path: filepath.Join(t.TempDir(), "home"), Engine: meta.EngineNative})
	if err != nil {
		t.Fatal(err)
	}
	home, err := replica.NewHomeEngine(context.Background(), base, homeConfig)
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	namespace, err := meta.OpenNamespace(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := namespace.Create(context.Background(), 1, "before", meta.KindFile, 0o640, 17, 23)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := namespace.RenameEntry(context.Background(), 1, "before", 1, "after"); err != nil {
		t.Fatal(err)
	}
	want := namespace.Snapshot()
	service := startBackupService(t, (&MetadataReplicaServer{command: command, Identity: cfg}).Run)
	endpoint := "http://" + command.listen
	// No Data process exists: readiness means the pinned replication endpoint
	// has opened, rather than advertising a file-serving or RF3 authority.
	backupWaitReady(t, endpoint)
	if unlock, err := utils.LockState(command.storage.MetadataPath()); err == nil {
		unlock()
		t.Fatal("running replica did not retain the metadata writer lock")
	}
	response, err := http.Get(endpoint + "/v1/files/anything")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("replica exposed file HTTP endpoint: status=%d", response.StatusCode)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: endpoint, ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, AccessKeyID: "client", SecretAccessKey: metadataReplicaTestSecret}); err == nil {
		_ = client.Close()
		t.Fatal("replica-only process accepted a file client")
	} else {
		var rpcError *cluster.RPCError
		if !errors.As(err, &rpcError) || rpcError.Code != cluster.CodePermissionDenied {
			t.Fatalf("unexpected file-client denial: %v", err)
		}
	}
	rpcConfig, err := command.eventual.RPCConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rpcConfig.MaxMessageBytes = replica.EventualRPCMessageBytes
	client, err := cluster.DialRPC(ctx, endpoint+"/v1/control", rpcConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var initial replica.EventualStatus
	stream := replica.EventualHome{Domain: homeConfig.Domain, HomeIncarnation: homeConfig.HomeIncarnation, HomeEpoch: homeConfig.HomeEpoch}
	if err := client.Call(ctx, "eventual.status", stream, &initial); err != nil || initial.Sequence != 0 || initial.ReplicaID != command.eventual.replicaID {
		t.Fatalf("initial pinned status=%+v error=%v", initial, err)
	}
	outbox, err := meta.NewOutbox(home.Base(), homeConfig.Domain)
	if err != nil {
		t.Fatal(err)
	}
	sender, err := replica.NewEventualSender(replica.EventualSenderConfig{Outbox: outbox, Home: homeConfig, ReplicaID: command.eventual.replicaID, Endpoint: endpoint, RPC: rpcConfig, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	if err := sender.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	var applied replica.EventualStatus
	state, err := outbox.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Call(ctx, "eventual.status", stream, &applied); err != nil || applied.Sequence != state.Head || applied.Sequence == 0 {
		t.Fatalf("applied status=%+v source=%+v error=%v", applied, state, err)
	}
	service.stop(t)
	select {
	case <-client.Done():
	case <-time.After(time.Second):
		t.Fatal("replica shutdown retained an upgraded WebSocket")
	}
	unlock, err := utils.LockState(command.storage.MetadataPath())
	if err != nil {
		t.Fatalf("replica shutdown retained writer lock: %v", err)
	}
	defer unlock()
	selection, err := command.storage.MetadataOptions()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := meta.Open(selection)
	if err != nil {
		t.Fatalf("replica shutdown retained native engine: %v", err)
	}
	defer reopened.Close()
	position, err := meta.ReadMutationPosition(ctx, reopened, homeConfig.Domain)
	if err != nil || position.Sequence != state.Head || position.HomeIncarnation != homeConfig.HomeIncarnation || position.HomeEpoch != homeConfig.HomeEpoch {
		t.Fatalf("reopened replica position=%+v error=%v", position, err)
	}
	copyNamespace, err := meta.OpenNamespace(ctx, reopened)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(copyNamespace.Snapshot(), want) {
		t.Fatal("reopened replica differs from the Home namespace")
	}
	if copied, err := copyNamespace.Lookup(1, "after"); err != nil || copied.Inode != entry.Inode {
		t.Fatalf("replica lost renamed inode: %+v %v", copied, err)
	}
}

func TestMetadataReplicaServerStartupFailureReleasesStorageAndPinsGeneration(t *testing.T) {
	command, cfg := metadataReplicaTestCommand(t)
	listener, err := net.Listen("tcp", command.listen)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := (&MetadataReplicaServer{command: command, Identity: cfg}).Run(context.Background()); err == nil {
		t.Fatal("replica unexpectedly bound an occupied listener")
	}
	unlock, err := utils.LockState(command.storage.MetadataPath())
	if err != nil {
		t.Fatalf("failed startup retained writer lock: %v", err)
	}
	unlock()
	selection, err := command.storage.MetadataOptions()
	if err != nil {
		t.Fatal(err)
	}
	base, err := meta.Open(selection)
	if err != nil {
		t.Fatalf("failed startup retained native engine: %v", err)
	}
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.AuthEpoch++
	if err := (&MetadataReplicaServer{command: command, Identity: cfg}).Run(context.Background()); !errors.Is(err, meta.ErrHomeEpoch) {
		t.Fatalf("replica silently changed its pinned Home epoch: %v", err)
	}
	unlock, err = utils.LockState(command.storage.MetadataPath())
	if err != nil {
		t.Fatalf("rejected epoch retained writer lock: %v", err)
	}
	unlock()
}

func TestMetadataReplicaServerGatewayFollowerFixedRoute(t *testing.T) {
	for _, activation := range []string{"explicit-gateway", "external-auth"} {
		t.Run(activation, func(t *testing.T) {
			command, cfg := metadataReplicaTestCommand(t)
			// Keep the replica endpoint owned while the Gateway and actual Run
			// start. A released ephemeral port may be taken by either listener.
			listener := newMetadataReplicaRetainedListener(t)
			command.listen = listener.parent.Addr().String()
			command.metadataReplicaListen = listener.listen
			cfg.ReplicaID, cfg.AuthorityRole, cfg.Region = "home-source", "leader", "west"
			gatewayHTTP := httptest.NewUnstartedServer(nil)
			gateway, err := clustergateway.New(clustergateway.Config{Advertise: "http://" + gatewayHTTP.Listener.Addr().String(), ClusterID: cfg.ClusterID, Key: "replica-mesh"})
			if err != nil {
				t.Fatal(err)
			}
			gatewayHTTP.Config.Handler = gateway
			gatewayHTTP.Start()
			t.Cleanup(func() { gatewayHTTP.Close(); _ = gateway.Close() })
			command.gatewayOptions = conf.GatewayOptions{Gateway: gatewayHTTP.URL, Explicit: activation == "explicit-gateway"}
			command.externalAuth = activation == "external-auth"
			command.gatewayKey = "replica-mesh"
			command.advertise = "http://" + command.listen
			service := startBackupService(t, (&MetadataReplicaServer{command: command, Identity: cfg}).Run)
			backupWaitReady(t, command.advertise)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				state := gateway.State()
				if len(state.Services) != 0 {
					registered := state.Services[0]
					if len(state.Services) != 1 || registered.ID != command.eventual.replicaID || registered.ID == cfg.ReplicaID || registered.Kind != "meta" || registered.Role != "follower" || registered.Epoch != cfg.AuthEpoch || registered.Region != cfg.Region || registered.Endpoint != command.advertise {
						t.Fatalf("incorrect replica registration: %+v", state.Services)
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("replica did not register its fixed Gateway service")
				case <-ticker.C:
				}
			}
			route, err := clustergateway.ServiceEndpoint(gatewayHTTP.URL, "meta", command.eventual.replicaID)
			if err != nil {
				t.Fatal(err)
			}
			rpcConfig, err := command.eventual.RPCConfig(cfg)
			if err != nil {
				t.Fatal(err)
			}
			client, err := cluster.DialRPC(ctx, route+"/v1/control", rpcConfig)
			if err != nil {
				t.Fatalf("fixed Gateway route rejected authenticated replication: %v", err)
			}
			defer client.Close()
			home, err := command.eventual.HomeConfig(cfg)
			if err != nil {
				t.Fatal(err)
			}
			var status replica.EventualStatus
			if err := client.Call(ctx, "eventual.status", replica.EventualHome{Domain: home.Domain, HomeIncarnation: home.HomeIncarnation, HomeEpoch: home.HomeEpoch}, &status); err != nil || status.ReplicaID != command.eventual.replicaID || status.Sequence != 0 || status.HomeEpoch != home.HomeEpoch {
				t.Fatalf("signed status through fixed Gateway route=%+v error=%v", status, err)
			}
			response, err := http.Get(gatewayHTTP.URL + "/v1/control")
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("default Meta route selected replication-only follower: status=%d", response.StatusCode)
			}
			service.stop(t)
			select {
			case <-client.Done():
			case <-ctx.Done():
				t.Fatal("replica shutdown retained Gateway WebSocket")
			}
		})
	}
}

func TestMetadataReplicaServerAdvertiseFailureClosesListenerAndStorage(t *testing.T) {
	command, cfg := metadataReplicaTestCommand(t)
	command.gatewayOptions.Explicit = true
	command.advertise = "ftp://invalid.test"
	if err := (&MetadataReplicaServer{command: command, Identity: cfg}).Run(context.Background()); err == nil {
		t.Fatal("replica accepted invalid Gateway advertise address")
	}
	listener, err := net.Listen("tcp", command.listen)
	if err != nil {
		t.Fatalf("advertise failure retained raw listener: %v", err)
	}
	_ = listener.Close()
	unlock, err := utils.LockState(command.storage.MetadataPath())
	if err != nil {
		t.Fatalf("advertise failure retained writer lock: %v", err)
	}
	unlock()
	selection, err := command.storage.MetadataOptions()
	if err != nil {
		t.Fatal(err)
	}
	base, err := meta.Open(selection)
	if err != nil {
		t.Fatalf("advertise failure retained native engine: %v", err)
	}
	_ = base.Close()
}
