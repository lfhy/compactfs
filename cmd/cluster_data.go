package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterdata"
)

type dataStorageIdentity struct {
	ClusterID   string `json:"cluster_id"`
	NodeID      string `json:"node_id"`
	Incarnation string `json:"storage_incarnation"`
}

func openDataIdentity(directory string, cfg cluster.Config) (string, error) {
	path := filepath.Join(directory, "storage-identity.json")
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		incarnation, err := cluster.NewSecret()
		if err != nil {
			return "", err
		}
		identity := dataStorageIdentity{cfg.ClusterID, cfg.NodeID, incarnation}
		body, err = json.Marshal(identity)
		if err != nil {
			return "", err
		}
		if err = writeNewConfig(path, body); err != nil {
			return "", err
		}
		return incarnation, nil
	}
	if err != nil {
		return "", err
	}
	var identity dataStorageIdentity
	if err := json.Unmarshal(body, &identity); err != nil {
		return "", err
	}
	if identity.ClusterID != cfg.ClusterID || identity.NodeID != cfg.NodeID || identity.Incarnation == "" {
		return "", errors.New("Data storage identity does not match role config")
	}
	return identity.Incarnation, nil
}
func (c *serverCommand) runData(ctx context.Context, cfg cluster.Config) error {
	directory := expandUser(c.directory)
	if directory == "" {
		directory = filepath.Join(filepath.Dir(expandUser(c.config)), cfg.NodeID+"-data")
	}
	directory, err := filepath.Abs(directory)
	if err != nil {
		return err
	}
	unlock, err := lockStorageState(filepath.Join(directory, "data-state"))
	if err != nil {
		return err
	}
	defer unlock()
	incarnation, err := openDataIdentity(directory, cfg)
	if err != nil {
		return err
	}
	objects, err := backend.NewLocal(filepath.Join(directory, "objects"))
	if err != nil {
		return err
	}
	gate, err := cluster.OpenPersistentGate(filepath.Join(directory, "authority-gate.json"), cfg)
	if err != nil {
		return err
	}
	revocations, err := cluster.OpenRevocationGate(filepath.Join(directory, "revocations.db"), gate)
	if err != nil {
		return err
	}
	var leaseExpires atomic.Int64
	data, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: cfg.NodeID, StorageIncarnation: incarnation, Backend: objects, RequestTimeout: c.dataRequestTimeout, MaintenancePath: filepath.Join(directory, "inventory.db"), Guard: func(ctx context.Context, fn func() error) error {
		return gate.Guard(ctx, func() error { return revocations.Guard(ctx, fn) })
	}, StagingDir: filepath.Join(directory, "staging"), Authorize: func(r *http.Request, op clusterdata.Operation, t clusterdata.Transfer) error {
		if time.Now().UnixNano() >= leaseExpires.Load() {
			return cluster.Error(cluster.CodeUnavailable, "node lease expired")
		}
		if err := verifyDataRequest(gate.Authority(), r, op, t); err != nil {
			return err
		}
		claims, _, err := gate.Authority().VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), cfg.NodeID)
		if err != nil {
			return err
		}
		return revocations.Check(claims.Grant)
	}, SignReceipt: func(r clusterdata.Receipt) (string, error) {
		return cluster.SignReceipt(cfg.OwnKeys.ReceiptKey, receiptBytes(r)), nil
	}, SignResponse: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer, h http.Header) error {
		return signDataResponse(gate.Authority())(r, op, tr, h)
	}})
	if err != nil {
		return err
	}
	defer data.Close()
	listener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	advertise := c.advertise
	if advertise == "" {
		host, _, err := net.SplitHostPort(listener.Addr().String())
		if err != nil {
			return err
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
			return errors.New("wildcard listener requires --advertise with its reachable address")
		}
		advertise = "http://" + listener.Addr().String()
	}
	advertise, err = clusterBaseURL(advertise, false)
	if err != nil {
		return err
	}
	registration := cluster.NodeRegistration{NodeID: cfg.NodeID, StorageIncarnation: incarnation, Endpoints: []string{advertise}}
	if err = refreshDataCapacity(directory, &registration, c.dataWeight, c.dataDraining); err != nil {
		return err
	}
	registration.Capabilities = append(registration.Capabilities, namespaceCapability)
	for _, capability := range strings.Split(c.capabilities, ",") {
		if capability = strings.TrimSpace(capability); capability != "" {
			registration.Capabilities = append(registration.Capabilities, capability)
		}
	}
	if c.publicDomain != "" {
		public, err := clusterBaseURL(c.publicDomain, true)
		if err != nil {
			return err
		}
		registration.PublicEndpoints = []string{public}
	}
	stopGateway := c.registerNodeGateway(ctx, cfg, "data", advertise)
	defer stopGateway()
	mux := http.NewServeMux()
	mux.Handle("/v1/authority/gate", gate)
	mux.Handle("/v1/authority/revocations", revocations)
	mux.Handle("/v1/data/", data)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if time.Now().UnixNano() >= leaseExpires.Load() {
			http.Error(w, "node not registered", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	server := newClusterHTTPServer(ctx, mux)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	registrationCtx, stopRegistration := context.WithCancel(ctx)
	registrationDone := make(chan struct{})
	go func() {
		defer close(registrationDone)
		c.registerData(registrationCtx, cfg, registration, &leaseExpires, gate)
	}()
	fmt.Fprintf(os.Stderr, "compactfs data node=%s listen=%s advertise=%s storage=%s\n", cfg.NodeID, listener.Addr(), advertise, directory)
	select {
	case err = <-done:
	case <-ctx.Done():
		err = nil
	}
	server.beginClose()
	stopRegistration()
	<-registrationDone
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(err, server.Shutdown(shutdown))
}
func (c *serverCommand) registerData(ctx context.Context, cfg cluster.Config, registration cluster.NodeRegistration, leaseExpires *atomic.Int64, gate *cluster.PersistentGate) {
	base := cfg.MetaServer
	if c.metaServer != "" {
		base = c.metaServer
	}
	base, err := clusterBaseURL(base, false)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	endpoint := base + "/v1/control"
	for ctx.Err() == nil {
		client, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
		if err == nil {
			method := "node.register"
			for ctx.Err() == nil {
				if c.action == "data" {
					directory := expandUser(c.directory)
					if directory == "" {
						directory = filepath.Join(filepath.Dir(expandUser(c.config)), cfg.NodeID+"-data")
					}
					if err = refreshDataCapacity(directory, &registration, c.dataWeight, c.dataDraining); err != nil {
						fmt.Fprintln(os.Stderr, err)
						break
					}
				}
				gateState := gate.State()
				registration.AuthorityEpoch = gateState.Epoch
				registration.AuthorityIncarnation = gateState.Incarnation
				callCtx, cancel := context.WithTimeout(ctx, c.heartbeat)
				var reply cluster.NodeRegistration
				err = client.Call(callCtx, method, registration, &reply)
				cancel()
				if err != nil {
					break
				}
				leaseExpires.Store(reply.Expires.UnixNano())
				method = "node.heartbeat"
				timer := time.NewTimer(c.heartbeat)
				select {
				case <-ctx.Done():
					timer.Stop()
				case <-client.Done():
					timer.Stop()
					err = errors.New("registration connection closed")
				case <-timer.C:
				}
				if err != nil {
					break
				}
			}
			_ = client.Close()
		}
		if ctx.Err() != nil {
			return
		}
		fmt.Fprintf(os.Stderr, "compactfs data node=%s registration retry: %v\n", cfg.NodeID, err)
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
