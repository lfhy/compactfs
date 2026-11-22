//go:build ignore

// The weighted-cluster regression uses this owner-controlled helper to exercise
// the authenticated writerlease administration RPC without exposing test-only
// methods in the filesystem protocol.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

func run() error {
	action := flag.String("action", "", "list, revoke or fence")
	configPath := flag.String("cluster-config", "", "admin identity")
	endpoint := flag.String("endpoint", "", "Meta or Gateway URL")
	requestPath := flag.String("request", "", "optional JSON request")
	timeout := flag.Duration("timeout", 20*time.Second, "RPC deadline")
	flag.Parse()
	if *action != "list" && *action != "revoke" && *action != "fence" {
		return errors.New("action must be list, revoke or fence")
	}
	if *configPath == "" || *endpoint == "" || *timeout <= 0 {
		return errors.New("cluster config, endpoint and positive timeout are required")
	}
	cfg, err := cluster.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("writerlease administration requires admin credentials")
	}
	control, err := clusterruntime.ControlEndpoint(*endpoint)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	rpc, err := cluster.DialRPC(ctx, control, cfg.RPCConfig())
	if err != nil {
		return err
	}
	defer rpc.Close()
	method := writerlease.MethodList
	var request any = map[string]any{"limit": 256}
	var reply any
	switch *action {
	case "revoke":
		method = writerlease.MethodRevoke
		var value writerlease.RevokeRequest
		if err := decodeRequest(*requestPath, &value); err != nil {
			return err
		}
		request, reply = value, &writerlease.RevokeResult{}
	case "fence":
		method = writerlease.MethodFence
		var value writerlease.FenceRequest
		if err := decodeRequest(*requestPath, &value); err != nil {
			return err
		}
		request, reply = value, &writerlease.FenceResult{}
	default:
		var value map[string]any
		if *requestPath != "" {
			if err := decodeRequest(*requestPath, &value); err != nil {
				return err
			}
			request = value
		}
		reply = &writerlease.ListResult{}
	}
	if err := rpc.Call(ctx, method, request, reply); err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	return json.NewEncoder(os.Stdout).Encode(reply)
}

func decodeRequest(path string, value any) error {
	if path == "" {
		return errors.New("JSON request file is required")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("decode request: %w", err)
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
