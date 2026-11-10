package storage

import (
	"path/filepath"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
)

func applyGatewayToStorage(opts *Profile, gateway cmdconfig.GatewayOptions, explicitServer bool) {
	if gateway.Gateway == "" || opts.remoteServer != "" && (!gateway.FromCLI || explicitServer) || opts.remoteCredentials == "" && !gateway.Explicit {
		return
	}
	opts.remoteServer = gateway.Gateway
	if opts.remoteCredentials == "" {
		if config, err := cmdconfig.DefaultPath(); err == nil {
			opts.remoteCredentials = filepath.Join(filepath.Dir(config), "cluster", "client.json")
		}
	}
}
