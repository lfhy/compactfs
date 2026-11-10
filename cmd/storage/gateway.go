package storage

import (
	"path/filepath"

	"github.com/lfhy/compactfs/conf"
)

func applyGatewayToStorage(opts *Profile, gateway conf.GatewayOptions, explicitServer bool) {
	if gateway.Gateway == "" || opts.remoteServer != "" && (!gateway.FromCLI || explicitServer) || opts.remoteCredentials == "" && !gateway.Explicit {
		return
	}
	opts.remoteServer = gateway.Gateway
	if opts.remoteCredentials == "" {
		if config, err := conf.DefaultPath(); err == nil {
			opts.remoteCredentials = filepath.Join(filepath.Dir(config), "cluster", "client.json")
		}
	}
}
