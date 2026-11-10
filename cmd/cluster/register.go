// Package clustercli implements distributed commands and their runtime assembly.
package clustercli

import (
	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	lfhflag "github.com/lfhy/flag"
)

// Commands returns distributed commands, each owning its own flags and lifecycle.
func Commands(gateway cmdconfig.GatewayOptions) []lfhflag.Cmd {
	return []lfhflag.Cmd{&serverCommand{gatewayOptions: gateway}, &gwCommand{gatewayOptions: gateway}, &authCommand{gatewayOptions: gateway}}
}
