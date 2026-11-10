// Package clustercli implements distributed commands and their runtime assembly.
package clustercli

import (
	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
)

// Commands returns distributed commands, each owning its own flags and lifecycle.
func Commands(gateway conf.GatewayOptions) []lfhflag.Cmd {
	return []lfhflag.Cmd{&serverCommand{gatewayOptions: gateway}, &gwCommand{gatewayOptions: gateway}, &authCommand{gatewayOptions: gateway}}
}
