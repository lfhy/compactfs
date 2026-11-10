package mount

import "github.com/lfhy/compactfs/conf"

// New constructs the command without parsing arguments or acquiring resources.
func New(gateway conf.GatewayOptions) *Command { return &Command{gatewayOptions: gateway} }
