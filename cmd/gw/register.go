// Package gw implements the cpfs gw command and owns its lifecycle.
package gw

import "github.com/lfhy/compactfs/conf"

// New constructs the command with the selected global gateway options.
func New(gateway conf.GatewayOptions) *Command { return &Command{gatewayOptions: gateway} }
