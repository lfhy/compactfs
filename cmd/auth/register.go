// Package auth implements the cpfs auth command and owns its lifecycle.
package auth

import "github.com/lfhy/compactfs/conf"

// New constructs the command with the selected global gateway options.
func New(gateway conf.GatewayOptions) *Command { return &Command{gatewayOptions: gateway} }
