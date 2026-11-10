// Package cmd implements the compactfs command-line entry point.
package cmd

import (
	"errors"

	clustercli "github.com/lfhy/compactfs/cmd/cluster"
	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/cmd/storage"
	lfhflag "github.com/lfhy/flag"
)

// Main runs the CLI. Commands own their parsing and component lifecycles.
func Main(args []string) error {
	_, schema, err := storage.Flags("compactfs global gateway", false)
	if err != nil {
		return err
	}
	gateway, remaining, err := cmdconfig.PrepareGateway(args, schema)
	if err != nil {
		return err
	}
	root := lfhflag.NewFlagSet("compactfs", lfhflag.ContinueOnError)
	root.String("gw", cmdconfig.DefaultGatewayURL, "接入网关地址，可在命令前后指定；配置为 cluster.gw")
	for _, command := range storage.Commands(gateway) {
		root.RegisterCommand(command)
	}
	for _, command := range clustercli.Commands(gateway) {
		root.RegisterCommand(command)
	}
	root.AliasCmd("quota", "usage")
	root.AliasCmd("quota", "stats")
	root.AliasCmd("config", "cfg")
	root.AliasCmd("setup", "new")
	root.AliasCmd("setup", "mkfs")
	root.AliasCmd("umount", "unmount")
	if err := root.Run(remaining...); errors.Is(err, lfhflag.ErrHelp) {
		return nil
	} else {
		return err
	}
}
