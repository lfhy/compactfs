// Package cmd implements the public CLI entry point and command registration.
package cmd

import (
	"errors"
	"github.com/lfhy/compactfs/cmd/array"
	"github.com/lfhy/compactfs/cmd/auth"
	"github.com/lfhy/compactfs/cmd/backup"
	"github.com/lfhy/compactfs/cmd/blk"
	"github.com/lfhy/compactfs/cmd/compact"
	"github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/cmd/format"
	"github.com/lfhy/compactfs/cmd/gw"
	"github.com/lfhy/compactfs/cmd/history"
	"github.com/lfhy/compactfs/cmd/log"
	"github.com/lfhy/compactfs/cmd/metadata"
	"github.com/lfhy/compactfs/cmd/mount"
	"github.com/lfhy/compactfs/cmd/quota"
	"github.com/lfhy/compactfs/cmd/rebuild"
	"github.com/lfhy/compactfs/cmd/server"
	"github.com/lfhy/compactfs/cmd/service"
	"github.com/lfhy/compactfs/cmd/setup"
	"github.com/lfhy/compactfs/cmd/stat"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/cmd/sync"
	"github.com/lfhy/compactfs/cmd/umount"
	"github.com/lfhy/compactfs/cmd/worker"
	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
)

func Main(args []string) error {
	_, schema, err := storage.MountFlags("compactfs global gateway", nil)
	if err != nil {
		return err
	}
	gateway, remaining, err := conf.PrepareGateway(args, schema)
	if err != nil {
		return err
	}
	root := lfhflag.NewFlagSet("compactfs", lfhflag.ContinueOnError)
	root.String("gw", conf.DefaultGatewayURL, "接入网关地址，可在命令前后指定；配置为 cluster.gw")
	root.RegisterCommand(mount.New(gateway))
	root.RegisterCommand(setup.New())
	root.RegisterCommand(service.New())
	root.RegisterCommand(umount.New())
	root.RegisterCommand(array.New())
	root.RegisterCommand(history.New())
	root.RegisterCommand(blk.New(gateway))
	root.RegisterCommand(worker.New())
	root.RegisterCommand(quota.New())
	root.RegisterCommand(format.New())
	root.RegisterCommand(backup.New())
	root.RegisterCommand(compact.New())
	root.RegisterCommand(rebuild.New())
	root.RegisterCommand(metadata.New())
	root.RegisterCommand(config.New())
	root.RegisterCommand(stat.New())
	root.RegisterCommand(log.New())
	root.RegisterCommand(synccli.New())
	root.RegisterCommand(server.New(gateway))
	root.RegisterCommand(gw.New(gateway))
	root.RegisterCommand(auth.New(gateway))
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
