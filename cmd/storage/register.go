// Package storage implements local volume commands and shared CLI storage assembly.
package storage

import (
	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	lfhflag "github.com/lfhy/flag"
)

// Commands returns local commands in their established help order.
func Commands(gateway cmdconfig.GatewayOptions) []lfhflag.Cmd {
	return []lfhflag.Cmd{
		&mountCommand{gatewayOptions: gateway}, &setupCommand{}, &serviceCommand{}, &unmountCommand{}, &arrayCommand{}, &historyCommand{}, &blkCommand{gatewayOptions: gateway}, &workerCommand{},
		&quotaCommand{}, &formatCommand{}, &metadataCommand{name: "backup"}, &metadataCommand{name: "compact"}, &metadataCommand{name: "rebuild"}, &metadataTransferCommand{}, &configCommand{}, &statCommand{}, &logCommand{}, &syncCommand{},
	}
}
