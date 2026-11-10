// Package storage implements local volume commands and shared CLI storage assembly.
package storage

import (
	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
)

// Commands returns local commands in their established help order.
func Commands(gateway conf.GatewayOptions) []lfhflag.Cmd {
	return []lfhflag.Cmd{
		&mountCommand{gatewayOptions: gateway}, &setupCommand{}, &serviceCommand{}, &unmountCommand{}, &arrayCommand{}, &historyCommand{}, &blkCommand{gatewayOptions: gateway}, &workerCommand{},
		&quotaCommand{}, &formatCommand{}, &metadataCommand{name: "backup"}, &metadataCommand{name: "compact"}, &metadataCommand{name: "rebuild"}, &metadataTransferCommand{}, &configCommand{}, &statCommand{}, &logCommand{}, &syncCommand{},
	}
}
