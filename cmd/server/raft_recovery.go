package server

import (
	"errors"
	"os"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"

	lfhflag "github.com/lfhy/flag"
)

type metaRaftInitCommand struct {
	material *clusterruntime.RecoveryMaterials
}

func (c *metaRaftInitCommand) Init(args ...string) error {
	f := lfhflag.NewFlagSet("cpfs server raft-init", lfhflag.ContinueOnError)
	c.material = clusterruntime.BindRecoveryFlags(f)
	f.StringVar(&c.material.Journal, "journal", "", "已恢复且匹配新STS代数的完整authority.db；离线生成保留全部历史的Raft WAL")
	if err := f.Parse(args); err != nil {
		return err
	}
	if c.material.ConfigPath == "" || c.material.OutDir == "" || len(f.Args()) != 0 {
		return errors.New("raft-init需要--cluster-config与--out-dir，不接受位置参数")
	}
	return nil
}
func (c *metaRaftInitCommand) Run(...string) error { return c.material.Build("meta", "", os.Stdout) }
