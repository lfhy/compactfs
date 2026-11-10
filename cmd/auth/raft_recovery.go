package auth

import (
	"errors"
	"os"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"

	lfhflag "github.com/lfhy/flag"
)

type authRaftInitCommand struct {
	material *clusterruntime.RecoveryMaterials
}

func (c *authRaftInitCommand) Init(args ...string) error {
	f := lfhflag.NewFlagSet("cpfs auth raft-init", lfhflag.ContinueOnError)
	c.material = clusterruntime.BindRecoveryFlags(f)

	if err := f.Parse(args); err != nil {
		return err
	}
	if c.material.ConfigPath == "" || c.material.OutDir == "" || len(f.Args()) != 0 {
		return errors.New("raft-init需要--cluster-config与--out-dir，不接受位置参数")
	}
	return nil
}
func (c *authRaftInitCommand) Run(...string) error {
	return c.material.Build("auth", "http://127.0.0.1:7430", os.Stdout)
}
