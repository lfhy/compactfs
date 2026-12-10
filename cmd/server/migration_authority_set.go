package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// migrationAuthoritySetCommand is the multi-member operator boundary around
// the single-directory offline Authority executor. Each member still has its
// own published migration manifest and no-replace destination; this command
// only sequences those exact per-member operations and verifies that all
// accepted members describe one shared stable source cut.
type migrationAuthoritySetCommand struct {
	action  string
	setPath string
}

func (c *migrationAuthoritySetCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "prepare" && args[0] != "rollback") {
		return errors.New("server migration-authority-set requires prepare or rollback")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-set "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.setPath, "set", "cluster.migration_authority_set", "set", "", "canonical migration set JSON file")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-set does not accept positional arguments")
	}
	if strings.TrimSpace(c.setPath) == "" {
		return fmt.Errorf("migration-authority-set %s requires --set", c.action)
	}
	return nil
}

func (c *migrationAuthoritySetCommand) Run(...string) error {
	return c.run(os.Stdout)
}

func (c *migrationAuthoritySetCommand) run(output io.Writer) error {
	set, err := authority.LoadAuthorityMigrationSet(conf.ExpandUser(c.setPath))
	if err != nil {
		return err
	}
	var result authority.AuthorityMigrationSetResult
	switch c.action {
	case "prepare":
		result, err = authority.PrepareAuthorityMigrationSet(set)
	case "rollback":
		result, err = authority.RollbackAuthorityMigrationSet(set)
	default:
		return fmt.Errorf("unsupported migration-authority-set action %q", c.action)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}
