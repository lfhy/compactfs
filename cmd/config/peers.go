package config

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
	"github.com/pelletier/go-toml/v2"
)

// SaveGatewayPeers rewrites only this instance's peers while preserving all
// other TOML settings. It never follows an existing config/lock symlink.
func SaveGatewayPeers(instancePath string, peers []string) error {
	path, err := filepath.Abs(ExpandUser(instancePath))
	if err != nil {
		return err
	}
	if err := utils.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	for _, candidate := range []string{path, path + ".lock"} {
		if info, err := os.Lstat(candidate); err == nil {
			if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
				return fmt.Errorf("refusing non-regular gateway config or lock %s", candidate)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	var unlock func()
	for {
		unlock, err = utils.LockState(path)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer unlock()
	if info, err := os.Lstat(path); err == nil && (info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular()) {
		return fmt.Errorf("refusing non-regular gateway config %s", path)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	reader := lfhflag.NewFlagSet("compactfs gateway peers", lfhflag.ContinueOnError)
	reader.SetOutput(io.Discard)
	reader.ConfigFile(path)
	if err := reader.Parse(nil); err != nil {
		return err
	}
	settings := reader.GetConfig().AllSettings()
	section, ok := settings["gateway"].(map[string]any)
	if !ok {
		if _, exists := settings["gateway"]; exists {
			return errors.New("gateway config section must be a table")
		}
		section = map[string]any{}
		settings["gateway"] = section
	}
	unique := make(map[string]bool, len(peers))
	clean := make([]string, 0, len(peers))
	for _, peer := range peers {
		peer, err = NormalizeGatewayURL(peer)
		if err != nil {
			return err
		}
		if !unique[peer] {
			unique[peer] = true
			clean = append(clean, peer)
		}
	}
	sort.Strings(clean)
	section["peers"] = clean
	body, err := toml.Marshal(settings)
	if err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".gateway-config-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if _, err = temp.Write(body); err == nil {
		err = temp.Sync()
	}
	err = errors.Join(err, temp.Close())
	if err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}
