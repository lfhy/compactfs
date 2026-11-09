package cmd

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
	"github.com/pelletier/go-toml/v2"
)

type serviceConfigInfo struct {
	Port         int
	PublicPath   string
	InstancePath string
	globalPath   string
}

func serviceInstancePath(kind string, port int) (string, error) {
	if kind == "gw" {
		kind = "gateway"
	}
	switch kind {
	case "gateway", "auth", "meta", "data", "compress":
	default:
		return "", fmt.Errorf("unknown service kind %q", kind)
	}
	if port < 1 || port > 65535 {
		return "", errors.New("service port must be in 1..65535")
	}
	global, err := DefaultConfigPath()
	if err != nil {
		return "", err
	}
	return filepath.Join(filepath.Dir(global), fmt.Sprintf("%s-%d.toml", kind, port)), nil
}

func serviceFlagSet(kind string, defaultPort int, args []string) (*lfhflag.FlagSet, *serviceConfigInfo, error) {
	info, err := loadServiceConfig(kind, defaultPort, args)
	if err != nil {
		return nil, nil, err
	}
	f := lfhflag.NewFlagSet("compactfs "+kind, lfhflag.ContinueOnError)
	f.ConfigFiles().Name("config").Alias("c")
	return f, info, nil
}

// loadServiceConfig resolves the instance selector using normal flag/config
// conversion. The selected instance cannot silently redirect to another port.
func loadServiceConfig(kind string, defaultPort int, args []string) (*serviceConfigInfo, error) {
	global, err := DefaultConfigPath()
	if err != nil {
		return nil, err
	}
	instance, err := serviceInstancePath(kind, defaultPort)
	if err != nil {
		return nil, err
	}
	if kind == "gw" {
		kind = "gateway"
	}
	info := &serviceConfigInfo{Port: defaultPort, globalPath: global, PublicPath: filepath.Join(filepath.Dir(global), kind+".toml"), InstancePath: instance}
	if serviceHelpRequested(args) {
		return info, nil
	}
	selector := lfhflag.NewFlagSet("compactfs service config", lfhflag.ContinueOnError)
	selector.SetOutput(io.Discard)
	selector.ConfigFiles(global, info.PublicPath).Name("config").Alias("c")
	selector.IntConfigVar(&info.Port, "port", kind, "port", defaultPort, "instance port")
	filtered := serviceSelectorArgs(args)
	if err := selector.Parse(filtered); err != nil {
		return nil, err
	}
	disabled := false
	selector.Visit(func(flag *lfhflag.Flag) {
		if flag.Name == "config" && flag.Value.String() == "" {
			disabled = true
		}
	})
	info.InstancePath, err = serviceInstancePath(kind, info.Port)
	if err != nil {
		return nil, err
	}
	if !disabled {
		reader := lfhflag.NewFlagSet("compactfs instance selector", lfhflag.ContinueOnError)
		reader.SetOutput(io.Discard)
		reader.ConfigFile(info.InstancePath)
		var instancePort int
		reader.IntConfigVar(&instancePort, "port", kind, "port", info.Port, "instance port")
		if err := reader.Parse(nil); err != nil {
			return nil, err
		}
		if instancePort != info.Port {
			return nil, fmt.Errorf("instance config %s specifies port %d but was selected for port %d", info.InstancePath, instancePort, info.Port)
		}
	}
	return info, nil
}

// Only select the bootstrap options here; their values are interpreted by the
// flag package. All ordinary options remain for the final service FlagSet.
func serviceSelectorArgs(args []string) []string {
	var selected []string
	booleans, _ := gatewayBooleanFlags()
	booleans["external-auth"] = true
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		name, _, equal := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "port" || name == "c" || name == "config" {
			selected = append(selected, arg)
			if !equal && i+1 < len(args) {
				i++
				selected = append(selected, args[i])
			}
			continue
		}
		if !equal && !booleans[name] && i+1 < len(args) && args[i+1] != "--" {
			i++
		}
	}
	return selected
}

func serviceHelpRequested(args []string) bool {
	booleans, _ := gatewayBooleanFlags()
	booleans["external-auth"] = true
	for at := 0; at < len(args); at++ {
		arg := args[at]
		if arg == "--" {
			return false
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		name, _, equals := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "h" || name == "help" {
			return true
		}
		if !equals && !booleans[name] && at+1 < len(args) {
			at++
		}
	}
	return false
}

func (i *serviceConfigInfo) Parse(flags *lfhflag.FlagSet, args []string) error {
	flags.ConfigFiles(i.globalPath, i.PublicPath, i.InstancePath).Name("config")
	return flags.Parse(args)
}

// saveGatewayPeers rewrites only this instance's peers while preserving all
// other TOML settings. It never follows an existing config/lock symlink.
func saveGatewayPeers(instancePath string, peers []string) error {
	path, err := filepath.Abs(expandUser(instancePath))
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
		unlock, err = lockStorageState(path)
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
		peer, err = normalizeGatewayURL(peer)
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
