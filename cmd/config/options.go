package config

import (
	"strings"

	lfhflag "github.com/lfhy/flag"
)

func booleanFlags(flags *lfhflag.FlagSet) map[string]bool {
	booleans := map[string]bool{"h": true, "help": true}
	flags.VisitAll(func(flag *lfhflag.Flag) {
		if value, ok := flag.Value.(interface{ IsBoolFlag() bool }); ok && value.IsBoolFlag() {
			booleans[flag.Name] = true
			for _, alias := range flag.Aliases {
				booleans[alias] = true
			}
		}
	})
	return booleans
}

// OptionPresent checks CLI tokens using the actual registered option types.
// It respects -- and consumes nonboolean values even when they look like flags.
// Call it after registering the command's complete FlagSet.
func OptionPresent(flags *lfhflag.FlagSet, args []string, name string) bool {
	booleans := booleanFlags(flags)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		key, _, equals := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if key == name {
			return true
		}
		if flag := flags.Lookup(key); flag != nil && flag.Name == name {
			return true
		}
		if !equals && !booleans[key] && i+1 < len(args) && args[i+1] != "--" {
			i++
		}
	}
	return false
}

// ConfigArguments extracts only config options and their values, preserving
// order and spelling. Register schema's complete options first so a string value
// resembling -c is not mistaken for a configuration selector.
func ConfigArguments(schema *lfhflag.FlagSet, args []string) []string {
	return selectionArguments(args, booleanFlags(schema), false)
}

// HelpRequested recognizes help tokens using the actual option types, while
// respecting values and --. Register all command flags before calling it.
func HelpRequested(schema *lfhflag.FlagSet, args []string) bool {
	return helpRequested(args, booleanFlags(schema))
}

func selectionArguments(args []string, booleans map[string]bool, includePort bool) []string {
	var selected []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		name, _, equal := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if (includePort && name == "port") || name == "c" || name == "config" {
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

func helpRequested(args []string, booleans map[string]bool) bool {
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
