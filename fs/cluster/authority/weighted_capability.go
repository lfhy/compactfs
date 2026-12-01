package authority

import "github.com/lfhy/compactfs/utils/raft"

// weightedAuthorityCapabilities is the versioned command/engine contract
// required before a weighted source publishes a migration fence. Every
// positive-weight voter must advertise both capabilities; a majority is not
// enough because an older voter could later apply the control command with a
// different snapshot contract.
var weightedAuthorityCapabilities = []raft.Capability{
	{Name: "compactfs.authority.weighted-raft", Version: 1},
	{Name: "compactfs.authority.migration-fence", Version: 1},
}

func addWeightedAuthorityCapabilities(cfg raft.Config) raft.Config {
	for _, required := range weightedAuthorityCapabilities {
		found := false
		for _, advertised := range cfg.Capabilities {
			if advertised.Name == required.Name {
				found = true
				break
			}
		}
		if !found {
			cfg.Capabilities = append(cfg.Capabilities, required)
		}
	}
	return cfg
}
