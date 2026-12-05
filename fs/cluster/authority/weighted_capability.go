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

// Cross-engine fences retain the source engine as control-record owner while
// Destination names a different target. Older voters cannot restore a source
// snapshot carrying that fence, so every voter must opt in before proposal.
var weightedCrossEngineFenceCapabilities = append(append([]raft.Capability(nil), weightedAuthorityCapabilities...),
	raft.Capability{Name: "compactfs.authority.migration-fence-cross-engine", Version: 1})

var weightedMigrationOperationCapabilities = append(append([]raft.Capability(nil), weightedAuthorityCapabilities...),
	raft.Capability{Name: "compactfs.authority.migration-operation-hold", Version: 1})

func addWeightedAuthorityCapabilities(cfg raft.Config) raft.Config {
	for _, required := range weightedCrossEngineFenceCapabilities {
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
	for _, required := range weightedMigrationOperationCapabilities {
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
