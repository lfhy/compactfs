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
	// The relocatable-release capability is advertised independently of the
	// migration-fence set: a rolling upgrade must not make fences require it,
	// while a fused publish still waits for every voter to opt in.
	releaseFound := false
	for _, advertised := range cfg.Capabilities {
		if advertised.Name == weightedRelocatableReleaseCapability.Name {
			releaseFound = true
			break
		}
	}
	if !releaseFound {
		cfg.Capabilities = append(cfg.Capabilities, weightedRelocatableReleaseCapability)
	}
	releaseBatchFound := false
	for _, advertised := range cfg.Capabilities {
		if advertised.Name == weightedRelocatableReleaseBatchCapability.Name {
			releaseBatchFound = true
			break
		}
	}
	if !releaseBatchFound {
		cfg.Capabilities = append(cfg.Capabilities, weightedRelocatableReleaseBatchCapability)
	}
	// Serving-drain v2 is advertised independently of migration fences. A
	// drain is valid without a migration, and requiring the fence capability
	// here would turn a rolling upgrade into an unnecessary serving outage.
	servingDrainV2Found := false
	for _, advertised := range cfg.Capabilities {
		if advertised.Name == weightedServingDrainV2Capability.Name {
			servingDrainV2Found = true
			break
		}
	}
	if !servingDrainV2Found {
		cfg.Capabilities = append(cfg.Capabilities, weightedServingDrainV2Capability)
	}
	return cfg
}
