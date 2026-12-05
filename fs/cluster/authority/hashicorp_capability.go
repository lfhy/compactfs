package authority

import "github.com/lfhy/compactfs/utils/hashicorpraft"

// hashicorpAuthorityCapabilities is the exact command/engine contract needed
// before a HashiCorp migration fence is proposed. The transport probe checks
// every static member; an upstream quorum barrier alone is insufficient.
var hashicorpAuthorityCapabilities = []hashicorpraft.Capability{
	{Name: "compactfs.authority.hashicorp-raft", Version: 1},
	{Name: "compactfs.authority.migration-fence", Version: 1},
}

var hashicorpCrossEngineFenceCapabilities = append(append([]hashicorpraft.Capability(nil), hashicorpAuthorityCapabilities...),
	hashicorpraft.Capability{Name: "compactfs.authority.migration-fence-cross-engine", Version: 1})

var hashicorpMigrationOperationCapabilities = append(append([]hashicorpraft.Capability(nil), hashicorpAuthorityCapabilities...),
	hashicorpraft.Capability{Name: "compactfs.authority.migration-operation-hold", Version: 1})
