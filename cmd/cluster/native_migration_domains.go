package clusterruntime

// The operator-supplied native domain document is an input, not published
// evidence: it is bounded and strictly shaped, but it need not be canonical
// JSON. The planner still re-reads and locks every source file, records its
// size/mode/SHA-256, and publishes the canonical native migration manifest.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"sort"
)

const (
	// NativeMigrationDomainSpecFormat identifies the operator input document.
	NativeMigrationDomainSpecFormat = "compactfs-native-migration-domains"
	// NativeMigrationDomainSpecVersion is the only accepted document version.
	NativeMigrationDomainSpecVersion    = uint32(1)
	maxNativeMigrationDomainSpecBytes   = int64(1 << 20)
	maxNativeMigrationDomainSpecRecords = 64
)

type nativeMigrationDomainSpecDocument struct {
	Format        string                            `json:"format"`
	FormatVersion uint32                            `json:"format_version"`
	Domains       []nativeMigrationDomainSpecRecord `json:"domains"`
}

type nativeMigrationDomainSpecRecord struct {
	Name       string `json:"name"`
	SourcePath string `json:"source_path"`
	Target     string `json:"target"`
	Applied    uint64 `json:"applied"`
}

// LoadNativeMigrationDomainSpecs reads the operator's stopped-source domain
// list. Duplicate names or targets, unknown fields, duplicate JSON keys,
// trailing data and escaped relative targets fail closed before any locking.
func LoadNativeMigrationDomainSpecs(path string) ([]NativeMigrationDomainSpec, error) {
	normalized, err := filepath.Abs(path)
	if err != nil || normalized == "." || normalized == string(filepath.Separator) {
		return nil, fmt.Errorf("%w: invalid native domain document path", ErrNativeMigration)
	}
	raw, err := readMigrationBoundedFile(normalized, maxNativeMigrationDomainSpecBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: read native domain document: %v", ErrNativeMigration, err)
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return nil, fmt.Errorf("%w: native domain document: %v", ErrNativeMigration, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var document nativeMigrationDomainSpecDocument
	if err := decoder.Decode(&document); err != nil {
		return nil, fmt.Errorf("%w: decode native domain document: %v", ErrNativeMigration, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: native domain document has trailing data", ErrNativeMigration)
	}
	if document.Format != NativeMigrationDomainSpecFormat || document.FormatVersion != NativeMigrationDomainSpecVersion {
		return nil, fmt.Errorf("%w: unsupported native domain document format or version", ErrNativeMigration)
	}
	if len(document.Domains) == 0 || len(document.Domains) > maxNativeMigrationDomainSpecRecords {
		return nil, fmt.Errorf("%w: native domain document needs 1-%d domains", ErrNativeMigration, maxNativeMigrationDomainSpecRecords)
	}
	specs := make([]NativeMigrationDomainSpec, 0, len(document.Domains))
	seenName, seenTarget := map[string]struct{}{}, map[string]struct{}{}
	for _, record := range document.Domains {
		if record.Name == "" {
			return nil, fmt.Errorf("%w: empty native domain name", ErrNativeMigration)
		}
		if _, ok := seenName[record.Name]; ok {
			return nil, fmt.Errorf("%w: duplicate native domain %q", ErrNativeMigration, record.Name)
		}
		target, err := cleanNativeRelativePath(record.Target)
		if err != nil || target != record.Target {
			return nil, fmt.Errorf("%w: invalid native target %q", ErrNativeMigration, record.Target)
		}
		if _, ok := seenTarget[target]; ok {
			return nil, fmt.Errorf("%w: duplicate native target %q", ErrNativeMigration, target)
		}
		if !filepath.IsAbs(record.SourcePath) {
			return nil, fmt.Errorf("%w: native source path %q is not absolute", ErrNativeMigration, record.SourcePath)
		}
		seenName[record.Name], seenTarget[target] = struct{}{}, struct{}{}
		specs = append(specs, NativeMigrationDomainSpec{Name: record.Name, SourcePath: record.SourcePath, Target: target, Applied: record.Applied})
	}
	sort.Slice(specs, func(i, j int) bool { return specs[i].Name < specs[j].Name })
	return specs, nil
}
