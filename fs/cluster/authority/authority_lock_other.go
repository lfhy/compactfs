//go:build !linux

package authority

// HashiCorp Raft directory locking is currently Linux-only, so there is no
// cross-engine owner to serialize with on other platforms. Atomic no-replace
// marker publication still serializes Authority instances.
func lockAuthorityEngineDirectory(string) (func(), error) {
	return func() {}, nil
}

func lockAuthorityEngineDirectories(left, right string) (func(), error) {
	first, err := lockAuthorityEngineDirectory(left)
	if err != nil {
		return nil, err
	}
	second, err := lockAuthorityEngineDirectory(right)
	if err != nil {
		first()
		return nil, err
	}
	return func() {
		second()
		first()
	}, nil
}
