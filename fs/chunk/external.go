package chunk

import "context"

// ExistingReference preserves the codec of the already committed representation.
func (s *Store) ExistingReference(ctx context.Context, hash string, rawSize int64) (Ref, error) {
	key, err := Key(hash)
	if err != nil {
		return Ref{}, err
	}
	obj, err := s.Backend.Stat(ctx, key)
	if err != nil {
		return Ref{}, err
	}
	c, err := s.existingCodec(ctx, key, obj.Size, rawSize)
	if err != nil {
		return Ref{}, err
	}
	return Ref{Hash: hash, RawSize: rawSize, StoredSize: obj.Size, Codec: c}, nil
}

// ManifestReference builds the existing versioned CDC representation; callers
// may replace child refs with canonical representations after global dedup.
func ManifestReference(hash string, rawSize int64, refs []Ref) (Ref, error) {
	if len(refs) == 1 {
		return refs[0], nil
	}
	manifest, err := makeManifest(refs)
	if err != nil {
		return Ref{}, err
	}
	var stored int64
	for _, r := range refs {
		stored += r.StoredSize
	}
	r := Ref{Hash: hash, RawSize: rawSize, StoredSize: stored, Codec: CDCCodec, Manifest: manifest}
	_, err = LeafRefs(r)
	return r, err
}
