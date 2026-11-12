package meta

// UnlinkKind specifies which current dentry type a deletion may remove.
// It is checked again under the namespace mutation lock, rather than trusting
// an earlier lookup by a caller.
type UnlinkKind uint8

const (
	UnlinkAny UnlinkKind = iota
	UnlinkNonDirectory
	UnlinkDirectory
)

// Validate rejects unknown deletion requirements without changing metadata.
func (kind UnlinkKind) Validate() error {
	switch kind {
	case UnlinkAny, UnlinkNonDirectory, UnlinkDirectory:
		return nil
	default:
		return ErrInvalidEntry
	}
}

// Check checks a current inode kind against the deletion requirement.
func (kind UnlinkKind) Check(target Kind) error {
	if err := kind.Validate(); err != nil {
		return err
	}
	if kind == UnlinkNonDirectory && target == KindDirectory {
		return ErrIsDirectory
	}
	if kind == UnlinkDirectory && target != KindDirectory {
		return ErrNotDirectory
	}
	return nil
}
