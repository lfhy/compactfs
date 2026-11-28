package authority

import (
	"context"
	"fmt"
)

// CaptureAuthoritySnapshotImage obtains one engine-neutral CPFSAIM1 image
// through the Authority's existing read barrier. Weighted and HashiCorp
// barriers serialize the callback with FSM apply; paired/local authorities
// remain serialized by their existing admission gate. The method is read-only
// and returns no consensus term/index or writer authorization.
func (a *Authority) CaptureAuthoritySnapshotImage(ctx context.Context) ([]byte, error) {
	var payload []byte
	err := a.ViewBarrier(ctx, func(status Status) error {
		if status.Last == 0 || status.Last != status.Committed || status.Committed != status.Applied || status.Pending {
			return fmt.Errorf("%w: snapshot image requires a stable applied prefix", ErrNotReady)
		}
		sections, err := a.captureAppliedImage(ctx, status)
		if err != nil {
			return err
		}
		payload, err = EncodeAuthoritySnapshotImage(sections.Image)
		return err
	})
	if err != nil {
		return nil, err
	}
	return payload, nil
}
