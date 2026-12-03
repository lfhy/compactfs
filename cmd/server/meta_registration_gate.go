package server

import "context"

// newMetaRegistrationGate schedules only callers queued before one fresh
// consensus-leader barrier begins. Late arrivals always need a later barrier.
// It deliberately has no Active/Files-generation requirement: registration is
// part of reaching activation. The Run owner must cancel and join this worker
// before closing the Authority borrowed by actual. Production installs it only
// for HashiCorp Meta; other engines retain their direct LeaderBarrier calls.
func newMetaRegistrationGate(ctx context.Context, actual func(context.Context) error) *metaFileGate {
	return newMetaFileGate(ctx, actual)
}
