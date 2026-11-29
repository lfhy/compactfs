package authority

import "context"

// DomainPayload is one independently replayable original-format command.
// Domain must already be registered with this Authority before consensus starts.
type DomainPayload struct {
	Domain  string
	Payload []byte
}

// PrepareDomainBatchFunc plans a complete ordered group under the Authority
// gate, starting at the supplied application sequence. It is invoked at most
// once. Like PrepareFunc it must not call Authority recursively. It must plan
// against private virtual state when commands depend on earlier commands in
// the group: no native Apply runs between commands during preparation.
//
// The callback transfers read-only access to its returned payloads until
// TransactBatch returns; it must not modify them concurrently with that call.
// Authority copies them before proposal and never retains the caller's slices
// after return. The caller continues to own any reservations or other resources
// acquired while planning, including on validation errors after prepare. It
// must clean them up according to the returned outcome; Authority never retries
// prepare, releases caller resources, or rolls back an applied business prefix.
type PrepareDomainBatchFunc func(context.Context, uint64) ([]DomainPayload, error)
