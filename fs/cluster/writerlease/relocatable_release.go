package writerlease

import (
	"encoding/json"
	"fmt"
)

// RelocatableReleasePayload encodes a release of one exact record that remains
// valid at any Authority sequence. Unlike the ordinary release event it owns no
// domain epoch; apply still requires the current fence plus the record's exact
// owner and epoch, and removes nothing else. This is the wire primitive for a
// future publish range that commits the mapping and the release together; no
// product path emits it yet, and the ordinary queue keeps its v1 release.
func RelocatableReleasePayload(record Record) ([]byte, error) {
	if record.ID == "" || record.Epoch == 0 || record.Fence == 0 {
		return nil, fmt.Errorf("%w: relocatable release needs an exact record id, epoch and fence", ErrInvalid)
	}
	payload, err := json.Marshal(event{
		Version: relocatableReleaseVersion, Operation: "release",
		Fence: record.Fence, Record: record,
	})
	if err != nil {
		return nil, err
	}
	return payload, nil
}
