package writerlease

import (
	"encoding/json"
	"fmt"
)

// RelocatableReleasePayload encodes a release of one exact record that remains
// valid at any Authority sequence. Unlike the ordinary release event it owns no
// domain epoch; apply still requires the current fence plus the record's exact
// owner and epoch, and removes nothing else.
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

// RelocatableReleaseBatchPayload encodes one bounded release event for a whole
// batch of exact records. All records must share one fence and have unique
// non-empty IDs; the apply path validates every target before changing any
// state, so one stale token rejects the event without partial removal.
func RelocatableReleaseBatchPayload(records []Record) ([]byte, error) {
	if len(records) < 2 || len(records) > MaxReleaseBatch {
		return nil, fmt.Errorf("%w: relocatable release batch needs 2..%d records", ErrInvalid, MaxReleaseBatch)
	}
	seen := make(map[string]struct{}, len(records))
	fence := records[0].Fence
	targets := make([]Record, len(records))
	for index, record := range records {
		if record.ID == "" || record.Epoch == 0 || record.Fence == 0 {
			return nil, fmt.Errorf("%w: relocatable release batch record %d needs an exact id, epoch and fence", ErrInvalid, index)
		}
		if record.Fence != fence {
			return nil, fmt.Errorf("%w: relocatable release batch mixes fences", ErrInvalid)
		}
		if _, duplicate := seen[record.ID]; duplicate {
			return nil, fmt.Errorf("%w: relocatable release batch repeats record %q", ErrInvalid, record.ID)
		}
		seen[record.ID] = struct{}{}
		targets[index] = record
	}
	payload, err := json.Marshal(event{
		Version: relocatableReleaseBatchVersion, Operation: "release",
		Fence: fence, Targets: targets,
	})
	if err != nil {
		return nil, err
	}
	return payload, nil
}
