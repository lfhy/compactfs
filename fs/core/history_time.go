package core

import (
	"encoding/binary"
	"errors"
	"time"
)

// Journal timestamps preserve the Unix epoch, pre-epoch seconds and nanoseconds.
// Presence distinguishes Go's zero time from an explicitly supplied timestamp.
func putJournalTime(dst []byte, stamp time.Time) {
	clear(dst[:journalTimeBytes])
	if stamp.IsZero() {
		return
	}
	dst[0] = 1
	binary.LittleEndian.PutUint64(dst[1:], uint64(stamp.Unix()))
	binary.LittleEndian.PutUint32(dst[9:], uint32(stamp.Nanosecond()))
}

func readJournalTime(src []byte) (time.Time, error) {
	seconds := binary.LittleEndian.Uint64(src[1:])
	nanos := binary.LittleEndian.Uint32(src[9:])
	if src[0] > 1 || nanos >= 1e9 || (src[0] == 0 && (seconds != 0 || nanos != 0)) {
		return time.Time{}, errors.New("invalid history journal timestamp")
	}
	if src[0] == 0 {
		return time.Time{}, nil
	}
	return time.Unix(int64(seconds), int64(nanos)).UTC(), nil
}
