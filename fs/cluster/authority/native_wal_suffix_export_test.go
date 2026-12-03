package authority

import (
	"context"
	"testing"

	"github.com/lfhy/compactfs/utils/raft"
)

// These test-only bridges let the external regression compose real replica and
// writerlease packages without an internal-test import cycle or production
// failpoint/API. They exercise the same already-committed local FSM edge.
func NativeWALSuffixApplyForTest(ctx context.Context, a *Authority, commands []raft.Entry) (int, error) {
	return a.applyWeightedBatch(ctx, commands)
}
func NativeWALSuffixHooksForTest(a *Authority, before func() error, after func()) {
	a.walOnlyCommitBefore, a.walOnlyCommitAfter = before, after
}
func NativeWALSuffixCommandsForTest(t *testing.T, a *Authority, payloads []DomainPayload) []raft.Entry {
	t.Helper()
	s := a.journalStatus()
	commands := make([]raft.Entry, len(payloads))
	for i, item := range payloads {
		e := Entry{Sequence: s.Last + uint64(i) + 1, Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: item.Domain, Payload: item.Payload, Previous: s.HeadHash}
		e.Hash = entryHash(e)
		data, err := encodeLegacyCommand(e)
		if err != nil {
			t.Fatal(err)
		}
		commands[i] = raft.Entry{Index: e.Sequence + 10, Term: 1, Kind: "command", Data: data}
		s.HeadHash = e.Hash
	}
	return commands
}
