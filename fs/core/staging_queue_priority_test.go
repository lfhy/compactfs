package core

import "testing"

func TestShouldYieldCompactionForPendingRawWork(t *testing.T) {
	tests := []struct {
		name           string
		rawPending     int64
		stagingEnabled bool
		underPressure  bool
		want           bool
	}{
		{name: "pending raw", rawPending: 1, stagingEnabled: true, want: true},
		{name: "no raw work", rawPending: 0, stagingEnabled: true, want: false},
		{name: "raw cache pressure bypasses yield", rawPending: 1, stagingEnabled: true, underPressure: true, want: false},
		{name: "direct backend", rawPending: 1, stagingEnabled: false, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := shouldYieldCompaction(test.rawPending, test.stagingEnabled, test.underPressure); got != test.want {
				t.Fatalf("shouldYieldCompaction(%d, %t, %t)=%t, want %t", test.rawPending, test.stagingEnabled, test.underPressure, got, test.want)
			}
		})
	}
}
