package raft

import "testing"

func TestWeightedRaftDeferLocalAppendEligibility(t *testing.T) {
	for _, tc := range []struct {
		name    string
		members []Member
		want    bool
	}{
		{"all-voters-electable", []Member{{"a", 1, 100}, {"b", 1, 1}, {"c", 1, 1}}, true},
		{"one-electable", []Member{{"a", 1, 100}, {"b", 1, 0}, {"c", 1, 0}}, false},
		{"two-electable-not-enough", []Member{{"a", 1, 100}, {"b", 1, 1}, {"c", 1, 0}, {"d", 1, 0}, {"e", 1, 0}}, false},
		{"electable-majority-not-enough", []Member{{"a", 2, 100}, {"b", 2, 1}, {"c", 1, 0}, {"d", 1, 0}, {"e", 1, 0}}, false},
		{"self-quorum", []Member{{"a", 3, 100}, {"b", 1, 0}, {"c", 1, 0}}, true},
		{"self-exact-half-not-quorum", []Member{{"a", 2, 100}, {"b", 1, 0}, {"c", 1, 0}}, false},
		{"zero-weight-learner", []Member{{"a", 1, 100}, {"b", 1, 1}, {"c", 1, 1}, {"learner", 0, 0}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &Node{cfg: Config{NodeID: "a"}, members: map[string]Member{}}
			for _, member := range tc.members {
				r.members[member.ID] = member
				r.total += member.Weight
			}
			if got := r.canDeferLocalAppendLocked(); got != tc.want {
				t.Fatalf("remote-before-local eligibility=%t want=%t members=%+v", got, tc.want, tc.members)
			}
		})
	}
}
