//go:build linux

package auth

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthHashiCorpNetNSLeaderCensusSafety(t *testing.T) {
	leader := authHashiCorpNetNSStatus{NodeID: "auth-1", Role: cm.Leader, Active: true, Ready: true, Term: 7, LeaderID: "auth-1"}
	follower := authHashiCorpNetNSStatus{NodeID: "auth-2", Role: cm.Follower, Ready: true, Term: 7, LeaderID: "auth-1"}
	census := authHashiCorpNetNSLeaderCensus{statuses: map[int]authHashiCorpNetNSStatus{0: leader, 1: follower}, leaders: []int{0}, unreachable: map[int]string{2: "connection refused", 3: "excluded by replacement wait"}}
	if !authHashiCorpNetNSLeaderCensusConsistent(census, true) {
		t.Fatal("consistent reachable leader census was rejected")
	}
	if _, ok := census.unreachable[2]; !ok {
		t.Fatal("unreachable member was not retained in census")
	}
	if _, ok := census.unreachable[3]; !ok {
		t.Fatal("excluded member was not retained in census")
	}
	census.leaders = []int{0, 1}
	if authHashiCorpNetNSLeaderCensusConsistent(census, true) {
		t.Fatal("census accepted two active ready leaders")
	}
	census.leaders = []int{0}
	census.statuses[1] = authHashiCorpNetNSStatus{NodeID: "auth-2", Role: cm.Follower, Ready: true, Term: 8, LeaderID: "auth-1"}
	if authHashiCorpNetNSLeaderCensusConsistent(census, true) {
		t.Fatal("census accepted mismatched follower term")
	}
}

func TestAuthHashiCorpNetNSCensusRetainsReachableNotReady(t *testing.T) {
	want := authHashiCorpNetNSStatus{NodeID: "auth-2", Role: cm.Follower, Term: 7, LeaderID: "auth-1"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		if err := json.NewEncoder(w).Encode(want); err != nil {
			t.Errorf("encode census status: %v", err)
		}
	}))
	defer server.Close()
	got, reachable, err := readAuthHashiCorpNetNSCensusStatus(t.Context(), server.URL)
	if !reachable || err == nil || got != want {
		t.Fatalf("503 census status got=%+v reachable=%t err=%v", got, reachable, err)
	}
}
