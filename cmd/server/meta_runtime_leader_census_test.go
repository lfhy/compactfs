//go:build linux

package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMetaRuntimeLeaderCensusSafety(t *testing.T) {
	leader := clustermeta.Status{NodeID: "meta-1", Role: clustermeta.Leader, Active: true, Ready: true, Term: 4, LeaderID: "meta-1"}
	follower := clustermeta.Status{NodeID: "meta-2", Role: clustermeta.Follower, Ready: true, Term: 4, LeaderID: "meta-1"}
	census := metaRuntimeLeaderCensus{statuses: map[int]clustermeta.Status{0: leader, 1: follower}, leaders: []int{0}, unreachable: map[int]string{2: "connection refused", 3: "excluded by replacement wait"}}
	if !metaRuntimeLeaderCensusConsistent(census, true) {
		t.Fatal("consistent reachable leader census was rejected")
	}
	if _, ok := census.unreachable[2]; !ok {
		t.Fatal("unreachable member was not retained in census")
	}
	if _, ok := census.unreachable[3]; !ok {
		t.Fatal("excluded member was not retained in census")
	}
	census.leaders = []int{0, 1}
	if metaRuntimeLeaderCensusConsistent(census, true) {
		t.Fatal("census accepted two active ready leaders")
	}
	census.leaders = []int{0}
	census.statuses[1] = clustermeta.Status{NodeID: "meta-2", Role: clustermeta.Follower, Ready: true, Term: 5, LeaderID: "meta-1"}
	if metaRuntimeLeaderCensusConsistent(census, true) {
		t.Fatal("census accepted mismatched follower term")
	}
}

func TestMetaRuntimeLeaderCensusRetainsReachableNotReady(t *testing.T) {
	want := clustermeta.Status{NodeID: "meta-2", Role: clustermeta.Follower, Term: 7, LeaderID: "meta-1"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		if err := json.NewEncoder(w).Encode(want); err != nil {
			t.Errorf("encode census status: %v", err)
		}
	}))
	defer server.Close()
	got, reachable, err := readMetaRuntimeCensusStatus(t.Context(), server.URL, server.Client())
	if !reachable || err == nil || got.NodeID != want.NodeID || got.Role != want.Role || got.Term != want.Term || got.LeaderID != want.LeaderID {
		t.Fatalf("503 census status got=%+v reachable=%t err=%v", got, reachable, err)
	}
}
