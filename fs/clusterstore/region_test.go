package clusterstore

import "testing"

func TestPlacementSpreadsRegionsAndReadsPreferLocal(t *testing.T) {
	members := []Member{
		{NodeID: "a1", Region: "a", StorageIncarnation: "disk", Endpoints: []string{"http://a1"}, Healthy: true, Weight: 1000},
		{NodeID: "a2", Region: "a", StorageIncarnation: "disk", Endpoints: []string{"http://a2"}, Healthy: true, Weight: 1000},
		{NodeID: "b1", Region: "b", StorageIncarnation: "disk", Endpoints: []string{"http://b1"}, Healthy: true, Weight: 1},
		{NodeID: "c1", Region: "c", StorageIncarnation: "disk", Endpoints: []string{"http://c1"}, Healthy: true, Weight: 1},
	}
	for _, key := range []string{"one", "two", "three"} {
		selected, err := placementSize(key, members, 1)
		if err != nil {
			t.Fatal(err)
		}
		regions := map[string]bool{}
		for _, m := range selected {
			regions[m.Region] = true
		}
		if len(regions) != 3 {
			t.Fatal("replicas share region despite healthy alternatives", selected)
		}
	}
	s := &Store{storeState: &storeState{cfg: Config{Region: "b"}}}
	r := Record{Replicas: []Replica{{NodeID: "a1", StorageIncarnation: "disk"}, {NodeID: "b1", StorageIncarnation: "disk"}, {NodeID: "c1", StorageIncarnation: "disk"}}}
	preferred := s.preferRegion(r, members)
	if preferred.Replicas[0].NodeID != "b1" || r.Replicas[0].NodeID != "a1" {
		t.Fatal("local read preference changed stored ordering")
	}
	members[2].StorageIncarnation = "replacement"
	if got := s.preferRegion(r, members); got.Replicas[0].NodeID != "a1" {
		t.Fatal("replacement disk matched stale local replica")
	}
}
