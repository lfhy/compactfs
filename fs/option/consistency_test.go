package option

import "testing"

func TestConsistencyPolicyDefaultsAndHomeFence(t *testing.T) {
	got, err := (ConsistencyConfig{}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if got.Mode != ConsistencyStrict || got.HomeWriter() != (HomeWriter{}) {
		t.Fatalf("default policy: %+v", got)
	}
	got, err = (ConsistencyConfig{Mode: " EVENTUAL ", HomeEpoch: " epoch-a ", MinSeq: 42}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if got.Mode != ConsistencyEventual || got.HomeEpoch != "epoch-a" || got.HomeWriter() != (HomeWriter{Epoch: "epoch-a", MinSeq: 42}) {
		t.Fatalf("normalized policy: %+v", got)
	}
}

func TestConsistencyPolicyRejectsInvalidModeAndEpoch(t *testing.T) {
	for _, value := range []ConsistencyConfig{
		{Mode: "unknown"},
		{HomeEpoch: string(make([]byte, 257))},
		{HomeEpoch: "epoch\nwith-control"},
	} {
		if _, err := value.Normalize(); err == nil {
			t.Fatalf("invalid consistency policy accepted: %+v", value)
		}
	}
}

func TestWithRemoteConsistencyPreservesOtherRemoteFields(t *testing.T) {
	var config Config
	WithRemote(RemoteConfig{Server: "http://example", NamespaceID: "ns"})(&config)
	WithRemoteConsistency(ConsistencyConfig{Mode: ConsistencyEventual, HomeEpoch: "e", MinSeq: 7})(&config)
	if config.Remote == nil || config.Remote.Server != "http://example" || config.Remote.NamespaceID != "ns" {
		t.Fatalf("remote fields lost: %+v", config.Remote)
	}
	if config.Remote.Consistency.Mode != ConsistencyEventual || config.Remote.Consistency.HomeEpoch != "e" || config.Remote.Consistency.MinSeq != 7 {
		t.Fatalf("consistency not applied: %+v", config.Remote.Consistency)
	}
}
