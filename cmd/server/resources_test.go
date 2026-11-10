package server

import (
	"math"
	"math/big"
	"testing"

	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
)

func TestNamespaceBudgetsReserveThenDivideWithoutMultiplyingGlobalCaps(t *testing.T) {
	opts := testStorageProfile(t, "--cache-bytes", "1000", "--read-cache-bytes", "100", "--quota", "4096", "--workers", "4")
	budgets, err := namespaceBudgets(opts, []clusterauth.NamespacePolicy{{ID: "a", Weight: 1}, {ID: "b", Weight: 3}, {ID: "c", CacheBytes: 200, ReadCacheBytes: 20}})
	if err != nil {
		t.Fatal(err)
	}
	if budgets["a"].disk != 200 || budgets["b"].disk != 600 || budgets["c"].disk != 200 || budgets["a"].read != 20 || budgets["b"].read != 60 {
		t.Fatalf("unfair/overcommitted allocation: %+v", budgets)
	}
	var disk, read int64
	for _, b := range budgets {
		disk += b.disk
		read += b.read
		if b.quota != 4096 || b.workers != 4 {
			t.Fatal("default policy not inherited")
		}
	}
	if disk > 1000 || read > 100 {
		t.Fatal("global budgets multiplied per namespace")
	}
	if _, err = namespaceBudgets(opts, []clusterauth.NamespacePolicy{{ID: "a", CacheBytes: 1001}}); err == nil {
		t.Fatal("overcommitted explicit reservation accepted")
	}
}

func TestNamespaceBudgetsClampPerNamespaceCeilings(t *testing.T) {
	opts := testStorageProfile(t, "--cache-bytes", "1000", "--read-cache-bytes", "100", "--quota", "0", "--workers", "4")
	budgets, err := namespaceBudgets(opts, []clusterauth.NamespacePolicy{{ID: "a", Weight: 1000000, Workers: 4096, MaxInflight: 65536}, {ID: "b", Weight: 1, Workers: 2, MaxInflight: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if b := budgets["a"]; b.workers != 4 || b.inflight != 64 || b.weight != 1000000 {
		t.Fatalf("global process budget not applied: %+v", b)
	}
	if b := budgets["b"]; b.workers != 2 || b.inflight != 1 {
		t.Fatalf("smaller namespace ceilings changed: %+v", b)
	}
	opts = testStorageProfile(t, "--workers", "5000")
	if _, err = namespaceBudgets(opts, nil); err == nil {
		t.Fatal("invalid global admission budget accepted")
	}
}

func TestNamespaceBudgetsRejectReservationOverflow(t *testing.T) {
	opts := testStorageProfile(t, "--cache-bytes", "1000", "--read-cache-bytes", "1000", "--quota", "0", "--workers", "1")
	for _, policies := range [][]clusterauth.NamespacePolicy{
		{{ID: "a", CacheBytes: math.MaxInt64}, {ID: "b", CacheBytes: math.MaxInt64}},
		{{ID: "a", ReadCacheBytes: math.MaxInt64}, {ID: "b", ReadCacheBytes: math.MaxInt64}},
		{{ID: "a", Weight: -1}},
		{{ID: "a", CacheBytes: -1}},
	} {
		if _, err := namespaceBudgets(opts, policies); err == nil {
			t.Fatalf("invalid/overflowing reservations accepted: %+v", policies)
		}
	}
}

func TestWeightedBudgetPreservesHighWeightsWithoutOverflow(t *testing.T) {
	for _, test := range []struct {
		budget        int64
		weight, total uint64
	}{
		{999, 999999, 1000000},
		{math.MaxInt64, 1000000, 1000001},
		{math.MaxInt64, 1000000, 1000000},
	} {
		expect := new(big.Int).Mul(big.NewInt(test.budget), new(big.Int).SetUint64(test.weight))
		expect.Div(expect, new(big.Int).SetUint64(test.total))
		if got := weightedBudget(test.budget, test.weight, test.total); got != expect.Int64() {
			t.Fatalf("weighted budget=%d, want %s", got, expect)
		}
	}
}

func TestNamespaceBudgetsPreserveConfiguredRawRatio(t *testing.T) {
	policies := []clusterauth.NamespacePolicy{{ID: "a", Weight: 1}, {ID: "b", Weight: 3}, {ID: "c", CacheBytes: 200}}
	opts := testStorageProfile(t, "--cache", "test-cache", "--cache-bytes", "1000", "--read-cache-bytes", "0", "--quota", "0", "--writeback=true", "--writeback-bytes", "200", "--chunk-size", "32", "--workers", "4")
	for _, test := range []struct {
		raw            string
		total, a, b, c int64
	}{
		{"200", 200, 40, 120, 40},
		{"0", 800, 160, 480, 160},
	} {
		opts = testStorageProfile(t, "--cache", "test-cache", "--cache-bytes", "1000", "--read-cache-bytes", "0", "--quota", "0", "--writeback=true", "--writeback-bytes", test.raw, "--chunk-size", "32", "--workers", "4")
		budgets, err := namespaceBudgets(opts, policies)
		if err != nil {
			t.Fatal(err)
		}
		if budgets["a"].raw != test.a || budgets["b"].raw != test.b || budgets["c"].raw != test.c {
			t.Fatalf("raw ratio changed: %+v", budgets)
		}
		var sum int64
		for _, b := range budgets {
			sum += b.raw
		}
		if sum > test.total {
			t.Fatalf("raw budget multiplied: %d > %d", sum, test.total)
		}
	}
	for _, raw := range []string{"1000", "1001", "100"} {
		opts = testStorageProfile(t, "--cache", "test-cache", "--cache-bytes", "1000", "--read-cache-bytes", "0", "--quota", "0", "--writeback=true", "--writeback-bytes", raw, "--chunk-size", "32", "--workers", "4")
		if _, err := namespaceBudgets(opts, policies); err == nil {
			t.Fatalf("invalid global or sub-chunk raw reservation accepted: %s", raw)
		}
	}
	// A disabled raw cache has no minimum-chunk reservation requirement.
	opts = testStorageProfile(t, "--cache", "test-cache", "--cache-bytes", "1000", "--writeback=false", "--writeback-bytes", "100", "--chunk-size", "32")
	if _, err := namespaceBudgets(opts, policies); err != nil {
		t.Fatal("disabled writeback required a raw chunk reservation:", err)
	}
}
