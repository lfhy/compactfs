package authority

import (
	"context"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestWholeProductRPCRetryReusesFixedRequestOnUnavailable(t *testing.T) {
	ctx := context.Background()
	calls := 0
	got, err := wholeProductRPCRetry(ctx, func() ([]byte, error) {
		calls++
		if calls < 3 {
			return nil, cluster.Error(cluster.CodeUnavailable, "leader is recovering")
		}
		return []byte("fixed-response"), nil
	})
	if err != nil || string(got) != "fixed-response" || calls != 3 {
		t.Fatalf("unavailable retry result=%q calls=%d err=%v", got, calls, err)
	}
}

func TestWholeProductRPCRetryStopsOnDefiniteErrorAndCancellation(t *testing.T) {
	calls := 0
	definite := errors.New("invalid evidence")
	got, err := wholeProductRPCRetry(context.Background(), func() ([]byte, error) {
		calls++
		return []byte("must-not-escape"), definite
	})
	if !errors.Is(err, definite) || got != nil || calls != 1 {
		t.Fatalf("definite error was retried or returned bytes=%q calls=%d err=%v", got, calls, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	calls = 0
	got, err = wholeProductRPCRetry(ctx, func() ([]byte, error) {
		calls++
		cancel()
		return nil, cluster.Error(cluster.CodeUnavailable, "leader is recovering")
	})
	if !errors.Is(err, context.Canceled) || got != nil || calls != 1 {
		t.Fatalf("cancellation was ignored bytes=%q calls=%d err=%v", got, calls, err)
	}
}
