//go:build linux

package authority

import (
	"testing"
	"time"
)

func TestExecuteAuthorityMigrationLocksExistingDestination(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	destination := t.TempDir() + "/authority-destination"
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	release, err := lockAuthorityEngineDirectory(destination)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, executeErr := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft)
		done <- executeErr
	}()
	select {
	case executeErr := <-done:
		release()
		t.Fatalf("existing destination validation bypassed its flock: %v", executeErr)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	select {
	case executeErr := <-done:
		if executeErr != nil {
			t.Fatalf("execution after destination unlock: %v", executeErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("destination lock was not released")
	}
}

func TestLockAuthorityEngineDirectoriesHasDeterministicOrder(t *testing.T) {
	left, right := t.TempDir(), t.TempDir()
	start := make(chan struct{})
	done := make(chan error, 2)
	lock := func(first, second string) {
		<-start
		release, err := lockAuthorityEngineDirectories(first, second)
		if err == nil {
			release()
		}
		done <- err
	}
	go lock(left, right)
	go lock(right, left)
	close(start)
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("reverse directory lock order did not converge")
		}
	}
}
