//go:build linux

package authority

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const (
	engineCrashStageEnv = "COMPACTFS_AUTHORITY_ENGINE_CRASH_STAGE"
	engineCrashDirEnv   = "COMPACTFS_AUTHORITY_ENGINE_CRASH_DIR"
	engineRaceRoleEnv   = "COMPACTFS_AUTHORITY_ENGINE_RACE_ROLE"
	engineRaceDirEnv    = "COMPACTFS_AUTHORITY_ENGINE_RACE_DIR"
	engineRaceGateEnv   = "COMPACTFS_AUTHORITY_ENGINE_RACE_GATE"
	engineRaceReadyEnv  = "COMPACTFS_AUTHORITY_ENGINE_RACE_READY"
)

func TestAuthorityEngineMarkerPublishCrashWindows(t *testing.T) {
	for _, stage := range []string{"temp-synced", "linked"} {
		t.Run(stage, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "authority")
			cfg := engineTestConfig(directory, weightedConsensusEngine)
			writeLegacyAuthorityDatabase(t, cfg, consensusStatus(weightedConsensusEngine))
			command := exec.Command(engineTestExecutable(t), "-test.run=^TestAuthorityEngineMarkerPublishCrashHelper$", "-test.count=1")
			command.Env = append(os.Environ(), engineCrashStageEnv+"="+stage, engineCrashDirEnv+"="+directory)
			output, err := command.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 37 {
				t.Fatalf("crash helper err=%v output=%s", err, output)
			}

			_, markerErr := os.Lstat(filepath.Join(directory, authorityEngineFile))
			if stage == "temp-synced" {
				if !errors.Is(markerErr, os.ErrNotExist) {
					t.Fatalf("temp-synced crash published marker: %v", markerErr)
				}
			} else if markerErr != nil {
				t.Fatalf("linked crash lost marker: %v", markerErr)
			}
			tempEntries, err := filepath.Glob(filepath.Join(directory, authorityEngineTemp+"*"))
			if err != nil {
				t.Fatal(err)
			}
			if len(tempEntries) != 1 {
				t.Fatalf("crash temp entries=%v, want exactly one", tempEntries)
			}

			a, err := Open(cfg)
			if err != nil {
				t.Fatalf("recover after %s crash: %v", stage, err)
			}
			status := a.Status()
			if status.Version != Version || status.ClusterID != cfg.ClusterID || status.NodeID != cfg.NodeID ||
				status.PeerNodeID != cfg.PeerNodeID || status.Incarnation != cfg.Incarnation || status.Epoch != cfg.Epoch ||
				status.Consensus != string(EngineWeightedRaft) {
				t.Fatalf("recovered Authority status changed: %+v", status)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			identity, exists, err := readEngineIdentity(directory)
			if err != nil || !exists || identity != engineIdentityFor(weightedConsensusEngine) {
				t.Fatalf("recovered marker=%+v exists=%t err=%v", identity, exists, err)
			}
			tempEntries, err = filepath.Glob(filepath.Join(directory, authorityEngineTemp+"*"))
			if err != nil {
				t.Fatal(err)
			}
			if len(tempEntries) != 0 {
				t.Fatalf("stale marker temps remain after recovery: %v", tempEntries)
			}
		})
	}
}

func TestAuthorityEngineMarkerPublishCrashHelper(t *testing.T) {
	stage, directory := os.Getenv(engineCrashStageEnv), os.Getenv(engineCrashDirEnv)
	if stage == "" || directory == "" {
		t.Skip("subprocess helper")
	}
	cfg := engineTestConfig(directory, weightedConsensusEngine)
	err := ensureConsensusEngineOwnershipWithHook(directory, weightedConsensusEngine, &cfg, func(reached string) {
		if reached == stage {
			os.Exit(37)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Fatalf("crash hook %q was not reached", stage)
}

func TestAuthorityAndHashicorpEngineOwnershipRaceAcrossProcesses(t *testing.T) {
	for iteration := range 8 {
		t.Run(strconv.Itoa(iteration), func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "authority")
			if err := os.MkdirAll(directory, 0700); err != nil {
				t.Fatal(err)
			}
			state := t.TempDir()
			gate := filepath.Join(state, "start")
			authorityReady := filepath.Join(state, "authority.ready")
			hashicorpReady := filepath.Join(state, "hashicorp.ready")

			authority := engineRaceCommand(t, "authority", directory, gate, authorityReady)
			hashicorp := engineRaceCommand(t, "hashicorp", directory, gate, hashicorpReady)
			var authorityOutput, hashicorpOutput bytes.Buffer
			authority.Stdout, authority.Stderr = &authorityOutput, &authorityOutput
			hashicorp.Stdout, hashicorp.Stderr = &hashicorpOutput, &hashicorpOutput

			if iteration%2 == 0 {
				if err := authority.Start(); err != nil {
					t.Fatal(err)
				}
				if err := hashicorp.Start(); err != nil {
					_ = authority.Process.Kill()
					_ = authority.Wait()
					t.Fatal(err)
				}
			} else {
				if err := hashicorp.Start(); err != nil {
					t.Fatal(err)
				}
				if err := authority.Start(); err != nil {
					_ = hashicorp.Process.Kill()
					_ = hashicorp.Wait()
					t.Fatal(err)
				}
			}
			waitForEngineRaceFile(t, authorityReady)
			waitForEngineRaceFile(t, hashicorpReady)
			if err := os.WriteFile(gate, []byte("go"), 0600); err != nil {
				t.Fatal(err)
			}
			authorityErr := authority.Wait()
			hashicorpErr := hashicorp.Wait()
			authorityCode, hashicorpCode := engineRaceExitCode(authorityErr), engineRaceExitCode(hashicorpErr)
			if authorityErr != nil && authorityCode < 0 {
				t.Fatalf("Authority helper err=%v output=%s", authorityErr, authorityOutput.String())
			}
			if hashicorpErr != nil && hashicorpCode < 0 {
				t.Fatalf("HashiCorp helper err=%v output=%s", hashicorpErr, hashicorpOutput.String())
			}

			marker, markerErr := os.Lstat(filepath.Join(directory, authorityEngineFile))
			database, databaseErr := os.Lstat(filepath.Join(directory, authorityDatabaseFileName))
			identity, identityErr := os.Lstat(filepath.Join(directory, hashicorpraftIdentityFile))
			authorityWon := markerErr == nil && databaseErr == nil
			hashicorpWon := identityErr == nil
			if authorityWon == hashicorpWon {
				t.Fatalf("winner state marker=%v database=%v hash-identity=%v authority_exit=%d hashicorp_exit=%d\nauthority=%s\nhashicorp=%s",
					marker, database, identity, authorityCode, hashicorpCode, authorityOutput.String(), hashicorpOutput.String())
			}
			if authorityWon {
				if authorityCode != 0 || hashicorpCode != 41 {
					t.Fatalf("Authority winner exits=%d/%d\nauthority=%s\nhashicorp=%s",
						authorityCode, hashicorpCode, authorityOutput.String(), hashicorpOutput.String())
				}
			} else if authorityCode != 41 || hashicorpCode != 0 {
				t.Fatalf("HashiCorp winner exits=%d/%d\nauthority=%s\nhashicorp=%s",
					authorityCode, hashicorpCode, authorityOutput.String(), hashicorpOutput.String())
			}
		})
	}
}

const hashicorpraftIdentityFile = "engine-identity.json"

func engineRaceCommand(t *testing.T, role, directory, gate, ready string) *exec.Cmd {
	t.Helper()
	command := exec.Command(engineTestExecutable(t), "-test.run=^TestAuthorityEngineOwnershipRaceHelper$", "-test.count=1")
	command.Env = append(os.Environ(),
		engineRaceRoleEnv+"="+role,
		engineRaceDirEnv+"="+directory,
		engineRaceGateEnv+"="+gate,
		engineRaceReadyEnv+"="+ready,
	)
	return command
}

func engineTestExecutable(t *testing.T) string {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return executable
}

func waitForEngineRaceFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", path)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func engineRaceExitCode(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

func TestAuthorityEngineOwnershipRaceHelper(t *testing.T) {
	role, directory := os.Getenv(engineRaceRoleEnv), os.Getenv(engineRaceDirEnv)
	gate, ready := os.Getenv(engineRaceGateEnv), os.Getenv(engineRaceReadyEnv)
	if role == "" || directory == "" || gate == "" || ready == "" {
		t.Skip("subprocess helper")
	}
	if err := os.WriteFile(ready, []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(gate); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for race gate")
		}
		time.Sleep(time.Millisecond)
	}

	switch role {
	case "authority":
		a, err := Open(engineTestConfig(directory, weightedConsensusEngine))
		if err != nil {
			if errors.Is(err, ErrEngineConflict) {
				os.Exit(41)
			}
			t.Fatal(err)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	case "hashicorp":
		_, err := hashicorpraft.EnsureIdentity(directory, hashicorpraft.IdentitySpec{
			ClusterID: "engine-cluster", NodeID: "node-a", PeerNodeID: "node-b",
			Incarnation: "engine-incarnation", Epoch: 7, GroupID: "engine-group", Generation: 1,
			Members: []hashicorpraft.Member{{ID: "node-a", Address: "127.0.0.1:19001"}},
		})
		if err != nil {
			if errors.Is(err, hashicorpraft.ErrDirectoryConflict) {
				os.Exit(41)
			}
			t.Fatal(err)
		}
		os.Exit(0)
	default:
		t.Fatalf("unknown race role %q", role)
	}
}
