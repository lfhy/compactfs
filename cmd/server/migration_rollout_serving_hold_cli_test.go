package server

import "testing"

func TestMigrationRolloutCLIServingHoldRequiresScopedFreshFirstStart(t *testing.T) {
	base := migrationRolloutCLIArgs(t, `["/bin/true"]`)
	if err := new(Command).Init(append(base, "--hashicorp-first-start-serving-hold")...); err == nil {
		t.Fatal("unscoped ordinary rollout enabled serving hold")
	}
	args := append(append([]string(nil), base...), "--authority-service", "meta", "--auth-quiesce-evidence", "", "--hashicorp-first-start-restore-bundle", "/fixture/bundle.json", "--hashicorp-first-start-seed-inventory", "/fixture/seed.json", "--hashicorp-conversion-receipt", "/fixture/receipt.json", "--hashicorp-authority-destination-dirs", "/fixture/roots.json", "--hashicorp-authority-quarantine-dirs", "/fixture/quarantines.json", "--hashicorp-first-start-serving-hold")
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if !c.migrationRollout.hashicorpFirstStartServingHold {
		t.Fatal("lost explicit CLI serving policy")
	}
}
