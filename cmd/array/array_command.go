package array

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
)

// Command owns the array CLI configuration and execution lifecycle.
type Command struct {
	storage                  *storage.Profile
	action                   string
	key, prefix, fingerprint string
	stateDir                 string
	unavailableMembers       []string
	all, block, json, yes    bool
	status, restart          bool
	workers                  int
	timeout                  time.Duration
}

func (*Command) Name() string { return "array" }
func (*Command) Help() string {
	return "离线修复 RAID/EC 对象、在线重建、检查/清理残留 owner lock 或探测条件删除能力：array repair、array rebuild、array lock inspect/remove/probe"
}
func (c *Command) Init(args ...string) error {
	c.action, c.key, c.prefix, c.fingerprint, c.stateDir = "", "", "", "", ""
	c.unavailableMembers = nil
	c.all, c.block, c.json, c.yes = false, false, false, false
	c.status, c.restart = false, false
	c.workers = 1
	c.storage = nil
	if len(args) == 0 {
		return errors.New("array 子命令为 repair、rebuild 或 lock inspect/remove")
	}
	switch {
	case args[0] == "repair":
		c.action = "repair"
		args = args[1:]
	case args[0] == "rebuild":
		c.action = "rebuild"
		args = args[1:]
	case args[0] == "lock":
		if len(args) < 2 || strings.HasPrefix(args[1], "-") {
			return errors.New("array lock 子命令为 inspect、remove 或 probe")
		}
		switch args[1] {
		case "inspect":
			c.action = "lock-inspect"
		case "remove":
			c.action = "lock-remove"
		case "probe":
			c.action = "lock-probe"
		default:
			return errors.New("array lock 子命令为 inspect、remove 或 probe")
		}
		args = args[2:]
	case strings.HasPrefix(args[0], "-"):
		// Preserve the original `array -c ... --all` repair spelling.
		c.action = "repair"
	default:
		return errors.New("array 子命令为 repair 或 lock inspect/remove")
	}
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			c.block = true
		}
	}
	commandName := "compactfs array " + c.action
	if strings.HasPrefix(c.action, "lock-") {
		commandName = "compactfs array lock " + strings.TrimPrefix(c.action, "lock-")
	}
	profile, flags, err := storage.Flags(commandName, c.block)
	if err != nil {
		return err
	}
	flags.StringVar(&c.key, "key", "", "修复一个逻辑对象键（chunks/... 或元数据备份）")
	flags.StringVar(&c.prefix, "prefix", "", "--all 时限制逻辑对象前缀")
	flags.BoolVar(&c.all, "all", false, "枚举并重建全部逻辑对象")
	flags.BoolVar(&c.block, "block", c.block, "使用 block.storage 配置")
	flags.BoolVar(&c.json, "json", false, "输出 JSON")
	flags.StringVar(&c.fingerprint, "fingerprint", "", "待清理 owner marker 的 SHA-256（由 lock inspect 输出）")
	flags.BoolVar(&c.yes, "yes", false, "确认停写与临时探测写入，并允许按 fingerprint 条件清理或执行 capability probe")
	flags.StringVar(&c.stateDir, "state-dir", "", "array rebuild 的持久进度目录（不与成员目录重叠）")
	flags.StringsVar(&c.unavailableMembers, "unavailable-member", "", "array rebuild 显式声明不可用的成员 ID（可重复；仅这些成员可被跳过，其他错误仍失败关闭）")
	flags.BoolVar(&c.status, "status", false, "array rebuild 只读取并打印持久进度，不扫描对象")
	flags.BoolVar(&c.restart, "restart", false, "array rebuild 忽略已完成进度，从头重新扫描")
	flags.IntVar(&c.workers, "rebuild-workers", 1, "array rebuild 并发修复对象数（1..32；不影响确认/Sync 边界）")
	flags.DurationVar(&c.timeout, "timeout", time.Hour, "整次离线操作超时")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if c.timeout <= 0 {
		return errors.New("timeout 必须大于 0")
	}
	if err := profile.Validate(); err != nil {
		return err
	}
	if profile.Kind != "array" {
		return errors.New("array 命令需要 backend_type=array")
	}
	if len(flags.Args()) != 0 {
		return errors.New("array 命令不接受位置参数")
	}
	switch c.action {
	case "repair":
		if c.all == (c.key != "") {
			return errors.New("array repair 需要 --all 或 --key，不能同时使用")
		}
		if c.prefix != "" && !c.all {
			return errors.New("prefix 仅供 --all 使用")
		}
		if c.fingerprint != "" || c.yes || c.stateDir != "" || c.status || c.restart || len(c.unavailableMembers) != 0 {
			return errors.New("--fingerprint、--yes、--state-dir、--status、--restart 和 --unavailable-member 仅供 lock remove 或 rebuild 使用")
		}
	case "rebuild":
		if strings.TrimSpace(c.stateDir) == "" {
			return errors.New("array rebuild 需要 --state-dir；该持久目录不能与任何阵列成员目录重叠")
		}
		if c.key != "" || c.prefix != "" || c.all || c.fingerprint != "" || c.yes {
			return errors.New("array rebuild 只接受 --state-dir、--status、--restart、--unavailable-member、--json、--block、--timeout 和存储配置")
		}
		if c.status && c.restart {
			return errors.New("array rebuild --status 不能与 --restart 同时使用")
		}
		if c.status && len(c.unavailableMembers) != 0 {
			return errors.New("array rebuild --status 不能与 --unavailable-member 同时使用")
		}
		if c.workers < 1 || c.workers > 32 {
			return errors.New("array rebuild --rebuild-workers 必须在 1..32")
		}
	case "lock-inspect":
		if c.key == "" {
			return errors.New("array lock inspect 需要 --key")
		}
		if c.all || c.prefix != "" || c.fingerprint != "" || c.yes || c.stateDir != "" || c.status || c.restart || len(c.unavailableMembers) != 0 {
			return errors.New("array lock inspect 只接受 --key、--json、--block 和存储配置")
		}
	case "lock-remove":
		if c.key == "" || c.fingerprint == "" {
			return errors.New("array lock remove 需要 --key 和 --fingerprint；先运行 array lock inspect")
		}
		if !c.yes {
			return errors.New("array lock remove 需要 --yes；执行前必须停止全部本地和分布式 writer")
		}
		if !validOwnerFingerprint(c.fingerprint) {
			return errors.New("fingerprint 必须是 64 位小写十六进制 SHA-256")
		}
		if c.all || c.prefix != "" || c.stateDir != "" || c.status || c.restart || len(c.unavailableMembers) != 0 {
			return errors.New("array lock remove 只接受一个 --key")
		}
	case "lock-probe":
		if !c.yes {
			return errors.New("array lock probe 需要 --yes；该探测会在各具备能力的后端写入并条件删除唯一临时 marker")
		}
		if c.key != "" || c.all || c.prefix != "" || c.fingerprint != "" || c.stateDir != "" || c.status || c.restart || len(c.unavailableMembers) != 0 {
			return errors.New("array lock probe 只接受 --json、--block、--timeout 和存储配置")
		}
	}
	c.storage = profile
	return nil
}
func (c *Command) Run(...string) error {
	if c.storage == nil {
		return errors.New("array 参数未初始化")
	}
	if strings.HasPrefix(c.action, "lock-") {
		return c.runLock()
	}
	if c.action == "rebuild" {
		return c.runRebuild()
	}
	return c.runRepair()
}

func (c *Command) runRebuild() error {
	for _, member := range c.storage.Array.Members {
		kind := strings.ToLower(member.Type)
		if kind != "local" && kind != "disk" {
			continue
		}
		memberPath, err := filepath.Abs(member.Path)
		if err != nil {
			return err
		}
		statePath, err := filepath.Abs(c.stateDir)
		if err != nil {
			return err
		}
		sep := string(os.PathSeparator)
		if memberPath == statePath || strings.HasPrefix(memberPath, strings.TrimSuffix(statePath, sep)+sep) || strings.HasPrefix(statePath, strings.TrimSuffix(memberPath, sep)+sep) {
			return fmt.Errorf("array rebuild state directory must not overlap member %q (%s)", member.ID, memberPath)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	objects, err := c.storage.BackendConfig.Open(ctx)
	if err != nil {
		return err
	}
	array, ok := objects.(*backend.Array)
	if !ok {
		return errors.New("array rebuild requires an array backend")
	}
	options := backend.ArrayRebuildOptions{StateDirectory: c.stateDir, Restart: c.restart, UnavailableMembers: c.unavailableMembers, Workers: c.workers}
	var status backend.ArrayRebuildStatus
	if c.status {
		status, err = array.ReadRebuildStatus(options)
	} else {
		status, err = array.RunRebuild(ctx, options)
	}
	if c.json {
		encodeErr := json.NewEncoder(os.Stdout).Encode(struct {
			Array  string                     `json:"array"`
			Status backend.ArrayRebuildStatus `json:"status"`
		}{c.storage.Description(), status})
		if encodeErr != nil {
			return errors.Join(err, encodeErr)
		}
		return err
	}
	fmt.Printf("阵列 %s rebuild state=%s progress=%d/%d repaired=%d failed=%d cursor=%q\n",
		c.storage.Description(), status.State, status.Processed, status.Total, status.Repaired, status.Failed, status.Cursor)
	if status.LastError != "" {
		fmt.Printf("last error: %s\n", status.LastError)
	}
	if len(status.PendingRepairs) != 0 {
		fmt.Printf("pending repairs: %d (unavailable members: %s)\n", len(status.PendingRepairs), strings.Join(status.UnavailableMembers, ","))
	}
	return err
}

func (c *Command) runRepair() error {
	unlock, err := utils.LockState(c.storage.MetadataPath())
	if err != nil {
		return err
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	objects, err := c.storage.BackendConfig.Open(ctx)
	if err != nil {
		return err
	}
	array := objects.(*backend.Array)
	// The database may itself be lost. Repair objects first, then rebuild metadata.
	// If it exists, reject an accidental configuration change before rewriting.
	if _, err := os.Stat(c.storage.MetadataPath()); err == nil {
		options, err := c.storage.MetadataOptions()
		if err != nil {
			return err
		}
		engine, err := meta.Open(options)
		if err != nil {
			return err
		}
		bindErr := meta.EnsureBackendIdentity(ctx, engine, array.StorageIdentity())
		if err := errors.Join(bindErr, engine.Close()); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	keys := []string{c.key}
	if c.all {
		inventory, err := array.List(ctx, c.prefix)
		if err != nil {
			return err
		}
		keys = make([]string, len(inventory))
		for i, object := range inventory {
			keys[i] = object.Key
		}
	}
	start := time.Now()
	for i, key := range keys {
		if err := array.Repair(ctx, key); err != nil {
			return fmt.Errorf("修复 %q 失败（已完成 %d/%d）: %w", key, i, len(keys), err)
		}
	}
	if c.json {
		return json.NewEncoder(os.Stdout).Encode(struct {
			Array          string  `json:"array"`
			Repaired       int     `json:"repaired"`
			ElapsedSeconds float64 `json:"elapsed_seconds"`
		}{c.storage.Description(), len(keys), time.Since(start).Seconds()})
	}
	fmt.Printf("阵列 %s 已修复 %d 个对象（%s）\n", c.storage.Description(), len(keys), time.Since(start).Round(time.Millisecond))
	return nil
}

func (c *Command) runLock() error {
	unlock, err := utils.LockState(c.storage.MetadataPath())
	if err != nil {
		return err
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	if _, err := os.Stat(c.storage.MetadataPath()); errors.Is(err, os.ErrNotExist) {
		return errors.New("metadata is missing; lock maintenance requires an existing configured volume")
	} else if err != nil {
		return err
	}
	array, err := c.storage.Array.OpenExisting(ctx)
	if err != nil {
		return err
	}
	if err := c.verifyMetadataIdentity(ctx, array); err != nil {
		return err
	}
	if c.action == "lock-probe" {
		return c.runLockProbe(ctx, array)
	}
	info, err := array.InspectMutationLock(ctx, c.key)
	if err != nil {
		return err
	}
	removed := false
	if c.action == "lock-remove" {
		if info.Fingerprint != c.fingerprint {
			return fmt.Errorf("%w: inspected %s, requested %s", backend.ErrOwnerChanged, info.Fingerprint, c.fingerprint)
		}
		if err := array.RemoveMutationLock(ctx, c.key, c.fingerprint); err != nil {
			return err
		}
		removed = true
	}
	return c.printLock(info, removed)
}

func (c *Command) runLockProbe(ctx context.Context, array *backend.Array) error {
	probes, probeErr := array.ProbeOwnerCleanup(ctx)
	if probeErr != nil {
		return probeErr
	}
	if err := c.printLockProbes(probes); err != nil {
		return err
	}
	return nil
}

func (c *Command) verifyMetadataIdentity(ctx context.Context, array *backend.Array) error {
	if _, err := os.Stat(c.storage.MetadataPath()); errors.Is(err, os.ErrNotExist) {
		return errors.New("metadata is missing; lock maintenance requires an existing configured volume")
	} else if err != nil {
		return err
	}
	options, err := c.storage.MetadataOptions()
	if err != nil {
		return err
	}
	engine, err := meta.OpenReadOnly(options)
	if err != nil {
		return err
	}
	_, formatFound, formatErr := meta.ReadFormat(ctx, engine)
	identity, identityFound, identityErr := meta.ReadBackendIdentity(ctx, engine)
	closeErr := engine.Close()
	if err := errors.Join(formatErr, identityErr, closeErr); err != nil {
		return err
	}
	if !formatFound {
		return errors.New("metadata has no initialized volume format; refusing lock maintenance")
	}
	if !identityFound || identity != array.StorageIdentity() {
		return errors.New("metadata has no matching array identity; refusing lock maintenance")
	}
	return nil
}

func (c *Command) printLock(info backend.ArrayMutationLockInfo, removed bool) error {
	if c.json {
		return json.NewEncoder(os.Stdout).Encode(struct {
			Array       string `json:"array"`
			Action      string `json:"action"`
			Key         string `json:"key"`
			LockKey     string `json:"lock_key"`
			MemberID    string `json:"member_id"`
			MemberIndex int    `json:"member_index"`
			Fingerprint string `json:"fingerprint"`
			MarkerBytes int64  `json:"marker_bytes"`
			Removed     bool   `json:"removed"`
		}{c.storage.Description(), c.action, info.Key, info.LockKey, info.MemberID, info.MemberIndex, info.Fingerprint, info.MarkerBytes, removed})
	}
	if removed {
		fmt.Printf("阵列 %s 已清理对象 %q 的 owner marker（成员 %s，SHA-256 %s，%d bytes）\n", c.storage.Description(), info.Key, info.MemberID, info.Fingerprint, info.MarkerBytes)
		return nil
	}
	fmt.Printf("阵列 %s 对象 %q 存在 owner marker（成员 %s，SHA-256 %s，%d bytes）；先停止全部 writer，再将其传给 lock remove\n", c.storage.Description(), info.Key, info.MemberID, info.Fingerprint, info.MarkerBytes)
	return nil
}

func (c *Command) printLockProbes(probes []backend.ArrayOwnerCleanupProbe) error {
	if c.json {
		return json.NewEncoder(os.Stdout).Encode(struct {
			Array  string                           `json:"array"`
			Action string                           `json:"action"`
			Probes []backend.ArrayOwnerCleanupProbe `json:"probes"`
		}{c.storage.Description(), c.action, probes})
	}
	members := make([]string, 0, len(probes))
	for _, probe := range probes {
		members = append(members, probe.MemberID)
	}
	fmt.Printf("阵列 %s 已验证 %d 个成员的 owner marker 条件创建与条件删除语义（成员 %s）\n", c.storage.Description(), len(probes), strings.Join(members, ", "))
	return nil
}

func validOwnerFingerprint(value string) bool {
	raw, err := hex.DecodeString(value)
	return err == nil && len(raw) == 32 && hex.EncodeToString(raw) == value
}
