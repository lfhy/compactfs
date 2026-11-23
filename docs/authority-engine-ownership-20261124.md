# Authority consensus engine 目录门禁（2026-11-24）

## 结论

本步只把 Authority 根目录绑定到显式 consensus engine，并让现有 HashiCorp Raft adapter 与
Authority 双向拒绝同一目录。它不接入 HashiCorp Authority FSM、认证 transport 或 migration
manifest，也不改变生产 Meta/Auth 的默认引擎：Meta 仍显式使用 `weighted-raft`，
Auth 独立 Raft 仍经 `AuthorityConfig` 使用 `weighted-raft`，旧 Auth HA 主备仍显式使用
`paired-authority`。

## 持久 marker

Authority 根目录新增不可覆盖的 `authority-engine.json`。当前 canonical 字节为：

```json
{"format":"compactfs-authority-engine","format_version":1,"engine":"weighted-raft","engine_version":1}
```

仅接受：

- `format=compactfs-authority-engine`
- `format_version=1`
- `engine=weighted-raft|paired-authority`
- `engine_version=1`

读取要求普通非符号链接文件、`1..64 KiB`、单 JSON 值、未知/重复字段拒绝，且重新编码必须与
文件字节完全相等。因此空白、尾随换行或第二个 JSON 值也不进入兼容路径。发布使用同目录
temp、0600、file fsync、hard-link NOREPLACE 和目录 fsync；恢复时只清理同前缀的旧普通 temp。

`Config.Engine` 与 `Config.EngineVersion` 是显式选择。显式 ID 必须同时给出 v1 版本，并与
兼容字段 `Weighted` 一致。为空时保留旧 Go 调用兼容：`Weighted=true` 解释为
`weighted-raft/v1`，否则解释为 `paired-authority/v1`。生产组装不依赖该推断。

## 打开与旧卷回填

`Open` 在 `bolt.Open(authority.db)` 前创建目录壳，并在 Linux 目录 `flock` 下：

1. 拒绝同目录的 HashiCorp `engine-identity.json`、`raft.db`、`snapshots/`、
   `bootstrap-state.json`；
2. 读取并严格校验已有 Authority marker；
3. marker 缺失且存在旧 `authority.db` 时，以只读 bbolt 打开旧状态；
4. 从 persisted `Status.Consensus` 精确推断旧引擎：空字符串为 `paired-authority`，
   `weighted-raft` 为 weighted；其他值拒绝；
5. 完整核对 cluster、node、peer、incarnation、epoch、role，再发布 marker；
6. 打开数据库后再次把 persisted engine 与 marker/Config 对齐。

不存在 marker 的既有真实 bbolt“旧卷”因此就地回填 marker；拒绝路径不创建 marker、不修改数据库。
marker 存在但 `authority.db` 是符号链接或其他非普通文件时同样在 `bolt.Open` 前失败。

## 恢复入口

`RestoreRecord` 和 `ReplicaRestoreExactGeneration` 先验证源 `Status.Consensus`，
`RestoreOptions.Engine`/`EngineVersion` 可选显式断言，但必须与源一致；不能借恢复改 engine。
目标新目录在发布 `authority.db` 前建立同 engine marker，失败时删除本次创建的整个目录。

`InstallSnapshotBase` 只接受显式/兼容解析为 weighted 的 `CPFSAUS1` 安装，目录门禁位于候选库、
backup hard link 和 rename 之前。`OpenWithSnapshot` 继续是
`InstallSnapshotBase -> Open`；运行中 `RestoreLocalSnapshot` 不改 marker，只走既有重启信号。
`InitializeWeightedRaftFromAuthority` 同时拒绝非 `weighted-raft` 源，避免把 paired 应用日志
离线转成 weighted Raft。

## HashiCorp 反向拒绝

`utils/hashicorpraft.EnsureIdentity` 在取得同一 Linux 目录 `flock` 后、读取或创建
`engine-identity.json` 前，拒绝任何 `authority-engine.json` 或 `authority.db`，并返回
`ErrDirectoryConflict`。检查也在已有 HashiCorp identity 的路径前执行，因此已打开目录不能被
后续出现的 Authority 状态静默复用。`Open` 和 `Start` 都经 `EnsureIdentity` 获得该门禁。

## 测试

定向普通测试覆盖 canonical/异常 marker、符号链接/未知版本、未知/损坏旧 bbolt、真实
weighted/paired 旧卷回填、拒绝前后数据库 SHA 不变、四个 HashiCorp 冲突项、restore/base
marker 与显式 engine mismatch：

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority ./utils/hashicorpraft ./cmd/cluster ./cmd/auth ./cmd/server ./fs/cluster/backup -count=1 -timeout=300s
ok  github.com/lfhy/compactfs/fs/cluster/authority  13.210s
ok  github.com/lfhy/compactfs/utils/hashicorpraft   2.616s
ok  github.com/lfhy/compactfs/cmd/cluster           0.344s
ok  github.com/lfhy/compactfs/cmd/auth              10.518s
ok  github.com/lfhy/compactfs/cmd/server            31.584s
ok  github.com/lfhy/compactfs/fs/cluster/backup     1.407s
```

Linux 真实子进程测试在 marker `temp-synced` 和 `linked` 两个窗口用 `os.Exit` 终止独立 test
binary，随后从真实旧 bbolt 重启回填；另启动 Authority `Open` 与 HashiCorp `EnsureIdentity`
两个独立进程，以共享 gate 同时竞争同一目录，8 轮均恰好一个成功、另一个
`ErrEngineConflict`/`ErrDirectoryConflict`，不存在双 marker。

## 边界

- 这是进程 crash 测试，不是物理掉电、torn write、目录项重排或文件系统修复证明。
- 新 binary 拒绝交错目录；已经部署的旧 binary 没有新检查，不能声称会拒绝后来出现的
  Authority/HashiCorp marker。
- marker 发布在普通新 Authority `bolt.Open` 前。若进程恰好在该窗口崩溃，重试会按已经选定的
  engine 初始化空 Authority；restore staging 失败由调用方整目录清理，物理崩溃恢复仍须回到原
  snapshot/restore 流程。
- `flock` 只协调 Linux 上遵守同一 lock 的 Authority/HashiCorp 调用；恶意本地进程、父目录
  marker 之外的子目录注入和跨主机目录共享不在本步威胁模型。
- 没有 authenticated transport、Authority FSM 接线、migration manifest、跨 engine snapshot
  或生产 default 切换。
