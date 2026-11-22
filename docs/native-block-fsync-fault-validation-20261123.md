# Native checkpoint 块层 fsync 故障注入验证（6c64cc1）

日期：2026-11-23（原始报告时间为 UTC 2026-11-22 晚间）。本文记录 `scripts/verify-native-block-fsync.py` 在修复提交 `6c64cc15444253a38ec77895e53da5d85dbfd0da` 上的六次真实 PASS：`fsync-error` 3/3、`drop-writes-crash-reset` 3/3。每次报告均由干净源码编译测试 ELF，在 `/srv/compactfs-xfs/disk4` 的私有 mount namespace 中拥有唯一 backing、loop、dm-flakey 和 ext4 资源。

该证据证明当前运行内核和宿主存活条件下的两个 Native checkpoint 故障边界：真实块层写错误使目录 fsync 返回 EIO 并触发 fail-closed；以及 `drop_writes` 已接受的文件/目录 fsync 在进程 `SIGKILL` 和自有块栈重建后未保留精确 payload。它不证明物理掉电、kernel crash、torn write、设备/控制器缓存重排、真实重启或 Raft Authority/WAL。修复前的失败报告保留为独立历史，未计入六次 PASS。

## 结论

- 源码 HEAD：`6c64cc15444253a38ec77895e53da5d85dbfd0da`；六份 PASS 报告均记录 `source.status_short` 为空。
- 六次均 `success=true`、`cleanup_safe=true`、`errors=[]`、`cleanup_errors=[]`，且全部 cleanup 步骤无错误。
- 相同测试 ELF SHA-256：`ff10ba151f6199dc6d94b0f726749d9989216fcd992c6607e88d78144608c9c6`。修复提交只修改 Python runner，未改变 `./fs/meta` 的 Go 测试 ELF；修复前失败报告也使用同一 ELF SHA。
- 相同运行环境：boot ID `27f346fc-637d-4d0f-9ddc-b23b94a5dcd6`，kernel `6.12.0-211.73.1.el10_2.x86_64`，Go `go version go1.26.0 linux/amd64`。
- 每次 dm-flakey 设备为 524,288 sectors（256 MiB），ext4 挂载选项为 `rw,noatime,nodiratime`；runner 进入私有 mount namespace 后才创建资源。
- Python harness 的 10 项无设备测试本次复跑为 10/10 通过。它们只覆盖表构造、唯一布局、sentinel 判定、事件原子发布、进程记录初始化与清理续行，不加载模块、不创建设备、不替代真实报告。
- 证据核对时 `losetup -a` 为 0 项、匹配 `cpfs-blockfault` 的 mount 为 0 项、dm 为 0 项、`/dev/mapper/cpfs-blockfault-*` 为 0 项；全部自有 run root 已删除，原始 evidence 目录保留。
- 本文只记录该块层专项与配套静态检查；本次没有据此声称全仓 `go test ./...`、`go vet ./...` 或 `go build` 已通过。

## 原始报告与 SHA-256

| 运行 | 场景 | 开始 UTC | 耗时 s | `report.json` | SHA-256 |
|---|---|---|---:|---|---|
| fsync-1 | `fsync-error` | `2026-11-22T21:32:40Z` | 1.400471 | `/srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-4a332212f3f0a9e4edb67bacd3fe81fb/report.json` | `ec8b19f18522255b67016069c82f279407927b623ed9803f877b56a1021766d6` |
| fsync-2 | `fsync-error` | `2026-11-22T21:32:42Z` | 1.408650 | `/srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-dc14b7f12b7d487a878da7bbb6c996f7/report.json` | `2870d5424cffbcdf8b4ecebf57ef21d4e9a9fb3fc17123de4b53b84e1e1c29f5` |
| fsync-3 | `fsync-error` | `2026-11-22T21:32:43Z` | 1.460538 | `/srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-435c859a8b2393c057714607cb3d489e/report.json` | `9431896cabd451fd6fde5b1267bcb27f90fb6a4eb0f9719a1a970041ab012142` |
| drop-1 | `drop-writes-crash-reset` | `2026-11-22T21:32:48Z` | 1.411937 | `/srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-96d7a175ddde0d3f992c09cbf787f4e9/report.json` | `4eb417e7a74b5d27b5644b1c5a189dee4337651a59274a94100dfe2dc9adff93` |
| drop-2 | `drop-writes-crash-reset` | `2026-11-22T21:32:49Z` | 1.328391 | `/srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-587ab53bf78efe2d098403f7b363e9ba/report.json` | `0106978daa36b8be7e8b664e9e1ac59e83f2f8080802af9c5c90be3206c79817` |
| drop-3 | `drop-writes-crash-reset` | `2026-11-22T21:32:51Z` | 1.360878 | `/srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-ce1e0354ba87e514e2cd297198ef1919/report.json` | `4aa5d95f478ff63ce000de304913ee4b42222b483db714e58c6ac3d3d91a6196` |

各目录内的 `commands.jsonl` 分别绑定报告记录的子命令和输出：

| 运行 | `commands.jsonl` SHA-256 |
|---|---|
| fsync-1 | `aa744c4a265cc13286902b41ac74110c74f52aff1397e6646e1f9873823ded24` |
| fsync-2 | `58b2c5ce3a43fe842010a966157586b27384046d4ed71edb3683ebad3f694c73` |
| fsync-3 | `4303480fa9d792173f7dc6b52a0a99ca676ae32c532b698189b9430db7caf642` |
| drop-1 | `8a5772f2093dca19c25fa5b8b0eb8b92917f40ff6625790e4ff8ea9b5235a69b` |
| drop-2 | `876ba1a5623c7f220f96b185ea31287ead548c1c9dfc4a9852af9a8c47a328d1` |
| drop-3 | `8e70f06c8086223e9f9d7f2bd42bb0c0f1ebea6b17ed43838c1d18a60a8b122a` |

外层运行结果日志位于 `/srv/compactfs-xfs/disk4/cpfs-native-block-evidence-20261123d/`：

| 运行 | 外层日志 | SHA-256 |
|---|---|---|
| fsync-1 | `fsync-error-fixed-1.log` | `d0e6f16a5cf5dfa2208df0354b5e6ed83fad944ef21eca231a128036d472ad81` |
| fsync-2 | `fsync-error-fixed-2.log` | `30726bcdd7b6dc3c597940e2f9430a547ccd82f945a5f0dee987766e1ba455f0` |
| fsync-3 | `fsync-error-fixed-3.log` | `5f9bfff0207dcf029d11936ff3c2ae81e98d9dc9023dc92be345da49bcfbf885` |
| drop-1 | `drop-writes-crash-reset-1.log` | `977ad21898f9c140cb60e7b35be165c5b9201b7eaa30257e51c8661a4847a15e` |
| drop-2 | `drop-writes-crash-reset-2.log` | `231ffa5442e9734adde6f383e8b017f40653dd676760166a839c4f69494c5311` |
| drop-3 | `drop-writes-crash-reset-3.log` | `caa3cbf75b5335a5e66df7979478bcb6e8aee3a39389aa5c404774633c219931` |

失败历史使用的是同目录 `fsync-error-1.log`，SHA-256 为 `bbc6d98cc7b1143270d4966c24140586a90cfe040eb5661a419bf6c1862527ca`，不得覆盖成成功日志。

## 每次观察

### `fsync-error` 3/3

| 运行 | `directory_sync_result` | raw probe | inject/cold |
|---|---|---|---|
| fsync-1 | `error=sync /srv/compactfs-xfs/disk4/cpfs-blockfault-4a332212f3f0a9e4edb67bacd3fe81fb/mount/metadata: input/output error` | fault write+fsync `errno=5`；normal control `success`，恢复后 unchanged | 两次 `TestNativeCheckpointBlockFaultInjection` 均 PASS |
| fsync-2 | `error=sync /srv/compactfs-xfs/disk4/cpfs-blockfault-dc14b7f12b7d487a878da7bbb6c996f7/mount/metadata: input/output error` | fault write+fsync `errno=5`；normal control `success`，恢复后 unchanged | 两次 `TestNativeCheckpointBlockFaultInjection` 均 PASS |
| fsync-3 | `error=sync /srv/compactfs-xfs/disk4/cpfs-blockfault-435c859a8b2393c057714607cb3d489e/mount/metadata: input/output error` | fault write+fsync `errno=5`；normal control `success`，恢复后 unchanged | 两次 `TestNativeCheckpointBlockFaultInjection` 均 PASS |

三次都由同一 Go 集成测试在 checkpoint rename 后停住，并观察 `syncDirectory` 的真实 EIO；报告 `claims` 记录 Compact/Close 传播 EIO 并 poison，随后自有进程退出、普通卸载、dm/loop 删除及同一 backing 换 loop 重建后，冷验证通过。这里只证明该校验点，不外推到其他 metadata fsync 点。

### `drop-writes-crash-reset` 3/3

| 运行 | 目录 fsync | crash | sentinel（fsync 成功） | 重置后 |
|---|---|---|---|---|
| drop-1 | `success` | PID `2425633`，start ticks `161064634`，`SIGKILL`/return `-9` | 50 B，expected `78bc42d5dce729f5c2b5e0a2dea0e487baade27a993d236d760aa806807e9f7f` | 路径仍存在、50 B、全零，observed `cc2786e1f9910a9d811400edcddaf7075195f7a16b216dcbefba3bc7c4f2ae51` |
| drop-2 | `success` | PID `2425959`，start ticks `161064775`，`SIGKILL`/return `-9` | 50 B，expected `1eccdd49c78cfa323327ae8dc0d31760a442050f000c2c4c97f4d1b48d272e4c` | 路径仍存在、50 B、全零，observed `cc2786e1f9910a9d811400edcddaf7075195f7a16b216dcbefba3bc7c4f2ae51` |
| drop-3 | `success` | PID `2426290`，start ticks `161064917`，`SIGKILL`/return `-9` | 50 B，expected `fc80f3f3582806dfb34ce69bf7141c6bb70559b156f96df9f28b3440f677802a` | 路径仍存在、50 B、全零，observed `cc2786e1f9910a9d811400edcddaf7075195f7a16b216dcbefba3bc7c4f2ae51` |

三次的 sentinel 文件 fsync 与其目录 fsync 均返回 `success`，`directory_sync_result=success`；正常 control 文件在冷重挂后仍在且内容等于对应 token。进程收到真实 `SIGKILL` 后，runner 卸载自有 ext4、删除 dm/loop，并把同一 backing 文件重新挂到新 loop（`/dev/loop123`）与同一唯一 dm UUID；冷验证的 `TestNativeCheckpointBlockFaultInjection` 和故障前 Native WAL 的 reopen/write/sync 均通过。该结果只证明“成功返回的文件/目录 fsync payload 未持久”，不是 fsync 错误或目录项消失。

## 历史失败（保留，不计入 PASS）

修复前 `fsync-error` 的一次干净运行失败，报告必须原样保留：

- report：`/srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-b4eecd4c7db108e07448a6e84971dda2/report.json`
- SHA-256：`f1c8fa7a0064c8f6cad2b04d3f0f4d0bd91fe42c58a0dd675214cb413c6a177a`
- source HEAD：`7e3b85874a486629dc3706f415c4a741e96f2092`，`git status --short` 为空。
- 时间/耗时：`2026-11-22T21:32:12Z` → `2026-11-22T21:32:15Z`，3.319532 s。
- `success=false`、`cleanup_safe=true`、`errors=["NameError: name 'record' is not defined"]`、`cleanup_errors=[]`。
- raw `error_writes` probe 已得到 `errno=5`；但 runner 的 `start_test` 失败路径在初始化 `record` 前抛错，故没有 `directory_sync_result` 或冷输出，不能把该次写成 PASS。
- 修复提交 `6c64cc1` 只加入 `record = {}` 初始化并补对应测试；其后六次真实 PASS 使用相同测试 ELF SHA。

## 环境、命令与资源

- 仓库：`/root/compactfs`；六份报告都绑定上述干净 HEAD。
- 测试 ELF 由 runner 执行 `go test -c -o <evidence>/native-block-fault.test ./fs/meta` 生成；七份原始目录内 ELF 的 SHA-256 均为 `ff10ba151f6199dc6d94b0f726749d9989216fcd992c6607e88d78144608c9c6`。
- runner 源文件 SHA-256（从绑定 HEAD 复算）：`6fb9f359b8a7db1cf79eeced1b6f4266c2f88229e7812164eae368948554eb3d`。
- 每次 backing 唯一，dm UUID 为 `cpfs-native-fsync-<token>`，容量 524,288×512 B = 256 MiB；正常表包含 `error_reads error_writes`，故障表使用 `error_writes` 或 `drop_writes`，清理前恢复 normal。
- runner 在创建资源前进入私有 mount namespace；六次报告的 namespace 均从 `mnt:[4026531841]` 切到独立的 `mnt:[4026532877]`。
- 每次外层调用形式为：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-native-block-fsync.py \
  --yes --scenario fsync-error
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-native-block-fsync.py \
  --yes --scenario drop-writes-crash-reset
```

上述两种场景各运行三次；runner 自动生成唯一 evidence/run-root，并拒绝覆盖已存在的 evidence 路径。精确的低层命令、退出码和输出见每份报告的 `commands` 与同目录 `commands.jsonl`，而不是仅依赖外层日志。

## 清理终态

- 六份 PASS 报告与失败历史均 `cleanup_safe=true`、`cleanup_errors=[]`；每份 `cleanup_attempts` 的七步（停进程、恢复 dm、卸载、删 dm、detach loop、删 backing、删 run root）都没有错误。
- 七个自有 run root 均不存在；evidence 目录与其中 report、commands、ELF、inject/cold 日志保留供复核。
- 文档核对时（`2026-11-22T21:37:39Z`）主机上 `losetup -a` 输出 0 行，无匹配 `cpfs-blockfault` 的 mount、dm 或 `/dev/mapper/cpfs-blockfault-*`。本轮文档工作未启动新的块设备、FUSE、NBD、VM 或 benchmark。

## 证据可重复校验

把摘要文件保留在仓库后，可直接重算原始报告和命令日志：

```sh
jq empty docs/native-block-fsync-fault-validation-20261123-summary.json \
  /srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-*/report.json \
  /srv/compactfs-xfs/disk4/cpfs-blockfault-evidence-*/commands.jsonl
jq -r '.passes[] | "\(.report_sha256)  \(.report)"' \
  docs/native-block-fsync-fault-validation-20261123-summary.json | sha256sum -c -
jq -r '.passes[] | "\(.commands_sha256)  \(.commands)"' \
  docs/native-block-fsync-fault-validation-20261123-summary.json | sha256sum -c -
jq -r '.failure_history[] | "\(.report_sha256)  \(.report)"' \
  docs/native-block-fsync-fault-validation-20261123-summary.json | sha256sum -c -
jq -r '.failure_history[] | "\(.commands_sha256)  \(.commands)"' \
  docs/native-block-fsync-fault-validation-20261123-summary.json | sha256sum -c -
```

外层日志可用同一 `sha256sum -c` 形式核对：

```sh
sha256sum -c - <<'EOF'
d0e6f16a5cf5dfa2208df0354b5e6ed83fad944ef21eca231a128036d472ad81  /srv/compactfs-xfs/disk4/cpfs-native-block-evidence-20261123d/fsync-error-fixed-1.log
30726bcdd7b6dc3c597940e2f9430a547ccd82f945a5f0dee987766e1ba455f0  /srv/compactfs-xfs/disk4/cpfs-native-block-evidence-20261123d/fsync-error-fixed-2.log
5f9bfff0207dcf029d11936ff3c2ae81e98d9dc9023dc92be345da49bcfbf885  /srv/compactfs-xfs/disk4/cpfs-native-block-evidence-20261123d/fsync-error-fixed-3.log
977ad21898f9c140cb60e7b35be165c5b9201b7eaa30257e51c8661a4847a15e  /srv/compactfs-xfs/disk4/cpfs-native-block-evidence-20261123d/drop-writes-crash-reset-1.log
231ffa5442e9734adde6f383e8b017f40653dd676760166a839c4f69494c5311  /srv/compactfs-xfs/disk4/cpfs-native-block-evidence-20261123d/drop-writes-crash-reset-2.log
caa3cbf75b5335a5e66df7979478bcb6e8aee3a39389aa5c404774633c219931  /srv/compactfs-xfs/disk4/cpfs-native-block-evidence-20261123d/drop-writes-crash-reset-3.log
bbc6d98cc7b1143270d4966c24140586a90cfe040eb5661a419bf6c1862527ca  /srv/compactfs-xfs/disk4/cpfs-native-block-evidence-20261123d/fsync-error-1.log
EOF
```

`jq empty /srv/...-*/report.json` 会覆盖该 disk4 下所有 blockfault 报告，包括失败历史；摘要只把六个 PASS 列为 `passes`，失败单独列在 `failure_history`。应进一步做结构化一致性检查：`success=true`、`cleanup_safe=true`、`errors=[]`、`cleanup_errors=[]` 均只在六份 PASS 中成立；失败报告必须保持 `success=false` 与原错误文本。

本次提交前还执行了：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-native-block-fsync_test.py -v
git diff --check
```

前者 `Ran 10 tests ... OK`，后者无输出。Markdown 本地链接检查为 0 个缺失目标；对改动文件与证据命令/日志做敏感信息模式扫描为 0 命中。此检查不等同于全仓测试门禁。

## 证明边界

已证明：

- 同一存活 kernel/宿主上，唯一拥有的 dm-flakey `error_writes` 使 raw write+fsync 和 Native checkpoint 目录 fsync 返回真实 EIO；Compact/Close 的失败路径 fail closed，卸载和自有块栈重建后冷重开成功。
- 同一存活 kernel/宿主上，`drop_writes` 活跃时 sentinel 文件及目录 fsync 成功返回，但 `SIGKILL`、卸载和把同一 backing 换 loop 重建后，路径仍存在而 50 B payload 全零；故障前 Native WAL 可冷重开并继续 write/sync。
- 六次运行均没有报告的 cleanup error，资源终态为空闲；原始报告和失败历史保持可复核。

未证明：

- 物理掉电、kernel crash、真实重启或 torn write。
- 设备/控制器易失缓存丢失、缓存重排或任意未写页回放。
- `drop_writes` 会令 fsync 失败或删除目录项；本实验实际观察到 fsync 成功且路径仍存在。
- Raft Authority/WAL、`publishSnapshot`、其他 metadata fsync 点、分布式 RF3、FUSE/NBD/RAID/EC 或跨机行为。
- 吞吐、长期压力、全仓 `go test`/`vet`/`build` 或 current-HEAD 的其他验收项。

精简机器可读索引见 [native-block-fsync-fault-validation-20261123-summary.json](native-block-fsync-fault-validation-20261123-summary.json)。
