# Multi-Writer pprof：Data 阶段 CPU 触发设计

> 状态：实现与无集群静态回归完成。`184b2a1` 的 `first-write-stage` 随后已用于真实
> 3 Meta weighted + 3 RF3 Local Data 的小写 profile；运行细节、36/36 capture 和
> before/after 数据见[小写写路径 profile](multiwriter-smallwrite-write-profile.md)。
> 这仍是诊断，不是性能资格或完整 Data 阶段覆盖证明。当前主机上的 cap1m 不参与本轮验证。

## 为什么需要显式触发

`f97823c` 的 smoke 在 `cluster ready` 后立即请求 10 秒 CPU profile。
采样窗口在 `seed-smoke-data` 开始前结束：Meta 有 745 个 CPU 样本，Data 只有
6 个、合计 0.06 秒。这个窗口足以观察启动和元数据阶段，但不能回答 Data 数据写阶段
的 CPU 归因。固定睡眠仍会把 sampler 启动、调度和 stage 提前结束混入猜测。

因此 wrapper 保留原有默认行为，并提供显式 opt-in：

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/profile-multiwriter.py \
  --profile smoke --cpu-trigger first-data-write \
  --work-root /srv/compactfs-xfs/disk4 \
  --binary /path/to/commit-bound/compactfs
```

默认 `--cpu-trigger ready` 与旧版兼容。只有命令行显式选择
`first-data-write` 时，CPU 才延迟；heap、allocs、goroutine、mutex、block
仍在 `cluster ready` 后开始，保持 readiness 快照的原有含义。

小写路径归因另有一个更窄的触发器：

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/profile-multiwriter.py \
  --profile smoke --cpu-trigger first-write-stage --cpu-seconds 20 \
  --work-root /srv/compactfs-xfs/disk4 --build-binary
```

`first-write-stage` 只在 `action == "write"` 的 stage（`CreateData + WriteAt +
File.Sync(true) + Close`）释放 CPU 请求，不会被 `seed_data`/`random_write` 提前触发。
manifest 的 `pprof.cpu_schedule.trigger_stage` 记录命中的 stage，`first_data_stage`
仍独立记录首个 Data stage，二者可用于确认触发落在预期动作上。该模式不改变其他
profile 的 readiness 起点，也不把采样变成性能资格。

## 结构化 stage-start 事件

multiwriter benchmark 在 `--pprof` 模式下，于每个 `run_workers` stage 的
start barrier 写入之后、等待 workers 之前，向 stderr 输出：

```text
stage started: {"action":"seed_data","data_io":true,"event":"stage-start","key":"seed-smoke-data","started_utc":"..."}
```

事件仅包含固定的 stage key、action、`data_io` 和 RFC3339 UTC 纳秒（固定 9 位小数、`Z`），不包含 work root、
Gateway/Data URL、凭据、命令或正文。纳秒值从 `time.time_ns()` 派生。wrapper 为历史兼容仍接受整秒或
1–9 位小数；超过 9 位、非 `Z` 或本地时区格式直接拒绝。wrapper 对 stderr 仍按不可信输入处理：JSON
必须严格匹配 schema，key/action/UTC 有长度和字符限制，`data_io` 必须与已知 Data 动作一致。触发后仍只使用
aggregate listener 行中的数字端口自行拼接字面 `127.0.0.1` URL，事件不能提供 host。

当前 Data 动作集合为：

`seed_data`、`write`、`random_write`、`append`、`chunk_write`、`sync`。

`lookup`、`stat`、`open`、`list`、`random_read` 等非 Data 写 stage 不会释放
CPU。smoke 前面另有 correctness prepare 和自定义 disjoint-range helper；它们不属于
`run_workers` marker 集合，也不是本触发目标。这样 CPU 不会在 metadata workload 之前
过早开始，smoke 的首个匹配事件应为 `seed-smoke-data`。若 benchmark 版本没有该 marker，
wrapper 会在子进程退出后记录未触发错误并令 `complete=false`；它不会退化成固定
sleep，也不会伪造 CPU 文件。

## 采集与失败边界

- CPU 在验证过的首个 Data 写 stage marker 后开始；默认仍只采 `seconds=20`。
- 既有 `f97823c` smoke report 记录 `seed-smoke-data` wall 为 17.989932 秒；默认 20 秒
  为触发后的短延迟留出余量。但这个历史时长不是下一次运行的保证，实际覆盖仍须按新证据核验。
- 触发只证明请求发生在 stage 开始之后，不证明覆盖了该 stage 的完整生命周期；
  若 stage 很短或请求调度滞后，应以 manifest 中 stage/CPU 的 UTC 和样本数为准。
- benchmark 先结束或 wrapper 收到停止信号时，未开始的 CPU 项在没有请求的情况下标记
  canceled/未启动；已开始的 HTTP 下载通过 socket shutdown 取消，线程 join 后才发布。
- 空 body、非法 protobuf、非200、超限或不完整下载仍保留 `.part` 并使
  capture/overall `complete=false`。
- 证据目录仍是 no-replace；显式 `--overwrite` 只替换 wrapper 已知文件，源码树
  路径拒绝写入。
- `manifest.json` v2 增加 `pprof.cpu_schedule`：模式、状态、观察到的 marker、
  首个 Data stage、触发事件和已启动 CPU 目标数。benchmark 自己的 success 不变。
- CPU sampling 会扰动延迟；mutex/block runtime sampling rate 没有开启。该工具不是
  性能资格，也没有提供优化前后对比。

## 静态验证

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m py_compile \
  scripts/profile-multiwriter.py scripts/profile-multiwriter_test.py \
  scripts/benchmark-multiwriter.py scripts/benchmark-multiwriter_test.py
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/profile-multiwriter_test.py
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/benchmark-multiwriter_test.py
```

测试使用本地假 benchmark 和回环 HTTP pprof 响应，不启动 CompactFS 集群、FUSE、
RAID 或 benchmark workload。覆盖 stage marker 解析/拒绝、非 Data marker 忽略、
CPU 延迟与显式释放、触发前取消、缺少 marker 时非零/不完整、空 body、no-replace、
子进程提前失败和 `-h` smoke。真实 Data 阶段覆盖仍需在无并发重负载窗口另跑。
