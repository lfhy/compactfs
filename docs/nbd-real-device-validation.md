# NBD 真实设备端到端验证入口
日期：2026-11-23。状态：**实现完成；真实 `/dev/nbd0` 已在干净 `46781d8` 单次 PASS**。成功报告见 [nbd-real-device-34787775.md](nbd-real-device-34787775.md) 与[精简 JSON](nbd-real-device-34787775-summary.json)；本文保留 harness 设计、运行条件和失败边界。
## 目标与边界

[verify-nbd-e2e.py](../scripts/verify-nbd-e2e.py) 用一个真实空闲 `/dev/nbdN`、私有 mount namespace、新 CompactFS 本地块卷和 ext4 验证：

- 产品 `compactfs blk serve` 的 NBD 内核挂接、四个连接、FLUSH、TRIM 和正常停止；
- 四个独立写进程经 ext4 写确定性正文，执行文件 fsync、目录 fsync、`sync -f` 和 `fstrim`；
- 卸载并停止首个服务后，以同一 metadata/backend、禁用 cache、只读重新挂接；
- `e2fsck -fn`、只读挂载及完整文件大小/SHA-256 核对；
- 每次停止后 NBD 设备回到 `size=0`、无 owner/holders/partitions/mounts/openers；
- 构建从根提交创建一次性 shared clone 并 detached checkout，使用 `CGO_ENABLED=0`、`GOWORK=off`，再核对 ELF 的 VCS revision 与 `vcs.modified=false`。不能继续使用 linked worktree：Go 对 `.git` 指针文件不写 VCS stamp，会生成无法追溯到 revision 的 ELF。

本验证只覆盖单主机用户态块导出。普通块文件系统不能被多台主机同时可写挂载，因此不证明多主机共享块盘 fencing；也不证明物理掉电、torn write、控制器缓存丢失、长期压力或吞吐。RAID/EC 与分布式 Multi-Writer 由其他 runner 验证。

## 所有权与安全

runner 只在 `/srv/compactfs-xfs/disk4` 下创建 `cpfs-nbd-realdevice-<32hex>` 自有目录，要求 root、显式 `--yes`、干净源码和安静窗口。它枚举现有 `/dev/nbdN`，只选择 size 为零、kernel owner 为零且没有 holders、partitions、mounts、openers 的设备；不会断开既有连接，也不运行 `nbd-client -d` 或宽泛设备清理。

服务进程以新 session/PGID 启动，报告保存 PID、starttime、PGID、完整 argv 和 attach 后的 kernel PID。每次 attach 轮询、SIGTERM、超时后的 SIGKILL 及错误退出路径都重新核对 starttime、PGID、完整 argv 和 kernel attachment；身份不符时拒绝发信号并保留现场。证据根创建有 token、dev/inode 和父目录隔离；错误路径不会删除不匹配目录。

runner 在触碰设备前拒绝正在运行的 Multi-Writer evidence、weighted cluster、Native 块故障、VM powerloss、xfstests 或 QEMU 进程。若构建后出现新负载，会在首次设备 I/O 前再次拒绝。

## 运行条件

- Linux root，已加载或可由 `modprobe` 加载 `nbd`；
- `go`、`git`、`modprobe`、`mkfs.ext4`、`e2fsck`、`mount`、`umount`、`blockdev`、`fstrim`、`sync`；
- 至少一个真正空闲的 `/dev/nbdN`（当前环境为 `nbd0` 至 `nbd3`，`nbds_max=4 max_part=0`，需在实际运行前再次确认）；
- 源码 worktree 干净且 runner 已提交；正式 benchmark 与其他回环/块层负载已停止；
- `/srv/compactfs-xfs/disk4` 有足够空间；默认卷为 256 MiB，四个 16 MiB 文件另需 ext4 余量。

## 执行

先运行不触碰设备的静态测试：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-nbd-e2e_test.py
PYTHONDONTWRITEBYTECODE=1 python3 -B -c \
  'import pathlib; p=pathlib.Path("scripts/verify-nbd-e2e.py"); compile(p.read_text(), str(p), "exec")'
```

真实设备运行：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-nbd-e2e.py \
  --yes --workers 4 --file-mib 16
```

可用 `--device /dev/nbdN` 指定已确认空闲的设备。不要指定现有连接、分区、holders 或挂载中的设备。

## 报告与判定

报告位于 `run_root/evidence/report.json`，另有 `report.json.sha256`、`commands.jsonl`、两个 server 日志、保留的纯 Go 二进制和 worker 结果。报告记录：

- source HEAD/status、runner SHA、Go 版本、ELF `go version -m` 和 SHA-256；
- host/uname/OS、boot ID、NBD module 参数、候选设备和初始/终态设备 identity；
- server PID/starttime/PGID/argv/kernel PID、mount source/type/target；
- 四个 worker PID/starttime/PGID、正文大小/SHA-256；
- 两阶段 server 统计、sync/trim/e2fsck 命令结果、冷重挂读回；首个 server 停止后的 `connections=0` 是活动连接计数的自然终态，判定改用 requests、write bytes、flushes、trims 和 errors；
- checks、errors、cleanup errors 与 `cleanup_safe`。

只有上述步骤全部完成、`e2fsck -fn` 返回 0、两阶段哈希一致、设备终态空闲且 cleanup 无错误时，`success` 才为 true。失败报告必须原样保留，不能改写为 PASS。构建 clone 和失败现场只能按 run-root 身份清理；普通 linked worktree 不提供 Go VCS stamp，不能作为该证据来源。

## 当前未完成项

截至本文提交，真实设备运行已开始并暴露四个 harness 缺陷：linked worktree 不产生 Go VCS stamp、server 停止后活动 `connections` 已归零却被误判、冷启动在子进程 exec 前过早读取 argv/PGID，以及只读服务的显式空 `--cache ""` 在 `/proc/PID/cmdline` 中消失导致身份比较失败。现在分别使用 shared clone、基于 requests/write bytes/flushes/trims/errors 的 stats 判定、有界等待 exec 完成，以及 `/proc` 可见 argv 归一化；20 项 Python 静态测试通过，但尚未生成最终 `success=true` 的真实报告。失败报告原样保留，真实结论须在修复后重跑并单独回填。
