# VM 硬复位恢复验证

本页定义 [`verify-vm-powerloss.py`](../scripts/verify-vm-powerloss.py) 的可重复验证边界和运行方式。2026-11-23，干净提交 `ea1a7c6` 已完成一次真实三轮 VM 硬复位 PASS；报告、轮次数据、SHA 和环境见[VM 硬复位证据](vm-hardreset-ea1a7c6.md)与[精简 JSON](vm-hardreset-ea1a7c6-summary.json)。

此前失败尝试原样保留：

- 首次本地真实运行暴露 QEMU 10.1 参数错误：把 `serial=` 放在 `-drive ... format=qcow2` 块驱动参数中被拒绝。runner 现改为 `-drive ...,if=none,id=cpfsdisk` 加 `-device virtio-blk-pci,drive=cpfsdisk,serial=...`，并在身份校验中禁止 drive 级 serial、要求唯一精确 virtio device。失败报告保留在 `/srv/compactfs-xfs/disk4/vm-hardreset-f80bb4c.json`。
- 第二次真实运行完成了第一轮写、确认、QEMU SIGKILL、同 overlay 冷启动和 CompactFS 卷访问，但冷启动后 helper 工具哈希变化。原因是 runner 在 guest 内 `install` 两个工具后没有先持久化工具文件，QEMU 硬复位会丢弃未同步的 guest 页缓存；产品二进制碰巧保留、helper 未保留。现于 install 后执行 `sudo -n sync -f /var/lib/cpfs-powerloss/bin` 再做哈希与 helper 启动。失败报告保留在 `/srv/compactfs-xfs/disk4/vm-hardreset-d25219c.json`。

修复后的 `ea1a7c6` 运行 `success=true`、3/3 轮完成、`failures=[]`、`cleanup.safe=true`、`elapsed_seconds=65.132`，`owned_qemu_after=[]`；产品 ELF、helper、原始 report 和外层 console SHA 均记录在证据页。更早失败报告不得改写为 PASS，也不与最终三轮合并。


## 目标与证据范围

每个轮次创建一个由本次运行独占的 qcow2 overlay，从既有 cloud image 启动一次性 VM。guest 内由真实 Go helper 使用 Native 元数据和 Local backend 创建 CompactFS 卷，写确定正文，并等待以下调用全部成功返回：

1. 所有 `WriteAt`；
2. `File.Sync(ctx, true)`；
3. `File.Close`；
4. `SyncMetadata`；
5. `FileSystem.Close`。

helper 输出确认 receipt 后，controller 复核 QEMU PID、启动时登记的 starttime、host boot ID、UID、可执行文件和由 `build_qemu_argv` 生成的完整 argv；远端在同一个 Python 检查进程内重复这些核对并立即 `SIGKILL`。确认进程消失后，controller 复核同一 overlay 的 dev/inode 未变，再用该磁盘和同一 guest disk serial 第二次启动，执行产品 `format --json` 与 helper 冷重开校验：正文逐字节、inode/size/mode/kind、rename 后元数据、第二次重开及旧名称缺失。

prepare、产品 `format` 和 verify 都通过同一个固定的非 root guest SSH 用户运行。receipt 后及冷重开后均独立检查 `volume/metadata/backend` 是真实目录、无符号链接且 owner UID 与该用户一致，避免把 root-owned 卷交给普通用户读取或用无关目录冒充卷。

本轮证据证明的是：

- 已确认写入的 VM guest 在下一次启动时仍能由真实产品读回；
- 断电模型是 QEMU 进程被不可捕获的 `SIGKILL` 终止，未发送 ACPI power button，未连接 QMP/HMP，未使用 guest 正常 shutdown；
- 同一 overlay 的 guest boot ID 改变、machine ID/自有数据盘 serial 保留，且第二次启动仍校验到同一产品/helper SHA 和 VolumeID。

它**不能证明**：

- 物理机房市电掉电、UPS 切换或整台宿主断电；
- 宿主内核崩溃或宿主重启；
- torn write、任意扇区重排、guest/HBA/存储控制器易失缓存丢失；
- qcow2 文件系统本身在宿主掉电后的恢复；
- 网络分区、跨机 Multi-Writer 或吞吐。

`dm-flakey`、`drop_writes`、ACPI shutdown、QMP `system_powerdown` 和 guest `reboot` 都不是本 runner 的掉电模型，报告中的 `scope` 会逐项记录为未证明。

## 每轮拓扑与安全门禁

默认建议把 QEMU 放到独立 SSH 主机，避免与宿主已有 VM 竞争：

- controller 在本机生成临时 Ed25519 key 和 NoCloud seed；
- QEMU 使用 `q35,accel=kvm`、独立 qcow2 overlay、`cache=none`；
- 网络仅为 `user,restrict=on`，每代选择一个 `127.0.0.1` hostfwd SSH 端口；
- guest 固定创建 `cpfs` 用户，临时公钥写入 seed；私有 key 在运行结束删除；
- QEMU 无 monitor/QMP、无`-snapshot`、无`-action`/`-no-shutdown`，runner 也不发送 SIGTERM；
- 每轮必须有新的 overlay，至少三轮；每轮两次启动；
- 远端工作目录必须是已存在、由 QEMU UID 所有且 group/other 不可写的真实目录；runner 以 create-new 方式只创建一个 `cpfs-vmpowerloss-<128-bit-token>` 子目录，并核对 UID/mode/dev/inode；
- 清理遍历本次登记的全部 QEMU 代次；pidfile 尚未发布时只按唯一 owned name 发现候选，再以完整 argv、host boot ID、UID 和可执行文件复核，身份不符不发送信号；
- 信号发送失败时保留 `current_qemu` 供 cleanup 重试；只有确认进程消失才标记 stopped；清理前再次确认没有带本次 token 的 QEMU 进程，并以创建时记录的 dev/inode 删除自有工作根；任何身份不符都保留现场；
- controller 与 QEMU host 的 preflight 拒绝同时运行的 cap1m、Multi-Writer evidence、跨机 runner、xfstests 等已知负载；
- runner 从不发现、启动、停止或删除已有 VM。现有 `alma9-250` 不属于本次资源，也不在清理路径中。

report 使用同目录临时文件完整写入/fsync 后以 no-replace hard-link 原子发布，不会覆盖旧报告或留下看似完整的半份 JSON。finalization、命令日志追加或 hash 失败会被收敛到报告中并仍尝试发布 report。临时 SSH key 在生成前预登记，`ssh-keygen` 中途失败也会删除本次已出现的私钥/公钥路径。

报告不会覆盖既有文件；evidence 目录、report 和命令日志都必须位于源码树外。实际运行前还必须确认没有其他 benchmark、回环网络或块层测试；脚本内的冲突探测只是额外门禁，不替代人工检查。

## 运行前条件

- controller 以 root 运行，具备 `go`、`git`、`ssh`、`scp`、`python3`、`genisoimage`、`ssh-keygen`；
- QEMU host 有可读写 `/dev/kvm`、绝对路径 `qemu`/`qemu-img`、可读 cloud image，并有至少 8 GiB 空闲的工作目录；
- source worktree 干净，runner/helper 已提交；
- controller 到 QEMU host 的 SSH 已可由现有凭据非交互登录；
- guest 可访问基础 cloud image 自带的 `python3`/`sudo`，并能从 NoCloud seed 取得公钥。

报告的顶层 `qemu_host` 对象会记录实际 QEMU 版本和 SHA、base image SHA/format、host/kernel/boot ID、CPU 数、工作目录 free bytes 与已有 QEMU 进程；实际运行环境以字段为准，不把本文示例写死为已验证事实。

## 运行命令

在独立窗口先创建远端专用工作目录。下面的路径是当前环境示例，执行时应再次核对磁盘容量和所有权：

```sh
ssh root@192.168.41.100 'install -d -m 0700 /home/cpfs-vm-powerloss-work'

PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-vm-powerloss.py \
  --yes \
  --rounds 3 \
  --qemu-host root@192.168.41.100 \
  --qemu /usr/libexec/qemu-kvm \
  --base-image /home/system-images/ubuntu-server-22.04-lts-x86_64.qcow2 \
  --work-root /home/cpfs-vm-powerloss-work \
  --evidence-root /srv/compactfs-xfs/disk4 \
  --report /srv/compactfs-xfs/disk4/vm-hardreset-$(date +%Y%m%dT%H%M%S).json
```

只读 preflight 不创建 VM 或 overlay，但仍要求已提交的干净源码：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-vm-powerloss.py \
  --preflight-only \
  --qemu-host root@192.168.41.100 \
  --qemu /usr/libexec/qemu-kvm \
  --base-image /home/system-images/ubuntu-server-22.04-lts-x86_64.qcow2 \
  --work-root /home/cpfs-vm-powerloss-work \
  --evidence-root /srv/compactfs-xfs/disk4 \
  --report /srv/compactfs-xfs/disk4/vm-hardreset-preflight.json
```

## 报告字段

本次 evidence 目录命名为 `cpfs-vmpowerloss-evidence-<token>`，至少包含：

- `commands.jsonl`：有界 stdout/stderr 的每条本地/远端命令；
- `seeds/round-NN/`：user-data、meta-data 与 seed ISO；
- `rounds/round-NN/boot-*/controller.log`：QEMU/SSH controller 输出；
- 复制后的 guest serial console 与其 SHA-256；
- 最终 report JSON。

report 顶层包含：

- source commit、干净 worktree、runner/helper 源码 SHA；
- 产品 ELF/helper ELF SHA、纯 Go 构建环境；
- controller/QEMU host 的 hostname、kernel、boot ID；
- token、远端 run root、临时 key 的公钥 SHA 与删除状态；
- 每轮 payload SHA、seed/overlay 路径、初始/首轮硬复位后/终态 SHA 和 overlay dev/inode、QEMU name/serial；
- 每次 QEMU 的 PID/starttime/UID/exe/完整 argv、hostfwd port、controller PID；
- guest 的 machine ID、boot ID、自有 virtio disk、固定 workload user/UID、helper PID/cmdline/starttime；
- receipt 后与冷重开后的 volume/metadata/backend 真实目录、非符号链接及 owner UID 检查；
- 确认 receipt、精确 `SIGKILL` 记录、远端原子身份检查、进程消失和 controller exit；
- 第二次 guest 的 boot/machine/disk 身份、产品 format JSON、冷重开 checks；
- 报告全局 checks、失败 traceback、cleanup errors 和 commands SHA；report 文件自身的 SHA 在运行完成后由外部证据索引计算并记录。

只有以下条件全部为真，runner 才以成功退出：

- 至少 3 轮且所有请求轮次完成；
- 每轮确认 write、QEMU 身份、SIGKILL、进程消失、boot ID 改变、machine/disk 保留；
- 产品 format 的 VolumeID/native/64 KiB/raw codec 与 receipt 一致；
- helper 的全部 byte/metadata/rename/second reopen checks 为真；
- controller/QEMU host boot ID 不变、base image SHA 不变；
- cleanup 无错误，或明确保留自有现场并报告失败。

静态单测不启动 QEMU、SSH、KVM、网络、块设备或挂载：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-vm-powerloss_test.py
CGO_ENABLED=0 GOWORK=off go build -trimpath \
  -o /tmp/verify-vm-powerloss-client ./scripts/verify-vm-powerloss-client.go
```

这些 28 项测试只证明参数/路径、生产 `build_qemu_argv` 的 `file=...` 完整 argv 与 starttime 绑定、实际 `/proc` 身份字段、payload、cloud-init、receipt、scope、严格 create-new run root 及 mkdir 半失败回滚、非 root workload 目录/format 接线、Popen 前登记与失败保留、未确认停止时保留 `current_qemu`、原子 no-replace report、finalization 失败仍发布报告、临时 key 中途失败清理、全部 QEMU 代次 cleanup 调度和自有目录删除逻辑；它们不能替代已记录的 `ea1a7c6` 真实三轮报告。

## 当前状态与剩余边界

截至本页更新，已由干净 `ea1a7c6` 完成三轮真实硬复位、冷重开、产品 format、完整 payload/元数据/rename/二次重开校验和清理；本次文档提交没有再启动 QEMU、VM、FUSE、NBD 或设备测试。

该证据只升级 VM guest 硬复位恢复。宿主、qcow2 所在文件系统和 QEMU 宿主进程仍存活；仍未证明物理机房市电掉电、宿主重启、torn write、设备/控制器缓存重排或丢失、Raft Authority/WAL 崩溃恢复及跨机行为。后续若提交改变 VM 写路径、同步边界、卷格式或 helper 校验，必须从新的干净提交重跑至少三轮，不能回填本报告。
