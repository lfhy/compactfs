# QEMU VM 三轮硬复位恢复（ea1a7c6）

日期：2026-11-23。本文记录 `scripts/verify-vm-powerloss.py` 在干净产品提交 `ea1a7c6aab99eefec6787af9e3cd9d4c4ae4f4b6` 上的一次真实运行。三轮均完成确认写、QEMU 身份复核、原子 `SIGKILL`、同一 qcow2 overlay 冷启动和产品/helper 数据校验。

该证据证明 VM guest 进程硬复位后，已确认的 Native + Local CompactFS 卷仍可由同一产品二进制冷重开并完整读回。它不证明物理市电掉电、宿主重启、torn write、设备/控制器缓存重排、Raft Authority/WAL 崩溃恢复或跨机行为。

## 结论

- 源码 HEAD：`ea1a7c6aab99eefec6787af9e3cd9d4c4ae4f4b6`；报告记录 `source.worktree_clean=true`。
- 纯 Go 构建：`CGO_ENABLED=0`、`GOWORK=off`、`-trimpath`。
- 产品 ELF SHA-256：`d5d733cfa931a34395ce3607df173d1f60f64c1306f0ca92bc1ec341b9ef3698`。
- helper ELF SHA-256：`da222505bd39bcfefb7324c98c0d0e425bdc5c21277bb13cccfcf997e55e1719`。
- 报告：`success=true`、`rounds_requested=3`、`rounds_completed=3`、`failures=[]`、`elapsed_seconds=65.132`。
- 顶层 checks 全 true：`all_requested_rounds_completed`、`all_round_checks`、`cleanup_safe`、`no_failures`、`rounds_minimum_met`。
- 每轮 18 项 runner round checks 全 true；底层 helper verify result 13 项 checks、wrapper 21 项 checks 和产品 format 4 项 checks 也全部为 true，每轮 `failures=[]`。
- 清理：`cleanup.safe=true`、`cleanup.errors=[]`、`owned_qemu_after=[]`；临时私钥已删除，自有 run root 已删除并同步父目录。
- 原始报告 SHA-256：`a3a4b7f2f1b46d94e7010c19ec636dc570b6977c7cb79539e3a3a643305db3c2`。

这里的“console SHA-256”`6a8cf7db4d9c5d5952d39eaf211f0bc65c866a662a4d83bf7924329779bdc6c8` 指 runner 的外层 stdout JSON 文件 `vm-hardreset-ea1a7c6-console.json`，不是 guest serial console。六个 guest serial console 的独立 SHA-256 列在下方。

## 产物

| 产物 | 路径 | 大小 | SHA-256 |
|---|---|---:|---|
| 原始 report | `/srv/compactfs-xfs/disk4/vm-hardreset-ea1a7c6.json` | 152,916 B | `a3a4b7f2f1b46d94e7010c19ec636dc570b6977c7cb79539e3a3a643305db3c2` |
| runner 外层 stdout | `/srv/compactfs-xfs/disk4/vm-hardreset-ea1a7c6-console.json` | 1,228 B | `6a8cf7db4d9c5d5952d39eaf211f0bc65c866a662a4d83bf7924329779bdc6c8` |
| runner 外层 stderr | `/srv/compactfs-xfs/disk4/vm-hardreset-ea1a7c6-stderr.log` | 0 B | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| commands | `/srv/compactfs-xfs/disk4/cpfs-vmpowerloss-evidence-21c430cd3fef78625273bd8b0418f073/commands.jsonl` | 276,665 B | `e2ea3b51112aaf6172fecf520c518ef666732a2d8ef07e03a83e58ea79b19bef` |
| 产品 ELF | `/srv/compactfs-xfs/disk4/cpfs-vmpowerloss-evidence-21c430cd3fef78625273bd8b0418f073/build/compactfs` | 57,520,483 B | `d5d733cfa931a34395ce3607df173d1f60f64c1306f0ca92bc1ec341b9ef3698` |
| helper ELF | `/srv/compactfs-xfs/disk4/cpfs-vmpowerloss-evidence-21c430cd3fef78625273bd8b0418f073/build/verify-vm-powerloss-client` | 30,786,207 B | `da222505bd39bcfefb7324c98c0d0e425bdc5c21277bb13cccfcf997e55e1719` |

完整原始证据目录：`/srv/compactfs-xfs/disk4/cpfs-vmpowerloss-evidence-21c430cd3fef78625273bd8b0418f073`。

## 每轮流程

1. 第一次 boot 由非 root guest 用户 `cpfs` 运行真实 Native + Local helper，写入确定性的 1 MiB payload，chunk 固定为 64 KiB，共 16 个 raw chunk。receipt 只在全部 `WriteAt`、`File.Sync(ctx, true)`、`File.Close`、`SyncMetadata` 和 `FileSystem.Close` 返回后发布。
2. controller 与远端检查进程按启动时身份复核 QEMU PID、start ticks、宿主机 boot ID、UID、可执行文件和完整 argv，并核对唯一 QEMU name 与 owned disk serial；随后远端原子发送 `SIGKILL`，确认进程消失。未使用 ACPI power button、QMP shutdown 或 SIGTERM。
3. 第二次 boot 使用同一 overlay、同一 device serial 和相同的 guest workload UID。报告逐轮确认 overlay dev/inode 未变、guest boot ID 改变、machine ID 保留、guest workload UID 保留。
4. 冷 boot 后由同一产品 ELF 执行 `format --json`：Native 元数据、version 2、64 KiB fixed chunk、16 个 raw chunk、raw decoder 可用，VolumeID 与确认写 receipt 相同；4 项 format checks 全 true。
5. 同一 helper 冷重开并完整读取 1 MiB 正文，核对 SHA-256、inode、size、mode、kind、rename 后第一次与第二次读取的元数据、旧名称消失及 close 后重开。helper result 13 项 checks、wrapper 21 项 checks 全 true。
6. 第二次 boot 的验证完成后，runner 也按同一身份核对流程 `SIGKILL` 该 QEMU 代次并进入下一轮。该清理动作不追加证明范围，本文的恢复主张对应第一次 boot 被强杀后第二次 boot 的冷重开。

## 轮次数据

| 轮次 | QEMU disk serial | 第一次 boot ID | 冷 boot ID | payload SHA-256 | VolumeID |
|---:|---|---|---|---|---|
| 1 | `cpfs-21c430cd3f-r01` | `caccf9d8-4502-4184-b980-96f9c6e91231` | `df304bc7-0563-4e49-9599-fba066de7a5d` | `3c361ebabb907177710af572d1fa498a43b842db39a83207a0d0307aa4f676bb` | `de10e178e1e2e6b073661e2cb59d457b` |
| 2 | `cpfs-21c430cd3f-r02` | `e902dd20-d5cf-416b-b86b-26f5b0a5ca2d` | `6c853125-ac53-46fa-892e-9e5b98075e56` | `292b73b4478933b66861578740bed33c3e0e5d423ba5a4e5b81e687115e948a8` | `fd2b4172f924f7ef16527559cc59da47` |
| 3 | `cpfs-21c430cd3f-r03` | `b1d88b9a-29ce-42fb-81d5-52b003fda899` | `05a885e4-a9e2-4da0-8d91-be3c1decc962` | `b61a73251fd40ceb2d6a3115d7dbeaa5b146e6fb5d04648fe36dbce71a85cc48` | `f8831c1a4dac1552bdadef3b1208a49a` |

每轮文件均为 1,048,576 bytes、inode `2`、mode `384`（`0600`）、kind `2`（普通文件）。第一次与第二次读取的 size/mode/kind/inode 一致，正文完整 SHA-256 一致；rename 已同步，旧名称在第二次重开后不存在。

| 轮次 | machine ID | overlay dev/inode | guest disk serial |
|---:|---|---|---|
| 1 | `6b97e2c0082a453daf5a64125b5a0aec` | `66304/8191039553` | `virtio-cpfs-21c430cd3f-r01` |
| 2 | `a9f630fbc6f548798ad0807b596bb59c` | `66304/9127122370` | `virtio-cpfs-21c430cd3f-r02` |
| 3 | `d7a11e6a05a045579ab883e693cc91a2` | `66304/10070338757` | `virtio-cpfs-21c430cd3f-r03` |

`overlay` 的 dev/inode 在硬复位后和终态复核中与创建时一致。guest 每次还枚举到对应 `virtio-cpfs-21c430cd3f-rNN-part1..4` 分区；报告把这些设备名作为数据盘 serial 保留证据。

## 18 项 round checks

三轮的以下检查均为 true：

`all_helper_checks`、`cold_reopen_exact_payload`、`cold_reopen_metadata`、`cold_reopen_old_name_absent`、`cold_reopen_rename`、`cold_reopen_second_close`、`confirmed_write_receipt`、`guest_boot_id_changed`、`guest_machine_id_preserved`、`guest_workload_uid_preserved`、`helper_alive_before_sigkill`、`owned_disk_serial_preserved`、`product_and_helper_hashes_preserved`、`product_format_uses_volume_owner`、`product_format_volume`、`qemu_identity_verified_before_sigkill`、`qemu_process_gone`、`sigkill_not_acpi_or_qmp`。

| 轮次 | round checks | helper result checks | wrapper checks | format checks | failures |
|---:|---:|---:|---:|---:|---|
| 1 | 18/18 | 13/13 | 21/21 | 4/4 | `[]` |
| 2 | 18/18 | 13/13 | 21/21 | 4/4 | `[]` |
| 3 | 18/18 | 13/13 | 21/21 | 4/4 | `[]` |

## guest serial console

| 轮次 | boot | SHA-256 |
|---:|---|---|
| 1 | first | `399d927035fd5f3603774e91ec831c1ef64acd7124473c9e9ebc0a900066ed25` |
| 1 | cold | `83755e413da0f2c9e08fc515a3cdd0bb6034bdf361381bc0a6a01ddbb6213fc8` |
| 2 | first | `852af023233057c9e3b212b9fb331a364b46f8b7078f05903363abf00c88fd08` |
| 2 | cold | `be4f12c7e0f05e1ac430925d7956b5634c3d4978af4163a502a3e924f7e083fe` |
| 3 | first | `30a274631818c172c6dd83f4f06173c0c6ed22cd1b3e1737b8be8379b734ac9c` |
| 3 | cold | `d01c0e0312b2b6cd648f4c8817ec25e31035502102c3618d528dfc31fb19f928` |

## 清理与环境

- `cleanup.qemu_actions` 记录六个 QEMU 代次均已 stopped and verified；`cleanup.owned_qemu_after=[]`，`cleanup.console_copies=[]`，`cleanup.errors=[]`。
- 临时 Ed25519 私钥和公钥路径均已删除；自有 run root 已删除，`parent_fsynced=true`。
- controller 与 QEMU host 均为 `pve30.ihep.ac.cn`，宿主 boot ID 为 `27f346fc-637d-4d0f-9ddc-b23b94a5dcd6`，运行前后未改变。
- QEMU `10.1.0`，宿主 kernel `6.12.0-211.73.1.el10_2.x86_64`；overlay 使用 `cache=none`。
- guest kernel `5.14.0-687.53.1.el9_8.x86_64`、x86_64、2 vCPU、1024 MiB；base image SHA-256 为 `d27f95df642863924ff192382b8ef786e88448d5167945fa1fa750788591af26`，运行前后未改变。
- runner source SHA-256 为 `3b07258875876fa9ba2ec2581c50012fd52ff5e8cb60d7769e5a8fa44b7f9bc1`；helper source SHA-256 为 `17d6ade6a0513e49dafa637b046ab75beadab71cd954f02960af7bf5056d0aa8`。

## 复现命令

```sh
python3 -B scripts/verify-vm-powerloss.py \
  --yes \
  --rounds 3 \
  --qemu /usr/libexec/qemu-kvm \
  --base-image /var/lib/libvirt/images/AlmaLinux-9-GenericCloud.qcow2 \
  --work-root /srv/compactfs-xfs/disk4/cpfs-vm-work-f80bb4c \
  --evidence-root /srv/compactfs-xfs/disk4 \
  --report /srv/compactfs-xfs/disk4/vm-hardreset-ea1a7c6.json
```

命令记录中另有实际输出重定向；runner 以 no-replace 方式发布 report，工作目录和 report 均位于源码树外。

## 边界

- 宿主 kernel、页缓存、qcow2 所在文件系统和 QEMU 宿主进程全程存活。QEMU `SIGKILL` 不等于物理机房市电掉电、UPS 切换、宿主内核崩溃或宿主重启。
- 未注入 torn write、任意扇区重排、guest/HBA/存储控制器易失缓存丢失或设备缓存重排；不证明 qcow2 文件系统自身在宿主掉电后的恢复。
- 未覆盖 Raft Authority/WAL 崩溃恢复、Meta/Data 分布式 RF3、FUSE、NBD、RAID/EC 或跨机 Multi-Writer。本次 guest 内只有 Native 元数据与 Local backend。
- 数据为固定 1 MiB、64 KiB chunk、raw codec，固定执行三轮；不是吞吐、长期压力或随机故障注入。
- 原始 report 和 `commands.jsonl` 的命令级 `started_utc` 显示为 `1970-01-19T15:04:...Z`，属于单调时钟转 UTC 的记录缺陷；顶层运行边界及 guest receipt/reopen 时间仍是 2026-11-22。该字段不得当作实际 UTC，当前证据仅用其命令内容和时长，不据此排序。
- 更早的 `vm-hardreset-f80bb4c.json` 与 `vm-hardreset-d25219c.json` 是不同失败尝试，已原样保留；本文不把它们与最终 PASS 合并。
