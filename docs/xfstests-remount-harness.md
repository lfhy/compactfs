# xfstests 的自有卷重挂工具

上游 `_test_mount` 通过 `mount -t fuse SOURCE TARGET` 重新挂载，单次预挂 FD 无法覆盖卸载后重新启动服务的场景。[helper](../scripts/xfstests-mount.go) 和 [mount.fuse adapter](../scripts/xfstests-mount-adapter.py) 在独立测试卷上提供这个接口，不改变产品 CLI、卷格式或上游判断。

helper 的 `--exclusive-metadata-cache` 默认 false；显式 true 才验证[本地独占缓存](metadata-kernel-cache.md)。卷标记与 registry 固定该布尔值，adapter 每次复挂原样传递并核对 ready；不能切换缓存模式后沿用原卷身份或把默认 TTL 回归当成长缓存验收。bbolt、Pebble、native 三种引擎均保留同一复挂策略。

测试编排方先创建专属 mount namespace、将传播设为 private，并只在该 namespace 的独立路径视图中暴露 adapter 为 mount.fuse。仓库脚本不安装 `/sbin/mount.fuse`，不能直接替换宿主 helper。namespace 只约束挂载视图；模块、sysctl、CPU hotplug、keyring、loop 和内存回收仍需独立审查，不能以 namespace 为由直接运行所有用例的全局操作。

## helper 的卷与生命周期

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o /data1/xfstests-mount scripts/xfstests-mount.go
/data1/xfstests-mount --root /data1/owned-new-volume --source cpfs-owned-001 --engine bbolt
```

`--root` 必须不存在。默认创建 `root/mnt`，初次 `ready.json` 和最终 `helper-report.json` 保留在 root，兼容既有 runner。`--mountpoint /absolute/target` 可选择已经存在的空目录；helper 拒绝覆盖已有挂载。

首次 core 初始化成功后创建 `root/volume.json`，记录 kind、root、source、engine 和 mountpoint。后续必须显式 `--reuse`，并与该身份完全一致；不会通过重建数据库掩盖损坏。`--report-dir /absolute/new-directory` 要求新目录，每代独立保存报告；未指定时，复挂自动创建 `root/mounts/mount-*`，从不覆盖初次或此前报告。

同卷 `mount.lock` 从打开数据库前持有到卸载、go-fuse join、core.Close 后释放。上一代尚在关闭时，下一代最多等 20 秒，失败明确归为 harness 问题。普通外部 umount 会让 helper 正常排空并退出，退出前保存该代最终报告。SIGTERM 先尝试普通卸载，不强拆其他挂载。编排方仍负责有界超时、只对精确 owned source/type/target 的异常回收和进程收尾。

## adapter 的登记接口

`CPFS_XFSTESTS_ADAPTER_CONFIG` 必须指向本次编排方创建的绝对路径 JSON：

```json
{
  "kind": "compactfs-xfstests-mount-adapter-v1",
  "mount_namespace": "mnt:[当前 /proc/self/ns/mnt 的值]",
  "registry_dir": "/absolute/owned/registry"
}
```

namespace 必须与当前进程完全一致。registry 内按简单 source tag 保存 `<source>.json`：

```json
{
  "source": "cpfs-owned-001",
  "volume": "/absolute/owned/volume",
  "mountpoint": "/absolute/owned/volume/mnt",
  "engine": "bbolt",
  "mount_helper": "/absolute/xfstests-mount",
  "helper_sha256": "实际 helper 二进制 SHA256"
}
```

adapter 校验 canonical 路径、volume marker 和 helper SHA，且只接受精确 target。启动前 target 必须未挂载，ready 后还从 mountinfo 核对 source、plain `fuse` 类型和 target。它不修改 mtab；接受 `-n` 和 `-v`，拒绝 `-f` 假挂载、`-s` 丢弃未知选项及其他未实现参数。source 不作为 shell 代码执行。

adapter 将原始 CSV 选项传给 helper，不自行过滤。每代生成：

```text
volume/mounts/mount-UUID.adapter.json
volume/mounts/mount-UUID.log
volume/mounts/mount-UUID/ready.json
volume/mounts/mount-UUID/helper-report.json
```

记录 argv、请求选项、namespace、PID、`/proc/PID/stat` start ticks、PGID 和实际挂载身份。helper 继承 check 的 PGID，不 daemonize、不新建 session，方便 runner 对本次进程组收尾。adapter 报告 `completed=true` 只表示该次挂载已经 ready 且身份核验通过；每代最终 helper-report 的完成状态及进程收尾必须另查，不能把被强杀的后台 helper 计作通过。

## 挂载选项的实际边界

| 选项 | 行为 |
| --- | --- |
| 默认 | NOSUID、NODEV、NOATIME、allow_other、default_permissions |
| ro/rw | 实际 MS_RDONLY 开关 |
| dev/nodev、suid/nosuid、exec/noexec | 实际内核 flags，后一项覆盖前项 |
| sync/async、dirsync、nodiratime | 实际内核 flags |
| noatime、defaults、allow_other、default_permissions | 明确保持默认行为 |
| remount、bind、move、其他 atime 策略、未知选项 | 明确失败并记录 harness 错误，不冒充已经应用 |

helper 在预挂载 syscall 中实施选项，再用 Statfs 核验相关 flags，不能依赖 go-fuse 对 `/dev/fd/N` 改写既有挂载。只读挂载支持与普通 umount→mount 分开验证；本步不实现原地 `mount -o remount`。自动更新 atime 仍遵循产品 noatime 策略。

挂载成功后的只读 Statfs 校验遇到 `EINTR` 时最多尝试 8 次。非 EINTR 立即失败，连续 8 次中断仍明确失败，不发布 ready；沿原流程卸载、join 并保存错误。每代报告的 `mount_statfs_attempts` 记录实际尝试数，成功的 ready 报告也保留该值。重试仅限这一次只读校验，不重放 mount、数据写入或其他系统调用。

adapter 可登记多个自有 source。runner 的显式 `--scratch` 用第二条 source 记录接入独立新 FUSE 卷，先初始化并普通卸载，再交给上游真实清空/复挂流程，详见[runner 的 scratch 边界](xfstests-runner.md)。非块 source 会让上游要求真实块设备的用例正常 NOTRUN；不能伪造上游 `_notrun`、改测试预期或把 harness 限制算作文件系统通过。真实 scratch 兼容结果需要另行绑定执行证据，原 TEST 重挂报告不扩展为 scratch 通过证明。

## 轻量验证

```bash
CGO_ENABLED=0 GOWORK=off go test scripts/xfstests-mount.go scripts/xfstests-mount_test.go
PYTHONDONTWRITEBYTECODE=1 python3 scripts/xfstests-mount-adapter_test.py -v
```

这些测试覆盖 Statfs 的首次/重试成功、最后一次成功、非 EINTR 立即停止与连续 8 次 EINTR 失败，以及选项 flags、拒绝未知选项、卷复用与身份错误、报告不覆盖、目标已有挂载、namespace/marker/binary 校验、代际报告和 PGID 继承。Python 测试使用 mock，不执行真实 mount/umount；不能以此声称真实内核重挂、完整 xfstests 或磁盘性能通过。真实验证应在新 owned 卷上写入确定内容，普通卸载后同卷复挂校验内容，分别检验 ro 拒写、rw 恢复及每代正常关闭。

2026-11-12，主任务在新隔离卷和私有 mount namespace 中独立执行上述真实流程：初次写入/fsync、rw 重挂读回并继续写、ro 重挂读回且创建返回 EROFS、未知选项拒绝且没有残挂载，全部通过。初次及两次成功重挂的 helper 均 exit 0、最终报告 completed=true；未改宿主 mount.fuse 或既有 `/cpfs`。具体源码/二进制摘要、执行者、原始报告与日志路径见[验证摘要](xfstests-remount-validation-20261112.json)。这项验证仅覆盖 bbolt 的重挂工具流程。
