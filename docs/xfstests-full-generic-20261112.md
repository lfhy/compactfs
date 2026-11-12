# 2026-11-12：完整 generic 双引擎基线

旧版本的完整 `generic` 枚举已经结束：Bbolt 与 Pebble 各选择 809 项，各完成 796 条 attempt 记录、另有 13 项明确的环境阻断。原始 FAIL、NOTRUN、HARNESS_ERROR 和清理警告全部保留。这份报告发布旧完整基线；修复版 `f053efa` 的 25 项 × 双引擎、每项 600 秒[重点复验](xfstests-fixes-validation-20261112.md)已经完成，其结果独立发布，不回填下表。

| 元数据引擎 | PASS | FAIL | NOTRUN | HARNESS_ERROR | ENVIRONMENT_BLOCKED | 选择总数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bbolt | 118 | 49 | 607 | 22 | 13 | 809 |
| Pebble | 117 | 50 | 610 | 19 | 13 | 809 |

每行前四列合计 796。NOTRUN 是上游真实前置条件未满足，不计为 PASS；HARNESS_ERROR 包括工具初始化失败、预算超时和清理问题，不全部解释为产品死锁。完整枚举的范围是该 checkout 的 **generic 809 项**，不是所有文件系统目录共 2204 项，也不是完整 POSIX 认证。它与此前[27 项轻量回归](xfstests-metadata-validation-20261112.md)的范围、源码和结果分别保存。机器可读结果与原始证据 SHA 见[配对 JSON](xfstests-full-generic-20261112.json)。

## 版本、确认边界与实际环境

- 上游为未修改脚本的 `xfstests-dev` 提交 `d07dca72d2455f4ba8c660ad4c008541ccccb707`；包括 non-auto 用例，逐项顺序执行。`tests/fuse` 和 `tests/shared` 在此 checkout 不存在。
- 冻结控制器源码为 `e4d4c4281a28b2dca9328303bc85b6e4dc9f8ee8`。挂载 helper 是先前 `e642c22` 构建的独立二进制，SHA256 为 `e42d4c86fa34284110018c643f3ce5619ec3a45bb19ee6cdf79756b70068e9e9`；不能用控制器提交替代 helper 身份。
- 冻结 runner SHA256 为 `fb4c5409eeb77ef4828410a9eb7e3c66c96783161bf188f2fb480a40a82acee2`，adapter 为 `cdfe021937140b3d71e24680b996e29ad13274492370f3a259e422568c108211`。两引擎的 helper、runner、guard、选择清单和阻断策略相同。
- helper 直接组装生产 core/FUSE，plain `fuse`、唯一 source、Local backend、raw codec、4 MiB chunk、backend Sync，无 staging/history/backup。每项新建独立 TEST 和 SCRATCH FUSE 卷；复挂保留该项自有卷身份，不提供真实 block-device scratch/pool。显式 `--allow-dev`，默认策略和普通 CLI 挂载不同，不能将本轮结果外推到远端或所有配置。
- 宿主 Linux `6.12.0-211.73.1.el10_2.x86_64`；私有 mount/PID namespace、私有 mount.fuse overlay、临时目录和自有 cgroup。工作区是新建 256 GiB sparse image、`/dev/loop123`、XFS，归属清单核对 inode/大小/实际 backing 与 mount。没有将用户已有块设备当作 scratch。
- 父/叶资源配置为 16 GiB 内存、CPU 配额 800%、effective CPU 0–7、TasksMax 2048；旧轮每项预算 120 秒。两引擎终态叶组的 `memory.events` 与 `pids.events` 均为 0。父组曾达到约 16 GiB，`memory.events max` 增长而 `oom/oom_kill` 为 0，说明存在父组内存上限回收压力，不能写成完全无资源约束。父计数跨轮累计，终态采样还可能包含后继重点回归，不能归因到某一项。

[runner](xfstests-runner.md)与[重挂工具](xfstests-remount-harness.md)解释进程、source、卷、逐代 helper 报告和挂载 flag 的归属。外部 namespace 不虚拟化 sysctl、模块、CPU 或 keyring，不能只凭 namespace 标签声称全局副作用已隔离。

## 门禁、前置条件与清理

13 项 ENVIRONMENT_BLOCKED 不执行，不伪造上游 NOTRUN：`108/349/350/351/704/730/731/767/803/804` 会替换或删除全局 scsi_debug、直接测试合成块设备；`650` 会热插拔 CPU；`577/625` 会清除无法通用恢复的全局 fs-verity keyring。

root 显式允许 drop_caches、compact_memory 与 split_huge_pages 这类 VM 触发；缓存内容和页布局不描述为可逆恢复。没有逐写 syscall trace，源码含触发路径也不等于每次实际执行。`750` 两引擎实际通过；`751` 两引擎真实 NOTRUN，但并非内核没有 debugfs：当时同 target 有三层挂载，官方 `findmnt` 表达式返回三行 `debugfs`，单值判断失败。两次只读 namespace 观察单独保留，后继修复隔离工具也不能改写本轮结果。

每轮 796 项的 guard before/after 均退出 0，全部 after 报告 completed，未缺失、未发现待恢复控制值变化。guard 保存并核对 13 项 sysctl，包括 dirty ratio/bytes 两对互斥字段；按原非零一侧最后恢复并统一读回。kmemleak/clear_warn_once 保持不可写。这个结论不表示所有修改 sysctl 的测试主体都执行过，例如 `597/598` 因缺 fsgqa2 提前 NOTRUN。

两轮最终所有 attempt 都 `cleanup_safe=true`、`safe_to_continue=true`，bootstrap 无错误、无残留 cgroup PID 或测试挂载；exit 1 表示有失败结果，不能当作 bootstrap 清理失败。仍须保留以下收尾警告，不能声称所有 helper 都正常优雅关闭：

| 引擎 | 强制 detach 的用例 | 其他收尾警告 |
| --- | --- | --- |
| Bbolt | 340/344/345/346/354/761 | 564 初始 helper 退出 1 |
| Pebble | 340/344/345/346/354/551/761 | 564 初始 helper 退出 1 |

每轮有 30 项 NOTRUN 由用户/工具环境缺失引起：25 项缺 fsgqa、2 项缺 fsgqa2、241 缺 dbench、772/780 的 file_attr 未构建。完整原因与 ID 在外部逐组清单中。reflink/dedupe 的 helper 真的执行能力探测，不能只因提示含 filesystem type 就归成静态白名单；026 的 ACL 最大数、402 的时间范围、453/454 的任意字节名字才是已确认的类型映射门禁。原 sparse 门禁也涉及 st_blocks 能力，不等同于所有 FUSE 都不适用。

## 预算与两个引擎的差异

`208` 的普通无错成功路径固定运行 200 秒；异常 EIO 分支可能更早成功。`323` 顺序启动两次 helper，每次至少运行 60 秒，另有线程启动与清理；参数 100 是线程数。CPU 8+ affinity 失败是该 helper 预期允许并过滤的环境差异，不能单独改判为环境阻断。这两项的 120 秒超时不构成产品死锁证据。

`761.full` 明确记录 `blocksize=1 filesize=67108864`。官方按 f_frsize 取得该值，每个块创建两线程，把通常 4 KiB 下 16,384 次循环放大成 67,108,864 次、约 1.34 亿次线程创建；不能仅改成 600 秒就声称预算充足。`795` 自身有五轮各 20 秒运行窗口，Bbolt 在约 113 秒通过，120 秒余量很小。其他固定工作量超时也保留原始状态，不能仅凭超时判断死锁或能力不支持。

规范化每轮独有 source/path 后，796 条完成记录中仅四项状态不同，其余 792 项的状态和 NOTRUN 原因一致：

| 用例 | Bbolt | Pebble | 实际证据 |
| --- | --- | --- | --- |
| 209 | PASS | FAIL | 普通 pread 在 O_DIRECT writer 前进后读到旧字节；单轮差异不能证明 Pebble 引擎特有原因 |
| 457 | HARNESS_ERROR | NOTRUN | Bbolt readiness 遇 EINTR；Pebble 真正到达 reflink 前置门禁 |
| 594 | HARNESS_ERROR | NOTRUN | Bbolt readiness Statfs EINTR 令 check 初始化中止、缺预期 XML；Pebble 到达 quota 门禁 |
| 690 | HARNESS_ERROR | NOTRUN | 同类初始化 EINTR；Pebble 到达 raw block 门禁 |

## 已修复的边界与仍未通过的 MAP_PRIVATE

`f053efa` 已包含六项独立产品修复，以下链接给出对应源码与范围验证；它们的上游修后结果须由另行进行的重点复验报告给出：

| 修复 | 说明 |
| --- | --- |
| 未实现 xattr 的 SET/REMOVE 错误码 | [能力拒绝](xfstests-xattr-capability-20261112.md)，没有新增持久 xattr/ACL |
| 隐式洞截短不再破坏短对象范围 | [sparse truncate](xfstests-sparse-truncate-20261112.md) |
| SEEK_DATA/SEEK_HOLE 的 EOF 边界 | [SEEK 契约](fuse-seek.md)，仍是保守 all-data 表示 |
| Statfs 首选 I/O 粒度与容量单位分离 | [预分配诊断](xfstests-fallocate-statfs-20261112.md)，Bsize 4096、logical Frsize 1 |
| 接受写入前拒绝溢出范围 | [整数边界](write-range.md)，没有宣称支持接近 8 EiB 的文件 |
| Create 与 Open 统一 DIRECT_IO | [读取一致性](fuse-create-coherence-20261112.md)，保留 standalone 与上游整项的区别 |

另外，工具对预挂后的只读 Statfs 仅在 EINTR 时有界重试 8 次并记录次数；不是自动重放 mount 或写入，也不删除上述旧失败。

新 helper 的最终四轮独立官方 `mmap-rw-fault` 证据绑定 **f053efa**，覆盖 Bbolt/Pebble 的 normal 和 `-2`，均退出 1、报告 `pwrite is broken`：失败发生在第三个普通 O_RDWR、同 inode 的 MAP_PRIVATE 源 pwrite 阶段，后面的 O_DIRECT 和 `-2` 附加阶段尚未到达。四个自有卷均普通卸载成功、helper 退出 0/completed、无残挂载。旧诊断中的普通 pread/重映射观察没有在这四轮重新执行，不冒充新版本证据；共享 mmap 通过也不能推出这个私有映射边界已修复。

## 生产部署是独立事件

`/usr/bin/compactfs` 与 `/usr/bin/cpfs` 对应的 `/cpfs` 服务已更新到 clean `f053efa9878bc1946dc18bef1acdac392dee634e`，二进制 SHA256 为 `b8fcf266f498e660fb6e32e74e283afa961711f3e0971f349598cc6a00c489d9`。配置 SHA 未变、未替换数据根；跨正常卸载重挂的 preservation marker 读回成功后删除。此前成功的 smoke 覆盖硬链接、符号链接、Unix socket、共享 mmap、fsync 读回和显式时间，不能替代新版完整 xfstests 或 MAP_PRIVATE 验证。

当前用户 cron @reboot 已登记同一配置的开机挂载，记录的是注册和运行态检查，没有实际重启服务器。更新时，旧服务因测试 namespace 继承的 `/cpfs` clone 延迟退出；root 只在该自有 namespace 普通卸载继承 clone，没有动 TEST/SCRATCH，也未 force/kill，旧 owner 正常关闭后才替换二进制。该事件发生在旧 Pebble 运行期间，完整轮仍使用上述冻结 helper；服务已部署和完整基线已结束，是两个不同的事实。
