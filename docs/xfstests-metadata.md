# xfstests 元数据兼容性验证

目标是让 meta 提供本地文件系统的命名、属性、目录与并发可见性，同时保持明确的持久化确认边界。xfstests 用于检验行为；吞吐、分配与锁等待另行测量，不能用测试完成时间替代性能对照。

## 2026-11-12 最终集成

固定主树产品 `46d241ec`，bbolt 与 Pebble 分别完整执行选定的 27 个轻量元数据用例，均为 **27 PASS / 0 FAIL / 0 NOTRUN / 0 HARNESS_ERROR**；另有两项默认 nodev 控制 PASS。56 个 helper 全部正常关闭，无自有挂载残留。源码、命令、设备策略与限制见[本轮报告](xfstests-metadata-validation-20261112.md)和[原始摘要](xfstests-metadata-validation-20261112.json)。这不是完整 xfstests 认证；以下历史失败记录保持原样。

## 2026-11-11 基线

产品源码基于 `738a4f5`，上游 xfstests 为 `d07dca72d2455f4ba8c660ad4c008541ccccb707`，原生引擎为 bbolt。[原始证据摘要](xfstests-metadata-validation-20261111.json)绑定 helper 与工具源码 SHA、逐例 xunit/失败输出和原始报告路径。

| 结果 | 用例 | 说明 |
| --- | --- | --- |
| PASS（6） | 002、006、088、126、245、637 | 本轮选定的硬链接、目录、权限等行为 |
| FAIL（1） | 035 | 打开的目标文件被覆盖时 EBUSY；被覆盖目录的旧 FD 无法 fstat |
| FAIL（3） | 221、236、309 | futimens/link 的 ctime、目录覆盖 rename 的 mtime/ctime |
| FAIL（1） | 471 | rewinddir 检查缺少 `.`/`..` |
| NOTRUN（3） | 023、024、025 | 需要 symlink 支持 |
| NOTRUN（1） | 184 | 设备 mknod 前置检查失败；不代表当前 FIFO/socket 能力均缺失 |

15 例无 HARNESS_ERROR，所有 helper 正常关闭、后台队列排空，自有挂载全部卸载。**这份基线暴露了真实兼容缺口，并未通过全部所选测试，也不是完整 xfstests 认证。** 后续修复保留本次失败证据，另外记录重跑结果。

随后补充[race helper 清理验证](xfstests-cleanup-validation-20261111.json)：上游已经卸载时，runner 等待 helper 完成关闭和 race runtime 的退出延迟，避免向正在正常退出的进程发 SIGTERM。修复后 race 002 通过、471 保留真实兼容失败；正常构建 15 例仍为 6/5/4/0，无自有挂载残留。

## 目录虚拟项修复后

在 `0a47474` 基础上应用目录修复，再用同一套未修改的上游测试分别验证两种原生引擎；[配对证据](xfstests-directory-validation-20261111.json)保存 dirty 源码、补丁、正常/race helper 摘要和逐例原始报告。

| 引擎 | PASS | FAIL | NOTRUN | HARNESS_ERROR |
| --- | --- | --- | --- | --- |
| bbolt | 7 | 4 | 4 | 0 |
| Pebble | 7 | 4 | 4 | 0 |

`generic/471` 从缺少 `.`/`..` 的 FAIL 变为 PASS，其余分类不变；035、221、236、309 仍然失败。race helper 的 002/471 都通过，无 race 报告。全部 helper 正常关闭、队列与错误计数为零，自有挂载全部卸载。

修复只在 FUSE 适配器生成两个虚拟目录项，cookie 为 1/2，真实条目从 3 开始；不新增持久 dentry。`..` 读取当前父 inode，覆盖打开目录后的跨父 rename；READDIRPLUS 不为虚拟项增加 Lookup 引用。真实内核回归覆盖两种引擎、24/32/64/4096 字节 getdents64 缓冲、seek/rewind、模式切换，以及每引擎 10,000 项六轮分页；过小回复可以安全回退，不漏掉 `.!` 等真实名字。

合入后的全量 Go 测试、vet、纯 Go 构建和相关包 race 均通过。本轮是兼容性验证，没有测量业务吞吐，也未替换或重启现有挂载。

随后对 `Namespace.Modify` 做等待期间释放 RAM 锁的优化，再次重建 helper 并对两引擎完整重跑相同 15 例，分类保持 7/4/4/0；[后续证据](metadata-modify-progress-20261111.json)另行绑定 `643a064` 基线、Modify 补丁和 helper SHA，不覆盖目录修复的原始报告。

## 持久 orphan 修复后

最后打开链接删除/覆盖已接入真实 core 生命周期，名字先消失，旧 FD 继续使用 Nlink=0 的原 inode；目录 FD 通过真实引用保留元数据。两引擎单独重跑原 `generic/035` 均 PASS，helper 正常关闭且挂载清空。生命周期、SIGKILL+journal、备份与引用验证见[打开后删除与覆盖](open-unlink.md)，未把这一例的结果扩展成完整 xfstests 认证。

## 工具与隔离边界

2026-11-12 将可选白名单扩为 26 例，新增 005、080、215、257、313、360、532、676、736、755、799，覆盖符号链接、mmap/截断时间、目录 cookie/并发 rename、statx 与链接计数。[审计记录](xfstests-scope-audit-20261112.json)绑定逐例上游 SHA、前置能力和负载；这是运行范围审查，**不是通过记录**。目录用例最多创建 5,000 个空文件，不纳入大规模压力组。现有 023/024/025 还需分别验证普通 rename、NOREPLACE 和 EXCHANGE；184 必须能实际访问自建字符设备，仅保存 rdev 不算实现。

[verify-xfstests.py](../scripts/verify-xfstests.py) 对已经构建的上游 xfstests 保留显式27例 `--tests`，另以 `--all` 明确选择完整 suite 数字脚本。完整枚举、环境隔离、断点续跑和数据回收见[runner说明](xfstests-runner.md)；工具支持不表示全集已经通过。每例使用全新元数据、Local backend、唯一 source 和独立 FUSE 挂载，不配置 scratch 设备，不格式化块设备、不访问现有 `/cpfs`。测试结束只回收本次子进程和挂载；保留原始 xunit、日志、失败输出及 SHA。

[xfstests-mount.go](../scripts/xfstests-mount.go) 直接组装生产 `fs/core` 与 `export/fuse`：raw、4 MiB chunk、backend 同步、无 staging/history/自动备份，4 个 worker、有界队列和缓存。通过预挂载 `/dev/fuse` FD 交给 go-fuse，提供上游所需的 plain `fuse` 类型和唯一 source。产品 CLI 默认使用 `fuse.compactfs` 且 source 相同，因此没有用 CLI 二进制冒充这次被测挂载。

需要上游测试自行卸载再挂载 TEST_DIR 时，使用[私有 namespace 重挂工具](xfstests-remount-harness.md)。它显式登记自有卷并逐代保留证据；不安装宿主 mount helper，不扩展上述历史报告的通过范围。

挂载 helper 的 SHA、构建信息与实际 source/type/target 会被核对。上游 check 和测试判断保持原样。每例独立启动可避免失败后的上游恢复卸载影响后续用例；最早一次共用挂载尝试中的后续 mountfail 不计为产品兼容失败。

## 复现

先按[上游说明](https://git.kernel.org/pub/scm/fs/xfs/xfstests-dev.git/tree/README)在独立目录构建测试程序。本轮上游 revision 与依赖、命令见配对验证记录；不安装系统 mount helper，不替换产品程序。

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/xfstests-mount scripts/xfstests-mount.go
python3 scripts/verify-xfstests.py \
  --xfstests /path/to/built/xfstests --mount-helper bin/xfstests-mount \
  --root /data1 --engine bbolt --allow-dev \
  --tests generic/002 generic/005 generic/006 generic/023 generic/024 \
          generic/025 generic/035 generic/080 generic/088 generic/126 \
          generic/184 generic/215 generic/221 generic/236 generic/245 \
          generic/257 generic/309 generic/313 generic/360 generic/423 \
          generic/471 generic/532 generic/637 generic/676 generic/736 \
          generic/755 generic/799
```

`--engine pebble` 使用相同 Namespace/FUSE，原生引擎另选。默认每例超时 120 秒；完整列表显式 allow-dev，以实际执行设备节点用例。默认 nodev 控制去掉该参数、仅运行 002。`--tests` 仍限定已审查列表；完整 suite 使用 `--all --suites generic`，不接受组名或通配符。执行完整选择前需审查其全局影响并准备专属环境；只读枚举不执行 `check -n`。

权限测试临时使用其他 UID，工作目录的祖先必须允许遍历；只调整本次自有目录，不能修改用户已有目录权限。所有进程必须退出、所有自有挂载必须卸载后，case 才算完成。

结果分为 `PASS`、`FAIL`、`NOTRUN` 和 `HARNESS_ERROR`。缺少前置能力造成的 NOTRUN 不等于通过；超时、挂载不匹配或清理失败不能解释成 POSIX 行为差异。v2 报告的 completed 表示整个所选列表已完成清理或已独立记为 ENVIRONMENT_BLOCKED；必须同时查看 counts、environment_blocked 与每次 attempt，不能由 completed 推断通过。FAIL/HARNESS_ERROR 使 runner 返回非零。

## 已知边界

当前 meta 仍以单独 inode、dentry 和 chunk 引用记录保存状态。RAM 属性查询与持久化索引共享事务顺序；普通修改接受、backend 提交、显式 fsync 与恢复是不同边界。共享 Engine 不等于分布式共识；本轮测试不覆盖集群、故障恢复或掉电。

首轮验证已经发现以下兼容差异，后续以配对报告和修复后的真实重跑为准：

- 最后链接的打开删除/覆盖已按[持久 orphan 生命周期](open-unlink.md)实现；generic/035 在两引擎均已单独 PASS，覆盖文件/目录旧 FD 的 fstat。FUSE cwd/O_PATH 与远端 FD 跨失效 term 不由此承诺。
- 当前 schema v6 保存独立 atime/mtime/ctime，命名操作维护父目录时间，默认 noatime；运行期 WriteStamp 保持延迟提交与显式属性修改的顺序。历史报告中的时间戳失败保留，当前通过范围以各次新报告为准，不能把 FUSE 回复补当前时间当作持久实现。
- FUSE 的 `.`/`..`、cookie、seek/rewind 与移动后父 inode 已按上述范围修复并重跑；目录被删除/覆盖后旧 FD 的 fstat 已由持久 orphan 生命周期接入并通过 035。
- symlink、设备 mknod/rdev 与原子 renameat2 已接入共享层和 FUSE；设备访问需显式 dev。ACL/xattr 仍未实现，不能以缺少前置条件造成的 NOTRUN 声称对应测试通过。

这些问题与性能目标同时维护。优化读锁、开文件或批处理时，应保留原子 rename、别名共享、旧/新状态完整可见，以及错误回滚和持久性；不通过减少校验、漏目录项或提前确认换取速度。

## 设备节点用例与挂载策略

白名单现为 27 例，新增 423 审查记录见[设备范围审计](xfstests-device-scope-audit-20261112.json)。423 用 20 KiB 普通文件、目录、FIFO、symlink、硬链接和 AF_UNIX 检查 statx；自建字符 1:3 与块 7:123 节点只查询属性，不打开块设备。184 会写入自建 null 字符节点，因此需显式允许设备访问：

```bash
python3 scripts/verify-xfstests.py --xfstests /path/to/xfstests \
  --mount-helper /data1/xfstests-mount --root /data1 --engine bbolt \
  --allow-dev --tests generic/184 generic/423
```

helper 与 runner 默认保留 `MS_NODEV`，只有 `--allow-dev` 移除该标志。报告同时记录参数、请求 mount flags 与实际 findmnt options，并核对 dev/nodev 策略；不修改上游检查或预期输出。
