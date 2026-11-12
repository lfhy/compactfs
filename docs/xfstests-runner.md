# xfstests runner 的完整选择与收尾

[verify-xfstests.py](../scripts/verify-xfstests.py) 通过 `--tests` 逐项选择数字脚本，通过 `--all` 枚举完整 suite。两种选择的 `--list` 都只读脚本并输出名称和 SHA，不运行 `check`、`check -n`、Git、helper，也不创建测试卷。逐项选择不再限于最初27例，便于修复后独立复验；必须是实际存在、非符号链接、可执行的 `suite/NNN` 文件，重复项或非法路径直接报错。完整执行所需的资源审查同样适用于逐项选择。

```bash
python3 scripts/verify-xfstests.py --xfstests /path/to/xfstests --all --list
python3 scripts/verify-xfstests.py --xfstests /path/to/xfstests --all --suites generic --list
python3 scripts/verify-xfstests.py --xfstests /path/to/xfstests --tests generic/075 generic/285 --list
```

默认 suite 为 generic；可指定其他实际存在的目录。不存在的 shared 等目录明确报错，不忽略。上游 `d07dca72` 有809个 generic 数字脚本；数字来自枚举，不代表执行或通过。未启用 scratch 的用例可真实 NOTRUN，不能称完整能力验证。

执行前由操作者准备实际隔离、资源预算和 mount adapter；runner 不创建 VM、mount namespace 或块设备，不安装系统 helper。`--isolation-label` 只是说明，报告另记录真实 namespace、boot ID 和系统身份。上游可能访问 sysctl、debugfs、模块等全局设施，专属 TEST_DIR 本身不能隔离这些影响。

```bash
python3 scripts/verify-xfstests.py --xfstests /path/to/xfstests \
  --mount-helper /data1/xfstests-mount --root /data1/owned-workspace \
  --all --engine bbolt --timeout 120 --allow-dev \
  --isolation-label owned-host-mount-namespace \
  --state-guard /path/to/reviewed-state-guard.py \
  --environment-blocked /path/to/reviewed-blocked.json --discard-volumes
```

`--tests` 和 `--all` 都逐例创建全新 Namespace/Local backend/唯一 source，初挂与上游重挂使用相同 dev/nodev 配置。runner 将本次 mount namespace、source/卷/target/engine/helper SHA 写入自有 adapter registry，通过 `CPFS_XFSTESTS_ADAPTER_CONFIG` 交给独立 mount adapter。此参数不负责使系统 `mount -t fuse` 找到 adapter；外部环境必须正确配置。

验证[独占内核元数据缓存](metadata-kernel-cache.md)时，helper 和 runner 须显式传 `--exclusive-metadata-cache`，默认 false。该策略绑定卷身份、TEST/SCRATCH、registry、逐代 ready/final 及 run/attempt；resume 继承原值，显式更改被拒绝，adapter 不能在复挂时丢失它。它与产品 CLI 的 `--kernel-metadata-cache` 入口不同；默认 SDK helper 的一秒 TTL 回归不证明长缓存正确。

上游将 `MOUNT_OPTIONS` 当 mount 参数列表展开，因此配置使用 `MOUNT_OPTIONS='-o dev,nosuid,noatime'` 或 `'-o nodev,nosuid,noatime'`，与 helper 初挂实际 flags 一致。shell 展开必须恰好得到 `-o` 和完整 CSV 两个参数。只写 `dev` 会成为错误的位置参数；漏掉 noatime 会让只检查配置的 `_require_atime` 错误放行。两种策略均由真实 shell 展开回归验证，正在运行的旧基线和报告不改写。

显式 `--scratch` 为每个 attempt 再创建独立的 `scratch-volume`。它与 TEST 卷拥有不同 source、元数据库、backend 目录和 target，使用同一存储引擎及 dev/nodev 策略。runner 先真实挂载 scratch 初始化新卷，核对 ready/实际挂载身份后执行普通 `umount -i`，等待 helper 正常退出和最终 completed 报告；任何失败都不启动 check。随后上游通过第二条 registry 记录重新挂载原 scratch 卷。

```bash
# 在已准备好的私有 mount namespace 中执行；其他资源审查参数同上。
python3 scripts/verify-xfstests.py --xfstests /path/to/xfstests \
  --mount-helper /data1/xfstests-mount --root /data1/owned-workspace \
  --all --engine bbolt --scratch --timeout 120
```

`--scratch` 执行前核对 namespace 可见的 `/sbin/mount.fuse` 与随仓 adapter 的 SHA；缺少或版本不匹配直接报配置错误，不运行用例。上游 FUSE `_scratch_mkfs` 的 mount→清空→umount 路径实际执行，runner 不伪造 mkfs 成功、不修改上游脚本。`SCRATCH_DEV` 是唯一非块 source tag；要求块设备、特定 ioctl/日志/池或其他未知能力的用例仍由上游真实 NOTRUN/FAIL 判定。默认不启用 scratch，原27例及 `--all --list` 的只读行为保持不变。

两卷共享操作者提供的工作区容量预算；新增 scratch 不创建块设备或 loop，也不保证满足所有测试的磁盘、内存或时间要求。容量预算和 StatFS 对测试前置判断的影响必须在执行报告中说明，不能把 ENOSPC 或超时改作通过。scratch 只在本 attempt 内复挂，不跨用例复用；上游 FUSE 清空流程的实际覆盖范围保持原样。

`--state-guard` 只执行固定 argv `python script before|after case_root`，不经 shell，每次15秒上限。before 在 helper 启动前，after 在清理后，即使启动/测试失败也执行。非零、超时或异常都记 HARNESS_ERROR；before/after 失败均停止后续用例。guard 只能由另行审查过的脚本提供可恢复状态范围，runner 不自行猜测系统恢复策略。环境阻断文件是 `{"generic/NNN":"具体环境限制"}` 字典；这些条目保留在完整 selection 中，单独报告 `environment_blocked`，不执行、不伪装上游 NOTRUN。

每个 `attempt-NNNN` 保留配置、check/helper 日志、原始 xunit、case JSON、初挂及全部重挂的 ready/final/adapter 报告和 SHA。报告增量原子发布；后续重试创建新 attempt，不覆盖原证据。

```bash
python3 scripts/verify-xfstests.py --resume /data1/owned-workspace/cpfs-xfstests-RUN
python3 scripts/verify-xfstests.py --resume /data1/owned-workspace/cpfs-xfstests-RUN \
  --retry FAIL HARNESS_ERROR --discard-volumes
```

默认仅重试 HARNESS_ERROR，已完成 PASS/FAIL/NOTRUN 不重跑。resume 要求 helper、上游 revision、所选脚本 SHA、环境阻断、state-guard 和 scratch 模式与原运行一致；更换版本另建运行。省略 `--scratch` 会继承原 run 的模式，不能在续跑中给无 scratch 的 run 增加 scratch。每次调用记录实际参数、隔离和 timeout。`--discard-volumes` 仅影响本次新 attempt；旧 attempt 的 payload 保留。

check 单例超时、挂载参数不支持或其他 HARNESS_ERROR，在确认收尾安全后继续下一例。runner 始终停止 check 的自有进程组，即使 check 主进程已经退出；Linux subreaper 处理逃离原进程组的本次子孙。先正常退出两边 helper，超时才核对 source/type/target 并卸载本次挂载。残留进程、整个 attempt 内任何子挂载、归属不符或 guard 恢复失败会停止后续用例；不会对身份不符或未审查的子挂载执行通用强拆。SIGTERM/中断经过 finally；SIGKILL 无法保证清理，resume 对未完成或没有安全收尾证明的 attempt 拒绝自动继续，即使当前已看不到旧挂载/进程组，也不能排除逃逸子孙；需人工核对并另建运行。正常完整 attempt 之间的断点可以续跑。

可选 `--discard-volumes` 在 helpers/子孙均退出、volume 及其所有子挂载消失、挂载报告已经复制到 case 的 `mount-evidence` 后，删除本 attempt 的新建 volume 数据。PASS 与失败都可回收，但日志/xunit/报告不删；证据复制或归属检查失败则保留数据并停止，避免后续容量失真。runner 不删除现有用户卷、原始块设备或 `/cpfs`。

启用 scratch 时，同步保留 `scratch-initial-mount.log`、scratch 初始化普通卸载 argv/进程身份以及 `scratch-mount-evidence` 中的初代和全部 adapter 代际报告。case JSON 的独立 `scratch` 字段记录其卷身份、正常初始化、最终退出与证据；不能用 TEST helper 成功替代 scratch helper 成功。两套证据分别复制后才允许对应 payload 回收，任何残留子挂载都禁止回收两边数据。

收尾还扫描整个 mount namespace 的已知唯一 TEST/SCRATCH source；即使用例把自有挂载移到 attempt 目录外，也不得误报 cleanup_safe。发现残留 source 即停止下一例、禁止删除数据，并保留实际 target/type/mount ID；不对未知目标执行通用强拆。

结果仍分 PASS、FAIL、NOTRUN、HARNESS_ERROR，环境阻断另列。`completed` 仅表示所有选择已完成并安全清理或已独立阻断；检查四类 counts 和 environment_blocked 才能判断范围。FAIL/HARNESS_ERROR 使返回码非零；NOTRUN 和阻断都不是通过。

runner 自身回归使用假 checkout、模拟报告及自有 dummy 进程，不运行上游或挂载：

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-xfstests_test.py
```

工具回归包含 scratch 初始化失败不启动上游、双 registry/source/config、默认单卷、双 helper 清理、scratch 子挂载阻止后继、独立留证及 resume 模式绑定。使用 mock 和自有 dummy 进程，不等于真实 scratch 或完整 xfstests 通过；真实全集、scratch 能力和产品兼容结果需要独立执行记录。

2026-11-12，主任务在私有 namespace 的新卷上独立验证带 scratch 的 `generic/002` 和 `generic/006`，两项均 PASS，bootstrap completed=true、errors=[]，cgroup 无残留。原始 run 为 `/data1/compactfs-xfstests-full-5yu7jf78/workspace/host-namespace-u0l95iw_/cases/cpfs-xfstests-u3oxehs_`，日志为同工作区 `full-harness-smoke-attempt3.log`。此前错误 MOUNT_OPTIONS 导致的两项 HARNESS_ERROR 保留在旧 run，未作为通过；这两项冒烟不代表809例通过。
