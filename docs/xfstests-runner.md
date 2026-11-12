# xfstests runner 的完整选择与收尾

[verify-xfstests.py](../scripts/verify-xfstests.py) 保留已审查的27例 `--tests`，增加显式完整 suite 枚举。`--all --list` 仅扫描可执行数字脚本并输出名称和 SHA，不运行 `check`、`check -n`、Git、helper，也不创建测试卷。

```bash
python3 scripts/verify-xfstests.py --xfstests /path/to/xfstests --all --list
python3 scripts/verify-xfstests.py --xfstests /path/to/xfstests --all --suites generic --list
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

`--state-guard` 只执行固定 argv `python script before|after case_root`，不经 shell，每次15秒上限。before 在 helper 启动前，after 在清理后，即使启动/测试失败也执行。非零、超时或异常都记 HARNESS_ERROR；before/after 失败均停止后续用例。guard 只能由另行审查过的脚本提供可恢复状态范围，runner 不自行猜测系统恢复策略。环境阻断文件是 `{"generic/NNN":"具体环境限制"}` 字典；这些条目保留在完整 selection 中，单独报告 `environment_blocked`，不执行、不伪装上游 NOTRUN。

每个 `attempt-NNNN` 保留配置、check/helper 日志、原始 xunit、case JSON、初挂及全部重挂的 ready/final/adapter 报告和 SHA。报告增量原子发布；后续重试创建新 attempt，不覆盖原证据。

```bash
python3 scripts/verify-xfstests.py --resume /data1/owned-workspace/cpfs-xfstests-RUN
python3 scripts/verify-xfstests.py --resume /data1/owned-workspace/cpfs-xfstests-RUN \
  --retry FAIL HARNESS_ERROR --discard-volumes
```

默认仅重试 HARNESS_ERROR，已完成 PASS/FAIL/NOTRUN 不重跑。resume 要求 helper、上游 revision、所选脚本 SHA、环境阻断和 state-guard 与原运行一致；更换版本另建运行。每次调用记录实际参数、隔离和 timeout。`--discard-volumes` 仅影响本次新 attempt；旧 attempt 的 payload 保留。

check 单例超时、挂载参数不支持或其他 HARNESS_ERROR，在确认收尾安全后继续下一例。runner 始终停止 check 的自有进程组，即使 check 主进程已经退出；Linux subreaper 处理逃离原进程组的本次子孙。先正常退出 helper，超时才核对 source/type/target 并卸载本次挂载。残留进程、任何 volume 子挂载、归属不符或 guard 恢复失败会停止后续用例。SIGTERM/中断经过 finally；SIGKILL 无法保证清理，resume 对未完成或没有安全收尾证明的 attempt 拒绝自动继续，即使当前已看不到旧挂载/进程组，也不能排除逃逸子孙；需人工核对并另建运行。正常完整 attempt 之间的断点可以续跑。

可选 `--discard-volumes` 在 helpers/子孙均退出、volume 及其所有子挂载消失、挂载报告已经复制到 case 的 `mount-evidence` 后，删除本 attempt 的新建 volume 数据。PASS 与失败都可回收，但日志/xunit/报告不删；证据复制或归属检查失败则保留数据并停止，避免后续容量失真。runner 不删除现有用户卷、原始块设备或 `/cpfs`。

结果仍分 PASS、FAIL、NOTRUN、HARNESS_ERROR，环境阻断另列。`completed` 仅表示所有选择已完成并安全清理或已独立阻断；检查四类 counts 和 environment_blocked 才能判断范围。FAIL/HARNESS_ERROR 使返回码非零；NOTRUN 和阻断都不是通过。

runner 自身回归使用假 checkout、模拟报告及自有 dummy 进程，不运行上游或挂载：

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-xfstests_test.py
```

本步只验证工具行为；真实全集、scratch 能力和产品兼容结果需要独立执行记录。
