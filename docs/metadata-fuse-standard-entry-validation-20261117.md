# 标准 FUSE 通知权限验证与 strict 挂载修复（2026-11-17）

本轮在现有普通 `/dev/fuse` 完成实际 SDK 的权限正负控，同时修复
`DirectMountStrict` 的一个真实挂载错误。普通与 race 构建各 6 叶、18 次降权
子进程全部通过；没有加载独立内核模块，没有新增吞吐数据，XFS 目标仍未达成。
原始源码、失败、输出、ELF 和回归命令见[机器记录](metadata-fuse-standard-entry-validation-20261117.json)。

## 挂载原失败与最小修复

SDK `Mount` 自动追加独立的 `noatime` 选项。原依赖 direct-mount 只把
dev/suid/exec 类选项从 filesystem data 转成 VFS flags，留下了 `noatime`。
即使调用者显式传入 `MS_NOATIME`，错误 data token 仍在；strict 路径没有回退。

保留原挂载实现的基线，在真实 SDK、普通设备及 core 初始化后返回精确 EINVAL，
所选 `bbolt/entry` 叶实际失败，首个降权子进程尚未执行。原始 FAIL 和保守清理
保留的测试目录均未覆盖，没有将预期失败计为权限 PASS。

候选仅增加 `noatime → MS_NOATIME` 与 `atime → 清除 MS_NOATIME` 两个分支。
修后六次真实挂载均核对普通设备 dev_t/sysfs/进程 FD、fstype/source，以及
nosuid/nodev/noatime、allow_other/default_permissions。该补丁已进入主树；
未知选项转发、选项顺序和显式 flags 的原结构保持。实挂覆盖的是显式 flags 的
SDK noatime 路径，未单独实挂测量默认 flags 或 atime 分支，不作扩大结论。

## 普通通知的真实正负控

每种引擎 `bbolt/pebble/native` 各有独立的 entry/suppressed 夹具，使用具体
本地 core、独占元数据缓存、AllowOther/default_permissions 和 strict mount。
元数据位于新测试目录，chunk 使用内存 backend、raw/4 KiB，不是后端持久性测试。

每叶先允许 UID/GID 65534 子进程在根目录创建，完成同 FD Write → Sync → Close
及元数据屏障。普通 CREATE 会完整失效父属性，因此在权威改权**之前**显式
Stat 根目录并确认 0777，随后直接 core.SetAttr 改为 0755。此后父进程只使用
core 内容 oracle，不从挂载路径刷新父目录；子进程仍必须读过两个控制文件。

普通通知组仅发 `EntryNotify(FUSE_ROOT_ID=1, cachedWarmName)` 并要求 OK，
随后 CREATE 精确返回 EACCES，完整 Namespace 快照和原有内容不变。
无通知负控必须陈旧成功，并验证恰好一个合法新 inode/dentry、分配水位、
属主、权限与内容，其他状态不变；若负控被独立刷新而拒绝，则失败并判无区分力。
本机三个负控均实际陈旧成功。窗口结束后，两组均恢复权限并成功创建。

普通与 race 两轮各有 3 次 EACCES、3 次陈旧成功、15 次成功 CREATE；
18 个子进程均核对四个身份值、空补充组、三个 capability 集为零及双控制文件可读。
每轮六次正常卸载，等待 Server 内部拥有的 Serve/OnUnmount 完成信号、FD 恢复后
才关闭 core；没有应急 detach 或遗留挂载。观察器仅在隔离实验树，未加入生产 API。
元数据屏障不冒充 RELEASE join，控制文件可能触发刷新，不能把 GETATTR 归因于 CREATE 本身。

## 记录与适用边界

保留静态 V1/V2；最终 V3 仅把测试目录放到协调器独占创建的 stage base，
避免卸载恢复误触并发同类实验。仅本次新目录开放祖先遍历权限，不改 `/data1`。
一次准备核对误用清单顺序而失败，发生在源码复制和 Go 调用前；按路径逐项核对
证明没有路径或字节差异后独立继续，首失败单独保留。格式化及三次编译均有记录。
普通与 race 的 parent stderr 各有两条 `Found 0 WALs` 信息，子进程 stderr 均为空。

主树修后完成 `CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...`、
`go build -trimpath -o bin/compactfs .` 和相关 FUSE race 回归；受影响包先行测试也通过。
构建及测试期间两处分支源码不变，安装二进制未替换，生产挂载未修改。

这些实际结果只证明普通 EntryNotify/root1 的夹具有区分力及 strict 挂载修复，
不覆盖 Delete、ACL、多 writer、跨导出、断电恢复、完整 xfstests 或吞吐。
[私有 Entry DAC](metadata-fuse-parent-entry-dac-compile-20261117.md)及私有内核
mask/版本围栏仍未运行，不能将本轮计入其通过数。该旧编译文档曾把实际
`meta.EngineBolt` 叶误写为 bolt，现按源码更正为 bbolt，旧 JSON 原文保留。
