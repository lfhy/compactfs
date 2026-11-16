# 父属性晚回复测试的 EINTR 重试修复（2026-11-16）

本步修复测试夹具的一次 API 恰一次通知假设，改为逐原始请求核对通知与提交。
普通、race、全部挂载回归及 vet 通过；产品运行时与通知发送候选未改变。
基线为 `7b7c9db263e1002744f2ffa5eb9695dace90b3d1`，产品运行时未修改。
原始日志、冻结计划、格式化 patch、标准库及独立 audit 哈希见[配对 JSON](metadata-parent-wire-retry-validation-20261116.json)。

## 要验证的边界

旧断言把一次成功的 `os.Mkdir` / `os.Remove` 等同于恰一次父目录 fence。
Go 1.26.0 的这两个 API 在内部调用 `ignoringEINTR`；Remove 先尝试 Unlink，再尝试 Rmdir。
诊断只在每个 armed window 的第一次父预栅栏返回 EINTR，之后恢复原正控或 suppress 负控。
没有增加 fixture 手写 mutation retry，也没有改变产品 notifier 实现、元数据或持久化语义。

## 首次命令与原判

两动作各首次执行一次，覆盖 bbolt/Pebble/native × 正负控，共各六叶。
实际 Go 自检 CPU8–15、GOMAXPROCS=8、CGO=0、GOWORK=off。
Mkdir-v2 的六叶均先通过 retry oracle，再因原 strict +1 断言 FAIL，随后正常清理。
冻结 runner 因 Pebble 两条正常 `Found 0 WALs` 信息未入白名单而判 `unexpected-diagnostic-failure`。
该拒绝原判保留；没有 Mkdir 重跑。另存的独立离线 audit 只确认已有观测。
Rmdir-v3 预声明只允许上述精确信息在两个 Pebble 叶各出现一次，其他门不变。
首次 Rmdir Go test 预期 exit 1；严格 runner exit 0，接受六个旧断言反例。

## 逐请求观测

| 每叶 | Raw 尝试 | 连接内 Unique | Status | 每次 fence | 总 fence | 唯一元数据变化 |
| --- | --- | --- | --- | --- | --- | --- |
| Mkdir | Mkdir ×2 | 24→28 | EINTR→OK | 1、1 | 0→2 | entry/dentry/NextInode 各 +1，父 Nlink +1 |
| Rmdir | Rmdir ×2 | 28→34 | EINTR→OK | 1、1 | 1→3 | entry/dentry 各 −1，NextInode 不变，父 Nlink −1 |

Rmdir 的初始计数 1 来自 armed 前的普通 Mkdir 准备；本次实际 RawUnlink 为 0。
Unique 只在一个挂载连接内唯一；每动作是 12 个 `(连接, Unique)` 请求，数值会跨挂载重复。
每次注入失败完整 Go Snapshot 不变；下一次 Before 与前次 After 连续。
每 attempt 仅有一个 active、pre-commit fence；入口/出口 cancel 与 active 均为 false。
每叶只成功发布一个目录元数据像，没有额外成功 mutation。
JSON trace 不编码 Xattrs；离线复算覆盖已编码字段，冻结 Go oracle 另用完整 Snapshot DeepEqual。

## 清理与证据边界

每动作六叶都正常卸载并 join Serve 与两个客户端，关闭 core/engine 后删除六个独立目录。
终态自有进程组为空、mountinfo 前后逐字相同，工具 stderr 为空。
1,573 项全源码和 564 项 runtime-Go/mod manifest 前后内容与哈希一致。
独立 audit 同时复核原始输出、run record、terminal 及其引用哈希；没有改写原证据。
受控结果证明“一次 API 恰一次 fence”存在反例，**不能解释原 notification QA 首次异常**。
原 strict Fatal 在其余 held-query、epoch、lease probe 检查前终止；此处不算完整 late-wire 通过。
没有 FUSE/XFS 性能结论，也没有采用固定 40B 通知运行时。

## 修复与首次验证

夹具逐次记录实际 Raw 请求及其唯一父通知，要求通知 OK/ENOENT 返回后才进入 inner bridge。
通知失败不能进入 bridge，失败请求完整 Snapshot 不变，整个 API 只允许一次目标修改成功。
正常路径与每个窗口首次通知注入 EINTR 共 12 叶、24 个 mkdir/rmdir 窗口；
原 held-query 未完成、epoch 完成、正例新属性、负例旧租约与 FD/卸载清理检查均保留。
不通过把通知总数条件放宽为“至少一次”来允许重试。

| 首次命令 | 结果 | 目标修改窗口 | 负控旧租约 / 无区分力 |
| --- | --- | ---: | ---: |
| 目标普通挂载 | 12 叶 PASS，0 SKIP/FAIL | 24 | 12 / 0 |
| 目标 race 挂载 | 12 叶 PASS，0 SKIP/FAIL | 24 | 12 / 0 |
| 全部 TestMounted | 180 叶 PASS，0 SKIP/FAIL | 24 | 12 / 0 |
| export/fuse vet | exit 0 | — | — |

三组共 72 个目标修改窗口通过，每个目标夹具正常清理 join 四个客户端及 Serve 后关闭 core/engine。
四命令的源码/runtime manifest 前后相同、挂载表相同、自有进程组为空。
实际 Go/test ELF 进程采样 affinity8–15；GOMAXPROCS=8 来自子进程环境，未另加运行时自检。
移入主树前逐项确认所有 Go 源码及 go.mod/go.sum 字节与实际测试树一致；没有因复制重跑。
本步仅提交测试及说明，不采用固定通知帧候选；其[首次失败](metadata-fuse-notify-frame-qualification-20261116.md)仍保留为失败，原因仍未确定。
