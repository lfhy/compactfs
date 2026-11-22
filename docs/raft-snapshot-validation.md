# Weighted Raft 本机 applied snapshot 验证

日期：2026-11-22。环境见[分布式多写验证环境](multiwriter-environment.md)。本步新增 `utils/raft` 的本地 snapshot 保存/恢复，不裁剪 WAL，不开放远端 InstallSnapshot，也未把 Authority 的完整应用镜像接入 payload。

## 数据与持久格式

- snapshot 记录 `generation`、`last_included_index/term`、捕获时 `commit/applied`、cluster/node/config hash、payload 字节数和 XXH3-128。
- 文件固定标记为 `CPFSRSN1`，后接大端 header 长度、JSON header 和 opaque payload；同一目录下的 `weighted-raft.snapshot` 是唯一发布路径。
- 新 snapshot 先写同目录临时文件，逐字节回读验证、fsync、原子 rename、同步目录，之后在 `weighted-raft.db` 的 `weighted-raft-snapshot-v1/anchor` 持久同一 header。
- 启动时要求文件与 anchor 的 generation 单调；文件缺失、旧 generation、header/payload 校验失败、term 与 WAL 锚点不符、payload 超限、快照超过 durable commit 或没有 RestoreSnapshot 回调均 fail closed。
- 恢复先调用应用回调，再从 `S+1` 重放保留的 committed tail；noop 仍只推进 Raft applied，不调用业务 Apply。snapshot 不参与投票、ACK 或读屏障。

## 实际命令与结果

```bash
CGO_ENABLED=0 GOWORK=off go test ./utils/raft -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./utils/raft -count=1
```

两组命令均通过。新增测试覆盖：

- 单节点真实 bbolt 日志：snapshot 保存后继续提交两条命令，关闭、空 FSM 重开、恢复 snapshot 后只 Apply 两条 tail，最终状态与关闭前完全一致。
- capture 回调阻塞时 Apply 也阻塞，snapshot 只能取得已应用前缀；释放后尾部恢复。
- payload 翻转、尾随字节、旧 generation、anchor 丢失、缺少 restore callback、restore 返回错误均拒绝；另一个子测试证明完整文件先于 anchor 发布时，可在重开时重新校验并补写 anchor。
- capture 失败不发布 snapshot 文件，也不改变 live anchor；重开仍按完整 WAL 重放。
- 生成号递增；snapshot 不改变当前 term、commit 或 applied 边界。

## writerlease domain 状态镜像

`writerlease.SnapshotState` 已能捕获完整 domain 状态，而不只是当前活动 lease：lease 记录（含绝对 `Expires`）、全局 `fence`、全局事件 `epoch` 和最后 applied Authority 序号原子地从同一读锁视图取得。`RestoreSnapshotState` 只允许 fresh manager，并校验版本、容量、identity/range、fence/epoch、租约冲突和 watermark 关系；恢复过的 manager 拒绝第二个镜像，因此进程内不会用旧镜像回退状态。

测试 `TestManagerSnapshotStateRestoresExactFenceAndRevocation` 使用真实加权 Raft Authority，先持久 Fence、Acquire、Renew、精确 Revoke，再关闭重开 inactive Authority/Manager 并仅安装状态镜像；已撤销和旧 epoch token 仍为 `ErrStale`，活动 token 的绝对期限保持，重复恢复被拒绝。`TestManagerSnapshotStateRejectsMalformedAndRollbackImages` 覆盖坏版本、fence/epoch/applied 关系、重复/重叠 lease、零期限与 owner/range 损坏。

这仍不是可启动的 Authority Raft snapshot：namespace/placement native 镜像、Authority 全局 head/committed/applied 与 domain watermark 尚未组成同一 payload，也未接入 `RestoreSnapshot`。因此当前产品启动继续依赖完整 Authority WAL 重放，WAL 不能裁剪。

## 仍然明确未完成

- 没有 InstallSnapshot/落后节点快照追赶，没有日志前缀压缩；因此 WAL 仍完整保留。
- Authority 的 namespace/placement/writerlease 完整 opaque payload 尚未接入本机 snapshot；当前 writerlease 重启仍依赖完整 Authority WAL 重放。
- 没有跨文件原子快照、真实断电/torn-write 故障注入或百万级 snapshot 性能数据。
