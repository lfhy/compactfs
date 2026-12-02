# Placement 原生范围 Apply（2026-12-02）

本步把 weighted Raft 中同一 `placement` 域的连续已提交命令合并为一次本机 bbolt 事务和一次显式 Sync。原 command、Authority journal entry、snapshot、wire 与卷格式保持不变；每条 `DomainApplied` 仍逐条推进，确认只发生在 quorum、完整 native Sync 和 applied marker 都成功之后。

## 接口与顺序

`Authority.RegisterNativeBatch(domain, apply, batch)` 为普通 native 域增加有序范围回调。未注册、单条命令、旧前缀重放及 HashiCorp 继续执行原 `Apply`。`placement.Store.ApplyBatch` 接受最多 `MaxTransactBatchEntries` 条连续命令，先验证全部 payload、scope、record、卷和序号，再在唯一 `db.Update` 中顺序应用，最后调用一次原 `syncIndex`。只有该屏障成功后才发布 identity、卷路由和 mutation epoch。

`applyWeightedBatch` 仅合并同一 domain、连续 sequence、连续 hash 链且处于 fresh committed/applied cut 的命令；不同域或 fence 会断开范围。journal 仍逐条持久化，Authority 的 committed range 与 applied range 各有独立原子事务。native 失败时整段保持 committed/Pending，路由 fail closed，重启后由原 scalar prefix 重放收敛，已落盘的命令因 sequence marker 幂等跳过，不重复累计卷对象。

`ApplyBatch` 在 native 事务中读取已持久 sequence marker，并用 Authority 提供的同域前一序号验证 fresh 范围；其它域可占据全局序号中的空位，因此不能把相邻全局编号当作连续要求。与 marker 重叠的完整或部分重放只应用后缀。零序号、超宽、批内非连续、域前序不符或任一 payload 无效均在 native 修改前拒绝。Authority 提交 range 前同样要求 `!Pending`、`Last == Committed == Applied`，避免先写 journal、后因 applied 前置条件永久失败。

## 验证

`fs/cluster/placement/apply_batch_test.go` 使用真实三 Data HTTP/Local 上传和三副本记录，覆盖同一 native Tx 与一次 Sync、后项 CAS 失败整段回滚、取消无前缀、Sync 失败重开重放、同域前序空洞无修改、其它域占据全局序号空位仍被接受、部分重叠只计一次及零序号单条拒绝。

`publish_batch_lifecycle_test.go` 使用真实单 voter Authority 与两份 bbolt，覆盖三命令共享范围、native Sync 失败后的 committed/Pending 与冷重放、native 已成功但 Authority marker 失败后的 scalar 收敛且不双计、Close 不切断已准入范围。`publish_batch_network_test.go` 使用真实三 voter authenticated TCP/WebSocket 和三份独立 DB，断言每节点 native Tx/Sync 为 1/1、Authority Tx 为 2，三条原记录、卷计数与 applied marker 一致。

本步只证明同宿主多进程/本机数据库的范围语义与恢复；没有跨物理机、SIGKILL 掉电、正式 old/current 或 1M 性能资格。生产 Meta/Auth 仍为 weighted，HashiCorp 生产切换保持 OPEN。
