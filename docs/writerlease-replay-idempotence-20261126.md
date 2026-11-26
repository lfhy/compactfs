# Writer Lease 普通 Apply 的幂等重放修复

HashiCorp 重启先按 committed journal 重建 native/RAM 域。若上次已持久提交，但 Authority/FSM
applied 水位尚未完成，reconciliation 会先应用该事件，再由上游旧 Raft index 重新回调。
原 Writer Lease Apply 每次要求 epoch 恰好加一，第二次相同事件被拒绝，导致 runtime 无法就绪。

[普通 Apply](../fs/cluster/writerlease/manager.go)现在在 JSON/version 基本校验后、持 Manager.mu
时，对非零且不大于 RAM applied 的序号幂等完成。Authority 已先验证相同 journal 的身份、hash
和 decision；此计数不独立授权客户端。fresh manager 的 applied=0 不跳过，新序号仍执行原完整
事件 epoch/fence/owner 校验。未知版本仍拒绝，seq0 不进入幂等分支。事件、卷、快照格式、
Lease 时钟/期限、Sync、quorum、RF3 与原有两事务确认顺序保持不变。本步没有新增分布式接口。

## 因果回归

新测试只使用原 Register/Apply API、真实 Manager、实际单 voter mTLS HashiCorp runtime。
先真实 Fence 到 seq1，再让真实 acquire Apply 完成后由测试 wrapper 返回注入错误，暂停在
Authority/FSM applied 持久化之前。原始只读 bbolt 检查确认 Last=Committed=2、Applied=1、
Pending=true、FSM sequence=1；随后 Close/Open，以正常 New/Start 重建和重放。

原代码负控实际失败：package 3.226 s、wall 4.396 s，重建后 Applied=2 仍无法 activation。
加入普通 Apply 幂等检查后，同一测试普通 package 0.427 s、race package 1.451 s 通过；
修后两个独立轮源码前后 SHA 一致。完整 token、owner、范围、Expires、fence、epoch、applied
保持精确相等；手动公开 FSM hook 注入同旧序号但有效重哈的不同正文，仍在 Authority 层
ErrDiverged，Lease 状态不变。这不是实际 peer 注入，也不是物理 I/O EIO。

零序号用例只证明它不进入新 shortcut，最终拒绝仍来自原 epoch 检查。单 voter activation
使用 no-op callback，不能将其当作生产 FenceAll、多 voter 同断点或物理掉电证明。

## 完整门禁与真实产品

受影响原有五包 35.147 s，新 writerlease 全包强制重跑 5.326 s；全仓 test 12.875 s、
相关五包 race 48.176 s、vet 0.956 s、build 1.345 s，全部 exit 0。
独立 archive 的 711 个生产 Go/mod/sum 输入与主树逐项相同。实际三 HashiCorp Meta、
三 RF3 Data 的现有产品 netns 门禁普通 22.282 s、实际 race 产品+harness 39.315 s 通过，
测试/ELF 前后 hash 稳定、自有进程与网络资源清理通过。它覆盖既有隔离、fencing、native admission
和正文读回，新增 callback 失败的因果窗口由上面的单 voter 回归验证。

证据根：`/srv/compactfs-xfs/disk4/cpfs-lease-replay-idempotence-20261126.52vl6rvi`。
负控、修后源码/测试 SHA、Go 命令、产品 ELF 和范围见[机器记录](writerlease-replay-idempotence-20261126.json)。
所有数据/TMPDIR 在 disk4；CGO_ENABLED=0、GOWORK=off，race CGO_ENABLED=1。
本步没有吞吐测量。后续纯 WAL 域原子落盘性能 A/B 的两端都必须包含此独立恢复修复。
