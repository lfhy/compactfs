# CreateData + writerlease 单 ordered range：REJECTED（2026-12-02）

## 结论

候选试图把首次写的 `namespace create` 与 `writerlease Acquire` 放进同一条
weighted Raft range，并让首写复用创建时签发的 lease。实现、协议和测试都在独立
worktree 中完成，但 **未提交、未采用**：indeterminate 结果后仍有可复现的同名
create 竞争，当前本地恢复屏障无法阻止已经通过 admission 的在途 mutation。

- worktree：`/srv/compactfs-xfs/disk4/cpfs-createlease-20261202a`
- 分支：`feat/create-lease-batch`
- HEAD：仍为 `9074feaf`（没有候选 commit）
- 主工作树未修改，未使用 `/data1`。

## 已实现并修复的部分

- ordered batch：namespace create 在 `first`、writerlease Acquire 在 `first+1`；
- `create_data_with_lease` 可选能力、prepared create / prepared acquire；
- quota 在 payload 构建失败后精确回滚；
- Publish-before-Bind 不再消费计划或释放锁；
- `mutationMu` 只在成功准备后转移所有权，并发 Abort 等待在途准备；
- 未知 ACK 不重放旧 `create_data`，跳过可能被迟到 Apply 使用的 inode；
- cleanup slot、close/session/expiry 路径的一次性所有权。

## 拒绝证据

`fs/cluster/files/create_with_lease_operation_test.go:272` 的
`TestCreateDataWithLeasePreAdmittedCreateReusesUncertainName` 先让普通同名
create 通过全部 header/Gate/mutation admission，再让 indeterminate 的
prepared create 释放 namespace 锁；后者会唤醒已进入流水线的 mutation，导致同名
dentry 被更高 sequence 的 create 覆盖，原 inode 可能成为 orphan。

```text
secondary create result: <nil>
vulnerability reproduced: pre-admitted create reused the name after an indeterminate range
FAIL
```

`server.go` 的 sticky 检查只覆盖新到请求，不能停止已经通过 admission 的工作。
要安全闭合，至少需要 namespace 级 poison 并在每次取得 namespace 锁后拒绝，或
把 indeterminate 定义为保留锁直至进程退出的真正 fail-stop；`write.plan` 和
`blockedByQuiesce` 等路径也要统一检查。这不是两行调用顺序的问题。

## 验证与边界

- 候选实现：`gofmt`、`git diff --check`、受影响包（排除复现测试）通过。
- 复现测试按预期失败，作为拒绝证据；没有把它改成 PASS。
- 未提交候选，因此没有继续全仓 gates、race 或 A/B。
- 本轮已采用的性能改进仍是 `direct.begin_prepare` 的 +6.11% 中位 c=1 smoke；
  20.54× 差距、create+acquire 命令合并、跨机与掉电继续 OPEN。

