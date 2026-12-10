# Serving drain `--expect-node`：拒绝静默改道（2026-12-10）
## 动机

`server drain begin` 的语义是“联系到的成员记录自己的 serving generation”。当前产品
只在活跃稳定 leader 上采样 `Files.Quiesce`，因此 follower 收到 begin 时会把这个精确
请求转发一次给 leader。对操作者而言，把 follower 的地址当作维护目标会**静默地 drain
leader**：被点名的 follower 没有记录，随后仍可能当选并继续服务；真正的 leader 却已经
退休，`/healthz` 变 503。原实现没有任何目标身份绑定，自动化脚本尤其容易踩中。

本步只加一个客户端安全门禁，不改变任何 Authority、Files、wire、快照或 drain 记录格式。

## 行为

- `server drain begin` 新增可选 `--expect-node <Authority NodeID>`；只在 begin 上有效，
  必须是已 trim、非空、长度不超过 128 字节的 NodeID。
- 设置后先对候选 endpoint 发只读 `authority.serving_drain.status`：
  - 没有任何 endpoint 报告该 NodeID → `ErrServingDrainMismatch`，列出实际观察到的
    member 集合，不发送 mutation。
  - 报告的成员不是 `Leader`、`Active=false` 或 `Pending=true` → `ErrNotReady`，明确
    说明当前只支持由 serving leader 自停，follower serving drain 尚未实现。
  - 同一 NodeID 在多个不同 endpoint 同时应答 → `ErrNotReady`，拒绝猜测。
  - 恰好一个 endpoint 且为 active stable leader → 只向该 endpoint 发一次 mutation。
- 未设置 `--expect-node` 时保留原有行为，包括 leader 自动发现和 follower 单次转发，
  以维持现有 CLI 与测试兼容。
- `--server <follower>` 搭配 `--expect-node <leader>` 会因探针身份不匹配而失败；要
  显式走转发必须省略 `--expect-node`，这样意图是显式的。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run 'TestServingDrainCLI' -count=1
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run 'TestServingDrainCLIExpectNode' -count=3
```

新增 `TestServingDrainCLIExpectNodeRefusesSilentLeaderRetarget`：一个真实 leader
Authority + 真实 `Files.Quiesce`/backend drain 的 RPC server，另一个只回答 status 的
follower endpoint。覆盖：

1. `--expect-node meta-0`（follower）→ fail closed，leader 上没有 drain 记录；
2. 显式 follower `--server` + leader `--expect-node` → 身份矛盾失败；
3. `--expect-node <leader>` → 恰好一次 begin，记录 NodeID 为目标 leader，随后精确 end。

解析测试同时覆盖 `end` 携带 `--expect-node` 和带前导空格的 NodeID 被拒绝。聚焦
`-count=3` PASS 0.780s。

## 边界

- 本步不实现 follower serving drain，也不改变 follower 转发语义；`>3` 成员、动态成员、
  外部 supervisor、K8s/operator、跨机、物理掉电、24h 与正式性能仍 OPEN。
- 该门禁只在产品 CLI 触发前生效；直接调用控制 RPC 的调用方仍受原有权限与 Authority
  校验约束。它不能替代生产 runbook 中的显式 member 清单。
