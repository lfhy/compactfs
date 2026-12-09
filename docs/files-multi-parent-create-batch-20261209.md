# Files 多目录 Create/Whole-File Batch（2026-12-09）

本步把 `create_data_with_lease_batch` 的单 parent 限制扩展到同一
`generation` 下的多 parent，并把 client 的 whole-file coalescer 接到该
能力上。它复用上一步的 `PrepareCreateFileBatchMultiParent`：一个 namespace
payload、一个连续 inode range、每个成员独立的 lease/RF3/发布确认边界。

## 协议与能力

- `CreateBatchItem` 新增可选 `parent`。旧请求省略该字段时仍按请求级
  `parent` 解释；新字段只在新方法上被 strict decoder 接受。
- `VolumeInfo.CreateWithLeaseMultiParentBatch` 只在
  `CreateWithLeaseBatch` 与服务端 Files 实现
  `PrepareCreateFileBatchMultiParent` 同时成立时广告。旧 peer 不广告，
  client 保持原有单 parent fallback。
- 新方法 `create_data_with_lease_multi_parent_batch` 与单 parent 方法共用
  handler；多 parent 模式要求每个 item 显式 parent，按 parent 分组检查重名，
  entries 的 parent/name/size 逐项核对后绑定唯一 sequence。
- `Client.CreateDataWithLeaseBatchMultiParent` 在能力缺失时逐项回退
  `CreateDataWithLease`；transport/indeterminate 永不重放。
- `Client.CreateDataWriteCloseBatchMultiParent` 与
  `CreateDataWriteCloseBatch` 共用最终 K-file publish/close 流程；只有
  create 阶段使用多 parent 请求。`WholeFileWriteItem` 新增 `parent`。

## Coalescer

- `wholeFileCoalescer` 在会话具备 multi-parent capability 时按
  `generation` 聚合，窗口内可把不同目录的 scalar whole-file 调用合入同一
  K≤8 batch；不具备能力时仍按 `(parent, generation)` 分组，保持旧 peer
  行为。
- 同 key gate、窗口上限、取消/清理、未知结果不重放等边界不变。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'MultiParent|Coalescer' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1
```

PASS：focused 6.222s，完整 `fs/cluster/files 130.000s`。新增测试覆盖：
三 item 跨两个目录只产生一个 `create_data_with_lease_multi_parent_batch`
RPC、一个 namespace+lease range、逐目录 namespace 可见与首次写读回；
同一目录重复名在 client 侧拒绝且不触达服务端；coalescer 在 multi-parent
能力下把两个目录的四个并发 whole-file 调用合入一次 create 和一次最终
publish。

## 未完成

- 尚未跑 32-parent/10k/100k 产品 A/B；不声明吞吐收益。
- 跨机、掉电、24h retention、正式性能仍 OPEN。

