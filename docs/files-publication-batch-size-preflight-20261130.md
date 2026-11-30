# FastCDC publication batch size preflight（2026-11-30）

`uploadBatchLeaves` 组装 bounded CDC publication page 时，不再对每个候选 page 重复
`json.Marshal` 整个 `request`。每个 `directPublication` 只编码一次并记录精确 JSON 字节数，
随后按相同 struct 字段顺序累加 `publications` 数组、Lease、Session、Handle 的 envelope
长度；实际 flush 仍调用原 `publicationBatchRequest` 做完整 canonical marshal，因此 wire
JSON 没有变化。页满、E2BIG、转义字符和 63/64/65 边界都保留回归。

这是本地 preflight 的 O(n²)→O(n) marshal/分配优化，作用于 FastCDC publication batch
页组装。它不改变 `direct.publish_batch` 语义、Lease/Fencing、CAS、mapping、Store.PublishBatch、
Sync/quorum/RF3 或失败 ACK 处理，也没有运行新的正式性能工作负载；历史约 20× write gap
不能由此宣称修复。

Follow-up 2026-11-30: the first implementation still scanned the existing page while estimating each candidate. Commit `23b05561` adds a cumulative `pagePublicationBytes` counter and an O(1) candidate formula; the page assembly path is now linear. The standalone test helper may still sum a supplied page for exactness checks.
