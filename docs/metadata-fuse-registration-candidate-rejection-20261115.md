# FUSE 登记批处理候选筛选（2026-11-15）

当前 READDIRPLUS 的身份登记热点仍需要逐项维护 parent/child 锁和 lookup 引用。为避免凭直觉改成批量锁，本轮筛选了两种方案：

* 一次锁住父节点和整页所有 child，再批量调用 `registerExisting`。报告 `/data1/cpfs-existing-batch-ab-r6-20261115/report.json` 共 36 个 fresh 样本，全部 errors=0、队列/raw pending 清零；但 `readdir` 配对中位 −2.76%（1/6 胜），`readdir-stat` −4.37%（0/6 胜）。持有整页 child 锁和排序成本超过了省下的父锁操作，拒绝。
* 将 `RegisterLookupKnownUnique` 的 parent child 复核与新 identity 登记合并到一次锁流程。报告 `/data1/cpfs-knownunique-probe-ab-r6-20261115/report.json` 共 36 个样本，正确性和清理检查通过；`readdir` 配对中位 −3.81%（2/6 胜），`readdir-stat` −0.98%（3/6 胜），拒绝。

两项候选均未进入产品源码。保留逐项 lockNodes、identity lookup 引用和 FORGET 语义；下一步若继续，需设计不持有整页锁且能减少 parent/child 往返的协议级接口，并用同样 fresh 交错基准验收。

后续又测试了对权威 `Nlink==1` 的 READDIRPLUS 项直接跳过 `Node.newChildState` 的 `parent.GetChild`，总是新建适配器并交给 `RegisterLookupKnownUnique` 去重。报告 `/data1/cpfs-regfresh-ab-r3-20261115/report.json` 的 3 轮 fresh A/B 中，`readdir` 配对中位 **−7.93%（1/3）**，`readdir-stat` **−12.46%（0/3）**；错误、队列和 raw pending 均为零。额外 Node 分配和 bridge 去重成本高于一次 child map 查询，候选拒绝，继续保留现有 `newChildState`/existing-lookup 路径。

同轮还拒绝了两个 wire/适配器微优化：

* 给 `DirEntryList` 增加指针版 `AddDirLookupEntryPtr` 以省一次 `DirEntry` 值复制，报告 `/data1/cpfs-fuse-wire-ab-r3-20261115/report.json` 的 `readdir` 配对中位 **+3.50%（2/3）**、`readdir-stat` **−5.27%（1/3）**，波动且 PLUS 回退，拒绝。
* 将句柄 `currentMeta` 改为指针以省 `Readdirent` 到 `currentEntry` 的复制，报告 `/data1/cpfs-pageptr-ab-r6-20261115/report.json` 的 `readdir` **+2.74%（5/6）**、`readdir-stat` **−1.51%（2/6）**，未通过双场景门槛，拒绝。

两项均通过普通/race FUSE 回归且错误、队列、raw 清零，但没有稳定端到端收益；现有值语义和上游 bridge API 保持不变。

最后筛选了在第一次大目录 READDIRPLUS 前预分配 go-fuse `nodes`/`stableAttrs` identity map 的方案。候选在 identity 锁内按 Namespace 计数重建 map，登记、lookup 引用和 FORGET 路径不变；正常和 focused preservation 测试通过。报告 `/data1/cpfs-identity-reserve-ab-r3-20261115/report.json` 的 3 对 fresh 100k 样本中，`readdir` 基线/候选中位为 277,799/285,145 项/s（+2.64%，2/3 胜），但 `readdir-stat` 为 213,814/212,868（−0.44%，1/3 胜）；所有样本完整、错误和队列/raw pending 均为零。map 扩容不是双工作负载稳定收益，候选拒绝，主线不增加预分配契约。
