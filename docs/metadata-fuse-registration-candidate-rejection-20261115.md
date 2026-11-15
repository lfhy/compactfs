# FUSE 登记批处理候选筛选（2026-11-15）

当前 READDIRPLUS 的身份登记热点仍需要逐项维护 parent/child 锁和 lookup 引用。为避免凭直觉改成批量锁，本轮筛选了两种方案：

* 一次锁住父节点和整页所有 child，再批量调用 `registerExisting`。报告 `/data1/cpfs-existing-batch-ab-r6-20261115/report.json` 共 36 个 fresh 样本，全部 errors=0、队列/raw pending 清零；但 `readdir` 配对中位 −2.76%（1/6 胜），`readdir-stat` −4.37%（0/6 胜）。持有整页 child 锁和排序成本超过了省下的父锁操作，拒绝。
* 将 `RegisterLookupKnownUnique` 的 parent child 复核与新 identity 登记合并到一次锁流程。报告 `/data1/cpfs-knownunique-probe-ab-r6-20261115/report.json` 共 36 个样本，正确性和清理检查通过；`readdir` 配对中位 −3.81%（2/6 胜），`readdir-stat` −0.98%（3/6 胜），拒绝。

两项候选均未进入产品源码。保留逐项 lockNodes、identity lookup 引用和 FORGET 语义；下一步若继续，需设计不持有整页锁且能减少 parent/child 往返的协议级接口，并用同样 fresh 交错基准验收。

后续又测试了对权威 `Nlink==1` 的 READDIRPLUS 项直接跳过 `Node.newChildState` 的 `parent.GetChild`，总是新建适配器并交给 `RegisterLookupKnownUnique` 去重。报告 `/data1/cpfs-regfresh-ab-r3-20261115/report.json` 的 3 轮 fresh A/B 中，`readdir` 配对中位 **−7.93%（1/3）**，`readdir-stat` **−12.46%（0/3）**；错误、队列和 raw pending 均为零。额外 Node 分配和 bridge 去重成本高于一次 child map 查询，候选拒绝，继续保留现有 `newChildState`/existing-lookup 路径。
