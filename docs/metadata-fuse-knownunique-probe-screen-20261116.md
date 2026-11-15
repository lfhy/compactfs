# READDIRPLUS known-unique child probe筛选（2026-11-16）

本轮检查首次 READDIRPLUS 页中 regular file、`Nlink==1` 的新 child。候选只在 raw bridge 确认支持 `RegisterLookupKnownUnique` 时跳过 `Node.newChildState` 的一次 parent child-map 探测；新建 child 仍交给 bridge 的 known-unique 登记，已有 child、硬链接、目录和没有该 bridge 接口的适配器继续走原路径。没有改变 NodeID、parent dentry 校验、lookup/FORGET 记账或属性确认边界。

候选通过 `CGO_ENABLED=0 GOWORK=off go test ./export/fuse` 和 go-fuse `fs` 测试。真实对照使用同一 `/data1`、100,000 个空文件、单目录、raw/local/bbolt、metadata backup 关闭、每次 fresh 挂载，基线为 `3fe88b8`，候选仅包含本次 probe skip。六轮结果保留在 [`/data1/cpfs-knownunique2-ab-r6-20261116/report.json`](/data1/cpfs-knownunique2-ab-r6-20261116/report.json)：

| 工作负载 | 配对变化（candidate 相对 base） | 中位 | 胜出轮数 |
| --- | --- | ---: | ---: |
| `readdir` | `+3.97%、−0.13%、−0.88%、+10.89%、−2.52%、+14.22%` | **+1.92%** | 3/6 |
| `readdir-stat` | `+0.15%、+7.44%、−2.37%、+11.96%、+2.96%、−0.04%` | **+1.55%** | 4/6 |

所有样本均完整返回，错误、queue pending、queue errors 和 raw pending 均为零。方向不足以通过采用门槛；首遍的 child-map 探测不是当前端到端主瓶颈，候选未进入主线。后续优先级仍是 bridge 登记和 FUSE 请求/回复路径的批量化设计，必须保持每项 dentry、NodeID、lookup 引用和 FORGET 语义。
