# SetAttr 缺省字段分支分配验证（2026-11-16）

`export/fuse/node.go` 的 `Node.Setattr` 现在只在字段存在时创建取址副本。`GetSize`、`GetMode`、`GetUID`、`GetGID`、`GetMTime` 和 `GetATime` 的缺省字段不再因为 if 初始化变量可能取址而逃逸；权限检查、超大 size 拒绝、`UTIME_NOW` 共用取时、`AttrUpdate` 字段所有权和 core 的提交边界不变。

本地 callback 基准（同一个 `Node.Setattr` 和 RAM Access mock，`CGO_ENABLED=0`，Go benchmark `-benchmem -count=3`）结果如下：

| 请求字段 | 基线 | 当前 |
| --- | ---: | ---: |
| none | 约 144 ns，60 B，5 alloc | 约 51 ns，0 B，0 alloc |
| mode-only | 约 146 ns，60 B，5 alloc | 约 62 ns，4 B，1 alloc |
| UID+GID | 未单独记录 | 约 71 ns，8 B，2 alloc |
| explicit times | 约 144 ns，60 B，5 alloc | 约 109 ns，48 B，2 alloc |
| NOW times | 约 285 ns，60 B，5 alloc | 约 243 ns，48 B，2 alloc |

真实 FUSE 对照使用 `/data1` 同一 XFS、raw/local/bbolt、20,000 个空文件、3 轮、`writeback=false`、`metadata-backup=false`；每轮对每个文件执行一次 `chmod 0600`，并检查无错误及挂载进程状态。基线中位数为 49,233 次/s，当前为 49,856 次/s，配对中位提升约 1.3%；原生 XFS 为 143,686 次/s，仍约快 2.9 倍。该结果只代表 chmod 的 FUSE 端到端路径，不把 callback 微基准收益直接外推到整体元数据吞吐。

收据：[real FUSE A/B report](/data1/cpfs-chmod-times-ab5-20261116/report.json)，SHA-256 `c0e81e936e78d2a28cfc40d5987d526621c5e22ad0bd4d0d8cf7377f8907655b`。独立重挂验证在同一 candidate 卷中确认 chmod 后卸载、重新挂载仍为 `0600`。现有 `TestNodeSetattrFields` 继续覆盖显式零值、缺省字段、双 NOW 取时、输入复用和权限拒绝顺序。
