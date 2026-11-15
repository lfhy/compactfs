# SetAttr 回复属性视图原地变换验证（2026-11-16）

本轮把 `Node.Setattr` 成功后的权限视图变换改为原地作用于刚从 `Access.SetAttr` 返回的局部 `meta.Entry`，再直接调用 `fillAttrPtr`。该值不属于 Namespace 或调用方，变换只影响 FUSE 回复；默认无 mask/固定 UID/GID 时直接返回，配置权限视图仍执行与原 `permissions.attr` 相同的 mode、UID、GID 变换。错误顺序、AttrUpdate 所有权、缓存 fence、回复 TTL 和 core/meta 确认边界均未改变。

候选只在隔离 worktree 中构建，之后以 `b3e009d` 为源合入本步。权限视图等价性测试覆盖默认策略、文件/目录 mask、固定身份和 symlink。`CGO_ENABLED=0 GOWORK=off go test ./export/fuse` 及相关真实挂载回归通过。

真实对照使用同一 `/data1` XFS、raw/local/bbolt、`writeback=false`、`metadata-backup=false`、关闭 kernel metadata cache、20,000 个空文件、单并发 chmod 循环、每个样本至少 2 秒，三轮交错。基线与候选均无错误，最终属性摘要一致，挂载均正常卸载。三轮吞吐（次/s）如下：

| 轮次 | 基线 | 候选 | 配对变化 |
| --- | ---: | ---: | ---: |
| 1 | 58,928.6 | 59,852.0 | +1.57% |
| 2 | 59,639.8 | 60,579.7 | +1.58% |
| 3 | 58,923.8 | 59,398.8 | +0.81% |
| 配对中位 | — | — | **+1.57%** |

原始结果保留在 [`/data1/cpfs-attrinplace-ab-20261116-1794776060/report.json`](/data1/cpfs-attrinplace-ab-20261116-1794776060/report.json)，SHA-256 为 `1b89c1a199244ce0b607fbf9e1f98e69a3089dfeb0fff8ddf2448b0569fe908c`。这是单项 FUSE 回复成本的稳定小幅改善；chmod 端到端仍显著慢于 XFS，不能据此宣称整体元数据 parity。
