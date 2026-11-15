# Node 非目录回复属性拷贝筛选（2026-11-16）

候选把 `Node.Lookup/Getattr/Create/Mkdir/Mknod/Link/Symlink` 的属性回复改为直接使用局部 `meta.Entry`，配置权限视图通过 `permissions.fillEntry` 原地格式化；`Getattr`/`Setattr` 同样使用 `attrInPlace` 和 `fillAttrPtr`。候选不改变属性值、TTL、权限、child 登记、lookup/FORGET 或 core/meta 确认边界，但真实端到端收益不足，未采用。

测试使用同一 `/data1` XFS、raw/local/bbolt、10,000 次操作，create/unlink/rename 各测 P1/P16，三轮 fresh 交错；全部样本 queue/raw/errors 为零，普通与 race 测试通过，挂载均正常清理。

| 操作 | P1 配对中位 | P16 配对中位 | 结论 |
| --- | ---: | ---: | --- |
| create | −0.65% | +1.12% | 拒绝 |
| unlink | +0.45% | +0.89% | 拒绝 |
| rename | −0.08% | −0.06% | 拒绝 |

原始收据为 [`/data1/cpfs-node-reply-ab-20261116/report.json`](/data1/cpfs-node-reply-ab-20261116/report.json)，SHA-256 为 `674df783e59bb904026b8504e866192ed5803e04bf1679cb136abaec820d6f5d`。成功 `SETATTR` 的单独原地视图优化仍保留，因为它已通过独立三轮 chmod 门槛；其余 Node 回复拷贝不能外推为命名修改吞吐收益。
