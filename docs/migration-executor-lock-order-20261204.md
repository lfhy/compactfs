# Offline migration executor lock order

2026-12-04 修复离线 `ExecuteAuthorityMigration` / `ValidatePreparedAuthorityMigration`
在 source 与已存在 destination 同时校验时按调用顺序获取目录 flock 的 ABBA 风险。现有
destination 分支会先释放早期 source lock，再按绝对路径字典序获取 source/destination
双锁，并在双锁内重新完整校验 source manifest、engine marker、stable cut 和 database；
这样反向并发调用共享同一锁序，不会互等，也不会牺牲 source 复核。

Linux 双向并发锁回归及既有 destination lock 回归 normal/race 通过。该修复只解决
同机离线 executor 的锁活性和本地输入复核，不提供跨目录事务、WAL/native 转换、
Node.Start、operator drain、原子 fence→target-start、跨机或掉电保证。
