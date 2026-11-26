# HashiCorp 目标 inventory 跨秒重试

全仓测试中 `TestMigrationRolloutTransfersHashiCorpTargetBeforeStartAndRollsBack` 在 starting 重试失败：
同一成员文件未变，但 executor 再次 materialize/re-inspect 时使用新的 UTC observation time；发布函数
比较整份 canonical JSON，连 `CreatedAt` 也要求相同，跨秒后误报 `destination inventory already describes another state`。
该缺陷与测试时正在开发的 HashiCorp native Apply readiness 修复无关；完整失败日志保留。

## 实现边界

私有 publisher 返回实际接受的 inventory 与 error；公开 `PublishHashiCorpTargetStateInventory` 签名不变，
`ExecuteHashiCorpTargetStateMigration` 直接返回这个已发布记录，而不返回未存盘的新观察时间。
existing 与 candidate 均经过完整 format/target 校验，再比较 MigrationID、TargetDigest 和每个有序 member
的全部字段（含 snapshot counts/bytes）。只排除 CreatedAt 的观察时间差异；相同状态返回首次记录，
EEXIST 竞争路径也返回已发布 winner。源码见 [state transfer](../fs/cluster/authority/hashicorp_state_transfer.go)。

保持 canonical decoder、格式/目标身份/member records 的完整校验、普通文件约束和 NOREPLACE 发布。
已发布 observation time 与文件字节保留，不用当前观察改写历史证据。成员内容改变仍 fail closed，
本步不生成/转换 WAL，不启动服务，不改变逐目录复制/rollback 的原子性或持久化保证。

## 回归与验证

固定两次 observation 相差一秒，验证同状态接受且原 inode/字节不变；修改 snapshot count、snapshot bytes、
Raft digest（连同合法 StateSHA）仍拒绝且保留证据。另一次实际 materialize/Execute 重试验证返回值逐字节
等于首次 canonical 文件。原 starting-resume 测试保留。旧源码负控的两个新 case 均在同状态时间差处
精确失败（exit 1），恢复后四个 focused 测试通过，Authority/rollout 包分别 0.052/0.061 s。

主树 Go 1.26.0/linux amd64：受影响 Authority+cmd/cluster 31.645 s、全仓测试 41.856 s、受影响 race
86.709 s、全仓 vet 1.032 s、纯 Go trimpath build 2.870 s，全部 exit 0；普通 CGO=0、race CGO=1，
GOWORK=off，测试 TMPDIR 在 disk4。这里是命令 wall time，不是性能资格。

## 证据

公开[摘要 JSON](authority-hashicorp-inventory-idempotence-20261126.json)绑定父提交 `b95e5f222d0dabfa9436320527d6982ca57baed9`、生产/测试 SHA 与完整命令。
原失败：`/srv/compactfs-xfs/disk4/cpfs-hashicorp-apply-ready-20261126.NnL6NUw0/root-gates/full-test.log`。
修复/负控：`/srv/compactfs-xfs/disk4/cpfs-inventory-idempotence-20261126.m5sk_27k`；主树门禁：`/srv/compactfs-xfs/disk4/cpfs-inventory-idempotence-run-20261126.9u493mef`。
最终 manifest 共 24 个记录，SHA-256 `697803d66d4ea5c2e0d5872502c9720d0ba7600038fcfcbf67db7551be9e072f`；原始日志/隔离身份材料不提交。

这只是离线迁移状态重试修复，无吞吐结论，不代表完整生产切换、跨物理机或掉电资格。
