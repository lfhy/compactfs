# MigrationRollout source-capture reuse

2026-12-04 在 `6ec9a6d7` 之后，为同一次 `MigrationRollout` 调用复用已经完整
加载并验证的 source-capture。首次 `Step` 先完成 canonical JSON、镜像 SHA、
Authority/native cut、membership 和 durable fence 校验，再把同一份内存对象传给
conversion-receipt 绑定；已有状态的 `Status`、`Step` 和 `Rollback` 也把本次从磁盘
加载的 capture 传给 receipt 绑定。跨调用不缓存，下一次调用仍从磁盘重新读取并完整
验证，因此 artifact 替换仍会 fail closed。

这只减少同一调用内重复的文件读取、JSON 解码、镜像 SHA 和镜像解码。它没有改变
state 版本、receipt 字段、fence/membership 校验、Sync 或外部命令顺序，也没有把
source capture 变成 WAL/native 转换、operator drain、原子 fence→target-start、
跨物理机、掉电或正式吞吐资格。

验证：

```text
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-source-capture-opt-20261204 \
  go test ./cmd/cluster -run '^TestMigrationRollout' -count=1 -timeout=20m
CGO_ENABLED=1 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/cpfs-source-capture-opt-20261204 \
  go test -race ./cmd/cluster -run '^TestMigrationRollout' -count=1 -timeout=20m
```

两次均通过；normal 25.579s，race 190.004s。测试目录只在 disk4，未触碰
`/data1`。这些是回归耗时，不是性能基准或吞吐结论。
