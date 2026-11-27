# Raft WAL 尾项发布优化（2026-11-27）

`utils/raft.persistStateLocked` 在同步 bbolt `Update` 成功后，原来总是再开一个
`View`，读取并 JSON 解码 WAL 最后一项来更新 `last/lastTerm`。当前 Meta smoke 的
CPU 诊断在 `bbolt.Update`、`Tx.Commit` 和 `weighted replicate/apply` 之外也观察到这
条重复读路径；该诊断只用于定位，不是吞吐资格或跨机证据，原始材料保存在
`/srv/compactfs-xfs/disk4/cpfs-profile-faf8138-evidence3`。

本步只优化能证明尾项的追加：在 `Node.mu` 下，proposal、leader noop、初始化批次、
follower additions/conflict replacement 和 pending preserve 都传入从 `r.last+1`
或截断点开始的连续 suffix。bbolt `Update` 已成功写入这些 entry 后，直接用 suffix
尾项发布 `last/lastTerm`，不再重复打开读事务。非连续调用、snapshot base 边界、或
截断但没有替换项会在同一次 `Update` 事务内读取 WAL 尾项。只写 hard state 的路径也
保留该校验；损坏尾项会令本次事务回滚并使节点 fail-closed，不再另开第二个 `View`。

因此没有改变 JSON/WAL bucket、卷格式、同步事务、quorum ACK、Apply 顺序或确认边界。
本步尚未声称端到端吞吐提升；需要同一当前 HEAD、相同数据与同步边界的独立 A/B 才能
形成性能资格。测试覆盖现有 Raft 追加、冲突、pending、snapshot、重开与崩溃回归。

提交后重新绑定的 smoke/pprof 证据位于
`/srv/compactfs-xfs/disk4/cpfs-profile-ca6a5ea-evidence-3`：source commit
`ca6a5ea5e93e953d227fbae21fa6cfd68732ab4c`，工作树干净，纯 Go binary SHA-256 为
`e1ecca2201d3c979ab277bd4d36c979b4505f52ec33e8539e586538f4a4e846f`。三 Meta、三
RF3 Data、Auth、Gateway 的 loopback smoke 返回 0，12/12 个 20 秒 pprof 完整；summary
SHA-256 为 `840515d0195b172f7c32d34fd69a3bca50735ffc2532b761ff3bc5fb481ec3ac`，report
SHA-256 为 `42e7338bc1a73d9c52d270a4822e64d7adc3bd6f2dfbed536fef976630f7ea6a`。
这仍是同宿主诊断，采样会扰动延迟，不能证明跨物理机、掉电或正式吞吐提升。

随后 `1b296bf` 把尾项校验移入同一 Update，并重新绑定 smoke/pprof：证据位于
`/srv/compactfs-xfs/disk4/cpfs-profile-1b296bf-evidence`，source commit
`1b296bf78b9150c13b2defee58fd5f0abb49ef64`，纯 Go binary SHA-256 为
`b24e50fec465d944909a5d5500d3517362726815c76bd8c7c5fe331c940bfbd2`。benchmark 返回
0，12/12 个 20 秒 profile 完整；summary SHA-256 为
`045bec40ecc053636ae7bb436a8e0d2b92799562b5aa3aa0c88d51f75f1f5ccb`，report SHA-256
为 `1ff6040ddd07b862769cf06200329545fb956a4c1d228a164028ac41f8005305`。与前一份
profile 的采样结果只能说明当前热点仍含同步 bbolt/调度成本，不能从两次不同 smoke
运行推导吞吐百分比。
