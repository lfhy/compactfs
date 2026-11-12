# 稀疏文件截短修复

完整 xfstests 基线的 `generic/075`、`091`、`112`、`127`、`263` 命中了同一错误：文件逻辑扩展不一定扩写已有对象，后续截短仍可能超过该对象的实际长度。core.resize 直接切片到新 EOF，触发越界 panic；FUSE 向 ftruncate 返回 EIO。多窗口空洞还可能让 manifest 的切片超过实际引用数量。

修复保留短对象后的隐式零区及缺失的空洞引用，仅裁掉新 EOF 后的引用。新 EOF 真正落入已有原文时，仍先完整读取校验，再提交截短对象。共享解码缓存保持不可变，不补写或 append；落在空洞内的截短不再读取、编码和提交零对象。File.Truncate 与 SetAttr 继续共用这一入口，FUSE、Afero 和嵌入 API 的文件大小行为一致，blk 不提供在线卷大小变更。没有卷格式、配置、队列或同步边界变化。

最小回归先在旧代码上复现了 `[:1024] with capacity 6` panic。修后两种原生元数据引擎、staging 开关均验证短对象扩洞后收缩、全洞收缩、跨窗口洞及截掉旧尾后再次扩展；关闭并重开原数据库后逐字节核对。全仓纯 Go 测试、vet、构建及 core race 均通过。

真实 FUSE 回归使用 4MiB 窗口、raw codec、Local 后端、不启用 staging，两引擎各四种边界。旧代码在短对象和全洞用例上均 panic/EIO；修后8项及对应 race 通过，主树独立重跑也通过。每项先关闭 FD、普通卸载并等待服务，再关闭 core；重新打开原数据库和后端、重新挂载后完整读回，再次扩展验证被截掉的尾部不会复活。原有 `/cpfs` 和全量基线不受这些独立卷测试影响。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/core \
  -run '^TestSparseTruncatePreservesImplicitZerosAfterReopen$' -count=1
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off go test ./export/fuse \
  -run '^TestMountedSparseTruncate$' -count=1 -timeout=45s
```

原始基线失败、修后源码及验证命令见[配对记录](xfstests-sparse-truncate-20261112.json)。本修复不改写先前完整基线的失败；上游用例的修后结果单独记录，不将功能回归耗时当作性能数据。
