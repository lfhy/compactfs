# 独占挂载负 dentry 缓存验证

`Options.ExclusiveMetadataCache` 只允许 Linux、本地 cached I/O、单一写入者且没有 staging/history。这个门禁下，缺失目录项在内核中使用与正属性相同的一小时 `NegativeTimeout`；普通本地挂载保持零负缓存租约，远端也不启用。创建成功后的 bridge `EntryNotify` 会清掉旧负项，因此不存在的路径不会遮蔽随后创建的文件。

真实 FUSE 回归 `TestNegativeDentryCache` 对同一路径连续执行 32 次 `stat`：普通挂载产生 32 次 Lookup，独占挂载产生 1 次；随后通过同一挂载创建文件并再次 stat 成功。当前机器一轮实测为普通 453.32µs/32 次、独占 50.499µs/32 次。该模式没有放宽普通多客户端的一致性边界。

验证命令：

```bash
COMPACTFS_TEST_FUSE=1 GOWORK=off CGO_ENABLED=1 \
  go test -race ./export/fuse -run '^TestNegativeDentryCache$' -count=1
```

机器可读摘要见 [metadata-negative-cache-validation-20261115.json](metadata-negative-cache-validation-20261115.json)。
