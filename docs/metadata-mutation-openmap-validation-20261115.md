# 关闭句柄命名修改路径验证（2026-11-15）

`mutateDentry` 在拓扑写锁内执行目标检查。对普通文件目标，当 `metadataRefs` 为空且 `openHandleCount` 为零时，打开句柄表一定没有可排空的句柄；该路径现在跳过 `openMu` 和 map 查找。若计数非零仍按原路径检查引用、排空 released handle 并重试。目录引用、打开文件、raw 退休和同步确认边界不变。

## 真实挂载对照

使用 `/data1/cpfs-known-parent-bench-20261115/baseline-volume` 同一 100,000 项卷，raw/4 MiB、本地 worker、metadata backup=false、宿主页缓存保持；每次 fresh daemon/FUSE，6 次交错样本，每次 1,000 次成功操作。旧二进制 SHA-256 为 `8f8a1d62c610f87b2acce08e6f3c693da247a34b955cb431859f323b2477c6f1`，候选为 `0aa035c7abe92f65000fbe3687ff03f7eabe4241ce088efa4d56428b40641476`。

| 操作 | 基线中位耗时/1000 次 | 候选中位耗时/1000 次 | 变化 |
| --- | ---: | ---: | ---: |
| 普通 rename | 62.491 ms | 59.513 ms | −4.77% |
| unlink+create | 152.162 ms | 152.038 ms | −0.08%（噪声） |

rename 每轮均完成目标切换并由 helper 清理；unlink+create 用新文件验证路径仍可用。该结果只归因于关闭普通文件跳过 `openMu`，不把它外推到目录句柄、打开文件或 XFS parity。

## 正确性验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/core -run 'Test.*(Rename|Unlink|Orphan|Hardlink)' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core -run 'Test.*(Rename|Unlink|Orphan|Hardlink)' -count=1
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off go test ./export/fuse -run 'TestMountedHardlinks|TestMountedOpenUnlinkAndDirectoryReplacement|TestMountedDirectoryDotsAndRename' -count=1
```
