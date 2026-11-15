# 默认 FUSE 属性视图快路径验证（2026-11-15）

默认挂载不设置 `umask`/`fmask`/`dmask`，也不固定 UID/GID。`permissions.attr` 在这个不可变策略下现在直接返回值拷贝，配置了任一视图变换时仍走原来的 mask/身份分支。这样减少了每个 READDIRPLUS 权威属性查询中的无效分支，不改变属性值、TTL、权限边界或元数据确认。

## 真实挂载对照

使用 `/data1/cpfs-known-parent-bench-20261115/baseline-volume` 的同一 100,000 项目录，raw/4 MiB、本地 worker、metadata backup=false、默认 PLUS；每轮 fresh daemon/FUSE，宿主页缓存保持，不清空全局 cache。旧二进制 SHA-256 为 `fb20b492ee40adf80b06dbca1c23969b9ad96f88e6cebf7c76a65290429d874c`，候选为 `60ba858c7a6d54d2e29668eba5a2a894bf9d1bedbc23db5237d296eed06872e6`。12 次交错样本各完成一遍 `readdir` 和 `readdir-stat`，每项均通过 100,000 名称完整性检查，错误为零；中位数如下：

| 操作 | 基线 ops/s | 候选 ops/s | 变化 |
| --- | ---: | ---: | ---: |
| `readdir` | 227,077 | 234,768 | +3.39% |
| `readdir-stat` | 254,950 | 263,207 | +3.24% |

这组结果只证明默认 FUSE 属性视图的局部收益；它没有改变 FUSE 的 4 KiB `READDIRPLUS` 请求粒度，也没有把结果外推成 XFS parity。配置了 UID/GID 或 mask 的挂载由既有权限测试覆盖，继续执行完整属性变换路径。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./export/fuse -run 'TestPermissionRepliesAndChown|TestCreateOwnershipMasksAndSetgid|TestPermissionsValidateAndAllowRootOwner' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse -run 'TestPermissionRepliesAndChown|TestCreateOwnershipMasksAndSetgid|TestPermissionsValidateAndAllowRootOwner' -count=1
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off go test ./export/fuse -run 'TestMountedDirectoryNoGaps|TestMountedPermissions|TestMountedDirectoryDotsAndRename|TestMountedHardlinks' -count=1
```
