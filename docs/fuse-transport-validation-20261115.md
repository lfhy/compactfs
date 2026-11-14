# FUSE 传输与 inode 分组优化

## 实现

主线原本依赖 go-fuse v2.12.1 的 `fuseFD.withFD`：每次 FUSE 请求读入和响应写出都通过 `RawConn.Control` 取得 fd。`third_party/go-fuse` 保留同一公开模块 API 和协议实现，只在 `fuse/fusefd.go` 改两处：`readRequest` 使用 `RawConn.Read`，`writevFD` 使用 `RawConn.Write`。回调仍将 EAGAIN/EWOULDBLOCK 返回 `false`，由 Go poller 等待；fd 的 read/write 锁、`KeepAlive`、关闭和错误传播仍由 `RawConn` 负责。没有直接保存 fd，也没有改变 FUSE 请求格式、取消或确认边界。

同一个受控快照还应用了上游提交 `263842f` 的 `fs/inode.go` `sortNodes` 插入排序。`lockNodes` 输入通常是很小的 inode 分组，插入排序避免 `sort.Slice` 的反射分配；排序结果和锁顺序保持不变。

根 `go.mod` 用一个可复现的完整模块 `replace` 覆盖 `github.com/hanwen/go-fuse/v2`，因此 `fuse`、`fs` 和其他子包都从同一 v2.12.1 快照构建。等上游发布兼容 tag 后，应删除该快照和 replace，重新跑同一矩阵。

## 验证

上游 v2.12.1 的完整 `fuse` 包临时补丁 `go test -race ./fuse` 通过。compactfs 使用替换模块通过：

- `GOWORK=off CGO_ENABLED=0 go test ./...`
- `GOWORK=off CGO_ENABLED=0 go vet ./...`
- `GOWORK=off CGO_ENABLED=0 go build -trimpath -o bin/compactfs .`
- `GOWORK=off CGO_ENABLED=1 go test -race ./export/fuse`
- 真实 FUSE 目录分页、硬链接、打开后 unlink、目录替换、rename、权限、xattr、mmap 和写入失败回归

固定 CPU 的 100k 冷随机 stat（同一 `/data1`、同一卷生成方式、AttrTTL=1ns）独立五轮结果如下，单位为整轮毫秒：

| 实现 | 五轮 | 中位数 |
| --- | --- | ---: |
| 原始 v2.12.1 | 1511, 1371, 1396, 1526, 1478 | 1478 |
| RawConn.Read/Write | 1361, 1297, 1371, 1464, 1306 | 1306 |

中位数约改善 11.6%。对 100k 个目录项的真实 FUSE `TestMountedDirectoryNoGaps`，在同一测试源和同一数据集下，完整快照的默认 READDIRPLUS 路径为 6.47s，未打补丁 v2.12.1 为 7.12s；整组（含显式 AUTO）为 9.31s 对 10.06s。这个对照同时包含两个补丁，不能把两个独立收益相加。原有 XFS 对照约 144–151ms/100k，CPFS 仍约慢一个数量级。

## 风险和边界

这不是绕过完整性、权限、属性租约或持久化确认的缓存优化。`RawConn.Read/Write` 仍可能等待 fd poller，EINTR 仍由原有 `handleEINTR` 处理。direct-fd 版本虽然也能构建，但绕过 RawConn 的关闭同步，存在 close race，未采用。当前内核 6.12 没有 FUSE io_uring UAPI，因此不能宣称已经启用 FUSE-over-io_uring 或批量 lookup。

整体 XFS 目标仍未达成；剩余差距主要是每个路径的 FUSE 内核往返和 go-fuse identity/FORGET 登记。

机器可读摘要见 [fuse-transport-validation-20261115.json](fuse-transport-validation-20261115.json)。
