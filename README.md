# gzipfs

`gzipfs` 是一个纯 Go 的 FUSE 文件系统项目，目标是把普通文件操作转换成：

```text
daemon -> worker -> 可选 SSD cache -> gzip chunk -> backend
```

压缩后 chunk 通过内容哈希去重，文件元数据和 chunk 数据都保存到 backend。元数据不是 JSON 文件，而是通过可插拔 `metadata.Engine` 持久化；默认引擎是纯 Go 的 append-only 二进制日志，读路径使用内存索引，后台可以 compact 回收旧记录。压缩 codec 支持标准库 gzip 和 `github.com/lfhy/fpga-gzip`；FUSE 和存储路径不依赖 cgo。

项目仍在逐步实现中。当前仓库约定：根目录 `main.go` 是 daemon 入口，不使用 `internal` 包，所有可复用组件都放在公开子包中。

## 规划的公开子包

- `backend`：本地目录和对象存储抽象；元数据也通过 backend 保存。
- `cache`：可选 SSD chunk cache。
- `chunk`：chunk 标识、固定分块和去重键。
- `codec`：标准 gzip、FPGA gzip 和自动回退。
- `metadata`：可插拔事务引擎、append-only 日志、文件树、inode 和 chunk 引用。
- `worker`：读写任务队列和并发调度。
- `fs`：FUSE 节点和文件读写实现。

## 许可证

MIT
