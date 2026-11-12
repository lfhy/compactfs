# 本地 FUSE 共享 mmap

本地挂载在 FUSE INIT 中请求 `DIRECT_IO_ALLOW_MMAP`，使已存在文件的 DIRECT_IO 句柄在支持该能力的内核上允许共享映射。此前两种元数据引擎均返回 ENODEV；修复后实际内核回归均通过。[证据摘要](fuse-mmap-validation-20261112.json)记录源码和日志摘要。

测试在独立临时卷创建 8 KiB 文件，重新打开后映射，跨 4 KiB chunk 修改、msync/fsync，核对普通读；再普通写入并核对仍存活的映射。最后先 munmap、关闭 FD、卸载、关闭并重开 core，再做完整内容比较。元数据为 bbolt/Pebble，对象为 Memory/raw；这是小规模正确性验证，没有测磁盘吞吐。

未启用 writeback-cache，确认边界保持原有 core/fsync 语义。远端挂载暂不请求该能力，仍需要跨客户端数据失效协议。内核未提供此能力时不会协商成功；本次验证内核为 Linux 6.12.0-211.73.1.el10_2.x86_64。能力定义见 [Linux FUSE I/O 文档](https://docs.kernel.org/filesystems/fuse/fuse-io.html)。时间戳兼容性由独立修复和上游用例验证，本文不据数据读回宣称时间戳用例通过。

```bash
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off \
  go test ./export/fuse -run '^TestMountedSharedMmap$' -count=1 -v
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off \
  go test -race ./export/fuse -count=1
```

全量纯 Go 测试、vet、构建以及上述 FUSE race 均通过。未替换现有程序或挂载。
