# 本地 FUSE 共享 mmap

本文保留旧版请求 DIRECT_IO_ALLOW_MMAP 的历史结果与夹具修复。当前[数据缓存策略](cache-policy.md)默认使用本地 cached/write-through，并对所有模式禁用 DIRECT_IO_ALLOW_MMAP；显式 direct/远端不支持共享 mmap。历史 JSON 不回填为新策略的结果。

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


## mmap 客户端与服务进程隔离

初版挂载回归在同一个 Go runtime 执行 FUSE 服务和 mmap 比较。后续重复 race 运行出现卡在映射页故障的情况，连该进程内的 test timeout 都可能无法推进；原始单次通过报告保留，不能由此推导旧夹具运行稳定。go-fuse 的[已知 self-FUSE 死锁说明](https://github.com/hanwen/go-fuse/blob/v2.12.1/fs/api.go#L152)与其[映射测试注释](https://github.com/hanwen/go-fuse/blob/v2.12.1/fuse/test/cachecontrol_test.go#L184)记录了同类页故障占住调度线程的问题，后者引用 [issue 261](https://github.com/hanwen/go-fuse/issues/261)。本次没有单独证明随机故障中 GC/STW 的触发顺序。

夹具现将全部映射及普通文件 I/O 放在独立 test 子进程，客户端以 `GOMAXPROCS=1` 运行；父进程不映射或访问其自身 FUSE 文件数据，只提供服务并在子进程退出后卸载、关闭和重开 core，独立生成预期内容做完整比对。两个 runtime 的调度和 GC 相互独立；未关闭 GC，未修改产品默认挂载能力。

客户端 context 最长 5 秒，并从父测试 deadline 预留 3 秒清理；失败先对本次新建 mount 执行强制卸载，再 kill/wait 自己启动的子进程。正常卸载与 FUSE Wait 各有界，未 join 的服务不能先关闭底层 core。额外测试以真实 mmap 页故障进入受阻 FUSE READ，再触发父端取消，验证在途 READ 收到取消、客户端被回收且自己的挂载消失。原有 `/cpfs` 和其他测试进程不参与。

基于 `ddf9666` 的修复版通过 bbolt/Pebble 双向映射/普通 I/O 一致性、卸载重开及上述取消回归；目标 race 连续 3 次、全局 timeout 30 秒也通过（8.275 秒）；完整 opt-in FUSE 包 race 在 timeout 30 秒下通过（9.713 秒）。证据见[夹具修复摘要](fuse-mmap-fixture-validation-20261112.json)，这不是吞吐测量。

```bash
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off \
  go test -race ./export/fuse \
  -run 'TestMountedSharedMmap|TestMountedMmapFaultCancellation' -count=3 -timeout 30s -v
```
