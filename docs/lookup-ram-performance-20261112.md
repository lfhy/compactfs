# 本地 Lookup 的 RAM 查询复用

`Lookup` 原先先调用 `Namespace.LookupAttr` 取得属性，再调用 `Attr`，重新执行一次 `GetChunk(inode, -1)`。现在直接将已有属性交给与 `Attr` 共用的 `currentAttr`。没有 loaded 写状态时直接返回；存在 loaded state/Handle 时保留原锁和 `AttrWithWrite`，从最新 namespace 属性合并 pending size，并分别校验 mtime/ctime 顺序，最后保留实际查询 dentry 的名字。

`stagedFiles` 的只读索引查询改用已有 `RWMutex.RLock`，仍只借用指针，不创建 state、cache 或新的 Gate。文件状态移出索引后由读取者的局部指针保持存活；其内容仍由原 state 锁保护。不改变持久化、配额、权限或文件生命周期。

基线为 `18a9fe3c014dc64a6257c2c583ff9a4fcff61a39`，候选只有上述两个生产文件的差异。两份独立纯 Go 测试二进制使用同一份 `BenchmarkLookupAttributes`；Intel Xeon Gold 6336Y、Go 1.26.0、Linux 6.12，顺序为 A/B、B/A、A/B，每次每例 200 ms，`-cpu=1,8`，`RunParallel`。完整样本、二进制摘要与原始日志路径见[JSON](lookup-ram-performance-20261112.json)。

所有数据使用 `MemoryEngine` / Memory backend、raw codec、4 MiB chunk、1 worker、read cache 关闭，未启用 raw staging。closed-file 没有打开 owner，目录没有文件写状态，稀疏文件只有 65,536 个虚拟 hole refs（逻辑 256 GiB），不创建 payload。设置与检查不计时；热 RAM 查询不触发 metadata/payload I/O，无 fsync 或后台排空工作。文件查询使用不同父目录下的硬链接别名，前后检查名字、三时间、属性、完整 hole refs、零 owner/state 与零 backend 操作。

| 查询 | CPU/并行数 | 基线中位 ns/op | 候选中位 ns/op | ns/op下降 |
| --- | ---: | ---: | ---: | ---: |
| closed file | 1 | 176.90 | 118.10 | 33.2% |
| directory | 1 | 160.60 | 96.95 | 39.6% |
| 65,536-hole file | 1 | 177.10 | 116.80 | 34.0% |
| closed file | 8 | 330.00 | 262.80 | 20.4% |
| directory | 8 | 300.30 | 187.10 | 37.7% |
| 65,536-hole file | 8 | 270.90 | 256.80 | 5.2% |

两版本全部为 0 B/op、0 allocs/op。8 并行样本波动明显：稀疏文件基线为 241.5–361.9 ns/op，候选为 244.5–285.3 ns/op，区间重叠；不能据此声称稳定的高并发提升或文件越大越快。`RunParallel` 的 ns/op 是总墙钟除以完成次数，不是单个请求的延迟。该实验未测 FUSE 内核往返、磁盘、远端 RPC 或业务吞吐；staging 索引读锁的收益也没有在这组基准里单独量化。

新增并发用例让 4 个 lookup reader 与首次 writer 同时操作同 inode 别名，检查当前大小、时间与实际名字；已有阻塞后台任务用例增加 Lookup 断言，覆盖 link 改 ctime、显式未来 mtime/epoch atime 及延迟完成不能回退。受影响 core/files/Afero/FUSE 常规测试与 race、纯 Go `go test ./...`、`go vet ./...` 和构建均通过（本组禁用 opt-in 内核挂载用例，真实上游回归另行绑定最终集成版本）。

复现基准：

```bash
CGO_ENABLED=0 GOWORK=off go test -c -trimpath -o /data1/lookup.test ./fs/core
/data1/lookup.test -test.run='^$' -test.bench='^BenchmarkLookupAttributes$' \
  -test.benchmem -test.benchtime=200ms -test.cpu=1,8 -test.timeout=45s
```

主树集成后，全量纯 Go 测试、vet、构建及 core/files/Afero race 通过；使用修正后的 mmap 夹具，完整 opt-in FUSE race 最终通过。首次运行被另一个隔离旧夹具的 mmap 挂载阻塞，第二次运行的 `df` 又遇到首次超时留下的断连 Statfs 挂载；核实并仅卸载这两个自有测试挂载后复验通过。两次失败及最终通过的原始日志摘要均保留在 JSON；现有 `/cpfs` 未变更。
