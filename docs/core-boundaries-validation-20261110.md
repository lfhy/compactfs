# core 边界与读写状态修复验证：2026-11-10

`fs/core` 保留协议中立的文件引擎；Unix HTTP/pprof 诊断服务已归入
[fs/diagnostics](../fs/stat/README.md)，由 CLI 或 SDK 显式管理生命周期。
`backend`、`meta`、`chunk`、`cache` 继续供本地和集群共同使用。
本轮还修复了只读访问积累写状态、删除稀疏文件未释放配额两个问题。

本页保留原验证快照中的包名与已执行命令。诊断服务后续直接迁至
[fs/stat](../fs/stat/README.md)，当前导入与 API 见[目录迁移](layout.md)；配套 JSON 和原始结果保持不变。

| 提交 | 行为 |
| --- | --- |
| `4aec077` | 拆出实际诊断服务，停止并等待诊断请求后再关闭存储 |
| `dcd447e` | 只读 Read/Flush/Close 不为未写 inode 保留 stagedFile |
| `f118a21` | namespace 删除成功后立即释放逻辑配额，覆盖提前返回 |

基线为 `2908d08`。最终二进制从干净的 `f118a211c2dc184e5bdbc2838d9e54d7da5d0034`
构建，`CGO_ENABLED=0`、`GOWORK=off`、`-trimpath`、`vcs.modified=false`。
源码清单、二进制 hash、命令和原始证据路径见[配套 JSON](core-boundaries-validation-20261110.json)。
完整日志与隔离测试数据保存在 `/data1/cpfs-core-boundaries-validation-z83zhagu`。

## 诊断与文件引擎

core 只保留统计快照、计数和有界日志，不再直接导入 `net`、`net/http`、`runtime/pprof`
或 `fs/diagnostics`。底层 backend 等仍可传递依赖网络库，此项审计只说明直接职责。
Access 不再强制实现诊断启动或 FUSE 计数方法；FUSE 构造时发现可选观察器。
SDK 的接口迁移见[目录与公开 API](layout.md)。

诊断 Server 借用引擎，拥有 listener、请求 context 和已准入 handler。
Close 停止准入、取消请求并等待 handler 退出，随后组装方才关闭引擎。
真实 Unix HTTP 测试覆盖响应、方法和错误状态、并发关闭、取消、超时排空、
socket 替换与普通文件保护；storage 测试验证底层关闭不能越过仍在运行的诊断请求。
CLI 在 FUSE 挂载前绑定诊断 socket，诊断绑定失败不会留下挂载。

## 只读访问与同步边界

同一组新测试通过 Go overlay 运行在旧产品文件上，read、flush、release、close-local、
close、sync、fsync 七条路径均在首个 inode 留下一个 stagedFile；修复后各访问 32 个
独立 inode，状态数保持为 0，包括跨窗口与 EOF 读取。

无写状态时，读规划持索引 RLock 固定引用并打开 raw FD，与首次 writer 发布排序；
已有状态继续使用 inode 锁。后端读取和解码在规划锁外执行。
单范围 FD 由 ReadResult.Done 关闭，跨窗口 FD 在范围读取结束或出错时关闭。
现有阻塞后端测试确认两个读可重叠，首次写入仍可完成并发布唯一共享写状态。

重启恢复可以只有持久 raw 和上传队列，没有内存写状态。新测试在编码器阻塞时验证：
raw 仍可读，Flush/Release 不增加持久等待，CloseLocal 完成本地确认；取消或后端等待
超时后句柄仍可读、可重试，编码恢复后 Close 排空上传并解除脏 pin。
没有内存状态不构成跳过 metadata sync 或 backend queue wait 的条件。

真实 FUSE 对照使用 96 个文件、4KiB chunk、raw codec、单并发，重新挂载时启用新 raw
缓存并关闭 decoded cache，保留宿主 page cache。完整比对 1,182,240 字节后：

| 二进制 | 读取前 staged_inodes | 读取并关闭文件后 |
| --- | ---: | ---: |
| 修复前诊断拆分版本 | 0 | 96 |
| 最终干净构建 | 0 | 0 |

该结果证明只读访问不再扩大常驻写状态索引，也不再给后台每 500ms 的状态扫描增加这些
条目；没有据此估算 RSS、全部内存上限或吞吐提升。
外部脚本首次把 setup 不支持的 `--chunk-size` 当作参数，未进入挂载；改为 config-only
后修改生成 TOML 再执行同一负载。首次夹具失败与后续旧版预期失败均保留。

## 删除后的配额

新测试在同一 FileSystem 内创建占满 4096 字节配额、没有 chunk 引用的稀疏文件并关闭句柄。
取消删除须保留名字和额度；成功删除后立即创建同等大小的新文件，并继续拒绝额外 1 字节。
不重开引擎，避免启动时重算配额掩盖泄漏。

相同测试在旧 attributes.go 上仅 raw 写回分支复用失败，修复后有、无 raw 两种配置均通过。
配额在 namespace 删除成功后、任何 refs/pressure 提前返回前释放；删除失败不释放。
raw 退休和 Unpin 仍等待原有持久屏障。现有删除测试继续确认没有逐 unlink 增加 fsync。

## 全量与实际导出检查

| 检查 | 结果 |
| --- | --- |
| `CGO_ENABLED=0 GOWORK=off go test -json ./... -count=1 -timeout=180s` | 通过，显式启用 Compute 与 supervisor 真实进程用例 |
| `CGO_ENABLED=1 GOWORK=off go test -race -json ./fs/core ./fs/diagnostics ./fs/option ./export/... ./fs/cluster/files ./cmd/... -count=1 -timeout=240s` | 通过 |
| `CGO_ENABLED=0 GOWORK=off go vet ./...` | 通过 |
| `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` | 通过，最终干净提交构建 |
| Markdown 本地链接、目录指南、Go 格式、历史 JSON、`git diff --check` | 通过 |

全量测试设置 `CPFS_COMPUTE_BINARY`、`CPFS_SUPERVISOR_BINARY` 和隔离的
`CPFS_COMPUTE_WORK_ROOT`；这两个进程夹具的实际范围沿用
[命令包验证](command-layout-validation-20261110.md)，race 未额外启用它们。
最后一轮全量测试和 vet 执行于提交前工作树，生产源码清单与最终干净构建一致：337 项，
包含 335 个非测试 Go 文件及 go.mod/go.sum，不是某个二进制的精确构建输入集合。

最终干净二进制另行完成以下实际回归：

- 元数据迁移脚本完成 5 次 FUSE 挂载，每阶段校验 66 个文件；gzip/FastCDC、64KiB raw
  窗口，bbolt→Pebble→bbolt、导出导入、备份和重建后的内容、inode、权限、目录均一致。
- CLI 使用隔离 HOME/卷完成 new、挂载、6MiB 内容写入、chmod/rename、stat/log/sync、卸载、
  离线备份和新缓存重挂读取；诊断路径普通文件冲突时启动失败、文件保留且无遗留挂载。
- 96 文件只读 FUSE 回归再次确认 staged_inodes 为 0。
- Unix NBD 通过实际客户端写入 4,456,960 字节，分别执行 local FLUSH 与 CLI backend sync，
  停机重启前后逐字节比对全部 64MiB，包括未写区域为零；检查诊断实例、队列和 socket 清理。

FUSE、Afero、blk 共用配置和持久性边界还由 fs/option 的跨导出回归覆盖。
NBD 外部脚本首次在准备阶段发现自有 HOME 下的 socket 路径达到 108 字节，未启动服务；
换用较短的新目录后完成验证，准备失败记录一并保留。
全部实际操作只使用本轮新建目录、挂载和已确认归属的进程；NBD 不 attach 内核设备。
本轮没有重跑两物理机部署或 FPGA/fio 基准。功能计时与热缓存读回不作为吞吐结论。
