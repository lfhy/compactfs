# 结构调整验证：2026-11-10

`dfaea37`将通用共识迁入`utils/raft`，`9e3bb84`将具体复制适配和纯空间规则迁入
`fs/replica`、`fs/namespace`，`f9e9575`将CLI拆为`cmd/config`、`cmd/storage`、`cmd/cluster`。
全量检查与真实两机回归均通过。当前结构见[评审与实施记录](structure-review-20261110.md)，
本次摘要见[验证JSON](structure-validation-20261110.json)。
本页保留该提交的验证事实；后续配置实现已迁至顶级`conf`，当前路径见[目录与包依赖](layout.md)。

## 版本与静态边界

跨机二进制在`f9e957579bf733d61562ab49c9f0794078968dde`干净工作树上，以
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`重新构建；
Go构建信息的revision匹配，`vcs.modified=false`。以下验证记录提交只修改文档。
源码清单共295个条目，包含已跟踪的非测试Go文件及go.mod/go.sum；路径排序后按
`path NUL bytes NUL`计算BLAKE2b-512；完整源码、二进制和runner摘要保存在配对JSON中。

- 根cmd只有42行入口。生产依赖为`cmd → cluster/storage/config`、`cluster → storage/config`、
  `storage → config`，config不回导命令包。
- `utils/raft`不依赖fs、codec或cmd；父utils与fs/namespace仅依赖标准库。
- meta、core、option及FUSE/NBD/Afero本地导出均不再传递依赖fs/cluster*、fs/replica、
  utils/raft或coder/websocket。这不表示S3等backend不使用HTTP。
- 37个生产包、全部维护目录指南覆盖和714个本地Markdown链接检查通过。

## 代码验证

以下最终检查退出状态均为0，日志保存在`/data1/cpfs-structure-validation-3tvlymhq`：

```bash
CGO_ENABLED=0 GOWORK=off go test ./... -count=1 -timeout=180s
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=1 GOWORK=off go test -race ./cmd/... ./utils -count=1 -timeout=240s
```

共识提取步骤另外通过utils/raft、clustermeta和cmd的race；复制提取步骤覆盖meta、cluster、
clusterauth、clustermeta、clusterbackup、clusterdata和clusterstore的race。
所有权复核确认codec closer在构造失败时释放、namespace借用共享引擎与外层锁、
Meta/Auth停止Apply后才关闭native数据库。批次编码、marker、WAL和wire确认边界保持。

初次并行race中，完整备份恢复后的读取曾报`required replicas unavailable`，没有数据竞争报告。
未修改代码，该用例单独race连续三次及整个cmd race重跑通过；最终拆包后的整组race和跨机回归也通过。
原因尚未确定，初次日志保留在`replica-race.log`，未将重跑成功解释为已修复问题。
CLI首次受影响测试还发现两个预算fixture带入了flags默认cache/writeback，与原零值fixture不同；
测试显式关闭这两项后，预算子集、完整测试和race通过，原失败保留在`cmd-affected-test.log`。

## 真实两机回归

运行现有[验证脚本](../scripts/verify-weighted-cluster.py)：

```bash
CGO_ENABLED=0 GOWORK=off PYTHONDONTWRITEBYTECODE=1 \
  python3 scripts/verify-weighted-cluster.py --binary bin/compactfs \
  --report /data1/cpfs-structure-validation-3tvlymhq/crosshost.json
```

时间为2026-11-10 07:10:41–07:11:36 UTC。本机`192.168.68.254`与远端`192.168.41.100`
部署3个等权Meta、独立单成员Raft Auth、2个Gateway、3个Data及spare；只有Gateway监听NIC，
其他服务只监听loopback。SSH负责部署和进程管理，复制和bulk均经真实Gateway TCP连接。

1. HMAC WebSocket复制和跨网关数据流完成完整校验。
2. SIGKILL Meta-1后自动选出Meta-2；新SDK会话读取已确认内容并提交后续写入。
3. 删除已停止远端Meta的本次测试native/authority目录，存活quorum重建全部域和投票状态。
4. 再次只删除authority，保留的两个native数据库hash不变；恢复日志并核对水位后读回成功。
5. 关闭Data-1、加入Data-4，后台修复；只读检查4条placement均有3个不同副本，排除故障节点。

12次SDK操作全部校验通过，脚本退出0，无清理错误。使用4MiB确定性raw数据、1MiB chunk，
同一payload复用于不同路径，后续写入可去重；禁用解码缓存、预取和staging，保留宿主页缓存。
成功写入等待RF3对象持久化、Meta加权多数提交及backend fsync。
本次为功能回归，不推算吞吐或延迟收益，也不代表新增FUSE实挂载或FPGA硬件验证。

完整日志与报告在`/data1/cpfs-structure-validation-3tvlymhq`，本机服务日志与数据在
`/data1/cpfs-weighted-crosshost-ixa_8atk`，远端自有目录为
`/root/cpfs-weighted-crosshost-6BmhtLtr`；仅停止本次创建的进程，保留证据。
