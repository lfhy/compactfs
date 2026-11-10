# 集群包归拢验证：2026-11-10

七个分布式组件已迁入 `fs/cluster/{auth,authority,placement,files,backup,data,gateway}`，
父包继续实现 RPC、身份、STS、Registry 和持久门禁，不回导子包，也不保留旧路径转发。
`fs/core` 仍负责共享文件引擎；`backend`、`meta`、`chunk`、`cache` 等供本地和集群共同使用，
继续作为独立存储包。当前目录和迁移表见[layout](layout.md)，依赖图见[代码地图](../codemap/architecture.md)。

## 版本与审计

迁移前提交为 `7cc1174`，实现提交为 `02343916bf1e818cdd4e282f37c5866736060751`。
提交后从干净工作树构建，二进制标记 `vcs.modified=false`；远端复制后 BLAKE2b 相同。
版本、源码清单摘要、构建戳和命令保存在[配套 JSON](cluster-layout-validation-20261110.json)，
完整日志与隔离测试数据保存在 `/data1/cpfs-cluster-layout-validation-l0_5tnzw`。

七包共迁移 59 个生产 Go 文件、49 个测试文件，163 个 Test 和 5 个 Benchmark 全部保留。
对全仓 588 个 Go 文件的 4,200 个非 import 声明逐字比较无差异；
七包的 1,804 个生产字符串和 352 个结构标签也不变。
调用方通过新路径直接导入，允许显式 import alias；包名和路径已实际更改。

归一迁移路径后，选中 14 个包的直接与传递项目依赖与原来相同。
父 cluster 无子包依赖，core/meta/option 的生产依赖未引入 cluster 或 Raft；
具体复制适配仍在 fs/replica，通用共识仍在 utils/raft，codec/cluster 继续独立于 fs。

## 本机检查

| 检查 | 结果 |
| --- | --- |
| `CGO_ENABLED=0 GOWORK=off go test -json ./... -count=1 -timeout=180s` | 通过；49 个有测试包，显式启用两个真实进程用例 |
| `CGO_ENABLED=1 GOWORK=off go test -race -json ./fs/cluster/... ./fs/replica ./fs/option ./cmd/... -count=1 -timeout=240s` | 通过；28 个有测试包，无 DATA RACE |
| `CGO_ENABLED=0 GOWORK=off go vet ./...` | 通过 |
| `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` | 通过，提交后干净构建 |
| Go 格式、Python 语法、目录指南、Markdown 本地链接、`git diff --check` | 通过 |

全量测试使用产品二进制，并设置 `CPFS_COMPUTE_BINARY`、`CPFS_SUPERVISOR_BINARY`
及隔离的 `CPFS_COMPUTE_WORK_ROOT`。Compute 与 supervisor 夹具沿用
[上一步验证](command-layout-validation-20261110.md)记载的实际范围：前者独立换代阶段使用生产
Registry/认证 handler，后者使用显式 paired 材料；不能把它们描述为完整后继 Meta 部署。
race 中未额外启用这两个进程用例。

全量测试后只修正了七个包的首行文档注释；源码清单因此与 race、vet、干净构建不同，
差异路径列在 JSON 中，声明体审计仍完全一致。源码清单共 335 项，包含 333 个非测试 Go 文件
及 go.mod/go.sum，不是单个二进制的精确构建输入集合。

## 旧 Auth 持久数据

以旧提交实际生成 schema 2 数据库、初始 seed、10 条 namespace/credential mutation、
完整快照及严格灾备恢复材料。基线含 3 个空间、10 个凭据记录（含墓碑）、11 条撤销事件，
applied sequence 为 11；严格恢复退休 8 个用户凭据。

新包验证了旧库直接重开、旧原始 seed/mutation 重放、重复重放、精确恢复、严格恢复、
退休库重开、新旧记录混写后重开，以及真实 WebSocket 查询、签票、管理和跨空间拒绝。
逻辑 digest、sequence/hash 与账号状态一致；直接重开和精确恢复保留原 marker 字节。

包名会进入具体 Gob 类型描述，新 seed 的示例编码由 1,887 字节变为 1,859 字节，
字段与 schema 版本保持。旧 WAL 按原 payload 验证 hash 和重放，不重新编码后比较 hash。
外部验证夹具首次错误要求新进程重新编码的 marker 字节也逐字一致；修正为比较解码后的
sequence/hash，同时保留旧库直接重开和精确恢复的原字节断言后通过。产品代码没有为此增加兼容层，
首次失败日志与夹具修正一并留存；含测试秘密的原始材料不提交。

## 两物理机回归

干净构建的二进制在本机与 `root@192.168.41.100` 完成 12 次 SDK 操作及完整字节校验：

1. 2 个 Gateway 对等发现，3 个 Meta 经 owner 路由进行 HMAC WebSocket 复制；RF3 数据走真实跨网关 HTTP 流。
2. SIGKILL 已确认归属的 Meta 主节点后自动换主，新会话读取已确认数据并继续提交。
3. 远端 Meta 消费初始投票材料后删除自有 native/WAL/Raft 目录，从存活 quorum 重建。
4. 仅删除远端 authority，保留 namespace/placement 库及水位，恢复历史后重新服务。
5. 停止一个 Data 并加入备用节点；只读检查停止后的 applied placement，4 个对象各有 3 个不同副本，排除故障节点并包含备用节点。

只有 Gateway 监听 NIC，Meta/Auth/Data 仅监听 loopback，SSH 只管理自有进程和测试文件。
本次 Meta 权重均为 1，priority 为 120/100/80；独立 Auth 为单成员 Raft，不能据此声称
跨机 Auth 多成员容错或完整网络分区验证。不等投票份额由既有普通测试覆盖。
所有本次进程正常清理，日志与自有数据目录保留。

负载为 4MiB 固定种子不可压缩内容、1MiB chunk、raw；各操作使用新会话，关闭 decoded cache、
read-ahead 和 staging，宿主 page cache 保留，不同路径复用内容存在去重。
计时仅表示功能回归耗时，本轮没有硬件基准或新的 FUSE 实挂载测试，也不从包迁移推导吞吐提升。
