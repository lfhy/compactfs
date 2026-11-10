# 公共配置与逐命令拆包验证：2026-11-10

公共配置实际实现已迁入顶级 `conf`，21 个顶层 CLI 命令各自拥有真实实现包。
`cmd/storage`、`cmd/cluster`、`cmd/automount`、`cmd/control` 只保留实际共享组件，
命令包之间没有生产导入；`cmd/config` 只实现 `cpfs config`，公共配置直接导入 `conf`。
当前结构见[目录说明](layout.md)、[代码地图](../codemap/directories.md)和[依赖图](../codemap/architecture.md)。

## 版本与证据

- 拆分前源码：`d49c411`；公共配置迁移：`581013b`；命令拆包：`4ec88fbdbab1e4033ad932c002c429e18f330673`。
- 全量测试、race、vet、真实 FUSE 与跨机验证使用的非测试 Go 文件及 go.mod/go.sum 清单一致，共335项；清单摘要见[原始摘要 JSON](command-layout-validation-20261110.json)。这不是某个二进制的精确构建输入清单。
- 跨机验证的二进制来自上述命令拆包提交的干净构建，`vcs.modified=false`，本机和远端 BLAKE2b 一致。完整构建戳与摘要保存在配套 JSON；前面的本机回归在提交前完成，生产源码清单相同。
- 完整日志、源码清单、初次失败和进程材料保存在 `/data1/cpfs-command-layout-validation-qlxl2rne`；历史报告与历史 JSON 未重写。

## 检查结果

| 检查 | 结果 |
| --- | --- |
| `CGO_ENABLED=0 GOWORK=off go test -json ./... -count=1 -timeout=180s` | 通过；显式启用真实 Compute 与 supervisor 进程用例 |
| `CGO_ENABLED=1 GOWORK=off go test -race -json ./cmd/... ./conf ./utils -count=1 -timeout=240s` | 通过，无 DATA RACE |
| `CGO_ENABLED=0 GOWORK=off go vet ./...` | 通过 |
| `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` | 通过，提交后另做干净构建 |
| 顶层和嵌套帮助输出 | 58组，输出与退出码逐字一致 |
| 既有 cmd/conf 测试入口 | 原172个全部保留；分拆后177个 |
| 生产导入方向 | 60个Go包；21个命令之间无生产导入，共享组件无命令回导，conf不导入cmd/fs/codec |
| 格式、目录指南、本地文档链接 | `gofmt`、`git diff --check`、指南覆盖与链接检查通过 |

存储共享构造、codec早失败清理、namespace借用资源和Meta/Auth停止顺序另做逐函数复核。
共享挂载校验由 `storage.MountFlags/ParseMount` 实际实现，mount/setup/service直接复用，
没有通过另一个命令的Init借用校验，也没有按命令名分派的通用维护Command。

## 真实 FUSE 与本地进程

`verify-metadata-transfer.py --files 64`完成5次真实挂载，每次核对66个文件。
使用CPU gzip、64KiB raw窗口和FastCDC，覆盖bbolt→Pebble→bbolt、export/import、
backup/rebuild，并核对完整字节、inode、权限和目录项；切换native库时使用独立缓存路径。

另在独立新目录完成 `new`、配置查看、daemon挂载、stat/log、6MiB文件写入、sync、
两种umount入口、format、离线backup，以及新缓存和关闭解码缓存后的重挂读回。
所有自有挂载已卸载，没有改用户crontab或现有卷。

Compute主阶段使用真实Meta、3 Data、Compute、Gateway和产品二进制，验证发现、代理、
远程gzip、RF3与CPU回退。持久门禁的独立换代阶段使用生产Registry与注册handler的
受认证authority-2控制夹具；实际重启的Compute仍读取epoch-1离线配置和同一持久目录，
新控制面实际安装门禁并取得ACK后才发租约。旧Meta拒绝注册且不发租约、旧STS拒绝、
新STS远程编码零回退和持久门禁不降代数均通过。这个阶段不是完整后继Meta部署。
Supervisor另以显式paired材料验证真实fence、fresh replacement和客户端重连。

## 两物理机、仅网关公开

本机与 `root@192.168.41.100` 部署2个本地Meta、1个远端Meta、独立单成员Raft Auth、
2个Gateway、3个Data和1个备用Data。Meta票份额各1，priority为120/100/80。
只有Gateway监听NIC；Meta/Auth/Data均为loopback，复制经owner服务路由，数据经HTTP流传输，
SSH只管理自有进程和测试文件。

干净构建的二进制通过全部12次SDK操作及完整读回校验，覆盖：

1. Gateway对等加入、HMAC WebSocket复制、RF3提交和跨网关数据流。
2. SIGKILL当前Meta主节点后自动换主，新会话读已确认数据并继续写入。
3. 已消费初始投票材料的远端Meta丢失全部native/WAL/Raft目录后，从存活quorum重建。
4. 只删除authority、保留namespace/placement及水位后，恢复共识历史并验证已有native状态。
5. Data故障后备用节点后台接替，停止后的applied placement检查4个对象各有3个不同副本，排除故障节点。

跨机负载为4MiB固定种子不可压缩内容、1MiB chunk、raw；各操作使用新会话，
关闭decoded cache、read-ahead和staging，保留宿主page cache，不同路径复用内容时存在去重。
这些是功能回归，不据此声明带宽或拆包带来吞吐提升。Auth多成员行为由普通回归覆盖，
本次两机拓扑的Auth为独立单成员组。

## 初次失败与修正

第一次显式开启两个进程用例时，全量日志保留在 `full-test.log`：

- supervisor夹具在默认Raft init后寻找旧paired的meta-b.json；改为显式生成paired测试材料。
- Compute夹具只把节点推进新代数，却仍向旧Meta请求租约。实际门禁正确拒绝；测试补齐上述后继控制面，产品逻辑与安全断言未放宽。

修正后两个独立进程用例及最终完整全仓测试全部通过。中间测试控制面观测了尚未开放的
node.list API的失败也保留在Compute夹具摘要。

公共配置迁移时还出现过一次cmd/cluster race失败，工具输出被截断，无法确认测试名或原因；
Go逻辑不变的完整日志重跑通过，日志在 `/data1/cpfs-conf-validation-txx2lmam/race.jsonl`。
本轮拆包后的最终完整race也通过；没有据此宣称该初次现象已被定位或修复。
