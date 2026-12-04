# Auth Authority source checkpoint（2026-12-04）

本步从完整 CPFSAIM1 中的原 CPFSANS 记录生成可供既有 native migration planner/executor 使用的新 `auth.db`，补齐 Auth 源端离线材料入口。父版本为 `f186bf5d`。最终 1,739 项 Go/module 输入在全部门禁前冻结；结果及 SHA 引用见[机器报告](auth-authority-source-checkpoint-20261204.json)。本步不宣称完整生产切换。

## 接口与命令

`fs/cluster/auth/authority_checkpoint.go` 新增：

```go
func MaterializeAuthorityCheckpoint(ctx context.Context,
    image authority.AuthoritySnapshotImage, path string,
    identity cluster.Config) (CheckpointInfo, error)
```

它不启动 Server、不从配置重新 seed、不提升签票代数；只接受该 cluster 的单一 `auth` native domain，保留完整四表的原始记录字节、撤销/退休记录、native sequence 与原 Authority journal payload hash，并复用完整 native state/digest 校验。现有 CPFSAIM1/CPFSANS、卷格式、默认引擎、quorum 和确认边界不变。

`cmd/auth/migration_source_checkpoint*.go` 接入真正的离线命令：

```sh
cpfs auth migration-source checkpoint --cluster-config auth.json \
  --capture-file source.json --out checkpoint.db --timeout 2m
```

可用 `-c operator.toml`，对应配置为：

```toml
[auth.migration_source]
credentials = '/owned/auth.json'
capture_file = '/owned/source.json'
out = '/owned/checkpoint.db'
timeout = '2m'
```

CLI flag 覆盖 TOML；命令不连接网络、不安装 fence、不签发 serving 权限。stdout 只有 `version`、`capture_sha256`、`source_image_sha256`、`native_applied`、`source_cut` 五项摘要，不输出原镜像、quiesce proof 或凭据；解析失败也不回显输入字段或 native payload。

## 身份、文件与失败边界

Auth 的 `AuthEpoch`/签票 `Incarnation` 与 Authority image 的共识 `SourceEpoch`/`SourceIncarnation` 是不同层的身份，允许合法分离。CLI 只跨层核对全局 `ClusterID`；native API 精确核 CPFSANS header 的 Auth signing generation、`MetaNodeID` 与 `NodeKeys`，不能从 Authority generation 推导签票身份。正控显式采用不同的两套代数。

先拒绝任何已存在的输出，再读取凭据和 capture。父目录必须已存在，各层路径不得含 symlink。capture 使用单个 regular FD、读取前后尺寸/mtime 复核与 ≤48 MiB 总 JSON 上限；Linux 使用 `O_NOFOLLOW|O_NONBLOCK` 拒绝最终 symlink/FIFO，portable 分支先 Lstat。Auth JSON 上限为 1 MiB。边界是可信本地目录及稳定已打开 FD，不承诺抵抗敌手并发替换祖先目录；输入大小上限也不是整个解析过程的内存预算。

native API 先在同父目录创建 0600 临时文件，写入/完整校验/DB Sync/Close，然后以原子 no-replace Link 发布最终文件，移除自有临时名并 Sync 父目录。即使内容相同，也拒绝覆盖或自动重试已有目标。Link 后若取消、临时名移除或父目录 Sync 失败，**保留最终文件且返回零 `CheckpointInfo` 与错误**；操作者必须检查该原件并显式恢复持久化，错误不代表未发布。CLI 在发布后遇 stdout 错误、short write 或取消也保留检查点，不能删掉文件再盲重试。

canonical codec、自 SHA 和本地完整性检查不能认证外部 capture 来源，也不能证明当前源端仍在同一 cut；该文件包含 Auth 凭据，应按敏感材料保存。

## 实际源侧流程及当前验证范围

`cmd/auth/migration_source_checkpoint_process_linux_test.go` 的独立 opt-in 入口为 `COMPACTFS_AUTH_NATIVE_SOURCE_ROOT`；工件只允许 disk2/disk4 自有目录。它运行三个实际 weighted Auth 产品与生产 CLI，保留实际 product ClusterID 与 Raft GroupID 分离：

1. 创建 namespace、用户 key，执行 rotate/disable/delete，再认证采集 old source；CLI 从该镜像生成原始检查点并调用真实 `PlanNativeMigration` 得到 native ID，源进程仍在线，直接 inspector 无法抢开其 DB。
2. 再做一次真实业务，携带 old cut 和该真实 native ID 的 fence 请求必须拒绝；读取 migration status 核源仍 active、未安装该 fence，old checkpoint 原件不变。
3. fresh capture → 新检查点/真实 native plan → exact-cut fence，绑定真实 native migration ID；此后业务没有获得确认。一般 RPC 错误本身不能证明 fence 或业务未提交，应读取原状态核对。
4. 全部源进程 Stop/Wait 后，逐节点 `InspectCheckpoint` 核完整 native digest/sequence；公共 `PlanAuthorityMigrationTo` 必须等于原 captured manifest，公共 AtSource 校验 membership。
5. 既有 `ExecuteNativeMigration` 安装原 DB 字节，再 Inspect/SHA 读回，并调用真实 `ValidateMigrationBundleForHashiCorpFirstStart`。

最终单测 focused 命令 3.759888s，72 个叶测试通过；该次新产品测试明确 SKIP，另行实际产品 focused 命令 2.904848s，通过源侧完整链路。

| 主门禁 | 秒 | exit |
| --- | ---: | ---: |
| product-build | 1.317144 | 0 |
| affected | 108.952683 | 0 |
| race | 205.730768 | 0 |
| repository | 17.687637 | 0 |
| vet | 0.665768 | 0 |
| build | 1.368016 | 0 |

affected/race 各运行原工件语义 148 叶和 coordinator 14 叶，全部通过。新 native 源流程各一变体，实际三 `AuthServer.Run` 由独立测试 ELF helper 承载，五条实际 CLI 由本步预构建产品 ELF 承载；最终合计 6 Run + 10 CLI，全部 Wait、16 记录 PID 在审计时 absent，6 个所属源端口由 root 在全部门禁后独立 bind/listen/close。额外 focused 三端口另行重绑，不混入最终两变体计数。Python 审计只绑定实际测试源码、ELF、记录、原件 SHA 与重算 native ID；native schema/完整 digest、认证 RPC、AtSource 和 bundle 校验由冻结 Go 测试实际执行，Python 不重新执行这些验证。

原 source capture 回归保持源码，最终 18 Run + 12 CLI、30 PID absent、18 端口重绑；原八变体资源审计 464 项及扩展 1008 项（包含前者）通过。各计数属于其原范围，不把没有 PID 的历史 source spec 当新产品启动数。

原始证据根为 `/srv/compactfs-xfs/disk2/cpfs-auth-source-checkpoint-20261204-sejw0_df`，包含各阶段 exact inputs/source、执行 ELF、argv、日志、runtime 与独立审计。资格绑定父提交加本步冻结源码；构建属于提交前 dirty tree，不能作为 clean HEAD 正式性能 ELF。主实现、单测和新三产品流程首轮实际执行均通过，但首轮 main-qa-v1 的显式 go vet 检出 CLI 测试重赋 cancel 再经 defer 闭包释放的 lostcancel 警告（exit1），其普通/race/全仓已通过，build 尚未执行。修为创建 context 的两个分支各自 defer cancel；单包 vet 通过后，重新冻结全部输入，以 main-qa-v2 重跑完整门禁并通过。原失败结果/日志/source 保留。私有审计器 v1 的 Python 语法括号错误保留并在 v2 修正，不当作产品回归失败或旧源码负控。

## 明确 OPEN

本步不启动 HashiCorp target、不生成所有 mutable owner 的外部 drain proof、不关闭完整 Meta/Auth source operator/state8 自动切换，也不关闭 started fenced rollback、真实远端 FSM/换主繁忙窗口。跨物理机、物理掉电、RAID/EC 在线重建与写入、剩余 direct/session 门禁和当前正式旧新性能仍 OPEN。本机多进程、离线 executor 与机制测试不能替代这些资格。

性能 verifier 已在 `scripts/verify-old-singlewriter-formal.py` 参数化：按报告声明矩阵核实实际轮次/规模，并支持显式绑定 current commit/tree，历史默认保留。不要重复实现。当前剩余问题是每个独立矩阵 ≤1,000,000 文件对象/操作记录的完整预算与执行闭环：`3×(1k,10k)` 已知 floor 为 **1,031,097**，超过上限；`3×1k` 的 **96,414** 只是遗漏其它副本、native KV、Data 文件、构建/日志/工件的 floor，不能据此批准或宣称完整 cap。历史累计账本保留，不再作为新矩阵的累计阻塞；本步不运行基准、不作性能提升结论。
