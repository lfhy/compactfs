# HashiCorp 产品初始化 capture v1

已实现实际 Meta/Auth owner 到同一 Authority 验证窗口的 capture：`authority.migration.capture_init` 返回当前本机已激活产品 owner、完整 durable/native 验证及原 first-start v2 静态链。它不发布 serving authorization。[机器记录](hashicorp-product-initialization-capture-20261204.json)绑定21个功能 Go 文件、原始命令、source/ELF/log SHA与失败档案。

本步主树五项检查全部退出0，父提交 `a0c828d71b39b7ae1ceed73a5bfb1c1e512dbf5e`。先独立提交了旧端口夹具修复 [`a0c828d7`](metadata-replica-gateway-listener-20261204.md)，再原样恢复21个功能文件。最终1,650个Go/module输入较原隔离资格仅该既有测试变化；所有功能及生产源SHA一致。这里的PASS仅覆盖本地产品初始化采集，完整生产切换仍未通过。

## 实现与边界

[Authority capture](../fs/cluster/authority/product_initialization_capture.go)复用原 gate → 真实 ReadBarrier → raftApplyMu 窗口，完成原 source+exact committed tail/native 与 owned Raft store/snapshot 重建后，再两次消费必需的纯读产品 observer。每次获得独立 owned Live map；service、member、当前 Term/Activation、Ready/Active、无 fence/Pending与 owner 完全相同才成立。observer 后仍保留原 admission/frontier、同term、activation、poison、fence及取消复核；任一失败返回全零。回调不得重入 Authority、Gate、Quiesce、拿 native/Files/placement锁或网络I/O。等待 mutex/bbolt、忽略ctx的回调不可被取消立即中断。

[Meta owner](../cmd/server/meta_product_initialization.go)随真正 Files publication 一起不可变发布，发生于原 FenceAll、BindAuthorityIdentity 和 openNamespaceServices 全部成功之后；退休先撤销 active pointer，再排空服务。每个请求固定同一 pointer，两次 callback只读 generation及进程/服务ctx，不能用 Authority.Active或历史Complete合成产品就绪。

[Auth owner](../cmd/auth/initialization_capture.go)在真实 ReplicationSeed → Bootstrap 成功后记录 incoming Activation+1，capture另要求该代真实当前Active；失败或late callback不能凭记录越过Active。它将leader Term/Activation与native签票 Epoch/Incarnation分别核对。[native accessor](../fs/cluster/auth/initialization_capture.go)在真实barrier后从当前不可变snapshot再认证精确AK、principal、namespace、revision及当前admin角色，拒physical transport key、已撤销/禁用/过期或已关闭owner，不入Gate/DB/网络。每RPC固定owner pointer，代际替换及life取消均拒绝旧请求。

[共享admin handler](../fs/cluster/authority/admin_product_initialization.go)只接受精确capture方法及admin。Meta保留原 Files RequestAdmission → Begin（合法pure-admin为noop）→ cached Authorize → Other路径；保留已知撤销检查，不新增external-Auth网络刷新。Auth在原migration admin分支外，还做上述窗口内当前snapshot再认证。

## 原始链、预算与输出

请求携带原CPFSAIM1字节而不接受服务器路径；receipt的ImageBytes/SHA、完整sourcecut与native域映射必须吻合。migration/target manifest、receipt、sidecar、v2 activation hold、per-node serving leaf、activation release、历史Complete、completed inventory共9份有界canonical记录读取两遍并相等。原bundle/seed-state/seed-inventory摘要仍是历史锚；不把当前raft.db哈希刷新为新期望。Complete可来自过去term，不能来自当前term的未来。CanonicalRecordsSHA256额外绑定原记录名和raw SHA，含inventory原timestamp。

| 限制 | 最大值 |
| --- | ---: |
| CLI metadata文件 | 64KiB |
| 原source image | 32MiB |
| canonical RPC params / 完整result含SHA | 各48MiB |
| capture使用的现有完整RPC frame界限 | 64MiB |
| 原source/journal/domain/store/snapshot及两遍静态链共用预算 | 65,536 records / 64MiB raw |

18次静态record读取的文件名和raw bytes在decode前计费；native scratch保留各域原限额。这些是有界读取/返回契约，不是整个进程峰值内存保证，也不扩大既有snapshot能力。request/response、native域及回调输入独立owned。SHA绑定返回字段，既不是签名也不是逻辑native hash；完整内容相等由原native重建验证。结果只含owner/cuts/digests，不返回source/native secret payload。整个capture的真实ReadBarrier可能追加持久Raft记录；纯observer/native比较不修复或改写活动native库。

## 操作方式

先保留原迁移receipt对应的CPFSAIM1和原v2静态链。向当前leader的实际Meta/Auth控制端点，以原合法admin配置请求；v2业务仍held时可capture，但Authority当前activation及实际产品milestones必须都完成。准备本地metadata，例如下列占位值均须替换为原记录的真实64位lowercase hex，source_image必须为空：

```json
{
  "version": 1,
  "authority_service": "meta",
  "rollout_migration_id": "original-rollout-id",
  "target_digest": "<original-target-64hex>",
  "receipt_sha256": "<original-receipt-64hex>",
  "activation_hold_sha256": "<original-v2-hold-64hex>",
  "source_image_sha256": "<original-CPFSAIM1-64hex>",
  "source_image": "",
  "limits": {"Records": 65536, "Bytes": 67108864}
}
```

```sh
bin/compactfs server migration-fence capture-init   --cluster-config /secure/admin.json --service meta   --server http://127.0.0.1:18080   --request-file /owned/capture-metadata.json   --image-file /owned/original-source.image   --evidence-file /owned/new-capture.json --timeout 30s
```

Auth使用同一CLI，改成`--service auth`及实际Auth URL；metadata的authority_service也必须相同。CLI本地严格读取原image、检查source SHA及request绑定，再发送字节，不发送本地路径。[response处理](../cmd/server/migration_product_initialization.go)核对完整digest和请求service/source/target/receipt/hold后输出canonical JSON（无尾换行）。可选evidence仅发布到新路径：0600临时文件Sync/Close，no-replace硬链接，目录Sync。最后Sync或晚到取消失败会返回错误并保留已发布文件；不得把该错误当持久成功或删除原证据。旧fence证据writer及普通RPC默认限额未改。稳定窗口因并发proposal/barrier/compaction、域/文件漂移或限额可拒绝；该历史结果不能当未来准入缓存。

## 实际测试与保留失败

21个功能Go（13生产/8测试，10修改/11新增）在最终联合隔离运行中共1650个Go/module输入。Meta final normal/race完整INPUTS相同；Auth独立manifest绑定相同联合effective内容。core-only为1642输入，不能混称相同完整集合。所有运行保存argv、CGO/GOWORK/TMPDIR、实际ELF、raw logs和source前后核对；normal为CGO0，race为1，GOWORK=off，短disk2 TMPDIR。

| 已完成隔离执行 | normal exit / 秒 | race exit / 秒 |
| --- | ---: | ---: |
| Authority core最终焦点 | 0 / 2.379932 | 0 / 5.080779 |
| 实际3MetaServer.Run + 3RF3 Data | 0 / 7.122555 | 0 / 16.885470 |
| 实际3AuthServer.Run | 0 / 5.892539 | 0 / 14.486930 |

Meta在Complete和真实FenceAll/Bind/services publication后用实际CLIcapture，原sourceLast6/currentLast10，业务及health仍held、未知方法仍拒、capture未创建任何grant；保留之后原fixture显式授权、backend Sync/full readback/RF3、旧代fencing、换主、minority与冷恢复断言。每轮8次child启动均join，9个唯一声明地址及13次逐启动port回绑检查完成。Auth在native seq2 capture、真实term2→3后对原source+seq3 tail recapture，minority拒capture；之后原业务/revocation/token/catalog/cold-recovery断言保留至seq4，每轮5份PASS child log、2份空source-helper log及6端口回绑，全部join。后续grant的external proof-set仍是明确命名的fixture，不能归为真实proof consumer。

原始FAIL均保留：core-normal-v1的synthetic source membership未排序；Meta normal-v1 mixed admin+client配置在启动前被原Config.Validate拒绝；normal-v2/v3分别是新增cache测试遗漏NodeKeys和错误复用相同用途key，实际product未运行。只修fixture，没有移除原断言或放宽生产验证。初提Files AdminControl、Meta额外accounts/nsmap接线已撤回，**NOT_INTEGRATED**；其协议fixture通过不构成产品mixed-role支持。原accounts.go、namespaces.go及Files server不在最终feature变更中。独立Auth/Files源审查无blocking发现，不能代替实际测试。

## 主树实际资格

初次主树affected exit0（92.671509s）、race exit1（140.532461s）的原始记录保留。原Gateway follower测试返回bind EADDRINUSE，未捕获占用者；该夹具在不带本功能的1,639输入上单独修复、五门禁通过并提交后，再恢复本功能，不靠同输入重跑掩盖问题。

| 最终实际命令 | exit | wall秒 |
| --- | ---: | ---: |
| `CGO_ENABLED=0 GOWORK=off go test -count=1 ./fs/cluster/authority ./fs/cluster/auth ./cmd/...` | 0 | 93.672378 |
| `CGO_ENABLED=1 GOWORK=off go test -race -count=1 ./fs/cluster/authority ./fs/cluster/auth ./cmd/auth ./cmd/server` | 0 | 143.436009 |
| `CGO_ENABLED=0 GOWORK=off go test ./...` | 0 | 115.150707 |
| `CGO_ENABLED=0 GOWORK=off go vet ./...` | 0 | 1.758631 |
| `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` | 0 | 4.362750 |

上述affected和race显式设置实际Meta/Auth first-start fixture根，执行新增capture及原业务/failover/minority/cold-recovery断言；全量go test使用原默认skip/cache，不能把它另算为实际product重跑。每条命令前后复核完整1,650输入和父提交。短disk2 TMPDIR，全部源码已gofmt；最终ELF、module信息、日志和资源核查保存在机器记录。ELF构建记录的是父提交+dirty，不能称最终clean commit二进制或性能资格。

私有Files候选初版曾因调用不存在的p.HasRole编译失败，原源/日志保留；只在私有v2改用原hasRole并通过normal/race，最终整组NOT_INTEGRATED。core v3在静态审查发现先检查JSON大小再添加SHA可能越界，v4增加最终含SHA大小检查并重新normal/race；v3档案保留，不称为已执行超限反例。

## 仍未闭合

结果是历史本机current-active-owner观察，允许已有grant或后续business tail；不能证明tail仅初始化，也不是lease、签名或永久serving许可。所有member全内容/转换proof consumer、Meta/Auth联合原子转换、原MigrationRollout readback-after-confirm冲突、首次grant前持久release intent、安全partial-grant retry、started目标新的fenced rollback及operator handoff均继续OPEN。普通Files/Auth fresh quorum、Lease/Fencing、Sync、RF3、Close、默认engine和volume/WAL/snapshot格式保持。本步只新增可选v1adminRPC/CLI，无性能矩阵/提速、跨物理机或物理掉电结论；数据仅自有disk2，无/data1/engine2写入。

下一步：增加全成员/非leader证据生产与允许初始化tail的完整效果分类，由版本化consumer验证原full inventory转换；在首次grant前持久化固定validatedProofSet、release_pending及逐member grant计划。部分授权重试只消费原已验证历史proof，不在业务写后刷新旧cut。已启动/准入目标回滚须新的fence；原 `HashiCorp target readback changed after confirm` 仍OPEN。
