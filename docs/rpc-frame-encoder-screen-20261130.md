# RPC canonical JSON writer 筛选：NOT_ADOPTED（2026-11-30）

固定六 case 均成功，独立 auditor **712/712**，但 c1 三对中位增益 **+3.676388940837616% <5%**（3 对正向），未达到预声明采纳门槛；c8 中位 **+2.9146376659474393%**。候选没有合入主树，不追采样、不修改 gate。正确性与局部分配改善不授端到端提速资格。

原件：`/srv/compactfs-xfs/disk4/cpfs-rpc-json-screen-20261130.opDVVw`。固定顺序 C/B、B/C、C/B，每 case 64 warm，c1/c8 各200文件，4KiB raw、1MiB chunk，同一 SDK 执行 CreateData→WriteAt→Sync(true)→Close并完整读回。共2,400测量写、384 warm写、2,400显式完整读回及72抽样完整读回。原门槛保持 c1中位≥5%且至少2正、c8中位≥−5%、零错误、完整读回/journal/native/最终空lease。

| Pair / 顺序 | c1 B ops/s | c1 C ops/s | c1 gain | c8 B ops/s | c8 C ops/s | c8 gain |
|---|---:|---:|---:|---:|---:|---:|
| 1 / C/B | 123.886 | 128.440 | +3.676388941% | 171.705 | 178.392 | +3.894822795% |
| 2 / B/C | 123.957 | 127.634 | +2.966409092% | 175.057 | 177.424 | +1.351880246% |
| 3 / C/B | 124.916 | 130.185 | +4.217800806% | 173.457 | 178.513 | +2.914637666% |

ops/s沿用原report显示值，gain沿用冻结auditor，不能由显示舍入值代替原计算。六case控制生命周期wall合计134.210840531s，包含启动/关闭/停止后审计，不是吞吐分母；固定6s最终cleanup drain在测量之外。每case每Meta副本Authority/Raft均2,025命令：namespace1,029、placement529、acquire464、fence/release/revoke各1；未声称减少durable命令。

基线clean `6a020de39cb4bcf16ffb54660f2d1dcce2e49a76`，源码清单SHA `b618343798090b90e3c5933cd398c04b36ba228dc351e205c2c5fbf9261ab093`。候选仅改 `fs/cluster/rpc.go`，新增 `rpc_frame_encoder.go`、`rpc_frame_encoder_test.go`；1,455输入清单SHA `8f06ac236e3091b4d5598eba417bbb20991b18d7b26b933df80e539d59bca874`，patch SHA `6fed19bf950da46d742722d800699a51e13d84f93a545339bdd0125678670508`。主树无候选Go变更。

| 实际 ELF | 字节 | SHA256 |
|---|---:|---|
| baseline-compactfs | 48484632 | `ffc9c9163e657f2c743e978b4ff4b73bd9d097797ebbb0011ea413a836ebf903` |
| candidate-compactfs | 48500188 | `7b4e60590566a3181f6e6d2b4b05e742cb8eb2ff377e028b6f135bfee0618058` |
| shared-sdk-client | 24010404 | `99563ac93c2f43bd5253cecf190a4a47651df44b67dbc99f217a9173136eafdc` |
| offline-screen-journal | 4337322 | `f52d87b63d0addcf57429d5ba6ce97f4147ea3dd7c0c23be351a5e39583614af` |

四个构建实际exit0并记录完整build-input和实际ELF；产品/SDK进程另外核对/proc执行身份、PID/starttime/PGID，所有owned进程和端口已退出释放。七项原QA来自 `/srv/compactfs-xfs/disk4/cpfs-rpc-frame-encoder-20261130.yqrgdsuf/correctness-receipt.json`，SHA `5b96de2b2a986fe6fe47cfec62fe203a009ec132a15b32d0c2a0433005165ee9`：focused-normal、focused-race、affected-normal、affected-race、full-test、vet、build均实际exit0；normal CGO=0/race CGO=1，GOWORK=off，TMPDIR在disk4。source-manifest.json SHA `7b683df54e1950f517c70318e8fabfa52c83067247b57648a0f37d1944cb4bae`。真实adapter正例与76语义篡改拒绝（77checks）结果SHA `7e6930ed7ad12e3a5d3df9b9e160e27970cda0641c117db81c0a38de0dddb7a7`；原old-overlay byte oracle0/allocation negative1分别留存。

预算未重置：前轮599,310（原ledger SHA `6399d32a06da730f38ba35ada9a8ca83253160d11cbcb15d2899ccf1e6b05303`）+本轮23,042 regular files +119,676物理bbolt leaf KV +5,256逻辑记录（已含72抽样读回）= **747,284 <1,000,000**；本轮小计147,974。prepare四个全局控制文件、case自身两个结果文件均计入，55,000/case门禁未放宽。

- screen-audit.json SHA：`bf6d2055b448875817b6c3a6c4f14397027120f5adbd8159b5c1e2697dcf450d`。
- final-ledger.json SHA：`c0aad56d489bdbed43ef8822a2a66aa75d471b3ec67f44f45621544bcc1cb95a`。
- commands.json SHA：`d461e6aa8bb0bd667d1c8dee147d789e9138a4aace4a1e553c559ca02426506a`。

候选只在连接writer内编码本地成功marshal产生的canonical payload；fallback、MAC/身份/seq/大小、deadline、beforeWrite terminal retirement、Write缓冲所有权、backend Sync、fresh quorum/fencing、RF3及卷格式保留。实测仅同宿主loopback三weighted Meta+三RF3 Data、外部Auth/Gateway；不是正式old/current、百万复验、跨机、掉电或完整生产迁移资格，历史20.5397倍差距与其余OPEN项不因本筛选闭合。冻结证据未改，候选未合入，不写/data1、不停止用户服务。


固定环境 GOMAXPROCS=2、GOGC=200、CGO_ENABLED=0、GOWORK=off；不清OS cache，不停用户负载。候选每个writer独占不超过64KiB的可复用scratch，只借给同步Write直到返回，大帧/转义/非本地payload保留独立标准编码缓冲；握手原路径保持。旧标准编码字节oracle本来就通过；旧机制负控测到2次encode分配而候选warm小帧为0，不把它解释为旧协议错误、整RPC零分配或文件吞吐保证。

候选七项QA完整源码前后不变；normal/race全仓实际依赖清单为QA结束后补采并逐文件复核，不冒称全部于首个检查前捕获。初期focused/affected使用原较长disk4 TMPDIR，后续full/vet/build使用短路径以避免Unix socket路径上限，真实env逐项保留；不存在用新结果覆盖失败的重标。控制预算17项纯Python边界测试验证4个全局输出预留、2个case输出先创建再计数，原假ART测试及修前helper保留，不修改原core最终ledger。

主树未应用任何候选Go或删除测试；本次提交前另外运行cluster受影响测试、完整go test ./...、go vet ./...、CGO=0/GOWORK=off trimpath build，实际全部exit0（2.543/57.333/0.531/1.377s）。原件 /srv/compactfs-xfs/disk4/rpq.czcrg04f/qa-results.json，SHA b6452853a5ff9d0a1950b6e27c05c94985c39530268a51104b52e5f251b2cec5；1453项主树Go/build输入与基线逐项相同，来源证明main-source-binding.json SHA 2a3b40b44239cafde25f4f028ea1afbc40f5252fb6be9c64772acf5c4a1cfe11。

下一步实现显式单caller跨域Authority批量提交，保留独立原Entry和逐条native Sync/有序prefix失败语义；现有SDK的CreateData成功返回后才产生后续WriteAt/Acquire请求，因此不能提前取lease TTL来伪造同文件合批。kernel本身尚不减少四次生产入口，不授吞吐结论。后续诊断需携带747284累计预算，拒绝复活本次及历史未采纳候选或追采样凑门槛。
