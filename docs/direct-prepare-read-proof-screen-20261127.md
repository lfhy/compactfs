# direct.prepare 同 RPC 读证明候选：未达筛选门槛，未采纳

候选 Q 的完整 Go 门禁和真实 weighted/HashiCorp 普通、race 产品回归均通过，但原预声明三对性能筛选为 `NOT_MET`。c1 各侧中位 rate 观察 +1.067184%，c8 +0.138715%，c8 仅 1/3 对正向，未满足至少 +5% 和至少两对正向。root 决定 `NOT_ADOPTED`，八个生产文件、四个新测试和十一份候选文档均不合入主树。

主树仍为 1384 Go/module 输入，canonical pretty map 为 `e5a7ddf69a5c599cbb40b1487c1b3f2abe7d00c6e958c28c365feb8f13fef273`。生产仍执行原 fresh generation Gate 和后续 fresh RF3 batch signer；本报告的 ReadProof 接口只存在于 disk4 私有候选，当前生产不可用。局部真实两轮降一轮不能直接解释整体吞吐。

本草稿已绑定唯一首次原审计和36DB核账。额外只读 cleanup 后处理首 FAIL 保留；v3 已用 address:port 与 wildcard overlap 规则通过最终收口。v2 的 Path helper 类型错误和 v1 的端口匹配错误都保留，不能把本轮写成无任何失败。原 producer、六 case、唯一首次审计和核账没有重跑。

## 源码和证明的边界

隔离根为 `/srv/compactfs-xfs/disk4/cpfs-prepare-quorum-scope-20261127.7p2kdgn0`，以下以 Q 指代；源码为 `Q/source`，基于 `6262647a749e977d991dfc5d742ac1f87dc43012`。主树 `26ecde0` 是只多历史验收澄清文档的后继；不得复制整份候选文档覆盖其澄清前缀。

| 私有候选层 | 路径与行为 |
| --- | --- |
| 通用 weighted Raft | `utils/raft/read.go`、`types.go`；显式 `Node.ReadBarrierWithProof` 在原 proposal gate/state mutex 内捕获 round 前 full cut，成功等待时要求完整 cut 不变；普通 ReadBarrier 不采证明，noop 不 mint。 |
| Authority | 新 `fs/cluster/authority/read_proof.go`；独立 opaque ReadProof、`ViewBarrierWithReadProof`、`ViewWithReadProof`、`Revoke`，不改变 PostCommitProof。 |
| Files | `fs/cluster/files/server.go`；认证、namespace 路由及 decode 后，仅 direct.prepare 在原 Gate 前安装可选 PrepareScope，立即 defer finish。 |
| 组装 | `cmd/server/meta_prepare_scope.go`、`meta_raft.go`、`meta_service_generation.go`、`namespaces.go`；仅 weighted/no-History，各 namespace 独立 owner，原 Gate 和 fast/fresh callback 复核固定 Files generation。 |

八个生产路径为六处修改、两个新文件，另加四份新测试；原663测试字节不变、无删除。完整候选1390输入为719 production Go、4 module、667 tests。没有新 CLI/TOML、wire 或卷格式。

候选仍先执行原 fresh nonce quorum 和 generation check，在 Authority gate→raftApplyMu 内绑定同 Authority/runtime、身份/term/activation/fence、app head/逐域 watermark、完整 Raft last/commit/applied/snapshot/config/ready cut。只有同 RPC placement.Prepare 后的 RF3 batch signer 可消费一次；shared CAS 防重复，finish/Revoke 覆盖取出 proof 等待 gate、以及 finish 后迟到 mint 两个窗口。

任一 cut 不同都释放本地锁再走原 fresh ViewBarrier；取消、关闭、失活和 migration fence 继续拒绝。new volume/rollover、应用域推进、same-term Raft tail、snapshot/config/term/runtime 变化均不能借旧证明。scope 不进入 session/handle/plan/cache，不跨 RPC/HTTP/后台；HashiCorp、History 和 nil/default/custom/scalar/raw batch 原路。

原 proposal quorum、native Sync、独立 RF3 三票、writerlease.Validate、native DirectCommitAdmission、Store/Files 最终 owner/canonical 重验均保留。局部 mutex 仅管理本机证明所有权，没有 TTL 借证或失败 mutation 自动重放。

## 源码映射格式

Q 原始映射使用 sorted compact JSON、无末尾换行；主树 canonical 使用 sorted pretty indent2 加换行。字典相同不意味着原始 SHA 相同：

| 范围 | 数量 | native compact SHA | canonical pretty SHA |
| --- | ---: | --- | --- |
| all Go/module | 1390 | `d34a9b1d89af12d1debc95ed7a7c4e666a0a447da385725acffdc33ea48224ac` | `ee7aa44b0833d5ca1ffd59b366ff1ed4857f65b03acb1c220851371748a69d9e` |
| production/module | 723 | `bddef102fb5c5783cbd8096f9ea0d8e5bbe9578f49700102c725828e41391354` | `52a4f6d7ad00a478eedfda53923f70e02f59b2a8f416ae9aa7c939c197431450` |
| tests | 667 | `5a15bb5d7e20fc979f74189f6dab7e8c676b85e795867203ebc82053b6112358` | `e1e436701abc2f30dfa92230181e9f7a0375317e61b5e273d3104252ac3fc6fb` |

`Q/source-map-serialization-reconciliation-v1.json` 绑定此对应。产品 completion 原字段名 canonical_source_map_sha256 实际仍为 native compact D34；不倒改原字段、源文件或已签证原件。

## 局部实测与精确负控

主组合为同进程三个真实 authenticated TCP/WebSocket weighted voter、独立 DB、真实 Files SDK/RF3 HTTP。按远端成功、同 term/config、精确 target/nonce ReadID 去重：

| prepare 情况 | 基线轮数 | 候选轮数 |
| --- | ---: | ---: |
| 新 volume | 2 | 2 |
| 稳定已有 volume | 2 | 1 |
| 已变化 cut | 2 | 2 |

原 Gate/callback 每次各一次、独立 RF3 grants 三份另行断言；不能以缺原 Gate 或零轮冒充收益。此组合不等于三产品进程资格，未测 A/B proof 命中率。

Authority helper 的部分场景为两个 voter/RAM域；注入 Apply error 不是物理 native Sync 故障。Hashi fallback 局部测试为单 voter；History 验证原 Gate 后 missing-session EBADF，不是成功 History 写。配置/runtime equality 并非全部替换排列的动态穷举。

| 最终负控 | 唯一生产改动 | 实际 FAIL |
| --- | --- | --- |
| consumer-v2 | proof consumer 强制 fresh | 稳定卷2轮≠1，exit1。 |
| fullcut-v2 | 删除 round 前后 full cut 比较 | ACK后snapshot错误mint proof=true，exit1。 |
| gate-v2 | 跳过初始 fresh Gate/check | 原callback=0、first-volume1轮≠2，exit1。 |

三个负控完整667测试与最终逐字相同，分别只改一个生产文件，source map、owned bytes及FAIL文本均由独立review核对。恢复后的三个final stage与当前候选映射一致。

## 保留的失败

首 focused-v1 暴露 Authority snapshot fixture 零 application prefix、cmd callback 计数错误；cmd fixture 已开始修正后才 capture，所以 first-fail-v1-source 只代表最近快照，不是完整 exact 首败源码签证。原日志、Authority原零前缀源码、capture-limitation sidecar保留；最终PASS不补造旧源码。

focused-v2 noop fixture 错误假设选主未提交noop；v3 History RPC URL错误造成404；v4空session在decode提前EINVAL。各失败及对应修正原件保留。

早期 read.go 仅在wait后捕获full cut，不能排除ACK后、mint前snapshot变化。最终补round前capture及完整比较，这是实际生产正确性缺口修复，不能把全部问题称fixture。

第一次最终race真实FAIL：新测试启动节点后改leader.cfg.RPCTimeout，与protocol对immutable cfg的无锁读竞争。只移除新测试三行运行后写入，八生产文件不变、原snapshot/ACK断言不删弱。v1独立review REQUIRES_UPDATE、原race FAIL与最终v2 PASS_STATIC_REVIEW各自保留。

## 最终 Go 门禁

| 运行 | 结果 | wall秒 |
| --- | --- | ---: |
| 最终四受影响包normal，-count=1 | PASS | 54.063 |
| 最终四受影响包race，-count=1 | PASS | 65.046 |
| root gofmt -l 四目录 | 空输出/exit0 | 0.059 |
| root fs/replica + cmd/... | PASS | 38.726 |
| root go test ./... | PASS | 57.008 |
| root go vet ./... | PASS | 1.633 |
| root go build -trimpath -o bin/compactfs . | PASS | 3.761 |

normal/build CGO_ENABLED=0，race为1，全部GOWORK=off；缓存命中不包装成uncached wall。rootQA中race8仅旧schema标签，实际四包utils/raft、authority、files、cmd/server；upfront alias规范化真实原command/env/exit/log/source，没有为alias重跑测试。

## 真实产品回归

| 门禁 | 结果 | wall秒 |
| --- | --- | ---: |
| pure build | PASS | 1.293 |
| weighted ordinary | PASS | 9.050 |
| HashiCorp ordinary | PASS | 15.647 |
| race build | PASS | 8.455 |
| weighted actual race | PASS | 28.544 |
| HashiCorp actual race | PASS | 26.720 |

weighted为同宿主真实三Meta/RF3产品进程加transport relay分区；HashiCorp为产品进程和内核netns/veth隔离。普通及实际race有成功报告和自有资源清理记录；产品未计ReadID，不直接证明优化命中。final manifest的22直接引用和completion的757嵌套引用不能相加当独立总数。

pure ELF为`1ddaf1ed243c5d63d8d583093694f405d686be7a6dc07549c17c29d46bb8d930`；race ELF为`4efa624aed541197dd09f5fc1a195b778246eaeb16c229d15c9080a4361e5b07`。source/ELF身份以原件为准，不把dirty-source构建称新clean commit。

## 固定三对 A/B

运行前固定base1→candidate1→base2→candidate2→base3→candidate3，每case 400×c1/400×c8、256B CPU/raw、max chunk1MiB，CreateData+WriteAt+Sync(true)+Close逐次backend确认。Meta3等权1/1/1、priority100/80/60，Auth单voter、三RF3 Data和Gateway；GOMAXPROCS2/GOGC200，缓存与用户负载保留。

AB baseline1384输入，candidate仅套八生产路径为1386输入；两侧均保留663原tests。四份新增回归只在完整候选QA，未混入AB生产差异；后验不改源码、样本顺序、参数、审计或门槛。

| pair | base c1 ops/s | candidate c1 ops/s | base c8 ops/s | candidate c8 ops/s |
| --- | ---: | ---: | ---: | ---: |
| 1 | 110.384 | 111.078 | 136.971 | 135.850 |
| 2 | 108.261 | 111.562 | 135.585 | 137.161 |
| 3 | 111.064 | 112.276 | 139.561 | 138.208 |
| 各侧median | 110.384 | 111.562 | 136.971 | 137.161 |

主指标100×(candidate各侧中位rate/base各侧中位rate−1)：c1 +1.067183650%、c8 +0.138715495%。配对变化median为+1.091262695%、−0.818421418%，不能混为主指标；c8只有1/3对正向。

预声明要求c8各侧median≥+5%、≥2对正向、c1不回退超过3%。c1条件满足，两个c8条件均失败，因此screen=NOT_MET、root=NOT_ADOPTED。正确性/产品PASS不覆盖吞吐筛选。

六case/12前后source guards全成功，4800 measured writes 0failure、156完整SDK抽样读回。唯一首次原独立auditor为1562 checks、942 refs、0issues、PASS。9984 all-stage records含5184 setup-only操作，不等于9984 measured writes；28800最终物理RF3文件的路径/字节关联不等于全部4800文件完整读回或receipt资格。

## 36DB整轮只读核账

唯一只读核账PASS：18 application DB+18 Raft DB，前后均无自有DB FD/mmap。每个application Tx.ID8399，journal连续1..4999：namespace2533、placement865、writer-lease1601（800acquire/800release/1fence）。

base2三副本Raft连续1..5001/commit5001、2noops；其余五case连续1..5000/commit5000、1noop。所有case均4999 application commands与app journal对应、无retained uncommitted tail。base2多一选主noop必须保留，不能从其他case复制5000常量。

Raft Tx.ID逐case/副本实际数列保存在JSON，受选主/hard-state写影响，不拟合常数、不把副本重复累加为逻辑命令。核账覆盖setup、写入、后台、抽样读与删除整个case，不是timed-stage Sync计数。

原v1 events没有ReadProof mint/consume标记，DB不能推出AB命中率、实际少一轮或因果事务节省；此候选未预先承诺DB Tx减少。FNV/meta/tree与内容对应也不是完整freelist/恢复/掉电资格。

## cleanup后处理与剩余边界

新增只读postcheck首FAIL保留，result SHA为`23c7837822c179aa3250a46be7d4f249934476abb1e6d85af7d2cec658a9abd8`。初步“ports schema不匹配”猜测已被精确定位纠正：六case各八合法端口，脚本只按端口号，把既有`192.168.68.254:41117` listener误算为自有`127.0.0.1` endpoint，使末尾PID/group/listener组合断言FAIL。

v3 按 address:port、wildcard overlap、角色和 startup identity 精确核对后 PASS：48 个自有 endpoint、PID/starttime、process-group、DB FD/mmap 均已清空，外部同号 listener 未被触碰。v1 端口过宽匹配和 v2 `sha(__file__)` str/Path helper 错误仍保留原件；v3 只改 helper/精确匹配并先通过 AST、纯内存自检。没有停或修改既有服务，没有重跑 producer、六 case、唯一首次 auditor 或 DB 核账，没有改原记录、source 或 ELF。

全部本轮数据/TMP/cache仅disk4隔离目录，不写/data1、不删用户数据、不停用户负载、不改全局Go/GOPROXY。同宿主loopback/relay/内核netns/SIGKILL不冒充跨物理机或物理掉电。

709218d历史百万与dcdfbae历史旧/新PASS保持各自原范围；OPEN仅指未绑定当前HEAD的正式复验及原未闭合项，本短screen不撤销或重授历史资格。

严重吞吐差距、完整生产stop/fence/start/confirm/rollback/native WAL转换、generic/HTTP/background retirement、RAID/EC故障和重建写入、跨物理机/物理掉电仍OPEN。候选保留disk4，继续下一独立优化，不把私有API记为生产能力。

同名JSON绑定原件SHA、每case数值、格式对应和精确负控。此报告草稿生成过程中曾错误假设所有 Raft 末尾 5000，私有生成断言在输出前失败；最终改为核账中的实际范围并保留该私有失败记录，不修改原核账。
