2026-11-26 元数据勘误：本报告保留的 current raw/summary 权重误报已逐 startup 配置核实，实际 Meta 为等权 `[1,1,1]`、优先级 `[100,80,60]`。历史数值与原件不改；先前拓扑元数据完整资格撤回，旧 verifier PASS 不证明真实配置权重，新版拒绝该误报。见[勘误与范围](benchmark-topology-reporting-20261126.md)。

# Fixed raw 写入合并 publish/commit 控制 RPC

本步新增可选 `VolumeInfo.PublishCommit`（JSON `publish_commit`）与
`direct.publish_commit`。固定分块、CPU raw、非 append 的最终单窗口新对象写入，在三副本PUT全部join后
按原阈值续租，再发一次控制RPC，取代独立publish和commit。prepare命中canonical、旧peer、gzip等编码、
CDC与append继续原路径。它减少一次控制请求/响应及对应外层准入，不合并持久事务。

新RPC沿用authenticated writer/namespace/session/handle/lease/inode、readonly和quiesce门禁，
只接受原Lease/ObjectID与三份signed receipts，不接受客户端指定最终refs或append计划。
先执行原Store.Publish，使用准备descriptor的raw hash/size检查其返回的完整canonical winner Ref，
再调用原commitDirect。其他writer可能在不同codec或DataVolume中胜出，不能使用客户端事先猜测的ref。
[服务端与客户端](../fs/cluster/files/direct_publish_commit.go)、[wire](../fs/cluster/files/protocol.go)、
[重连](../fs/cluster/files/reconnect.go)与[通用上传](../fs/cluster/files/direct_client.go)分别拥有这些职责。

placement与namespace仍为两条原有Authority事务，原RF3回执、Sync、hash/完整性、CAS与native
CommitAdmission均保留。namespace成功才drop本地plan，并排入原最佳努力durable lease清理，
不能声称已同步撤销durable lease。publication成功而后续失败时，允许对象/placement持久存在而namespace
不变；不删除对象或回滚publication。控制错误、未知方法、丢ACK均不fallback或自动重放，结果可能不确定。

新路径最后续租在Publish前；旧路径还能在Publish后按阈值续租。慢Publish可能耗尽旧期限，
新路径会拒绝namespace提交，没有隐式server自动续租，不承诺该长等待场景的可用性与旧路径相同。
prepared/encoded bytes和receipts归调用所有，PUT全部join后才交给最终同步RPC；无新增后台owner、FD或无界队列。
沿用原Server.mu/shared inode gate管理RAM状态，分布式正确性由原Authority和native lease准入提供。

## 兼容与部署

卷、WAL、snapshot和command格式未变；协议13/14增加可选响应field。旧client忽略该field，
新client在旧peer缺失capability时直接选原路径，不探测新mutation，也不在错误后重试旧mutation。
重连要求capability与初次握手完全一致；滚动升级应先升级全部 Meta，再升级客户端并重建 session，不能在一个session
内悄悄升降级。Gateway透明转发、Auth/Data协议未改，FUSE/Afero/NBD共用同一File客户端，无新增CLI/TOML。
当前仅支持固定CPU raw新对象的最后单窗口；CDC/压缩/append或跨多个window不升级为单次原子文件写。

## 功能验证

真实authenticated WebSocket与三个Data HTTP handler验证fresh raw从begin/prepare/publish/commit四RPC
变为begin/prepare/publish_commit三RPC、旧peer维持四RPC、dedup仅begin/prepare/commit且不发DataPUT。
还覆盖gzip/CDC/append原路径、坏签名/缺回执/客户端ref拒绝、gzip canonical竞争、取消、readonly/quiesce、
capability变化拒绝重连、未知方法/丢ACK不fallback与不重放、PUT后实际续租。

单个本地weighted voter配合实际bbolt/replica namespace、placement、writerlease FSM，在publication之后
分别FenceAll、制造完整inode CAS冲突、耗尽旧lease期限，均拒绝namespace提交且保留已发布placement；
Fence必须含ErrStale原因，CAS以合法属性更新后的水位为基线，拒绝的提交不得再推进namespace水位。
取消也保留已发布对象，显式abort只清理plan。它们是同进程真实HTTP/状态机测试，不是多节点或跨机故障。
现有whole files与export回归保持，没有删除测试；raw preprobe原覆盖随新协商更新精确RPC计数。

主树基于 `1fbe7ab`：files 18.871 s、全仓 test 35.473 s、files race 41.490 s、全仓 vet
0.988 s、纯 Go trimpath build 1.332 s 全部 exit 0；普通 CGO=0、race CGO=1，GOWORK=off，
短 TMPDIR 位于 disk4。新增文件与已有 files 全包均已 gofmt，原测试未删除。

同一候选 production patch 在首次 b95e5f2 产品门禁中普通通过、实际 race 产品发生
`direct.publish_commit` transport EOF（恢复多数派后的 baseline 写入）；日志、清理和源码 SHA 保留。
随后独立提交 [inventory 跨秒修复](authority-hashicorp-inventory-idempotence-20261126.md)（3a83753）与
[native Apply readiness 修复](hashicorp-native-apply-readiness-20261126.md)（1fbe7ab），将两者同时纳入新 baseline。
重新绑定此 baseline 的相同 optional patch，真实三 HashiCorp Meta/三 RF3 Data netns 普通 17.128 s、
实际 race 产品加 race harness 28.538 s 通过，binary/三份 harness SHA 前后相同、进程/网络清理通过。
原 EOF 缺逐次 retirement trace，不能声称已精确动态归因；底层 dispatch Ready 与服务 generation/health
绑定仍跟踪。显式原计划 fence 注入仍是 ordinary direct.commit；组合 RPC 的 post-publication
fence/CAS/expiry 证据来自上面的单 voter 原生状态机测试，没有升级为组合注入的三 Hashi 节点证明。
canonical 竞争测试强制 gzip winner，未单独强制跨 DataVolume winner。

## 真实多进程A/B

基线是干净 detached `1fbe7ab`，候选是同一 commit 加本步 6 个生产文件（最终 production patch SHA-256
`64ab0f0b83d8940697f47db548a9f78ecc6161eadf86b73ee736a485ee8db848`）。原 plan 尚未执行即被保留，
plan-v2 在测量前声明基线修复与不变矩阵，顺序 base1→candidate1→base2→candidate2；每轮新建实际
三 weighted Meta/三 RF3 Data/单 voter Auth/Gateway，两个 stage 各 400 文件、c=1/8、256 B raw、
1 MiB fixed、backend 确认，逐 op CreateData+WriteAt+Sync(true)+Close。writeback/read-cache/read-ahead
关闭，host page cache 未丢，保留共享宿主负载；双方同用 task-owned 已完成的 SDK setup cache。
测量期间没有其他 task-owned 构建/测试，仅少量 JSON 读取与文档准备。

| case | c=1 ops/s | c=8 ops/s | c=1 wall s | c=8 wall s |
| --- | ---: | ---: | ---: | ---: |
| base1 | 97.444 | 117.323 | 4.118975 | 3.418481 |
| candidate1 | 100.356 | 122.945 | 4.018593 | 3.268420 |
| base2 | 97.882 | 119.077 | 4.118897 | 3.366036 |
| candidate2 | 102.393 | 123.635 | 3.918907 | 3.249522 |

吞吐使用各 stage global first-start 至 last-finish 的 measurement interval，wall 单独记录，不混用
SDK 速率之和。两样本中位数：c=1 **97.663→101.375 ops/s（观察 +3.80%）**，c=8
**118.200→123.290（观察 +4.31%）**；wall 中位数分别减少 3.65%/3.93%。每 variant 只有两次，
未估置信区间，不宣称稳定总体收益、正式旧/current 性能或跨机扩展性；原 10k write 差距仍存在。

四轮各 800 writes 成功、0 failure，合计 3,200；加文件删除/目录移除后每轮 1,664 条 stage operation records，
四轮 6,656 条，单轮 800 文件/64 目录，均低于 1M 文件/记录上限。每轮两显式 checkpoint 各 800 个
新 backend path 在三个 Data 上 SHA-256 关联一致，c=1/8 分别 10/16 次抽样完整读回；owned cleanup
均为空。原 rf3_verification 仍是 spot_check_content_correlation_only，dataset_coverage_complete=false、
durability_receipt_correlation_supported=false；没有逐 success 的 receipt/object 映射或掉电持久证明。

主树与候选的 709 个 non-test Go/go.mod/go.sum/new helper 输入逐字节一致。运行候选 ELF 与主树
bin/compactfs ELF 不同：buildinfo 分别为 (devel) 与带 1fbe7ab+dirty/VCS 的 module metadata；
独立记录两者 SHA，不把源码相同说成 ELF 相同。实际 normal netns 使用的 ELF 与 A/B 候选相同。

## 证据与未完成项

公开[摘要 JSON](direct-publish-commit-20261126.json)保留全部四 case/中位数、source/ELF SHA、实际普通/race 门禁与限制。
证据根：`/srv/compactfs-xfs/disk4/cpfs-publish-commit-ab-20261126.wb3alq0r`；final manifest 共 82 个记录，SHA-256 `5f28a6efaa6dd848b596617ff8df4902c8b64fb820b1e4ba07a4f6484a20888f`。
独立审计由 36 份 retained worker JSON 重算 global window/rates、104 次完整抽样读回及 source/ELF/SDK/harness
绑定，167 项一致、issues=[]，其 SHA-256 `dc01d6c5e30ef871ab200bf17e9d9a24a4313de5f64d5d74dac749a13268cdd8`；根再次复核其 32 份 artifact SHA 和最初
门禁 manifest 的 121 份记录。原带身份日志和测试凭据只保留在隔离根，不提交。

另外只读检查 visible /proc 中以本隔离根为 executable 前缀的产品/SDK 进程为空、四报告的 32 个
声明端口全部关闭、mountinfo 无该根引用；检查范围明确限定，未把 reported cleanup 扩展成整机无进程保证。

正式[dcdfbae旧/current 3×2](old-singlewriter-dcdfbae-qualification-20261126.md)的10k write差距仍保留。
本步不降低确认边界，也不宣称完整Multi-Writer验收结束；安全group commit、RAID/EC故障中写入、完整operator
rollout/native drain与物理掉电/跨物理机仍分别待验。
