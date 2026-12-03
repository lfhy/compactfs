# Meta HashiCorp v2 first-start：真实产品回归报告

实际三 MetaServer.Run 与三 Data 的 committed-core normal-v11 / race-v12 均通过。主树受影响包普通/race、全仓测试、vet和纯Go构建也全部通过。这是同宿主产品机制资格。所有结果来自真实执行，未改生产代码、持久化边界或卷格式。

## 源码与可复现输入

实际 core commit `28adcad7f4e597aa7b25c6d556cdc0414d2d04fc`；唯一新增测试 `cmd/server/first_start_serving_process_linux_test.go` SHA `6ff802092539471f2df195651763b9444373cd95b6d2238758a7e1c819f5500a`。完整 core 输入 1616 项，加该测试共 1617 项；normal/race 完整集合相同，隔离 normal/race 与主树完整输入逐 SHA 相同，所有主树门禁前后均保持冻结。core 重绑记录 `core-commit-rebind-28adcad7-fixture6ff/result.json` SHA `84793b5f6e5bd9071c85cc14b7e281b8723413dcb929a381e59777ec4c626101`。

旧 88ef49b6+core-v2 overlay 的 v7/v8 与旧测试38b6的 committed v9/v10 分别保留原绑定，不重命名为本轮证据。新测试仅纠正少数派清理错误分类、增加存活检查和准确日志；生产 Go 均来自实际 core commit。

## 真实源与目标装配

源端是真实 weighted Authority 三域夹具，非三个 source 产品进程。原 CPFSAIM1 cut 为 global=6、namespace=4、placement=5、writerlease=6；原 native manifest 由真实 checkpoint 内容派生。公开 native executor 创建独立 source-reopen 副本，完整应用 tuple、namespace 全逻辑 fingerprint、placement 完整逻辑状态及原 storage identity、writerlease 原 payload 都被验证；原 source 文件完整 SHA 不刷新。

被验证的同代 runtime 副本执行真实同 cut fence/membership，属于明确的 checkpoint→runtime 测试组装，尚非正式 operator drain/fence 生命周期。各目标实际执行 native installer，随后全员 RootSet、seed、sidecar/bundle、v2 activation hold/serving leaf 就绪才启动实际 MetaServer.Run。placement 保留原持久 storage identity；writerlease 的第三 manifest 文件是实际 WAL-only participant evidence，目标从 Authority snapshot/journal 重建，不能称其为独立 native DB 安装。

## 产品路径与断言

1. 原 mTLS Raft 传输、原 native participants 与 activation 回调选出真实 Ready leader；release 前全员保留源 cut，外部业务/health/node HTTP 仍 held。
2. 真实 inspect 完成 inventory、receipt 和共用时间戳/digest 的 activation release 后，检查 leader 持久 Complete。Meta 随后独立执行 FenceAll、BindAuthorityIdentity 和 namespace services 发布；等待 Active/Ready/Leader 与两域合法推进，仍保持业务 held。Complete 不等于 Files-ready。
3. 明确的 operator ProofSet **fixture digest** 通过公开 trusted-operator API 为全员发布授权并读回绑定。API 未消费验证外部完整 ProofSet；这不授予完整迁移资格。
4. 实际 direct Files SDK 执行 WriteAt 全长、Sync(true)、Close、ReadAt(len+1) EOF 和逐字节读回，使用三 Data RF3。健康业务 Client.Close 和 DataFile.Close 仍要求 nil。
5. source token 在 capture 前真实 Validate，绑定源 inode/range 和绝对3分钟到期时刻。首启 FenceAll 在到期前使 durable list 为空、Fence/Epoch 增长；新 writer 对同源 inode/range 实写、Sync/Close/读回也在该到期时刻前完成。这证明活记录被清理及 replacement writer 成功；没有单独 RPC 提交旧 token 的拒绝证据。
6. 优雅 EOF 停旧 leader、严格 Wait exit0；更高 term replacement 完整读回并新写。再停另一 voter 后 create 拒绝、survivor 存活、health503、完整 application tuple 不变。旧 leader 与第三 voter 冷恢复后全 payload 读回，拒绝创建名仍 ENOENT，三域收敛且所有 authorization raw SHA 不变。

## v10 EOF 与最小测试修正

原测试38b6的 committed race-v10 在 minority Client.Close 返回 transport EOF 时真实失败，未执行后面的 cold recovery。该 FAIL、原 ELF/1617输入/日志和原测试字节均单独保留。静态路径为 Meta !Active 后退休 Files 代际并由 RPCServer.Close 调用 conn.CloseNow 关闭连接；Gate 本身返回普通错误回复，不直接关闭连接。Files Client.Close 已先取消并 join 本地 feed/heartbeat，再尝试 remote session.close，最后 join RPC。

获授权的唯一差分是该 minority cleanup 条件增加 `errors.Is(err, io.EOF)`、Close 后 `nodes[leader].assertAlive(t)`、日志改为 remote close **unconfirmed**。不使用字符串匹配，不把 EOF 说成 gate 回复或 remote close 成功，未知错误继续失败；所有后续 health/cut/readback/ENOENT/authSHA/child ownership 断言及健康 Close nil 要求保持。race-v12 实际再次出现相同 transport EOF，并通过 typed sentinel 判断和全部后续原断言；normal-v11 则观察原 EIO。

差分及冻结：`meta-minority-close-eof-fixture/change.diff`；static-freeze SHA `eb3b89c030e5c03152ae98bc6a3277fba8c09702576e681f8fa20a69ec29d66e`；原测试 SHA `38b6beb352570e98cb258f92bc49c5fe9d1b0316a82f5bcc4e7db6b9ba0c02d6`，新测试 SHA `6ff802092539471f2df195651763b9444373cd95b6d2238758a7e1c819f5500a`。

## 本轮实际结果

| run | compile exit / wall | run exit / wall | ELF SHA256 |
|---|---|---|---|
| normal | 0 / 3.346154s | 0 / 7.083839s | `712b4bd7ee534d5e0f0aa35de6d7e65b3a721567b5a33f38cf372acbef6f8b3d` |
| race | 0 / 8.681793s | 0 / 15.821949s | `b439774e76d775872148bc3608493334092cbe45f5e4c6874c4b350be0e44b67` |

normal 观察 source/Complete/initialized/ready 为 6/6/10/10；race 为 6/6/8/10。两轮 replacement term=3、recovered term=4。它们是阶段观察值，不能外推为额外的原子或分布式确认边界。

两轮各8 child logs（3初始Meta+2冷重开Meta+3Data）、9 distinct端口；所有 child EOF停机/Wait exit0、无超时强杀、全部 join。独立 runner 验证 exact-ELF 残留零、9端口全可重绑、child/run/compile race报告零。race ELF 被父与所有产品 child 共同执行，覆盖实际 Meta/Data Run；normal CGO_ENABLED=0、race=1，均 GOWORK=off，运行数据和TMP只在隔离disk2。wall为正确性耗时，不是性能结论。

## 历史失败不改写

| run | 原结果与边界 |
|---|---|
| normal-v1 | compile0/run1：SnapshotDomain payload bytes changed across the verified source checkpoint reopen; stopped before target startup. A later complete logical comparison addresses bbolt serialization differences without replacing the original checkpoint SHA. |
| normal-v2 | compile0/run1：Diagnostic run identified changed namespace and placement raw payload SHA at identical per-domain applied markers; writerlease payload bytes were unchanged. This run alone did not establish complete logical equality. |
| normal-v3 | compile0/run1：Actual lookup returned CodeUnavailable with the product serving-authorization message; the fixture expected a different literal and failed. The public admission refusal was retained. |
| normal-v4 | compile0/run1：The wait for Active timed out: all three targets retained source cut 6 and the elected Ready leader reported Active=false. The retained run does not by itself establish a complete root cause; it is not relabelled as a pass. |
| normal-v5 | compile0/run1：After quorum loss the original fresh authority gate also refused remote session.close. The fixture previously treated this expected remote refusal as a positive close requirement; the later version still joins the local client and restricts the accepted gate errors. |
| normal-v6 | compile0/run1：The old leader cold restart exited 1: namespace native applied 20 was ahead of the snapshot cut 4 without a verified startup tail proof. All earlier product stages had run. The original recovery assertion and test SHA are unchanged in v7/v8. |
| normal-v7/race-v8 | 88+v2 overlay/test38b6，两轮PASS；保持原源码绑定。 |
| normal-v9/race-v10 | actual28/test38b6，normalPASS/raceFAIL；EOF失败保留，不回填为成功。 |
| normal-v11/race-v12 | actual28/test6ff，normal/race均PASS；本报告对应此pair。 |

完整每轮输入、命令、环境、ELF与日志SHA见配套JSON及版本化run目录，原v6 native-ahead冷启动错误与原v10 EOF均保留。

## 后续与范围

主树已集成唯一 frozen test6ff。受影响包普通/race 显式设置 `COMPACTFS_META_FIRST_START_SERVING_ROOT`，两次均实际运行三 Meta/三 Data，独立检查各8 child日志、9端口可重绑且无race报告。全仓测试、vet和构建未设置该 opt-in 变量；实际进程资格来自前两项。完整1617输入与隔离 normal-v11/race-v12一致，父提交1616输入全部未变。

| 主树检查 | exit | wall |
|---|---|---|
| `go test -p 1 ./cmd/server` | 0 | 43.134337s |
| `go test -p 1 -race ./cmd/server` | 0 | 64.777044s |
| `go test ./...` | 0 | 36.010878s |
| `go vet ./...` | 0 | 0.851677s |
| `go build -trimpath -o bin/compactfs .` | 0 | 1.279110s |

普通测试/vet/build使用 `CGO_ENABLED=0 GOWORK=off`，race使用 `CGO_ENABLED=1 GOWORK=off`；gofmt检查无输出。构建 ELF SHA256 `208253e1c46534c3131993917e287bc1873cf6a4c1694955df3264af6acf69d2`。完整日志、SHA和环境在 `main-integration-v1/gates/results.json`，冻结输入为 `main-integration-v1/SOURCE-INPUTS.json`。这些 wall 值仅为正确性检查耗时。

未覆盖：外部完整 transition ProofSet consumer、原 coordinator 激活后 readback 修复、正式 operator drain/fence/rollback、storage identity rebase、跨物理机、网络DROP、SIGKILL、掉电和正式性能资格。源helper不代表源产品全生命周期。所有测试数据只在disk2自有目录，未触碰/data1或另engine worktree。

本轮evidence：`META-FINAL-NORMAL-v11-RACE-v12-EVIDENCE.json` SHA `6965154ce43750a4aafe9eff910859bc909041b93a2cff534a032bd3d1a5722a`；[完整脱敏记录](meta-hashicorp-first-start-serving-process-20261203.json)。原始执行记录根为 `/srv/compactfs-xfs/disk2/cpfs-meta-first-start-serving-process-20261203-4_qub5ha`。报告不复制凭据值、私钥、PEM、raw native records或生成配置。
