2026-12-04 后续局部quiesce争用修复见[锁序修复](authority-migration-quiesce-lock-order-20261204.md)。本历史记录的串行产品范围保持；新增实际native API与受控Authority争用不自动闭合远端FSM/换主繁忙窗口。

本步基于 `15d10dbdc38e313e3dec2d328669cb63e81d8162`，实现显式源端捕获，不改变默认 weighted engine、原确认/Sync 边界或卷格式。源码：`fs/cluster/authority/migration_source_capture.go`、`migration_source_capture_codec.go`、`admin_migration_source_capture.go`、`weighted_source_membership_evidence.go`；产品接线位于 `cmd/server/meta_migration.go` 与 `cmd/auth/{migration_admin,raft,ha}.go`，CLI 位于 `cmd/server/migration_source_capture.go`。

公开接口包括 `(*Authority).CaptureMigrationSource`、`MigrationSourceCaptureRequest`/`MigrationSourceCapture`、两组 `Marshal`/`Decode`、`AdminMigrationSourceCaptureHandler` 和 exact RPC `authority.migration.capture_source`。Authority 继续依赖通用 Raft/native participant，不反向导入业务服务。旧 public membership capture 继续产生v1，新联合捕获产生v2；v1 canonical bytes及 group=cluster 规则不放宽，v2缺group拒绝，AtSource读取真实hard-state group/hash及原fence。

本步新增 weighted 源端联合捕获：Meta/Auth 在实际本地 quiesce callback 内，用同一次 fresh weighted quorum/read/apply 窗口生成原 CPFSAIM1、规范 Authority manifest 和成员证据。认证 RPC 是 `authority.migration.capture_source`，CLI 是 `cpfs server migration-fence capture-source`。请求必须发往当前 active leader；接口不自动寻找 leader、刷新原时间或重试改换源 cut。

请求文件示例使用一次选定且之后保持不变的 ID、UTC 时间和输出上限。shared codec 要求 compact canonical JSON，下面字段顺序与编码一致：

```bash
printf '%s' '{"version":1,"authority_service":"meta","source_fence_id":"0123456789abcdef0123456789abcdef","destination":{"engine":"hashicorp-raft","engine_version":1},"created_at":"2026-12-04T01:02:03Z","max_image_bytes":33554432}' > source-request.json
cpfs server migration-fence capture-source --config= \
  --cluster-config /path/to/admin.json --service meta \
  --server http://META_LEADER:7421 \
  --request-file source-request.json --evidence-file source-evidence.json
```

Auth 使用 `authority_service=auth`、`--service auth` 和实际 Auth/Gateway 地址。Meta endpoint 为 `/v1/control`，Auth 为 `/v1/auth/control`；服务身份不相符会拒绝。请求不接受服务器本地路径、既有 CPFSAIM1 或 caller 声称的源 cut。

对应 TOML 为既有的 `[migration_fence]`：

```toml
[migration_fence]
credentials = "/path/to/admin.json"
server = "http://META_LEADER:7421"
service = "meta"
timeout = "2m"
capture_source_request_file = "/path/to/source-request.json"
capture_source_evidence_file = "/path/to/source-evidence.json"
```

`--evidence-file` 必须是全新路径，父目录已存在且路径无 symlink；存在的输出在读凭据或 Dial 前拒绝。证据包含完整源镜像，Auth 部分含凭据及其原生记录，应保存在自有私有目录。CLI 只向 stdout 输出 ID、digest、镜像长度等摘要；证据通过同目录临时文件 0600、file Sync、no-replace hardlink、移除自有临时名、parent Sync 发布。最终路径出现后，后续 parent Sync、取消或 stdout 错误仍保留文件，不能把报错当作“没有工件”后自动重新捕获。

请求最多 64 KiB；quiesce JSON 最多 1 MiB；CPFSAIM1 输出最多 32 MiB，且受请求 `max_image_bytes` 进一步限制；完整 JSON 最多 48 MiB。32 MiB 是输出边界，既有 participant 内部 capture 仍使用原 1 GiB 上限，不能称峰值内存限制。RPC 消息上限仍为实际产品的 64 MiB。manifest 与 Live 各限64 KiB，membership 也限64 KiB；前两项在 native capture 前拒绝，并由离线 codec 共用校验。

成员证据显式 v2 区分产品 `cluster_id` 与实际 `raft_group_id`，ConfigHash 与 offline hard-state 检查都绑定后者。v1 字节不增加该字段，仍要求 Raft group 等于产品 cluster；v1 出现新字段或 v2 缺少 group 均拒绝。源运行时 group 来自实际 StartWeightedRaft 配置，不从 PeerNodeID 猜测。Authority manifest、MigrationFence 和卷格式不因新增 wrapper 改版。

捕获只证明本次认证调用返回的观察。其 self SHA 和离线 Decode 只能检查完整性，不能认证外部工件或授权 target serving。本地 quiesce 不是全员 drain，返回后其他成员或后续业务仍可能推进。后续分布式 fence 必须重新验证原 `Authority.Source`：中间写入使旧 cut 失效，必须拒绝；不能偷偷改原 manifest/cut/time 后继续同一尝试。完整源 operator、全员 stop/Wait、native drain、Auth 原始 checkpoint、迁移 executor/回滚串接及跨物理机/掉电资格仍单独验收。


当前仍未完成完整 source operator、全员业务停止/native owner drain、Auth raw checkpoint 到目标恢复/离线 executor 的整体串接与 started-target fenced rollback。Auth本轮是串行真实产品测试：现有quiesce持native applyMu再进入Authority，与FSM反向锁序存在静态风险；未复现、未排除、未称修复，必须追加实际并发/换主回归。32MiB不是内部内存保证，busy availability也未资格。本步不跑基准、不产生吞吐提升结论；用户确认的100万上限按独立矩阵统计，历史累计账本不改。跨物理机及物理掉电仍为外部资格阻塞；/data1未写入、停服或清理。

实测原件根为 `/srv/compactfs-xfs/disk2/cpfs-source-live-20261204-wguf5d7o`，短TMPDIR为同disk2的`sl.f1uuijc4`；本机Go1.26.0/linux/amd64，go.mod最低1.25.0。原始带身份工件和ELF保存在该私有根，不提交。

真实产品回归由归档测试ELF中的生产 `MetaServer.Run`/`AuthServer.Run`/Data 执行，compactfs产品ELF执行CLI；不把测试ELF称为生产daemon ELF。fence使用明确的测试NativeMigrationID，未执行完整PlanNativeMigration/native relocation；停后AtSource仅验证fresh leader的源root。后续业务只证明未获确认，未逐错误码归因。

最终冻结1,728份Go/module输入，其中12个生产Go、5个测试Go新增/修改；全量输入/原件位于 `main-qa-v1/INPUTS.json` 和 `source/`。单独core/CLI定向v3在增加两份产品测试前为1,726输入，exit0/8.157564s；最终1,728输入的实际产品定向exit0/9.209973s（Meta leaf5.67s/Auth1.87s）。最终完整门禁如下，全部GOWORK=off；race为CGO1，其余CGO0，耗时不是性能基准。

| 验证 | exit | 秒 |
| --- | --- | --- |
| 用于CLI的纯Go产品预构建 | 0 | 1.365954 |
| 8个受影响包（含实际源及旧/新rollout流程） | 0 | 112.146414 |
| 同8包race | 0 | 218.288844 |
| go test ./... | 0 | 111.606660 |
| go vet ./... | 0 | 1.716871 |
| go build -trimpath -o bin/compactfs . | 0 | 1.365575 |

旧产品初始化artifact两组normal/race各148叶子，coordinator artifact各14叶子，均0失败/跳过（parent PASS行不重复计为叶子）。原8变体资源独审464项；扩展1008项包含464项，不能相加。52个目标/Data启动spec、8个旧Auth源spec、60个产品及4个control监听器、16个外部lifecycle完成Wait；36个coordinator全部Wait，其中8次是原Step+Status返回边界的精确SIGKILL，28次clean exit。旧Auth源spec没有保留PID，其来源限制不因本轮重跑消失。

新增实际source的focused/affected/race共6变体、12份敏感capture、27个生产Run子进程与18次产品CLI，全部Wait/clean exit；45个明确记录PID结束后均absent。root在全门禁后另行实际bind/listen/close全部27个源端loopback监听器（27唯一地址），无保留。新增独审绑定输入、request/image/manifest/membership/native cut、摘要、CLI/ELF和原AtSource调用；54,968项是字段/文件一致性检查，非存储操作或性能次数。focused日志有直接leaf PASS；完整QA使用原非verbose命令，新增leaf以唯一runtime、已复核测试/Run helper SHA、对应CGO/环境root/归档ELF及包exit0联合证明，明确没有伪造verbose leaf日志。

首轮CLI TOML夹具错误exit1/8.759956s、第二轮新bounds夹具image-header假设错误exit1/9.711097s的全量源/ELF/log/result均保留。后者只纠正不成立的新增positive前置，保留manifest=64KiB+1、Live在限内、明确错误、typed zero、native capture调用0、原状态不变及无fence断言；没有改旧CPFSAIM1头限额或宣称旧完整capture会成功。最终文档及结构化结果见[JSON记录](weighted-source-capture-20261204.json)。

最终产品（父提交dirty构建，非新clean HEAD性能资格）SHA256：`fa832c55617facd1cb06f4d437a445d613494e291110276c8a359578e69e53d8`。原始执行argv、日志/ELF/输入SHA与两组独审引用均在JSON记录；不提交敏感capture、profile、二进制或运行数据。
