# HashiCorp rollout 初始化转换与固定授权计划

本步把 activation intent、认证全员初始化证明和固定 serving release plan 接入公开 `MigrationRollout.Step`。这是显式启用的 state8/proof5 路径；旧 state1..7、proof2..4 和默认 weighted 引擎不自动升级。实际测试结果和源码绑定在[机器记录](hashicorp-rollout-initialization-transition-20261204.json)。

## 恢复边界

`cmd/cluster` 拥有协调器配置、阶段、持久证据摘要和本地发布；`fs/cluster/authority` 继续拥有原 activation intent、全员认证采集及 serving plan 接口。命令包不互相导入，新增配置不改变卷格式、Raft 确认、native Sync、Lease/Fencing 或 RF3 保护边界。

实现入口：[公开状态机](../cmd/cluster/migration_rollout.go)、[转换流程](../cmd/cluster/migration_rollout_transition.go)、[配置与版本绑定](../cmd/cluster/migration_rollout_transition_config.go)、[持久发布与失败处理](../cmd/cluster/migration_rollout_transition_io.go)、[CLI/TOML](../cmd/server/migration_rollout.go)。没有新增 wire RPC；复用已有认证 status 提示和 initialization transition leader/member RPC。

首次目标确认只允许 Confirm 命令生成 source service/native drain 文件。协调器核对原 source fence、membership、receipt、native 源清单及证据后先持久化摘要；不使用 Confirm stdout 作为目标证明。随后准备原 activation intent，固定首次完整 inventory 的原始字节、语义摘要和 hold.CreatedAt，发布原全员 conversion evidence，再释放 activation 并等待真实 Complete。已存在 intent 的恢复不重新扫描 live raft.db 或 snapshots。

```mermaid
flowchart LR
    S[原源 fence 与 native 证据] --> I[固定 activation intent]
    I --> A[原清单发布与真实 Complete]
    A --> P[认证全员 proof]
    P --> R[固定 plan 与 release_pending]
    R -->|下一次 Step| G[按原计划补齐授权]
    G --> V[核对完成并写 serving proof5]
```

后续 Step 直接通过认证 RPC 采集全员初始化转换证明。诊断 status 只提示 leader，真正的 leader 前后窗口、全部成员、源镜像、原 seed、静态工件、native effects 与无授权尝试历史由 whole collector 验证。它不会循环重建整个 leader barrier 来追赶失败窗口。已有原始 proof 时先验证并复用，不重新认证采集。

协调器固定原 proof 字节、AuthorizedAt、completion member 和全部授权，持久化 `release_pending` 后返回；这一步不发 grant。下一次 Step 执行原 plan 的 Resume，核对完整发布及原授权后写 serving/proof5。部分授权之后允许已有业务、换主和冷恢复，恢复仍复用原 intent、inventory、proof、plan 及时间。Status/serving Step 检查原磁盘证据链和计划完成，不能只相信状态中的 phase。

本地持久化不是多目录原子事务。文件或父目录 Sync 失败可能留下可见文件或部分全员发布；调用方须保留原状态和工件重试。精确重试重新执行文件与父目录 Sync。全新 rollout 拒绝预置 intent/proof/plan/complete，已有绑定 state8 才能恢复允许的发布接缝。此信任边界不声称抵抗拥有这些目录写权限的恶意管理员。

启动过的 state8、release_pending 和 serving 拒绝旧离线 rollback；缺 grant 不能证明没有业务。新的全员 fenced rollback 尚待实现。未启动的旧离线 rollback 仍使用原 proof4；state8 构造/查询依赖原 fenced source cut，回滚后原源恢复并推进可能拒绝该 closed 状态的查询，这一范围仍 OPEN。

## 配置与操作

`cpfs server migration-rollout` 的已有 source/receipt/fresh-root/scoped service 配置之上，显式添加：

```text
--hashicorp-first-start-serving-hold
--hashicorp-first-start-serving-history
--hashicorp-initialization-transition
--hashicorp-initialization-source-image /owned/source-image-directory
--hashicorp-activation-intent /owned/activation-intent.json
--hashicorp-initialization-proof /owned/whole-proof.json
--hashicorp-serving-release-plan /owned/serving-plan.json
--hashicorp-initialization-endpoints /owned/member-http-origins.json
--hashicorp-initialization-admin-config /owned/admin-config.json
```

source image 参数是原镜像 artifact 与 payload 所在目录；endpoints 是 target Raft member ID 到 Meta/Auth HTTP(S) origin 的 canonical JSON map，不是 Raft mTLS 地址或带 control path 的 URL。admin config 必须拥有 admin 角色，RPC 使用所选共享服务 `meta` 或 `auth` 身份。凭据只在运行时传入，不写入 rollout 状态、证明或 Status。对应 TOML 使用下划线键。

反复运行原配置的 Step/Status；不要更换输出路径、成员 map、端点、source image 或服务身份来绕过失败。保留原 state、intent、inventory、whole proof、plan 和 plan.complete。旧 engine 不会因添加文件而切换；独立的显式选项决定此 lane。

## 真实测试范围与未完成项

新增 opt-in `COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT` 与 `COMPACTFS_AUTH_INITIALIZATION_ROLLOUT_ROOT`，保留原独立 opaque operator fixture 测试。新测试通过公开 Step 和真实外部 Start helper 启动三 Meta/RF3 Data 或三 Auth 产品进程，检查真实 activation、认证 whole proof、无 grant 的 release_pending、原单 leader grant 前缀之后的业务、公开 Step 补齐、换主及冷恢复后的固定字节。

source 使用实际 weighted/native helper；Auth 使用真实生产 service quiesce adapter，Meta service quiesce envelope 是明确的夹具。Stop 检查已停止源，native drain envelope 同为明确的 stopped-source fixture。该测试不等同完整 source 产品 supervisor 的认证 drain/fence。单 leader grant 前缀是精确发布接缝夹具，不是发布时 SIGKILL。故障注入测试另验证真实发布代码的文件/目录 Sync 失败和重试，不能称物理掉电。14 个真实工件回放叶子从已完成 serving 的保留文件克隆内存状态，通过调用方私有 IO 注入返回错误，检验检查点顺序和零重新采集；它们不等同现场部分 grant、实际状态文件 Sync 失败或协调器进程崩溃。协调器进程 SIGKILL 尚未测试。

环境仅单宿主 loopback 多进程，Meta whole capture 保留既有仅暂停本次 owned Data 心跳的静止窗口。繁忙集群采集可用性、完整源 operator 生命周期、新 fenced rollback、正式当前版本性能对比、跨物理机和物理掉电仍 OPEN。本步不运行性能矩阵，不操作 `/data1`、用户服务或 engine2。

## 执行结果

父版本 `a382289e133a53e509bf39d03daff8921a39799f`，16 个修改/新增 Go 文件、1,715 个 Go/module 输入冻结。最终工件恢复定向测试的全部输入与主门禁一致；五项主门禁前后逐字节相同。

| 验证 | 实际 wall 秒 | 结果 |
| --- | ---: | --- |
| 七个受影响包普通测试，含新旧真实产品流程 | 101.036899 | exit 0 |
| 相同七包 race，含新旧真实产品流程 | 213.583363 | exit 0 |
| `CGO_ENABLED=0 GOWORK=off go test ./...` | 112.553008 | exit 0 |
| `CGO_ENABLED=0 GOWORK=off go vet ./...` | 1.314717 | exit 0 |
| `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` | 2.664147 | exit 0 |

普通和 race 分别追加 148 个旧真实工件语义叶子及 14 个协调器故障回放叶子，均零失败、零 skip。这些额外测试不包含在表中对应主命令 wall 内。正常测试使用 CGO0/GOWORKoff，race 使用 CGO1/GOWORKoff；Go1.26.0、模块最低1.25.0，所有运行数据和短 TMPDIR 位于本步 disk2 隔离目录。

首次编译的未使用 import、第二轮测试环境变量名、第三轮 hold loader 的目录/文件参数错误，以及工件测试将公共 Rollback 的既有 ErrMigrationRollout 误判为 ErrMigrationRolloutState，均保留源码、命令和原始失败日志。修复夹具时未放松原 source cut、身份、确认、库存或授权门禁。最终静态审查与测试静态审查均绑定精确源 SHA；静态审查不替代运行结果。

证据根：`/srv/compactfs-xfs/disk2/cpfs-rollout-transition-20261204-ij9keppa`。`main-qa-v1/INPUTS.json`、完整源码副本、各阶段日志、test ELF 及产品 SHA 留在该目录。产品二进制构建于父提交加本步冻结修改，不能据此宣称 clean 新 HEAD 的正式性能资格。

独立八变体审计 464 项检查通过：52 次 target/Data 启动、60 个按变体去重的产品监听端口重绑；另计 8 份 Auth 源 helper 启动记录、4 个控制端口重绑、16 个外部生命周期命令及其 Wait。原源 helper 没有保留 PID，其 Stop/Wait 断言、启动记录、精确所属 ELF 残留扫描和测试正常结束分别作为证据，不能混写成完整 PID 账本。18 份 test 执行记录、14 个唯一 ELF 归档校验通过；扫描 18 个所属 ELF 执行路径及 28 个明确保留的自有 PID，无存活自有进程。全部原始审计 JSON 与摘要见机器记录。engine2 仍干净且保持 `7dd4e39d414202b4d866b9e4a19d1a6c94c6543f`。
