# HashiCorp 协调器进程中断与恢复

本步将既有 state8 真实 Meta/Auth 回归中的每次公开 Step 放到独立、明确归属的操作系统进程中执行，在 `release_pending` 和首次 `serving` 的 Step 已返回且状态已核对后，对该协调器进程发送 SIGKILL、等待精确的信号退出，再由新进程继续原迁移。目标产品进程持续由测试父进程管理。此项补充实际协调器 OS 重启证据，沿用[原 state8 实现](hashicorp-rollout-initialization-transition-20261204.md)。

这是持久阶段边界上的 SIGKILL。它不等同 Step 内部、文件/目录 Sync 期间、grant 发布期间或物理掉电。原单 leader grant 前缀仍是明确的精确发布夹具；本步不把它改称 SIGKILL 产生的前缀。

## 进程与资源所有权

测试父进程拥有目标 Meta/Data/Auth 的启动、stdin、监听器及 Wait，也保留外部 lifecycle HTTP 请求的主 goroutine 事件处理。协调器 helper 调用实际 `NewMigrationRollout`、`Step` 和 `Status`；其外部 Stop/Fence/Start/Confirm 命令通过原 HTTP lifecycle 接缝回到测试父进程。Start 成功前，父进程必须实际完成产品启动。

入口是测试二进制中的专用 helper，真实执行公开 Go API；CLI/TOML 解析沿用既有独立回归。源码见 [Meta helper](../cmd/server/initialization_transition_coordinator_process_linux_test.go)、[Auth helper](../cmd/auth/initialization_transition_coordinator_process_linux_test.go) 及两者原有 `initialization_transition_rollout_process_linux_test.go` 包装器。

配置和窄 RPC 凭据 DTO 经受控 stdin 传给单个协调器进程；凭据不写入 argv、配置文件、runtime 记录或日志。类型化结果通过独立管道返回，绑定实际 PID、Done、Status 及错误。父进程关闭自己持有的子端管道副本，结果解码与 Wait 各有唯一所有者。

有意 SIGKILL 只能发生在 Step 已返回的类型化检查点：此时该 Step 的所有外部命令已经完成 Wait。普通步骤通过退出握手正常结束。异常清理先取消协调器，使其原命令取消和 Wait 逻辑有机会完成，再有界等待；清理超时必须报告失败，不能把遗留进程隐藏为 PASS。所有管道、解码 goroutine 和 Wait 都须回收。

runtime 继续记录原 source cut、四个不可变工件摘要、原 plan 时间和 completion；新增协调器 PID、阶段、退出方式和 Wait/管道回收证据，与 target/Data、Auth 源 helper、外部生命周期命令分别计数。

## 实际验证

父提交为 `bb8b6673532db0a861f2a59c9180263555fd8189`，冻结 1,717 个 Go/module 输入。全部四个 Go 变更都是测试文件；生产 Go、协议、卷格式、默认引擎与确认边界保持原字节。实际工具链为 Go 1.26.0、linux/amd64，go.mod 最低版本为 1.25.0。

| 门禁 | 环境 | 退出码 | 用时（秒） |
| --- | --- | ---: | ---: |
| 真实 Meta/Auth 新旧四流程 focused | CGO=0 | 0 | 20.728230 |
| 七个受影响包完整测试 | CGO=0 | 0 | 102.940962 |
| 同七包完整 race | CGO=1 | 0 | 210.681729 |
| `go test ./...` | CGO=0 | 0 | 114.811430 |
| `go vet ./...` | CGO=0 | 0 | 1.016823 |
| `go build -trimpath -o bin/compactfs .` | CGO=0 | 0 | 1.415166 |

以上均使用 `GOWORK=off`。完整普通/race 各保留旧、新 Meta/Auth 四种实际产品流程；旧工件语义检查各 148 个叶子，新协调器工件恢复边界各 14 个叶子，均零失败、零跳过。全部门禁前后输入摘要一致，本步没有失败重跑。

四个新流程各启动九个协调器：第六次 `release_pending`、第七次首次 `serving` 在完成检查点后精确 SIGKILL，随后以新 PID 从原四份工件继续，包含实际业务、换主和冷恢复。合计 36 次启动、8 次 SIGKILL、28 次正常退出，全部 36 次 Wait、结果读取和管道回收。

全部门禁完成后，冻结的独立审计器复核旧八变体 464 项，扩展审计 1,008 项，均通过；扩展计数包含旧检查，不能相加。审计保留 52 份目标/Data 启动规格、另 8 份 Auth 源 helper 规格、16 次外部生命周期命令及 Wait，重新绑定 60 个产品端口和另 4 个控制端口。18 份外层测试 ELF 执行记录对应 14 个唯一归档 SHA；32 条精确所属可执行路径及 64 个显式所属 PID 检查均无残留。原源 helper 未保存 PID 的部分仍只依靠既有 Stop/Wait 断言和测试退出，不虚构额外 PID 证据。

原始输入、源码、ELF、日志、审计器及结果保存在 `/srv/compactfs-xfs/disk2/cpfs-coordinator-kill-20261204-0cedkrmw`。构建产物 SHA256 为 `7f1233bccd4cf9baff25e440ceddeec8f7ca7331790f5dc5f1337b4fc5405ed1`，绑定父 HEAD 加本次冻结测试变更；没有性能结论。

## 范围与后续

产品测试保留原业务、授权前拒绝、真实 Complete、认证全员 proof、pending 零授权、原计划恢复、换主和冷恢复断言。Meta 源 quiesce、stopped-source native drain 及单 leader grant 前缀继续保留原夹具标记。Meta 正面采集仍使用本次 owned Data 心跳静止窗口。

完整在线源端迁移仍需真实产品的认证捕获与 fencing 工作流。现有 Step 读取已 fenced receipt/seed，随后先 Stop 再 Fence，不能靠重命名回调消除这一缺口。源捕获必须在实际产品 quiesce 中取得不可变 native checkpoint、确切 cut/manifest/membership；其后的真实 fence RPC 必须拒绝捕获后已变化的 cut。所有可变 owner 的排空和 native 证明还需实际实现与验证。启动后的全员 fenced rollback、正式当前版本性能、繁忙集群采集、跨物理机和掉电仍 OPEN。

本步仅使用 disk2 隔离目录，不操作 `/data1`、用户服务或 engine2，不运行性能矩阵。运行结果及精确源码绑定见[机器记录](hashicorp-coordinator-process-recovery-20261204.json)。
