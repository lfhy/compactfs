# HashiCorp 在线原生状态完整性校验（2026-12-03）

在父提交 `7400ae740da93cda06d436eaa48ab3f99a63c3c9` 上实现独立的本地完整性校验函数。它将原始中性快照、完整持久应用日志和当前四种原生状态的重建比较放入一次真实 quorum barrier／Apply 串行窗口。它不发布服务授权，也没有修复原协调器激活后 inventory 读回冲突。

主门禁状态：受影响包普通／race、全仓测试、vet及纯Go构建全部通过。完整脱敏数据见[配套 JSON](hashicorp-online-native-verification-20261203.json)。原始证据根为 `/srv/compactfs-xfs/disk2/cpfs-online-native-verification-20261203-rvxwaweu`；凭据、生成配置、原始镜像和日志仅在自有隔离目录。

## 接口、所有权与边界

- [Authority 入口](../fs/cluster/authority/hashicorp_native_verification.go)：`VerifyHashiCorpNativeState(ctx, sourceImage, limits)`，返回版本1的 `HashiCorpNativeStateVerification`。
- [原生接口](../fs/cluster/authority/local_snapshot.go)：可选 `SnapshotParticipant.Verify(ctx, image, NativeSnapshotReplay)`。旧 participant 缺少 Verify 仍可注册及 Capture／Restore，显式在线校验则拒绝。
- `NativeSnapshotReplay.SourceLast` 是源中性镜像的全局 Last；`Applied` 是当前该域水位。Entries 仅含 SourceLast 之后该域严格递增的已提交日志。全局日志可因其他域或 abort 推进而该域仍为空尾；此时仍须比较完整内容。
- 上述新增接口均为本地 Go 接口；没有新 RPC、网络线格式、卷格式、配置、存储选项或默认 engine 变更。FUSE／Afero／NBD 仍走原 core／Files 路径，RAID／EC 布局及业务 Sync、RF3、quorum、Lease/Fencing 确认边界保持。

入口先按 mandatory limits 计费、复制并解码 sourceImage，再取得 Authority 生命周期／准入所有权，执行真实 `Node.ReadBarrier`，取得 `raftApplyMu`。同一个只读事务先计费后严格解码完整 application、FSM、journal、fence/control 记录，核对 RAM、完整源前缀、连续序号／散列／decision／域水位和终端 head。所有注册域必须具备 reader 与 Verify，源域集合必须完整匹配。

每个 callback 获得独立的源 payload 与 tail 副本，只重建自有 scratch，前后核对当前原生水位；最后复核 term、leader、取消、poison 与 fence。输出独占其切片／map。任何失败都返回全零结果；取消不能打断普通 mutex／bbolt 获取或忽略 context 的外部 callback。Close 必须等借用 callback 归还，不能提前释放原生数据库。

总预算必须非零且不超过 65,536 个记录／64MiB，计入完整源字节、所选原始 Authority key/value 及域水位，在解码／复制前拒绝。原生 scratch 继续使用各 owner 既有边界（例如 Auth 32MiB）；这不是进程峰值内存上界，也不支持任意大历史的流式迁移。缺失、超限或不完整历史一律拒绝。

## 四域真实消费者

| owner | 实现 | 完整内容比较 |
|---|---|---|
| namespace | [replica callback](../fs/replica/engine_snapshot_verify.go) | 原镜像安装到私有 bbolt，按原 Apply／Sync 重放精确尾；与当前 bbolt／native 的全逻辑 bucket/key/value fingerprint 比较，不生成 restore receipt。 |
| placement | [placement callback](../fs/cluster/placement/snapshot_verify.go) | 私有 Store 重建并比较全逻辑内容／域水位／原 storage identity；零增量及跨 identity 情形不 pin 或改写活动 identity。 |
| writerlease | [lease callback](../fs/cluster/writerlease/snapshot_verify.go) | 完整有序 lease、绝对 deadline、fence、epoch、applied；已过期行也保留，不查询本机时钟。 |
| Auth | [Auth callback](../fs/cluster/auth/authority_snapshot_verify.go) | 四张原生表精确 keyset、完整固定 schema typed 字段与发布 RAM；包含 secrets／retirement／audit／revocation／原 payload hash。Gob 原始编码不能充当语义 hash。 |

现有构造器均真实注册 Verify。在线路径不调用活动 Restore，不注入或借用 startup context capability；原冷恢复的 ahead／非空 tail 等谓词保留，只提取私有重建主体复用。namespace fingerprint 的临时 Close／Remove 错误也进入最终返回值。

## FSM 与兼容回归

FSM 水位类型和 SHA 形状必须合法。普通 command 的 SHA 必须对应已验证 head 的现有封装编码或现有 raw Entry 编码；持久 journal 的 commit 还原为空 wire decision，合法 abort 保留原 decision。clear 控制命令单独按原 canonical control 重建。错误 SHA 不因格式正确而放行。

configuration／snapshot 水位只验证持久形状和同应用 cut，不证明实际 Raft 日志／快照文件 payload 或覆盖。返回的源／尾／结果 SHA 绑定精确字节和观测字段，不是原生语义 fingerprint、签名、服务就绪或外部授权证明；接收方仍须独立绑定其受信的原始 artifact／receipt／hold／release。

| 候选实现中的实际回归 | 原结果 | 修复后 exact run |
|---|---|---|
| legacy raw Entry | 实际 Node.ProposeInTerm 后 FSM SHA 正确，canonical-only 新校验拒绝；compile0/run1，原 ELF／输入／日志保留。 | normal0／race0；仅增加现有 legacy 编码的精确 SHA 候选，不接受任意 JSON 重排。 |
| canonical 与 legacy abort | 两个真实提交子例均推进全局应用／FSM，原生水位与完整内容不变；无条件清空 decision 的候选实现两例均 FAIL。 | normal0／race0；仅对 commit 清空，abort 保留，原负例仍要求 callback 前拒绝且全零结果。 |

这些是本步新函数候选迭代中的真实失败，不是父提交已经公开提供该函数。旧／新运行保留完全相同的 source-image／command／fixture test 字节；没有刷新预期散列或改写 FAIL。

## 实测、冻结输入与证据

最终完整输入1,628项：父1,617项中1,607未变、10修改，新增11，无删除。21个Go文件为14个生产文件与7个测试文件；模块依赖不变。初轮 focused-v1 五包普通18.307157s／race41.318163s均0，保留10个实际执行测试 ELF；其源码与最终仅 Authority implementation／test 两文件不同，不能把旧 ELF 改标为最终实现。

legacy 旧 FAIL 与 fixed normal／race、abort 旧双 FAIL 与 fixed normal／race各有独立目录、完整源码／输入／ELF／日志 SHA 和命令。`main-v1` 在审查发现 abort 缺口后由 root 向该自有 Go job 发送 SIGINT，affected-normal exit1／183.379235s；它属于 `INTERRUPTED_FOR_REVIEW`，不作为语义 FAIL 或 PASS，原日志及 source manifest 保留。随后所有门禁使用新 `main-v2` 目录及最终冻结输入。

| 最终主树检查 | CGO / GOWORK | exit | wall |
|---|---|---|---|
| 受影响七包普通（实际 Meta/Auth opt-in） | 0 / off | 0 | 188.876626s |
| 受影响七包 race（实际 Meta/Auth opt-in） | 1 / off | 0 | 329.498716s |
| `go test ./...` | 0 / off | 0 | 117.077684s |
| `go vet ./...` | 0 / off | 0 | 1.568966s |
| `go build -trimpath -o bin/compactfs .` | 0 / off | 0 | 3.840248s |

完整命令／环境／日志 SHA 在 JSON。最终 source manifest SHA256 `a914a6d4b7d0ae3027bb563c261b21ef215ec5f7740d14f87554dbdd317a8a02`；构建二进制 SHA256 `61112df2e26762ebbd50dd538652560b6e67be2d68b7a581f656ffc65bd76e09`。所有门禁前后 Go／模块输入保持冻结；这是父提交加最终补丁的提交前构建，不把 focused旧ELF当作主树测试ELF。上述 wall 均为正确性耗时。

主树受影响包普通／race 显式设置 Meta 与 Auth 首启 opt-in 根。它们是既有真实三 Meta＋三 RF3 Data／三 Auth 产品回归，用于验证原构造及冷恢复路径兼容；不会因为配置 opt-in 而自动调用新在线 API。新 API 的实际消费者覆盖来自下面两类测试：

- [Authority runtime 测试](../fs/cluster/authority/hashicorp_native_verification_linux_test.go)：实际 mTLS 一／三 voter、真实 follower／多数派丢失、进行中的 FSM、借用 Close／取消、完整 journal／FSM 坏记录、计费先于解码、输入隔离、可选回调兼容以及 legacy／abort 正负例。
- [真实三域集成](../fs/replica/native_state_verification_hashicorp_test.go)：实际单 voter upstream Raft＋mTLS，真实 namespace bbolt／native、placement、writerlease 的零增量／全尾日志／完整状态不变；相同水位下新增非日志记录必须拒绝，并保持原生字节及调用方源镜像不变。它不包含 RF3 Data。

四域各有完整内容、错误范围、取消和 scratch 回收回归；Auth 包含跨进程 Gob 注册顺序与更早 secret 改变但最终水位／payload hash 不变的拒绝。测试环境为同宿主 Linux amd64、Go1.26.0（go.mod最低1.25.0）。普通／全仓／vet／build 使用 `CGO_ENABLED=0 GOWORK=off`，race使用 `CGO_ENABLED=1 GOWORK=off`；运行数据与TMP仅为disk2自有目录，未操作/data1、用户服务或另engine worktree。

## 未完成验收

本步没有完整 Raft 日志／快照覆盖证明、产品 initialization-done producer、外部 whole-target ProofSet 消费者、协调器激活后读回修复、固定 durable release-intent／partial-grant retry 或已准入目标的 fenced rollback。Complete 仍不同于 Meta FenceAll／Bind／Files-ready。原始 source fence／ProofSet 产品 fixture 不能替代 operator handoff。

最终两轮各8个Meta产品日志、5个Auth产品日志均有PASS，另2个Auth source-helper空stderr通过原JSON协议／Wait0断言验证；不能把空stderr称为PASS行。每轮Meta9＋Auth6个产品端口均独立重绑成功，未见自有product-helper残留或race报告。

没有运行新的性能矩阵，不能从正确性耗时推断吞吐收益。后续每个独立矩阵最多100万文件对象／操作记录，历史账本保留；正式当前旧／新比较、整体性能差距、RAID／EC在线故障重建写入、跨物理机与物理掉电仍OPEN。此提交只建立完整原生内容校验的生产本地入口。
