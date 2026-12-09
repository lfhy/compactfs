# Multi-Writer 五条线复审与执行计划（HEAD `07a51ceb`，2026-12-10）

本记录在干净工作树、`HEAD=07a51ceb` 上复审用户点名的五条线，只依据当前源码、
`go.mod`、git 历史与已记录的真实测试，不新增生产资格。它接替
[`89430831` 复审](multiwriter-five-track-review-89430831-20261210.md) 的 P0 排序：
reverse migration 的 primitive 与 operator lifecycle 已落地，当前 P0 变成
“reverse 产物的 native replay / Data 读回 / 真实多进程 serving / 单一组合”。

同宿主 loopback、netns/veth、SIGKILL、dm EIO 或缩短 TTL 的结果都不等于跨物理机、
物理掉电、24h 保留或正式性能资格。

## 1. 当前事实（scoped PASS，不重复做）

- **HashiCorp Authority 内核**：engine identity、FSM hooks、mTLS transport、
  membership plan/AddVoter/RemoveServer、审批、本地审计、v2 证书轮换、
  snapshot/restore 与真实三/四 Meta + 三 RF3 Data 多进程选主、leader SIGKILL、
  换主旧 token 拒绝均已 scoped PASS。生产默认仍是 `weighted-raft`；
  `--consensus-engine hashicorp-raft` 是显式 opt-in。
- **started-rollback**：真实四成员 migrated AddVoter、两次 coordinator SIGKILL、
  四份 control copy、control-only 选主、target stop/proof、quarantine、exact End
  `closed`、target 重启、fence clear 与 post-closed 读写已 PASS；原 weighted
  source 被证明逐字节不变并以 stopped/fenced 保留，不得隐式重启。
- **Reverse migration primitive + operator**：`hashicorp_reverse_genesis.go` 从
  stopped target 的完整 journal 生成新 weighted identity/Raft 组；manifest v2
  绑定完整 `id:weight:priority` 成员、source peer identity、journal/cut/domain
  与 durable Raft config。`server migration-authority-reverse prepare|rollback`
  已用真实 retained cut 47 跑通（manifest `6b846c77...`），真实 16 MiB prepare
  SIGKILL 在 1,900,544 staged bytes 后 fail closed、归档后续跑、单次 quarantine
  与重复 rollback 拒绝均 PASS（`17.20s`，ELF `61a360af...`）。native DB 故意
  不复制。
- **写路径**：10k×4 KiB c8 约 77.5–78.9 s、126–129 files/s；leader profile 归因
  到每个 whole-file 的四个 Authority/Raft 有序持久边界与 native Sync，而不是
  固定轮询或单一 mutex。legacy-direct 文件锁外移、file pin、lockContext 自适应
  轮询三个候选均已实现、测试、同 ELF A/B 后因无收益或协议降级完全回退。
  deferred journal 只换来约 1.17% wall 中位改善，默认关闭。
- **RAID/EC**：八种布局、真实 loop+dm+ext4 双设备 EIO、重建期持续写入、
  short-source/partial ENOSPC fail-closed、清障后收敛与逐字节读回均 PASS。
- **direct/session**：supervisor fence/provision 换主、客户端重认证、旧
  handle/plan `ESTALE`、旧 orphan 关闭且不入 placement、reconnect handover、
  fresh 写读回均 PASS；`4ebfedb4` 上对剩余门禁复验通过。
- **网络隔离**：同宿主 netns/veth/iptables 按 Raft 端口 DROP，覆盖单/双
  follower 隔离、孤立 leader 拒绝写、旧 leader 换主后 stale session/fence 拒绝、
  恢复后 `last=committed=applied` 精确收敛。

## 2. 仍缺的、可代码推进的缺口

### 2.1 HashiCorp 生产切换与 started-rollback 收尾（P0）

reverse 产物目前只证明“能生成并通过 operator 校验”，还没有证明“能被真实
Meta/Data 打开、重建 native 状态并读回 target 写入”。剩余三个独立步骤：

1. **R3a 离线 native replay**：用真实空 native DB 打开 reverse 产物，按 journal
   重建 namespace/placement/writerlease 到 retained target cut 47，并证明三个
   native watermark 与 `DomainApplied` 同 cut。禁止复制 target native DB，
   禁止清旧 weighted source fence。需要一个可重复的 operator 命令或 API +
   真实 retained 产物的测试，并覆盖中断后 fail-closed。
2. **R3b Data 读回与真实 serving**：在同一 cut 上启动真实多进程 Meta/Data，
   逐字节读回 target post-cut 文件，再做 native 阶段两次 coordinator SIGKILL。
   这是把“离线转换”变成“可服务状态”的门槛。
3. **R4 单一组合**：migration → HashiCorp serving → started-rollback → reverse
   → weighted 读回，一条真实产品链；不允许把多段独立 PASS 拼成组合资格。

生产默认切换只有在 R3/R4 与跨机/掉电/24h 外部门禁完成后才允许；在此之前
`weighted-raft` 保持默认，HashiCorp 只能显式 opt-in。K8s/HSM/远程审计仍是
外部阻塞，不用本地 JSONL 或进程内审批冒充。

### 2.2 写路径性能（P1）

事实：scalar create+publish 每文件仍有四个有序持久边界；deferred journal 只把
每个 fused lane 的 4 次 bbolt tx 降到 2 次，wall 改善约 1.17%。下一个可执行项
不是继续调锁，而是：

1. 对生产 10k c8 采集 block/off-CPU 与阶段等待，给出 Raft quorum 往返、
   leader bbolt `fdatasync`、RF3 Data `File.Sync`、native bss Sync 的占比；
2. 产品接线已有的 `RelocatableReleaseBatchPayload` / `FusedReleaseBatch`，把
   K 个文件的最终 release range 合并，保持 prepare/publish 的原确认边界；
3. 必须带 committed/Pending crash-prefix、真实 SIGKILL 冷重放、同 ELF 两轮
   交替 A/B、0 失败与全量读回；任何候选不得关闭 Sync、RF3、Lease/Fencing
   或 CAS。负收益完整回退并记录。

### 2.3 RAID/EC 在线故障（P2）

已闭合的是注入式 ENOSPC/EIO 与重建期写。仍缺：真实物理满盘、热插拔、
撕裂写、缓存掉电、有界 2–4h 持续写、100k raid10+ec 矩阵与正式性能。可代码
推进的是同宿主 `dm-flakey`/`dm-error` 热替换成员或重建期介质抖动，并证明
不产生可见部分提交、失败 key `ErrArrayUnavailable`、清障后收敛。物理掉电与
热插拔硬件行为仍属外部阻塞。

### 2.4 direct/session 门禁（P3）

功能门禁已复验通过；剩余是时间与部署边界：有界 2–4h reconnect/lease churn、
生产 supervisor 重启策略、24h 保留、跨机与物理掉电。可先做 2–4h churn soak
（隔离目录、≤1,000,000 对象/操作记录），并把“supervisor 重启不丢 fence/lease”
写成可执行运维契约；24h 与跨机保持 OPEN。

### 2.5 网络隔离与多数派丢失（P4）

分区期间成员变更尚未覆盖：在真实 netns/veth 分区下执行 AddVoter/RemoveServer，
验证孤立 leader 不提交配置、恢复后配置与日志精确收敛、旧成员不被重新接纳。
跨物理机仍 OPEN。

## 3. 执行顺序与提交纪律

1. R3a native replay（一个独立 commit，含真实 retained 产物测试）。
2. R3b 真实多进程 serving + 逐字节读回 + 双 SIGKILL（一个 commit）。
3. R4 单一组合（一个 commit）。
4. P1 写路径测量记录（无代码变更也可）→ 批量 release 接线（独立 commit）。
5. P2 重建期介质抖动（独立 commit）。
6. P3 有界 churn soak（独立 commit）。
7. P4 分区期成员变更（独立 commit）。

每个 commit 前执行 `gofmt`、受影响包测试、`go test ./...`、`go vet ./...`、
`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`，并同步更新
分层 `AGENTS.md`、`codemap/`、`.agents/note/` 与验收总表。测试数据只写
`/srv/compactfs-xfs/disk2`、`disk4` 的隔离目录，不触碰 `/data1`。

## 4. 不可冒充项

- 同宿主 loopback / netns / SIGKILL ≠ 跨物理机、物理掉电或正式性能。
- reverse primitive / operator PASS ≠ native replay、serving 或组合资格。
- 每一个独立基准矩阵最多 100 万文件对象/操作记录；历史累计账本不作为单矩阵
上限。
