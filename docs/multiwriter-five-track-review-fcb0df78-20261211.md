# Multi-Writer 五条线复审与执行计划（HEAD `fcb0df78`，2026-12-11）

本记录依据当前源码、`go.mod`、git 历史、验收总表和保留证据复审，不新增 PASS。
复审开始前工作树干净，HEAD 为
`fcb0df78 fix(hashicorp): finish membership transition across leader transfer`。
本轮未触碰 `/data1`，未停止或删除任何用户负载。

## 1. 当前快照

- 五条线均有可由当前源码支持的 scoped 证据，但没有一项可以升级为跨物理机、
  物理掉电或正式性能资格。
- 生产默认 Consensus engine 仍是 `weighted-raft`；HashiCorp 必须显式 opt-in。
- `/root/compactfs-authority-engine2` 为 clean worktree，分支
  `feat/authority-hashicorp-engine`，HEAD `7dd4e39d`，基于 `ed574fad`。
  其 `caa53dd5` HashiCorp Authority 运行时已被主线吸收并在此后经历多轮修复；
  本轮只读审查，不 cherry-pick，不修改该 worktree。
- 当前没有 CompactFS soak 或测试进程占用端口；`/data1` 上的 datanext 等活负载
  继续运行，未访问、未停止、未清理。

## 2. 五条线事实与缺口

| 线 | 当前可证明的 scoped 事实 | 仍未闭合 |
|---|---|---|
| HashiCorp 生产切换 | engine identity/open、FSM apply/snapshot、mTLS peer pin、三 voter 选主、leader SIGKILL、supervisor/systemd、审批/审计、证书热轮换、动态成员、leader transfer/self-removal、netns/iptables 分区、migration→HashiCorp→started-rollback→reverse | 生产默认切换、跨物理机、物理掉电、K8s/operator、HSM/KMS、远程审计、24h；一次 transfer CLI 错误分类缺陷见下 |
| started-rollback 真实生命周期 | 三至六成员 target stop/proof、真实 target hooks、control-root copy、control-only、control leader SIGKILL、quarantine、exact End `closed`、post-closed 读写、reverse weighted serving | 外部 operator/K8s、跨物理机、物理掉电、24h、超过六成员的通用资格 |
| 写路径性能 | adaptive publish-close、K=8 crash prefix、真实 direct+FUSE c32、RPC canonical frame 与 persistent reader 的 same-ELF A/B | 共享 Meta apply/bbolt/native 持久边界的协议级优化；100k/1M、32+ writer 长尾、跨 Client/FUSE 默认化、跨机、掉电、24h、正式性能 |
| RAID/EC 在线故障 | 八布局功能；loop+dm+ext4 单/双成员 EIO、ENOSPC、dm-flakey、重建期并发写、5 分钟真实 dm-error sustained writes、清障续跑及逐字节读回 | 2–4h 有界稳态、物理热插拔、短写/撕裂写、控制器或盘缓存掉电、跨机、24h、正式性能 |
| direct/session 门禁 | supervisor/fence/provision 换主、重认证、ESTALE、reconnect handover、pending publish leader change、orphan 清空；`1f76fdbb` exact ELF 3000/3000 soak | 当前 HEAD exact ELF 长时门禁、24h、跨机、物理掉电、正式性能 |

## 3. 本轮复审发现的直接缺陷

`cmd/server/membership.go` 的 transfer CLI 当前把 `authority.membership.transfer`
返回的**任何**错误都当成“连接在响应前结束”并进入最多 10 秒的目标 leader 观察。
这会把 leader gate、无权限、错误 plan、明确 `ErrNotLeader` 等服务器返回的
typed `RPCError` 掩盖成“未观察到 leader”，延迟失败并隐藏真实原因。

正确边界是：

1. 服务器已经返回 `cluster.RPCError` 时，结果是确定失败，不进入恢复观察。
2. 只有无 typed RPC 响应、且调用方 context 尚未结束的传输中断才是模糊结果；
   此时才允许在独立的有界时间内观察目标是否真实成为 leader。
3. 恢复仍必须校验提交的 successor/前驱 plan 和目标 leader identity，不能把 EOF
   直接当成功。

该修复不改变 membership mutation、Raft 配置、审计、TLS、wire 或卷格式。

## 4. 执行顺序

### P0：transfer 明确失败与模糊传输恢复分离

- 增加单元测试：remote `RPCError` 必须在 transfer 调用后立即返回，且不调用
  `authority.membership.observe`。
- 保留真实 EOF 后的恢复测试和 10 秒目标 leader 观察。
- focused normal/race、`cmd/server`、整仓 test/vet/pure build 通过后单独提交。

### P1：写路径共享 Meta 持久边界

1. 以 clean 当前 HEAD 构建唯一 ELF，在 fresh 三 weighted Meta + 三 RF3 Data
   上做小规模、同 ELF 的 group-commit off/opt-in 筛选，只用于判断当前
   prepared-create 并发化后是否仍有可合并窗口。
2. 记录 domain conflict、proposal、bbolt Update/Commit/fdatasync、native Sync、
   wall、p50/p95/p99、0 failure、全量读回和 clean teardown。
3. 没有可重复收益就保留负结果；有收益也只接受 crash-prefix、lease/fence/CAS、
   RF3、Sync 和 `durable_closed` 边界不变。
4. 不为吞吐关闭 Sync、RF3 或持久确认。

### P2：direct/session 当前 HEAD 长时门禁

- 使用 runner-built immutable ELF，设置 `CPFS_SUPERVISOR_BINARY_SHA256`。
- 先做有界预热和 3000 轮 current-HEAD 复验，再启动 24h 墙钟 soak。
- 24h 结论必须记录实际墙钟、轮数、失败数、ELF SHA、进程/端口/mount/temp
  cleanup；未满 24h 时只写 RUNNING。
- 跨机与物理掉电仍是外部阻塞，不能用同宿主 loopback 代替。

### P3：RAID/EC 2–4h 有界稳态

- 复用现有真实 loop+dm+ext4 EIO harness；独立矩阵不超过 1,000,000 文件对象/
  操作记录。
- 恢复 linear、fsck/remount、同一 state directory 续跑至
  `complete/Failed=0/PendingRepairs=0/Processed==Total` 并 fresh-open 读回。
- 物理热插拔、torn write、控制器缓存掉电不因 dm EIO 长跑而闭合。

### P4：HashiCorp 与 started-rollback 外部边界

- 生产默认切换必须等真实跨物理机/外部 operator 演练；本轮不凭 loopback 改默认。
- 六成员 started-rollback 的 loopback 组合不重复；只补外部 operator、跨机、
  物理掉电和 24h 中可获得的新证据。

## 5. 每步门禁

```sh
gofmt -w <changed-go-files>
CGO_ENABLED=0 GOWORK=off go test <affected-packages> -count=1
CGO_ENABLED=1 GOWORK=off go test -race <affected-packages> -count=1
CGO_ENABLED=0 GOWORK=off go test ./... -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
git diff --check
```

每步同步更新分层 `AGENTS.md`、`codemap/`、`.agents/note/` 和验收总表；测试失败
保留证据并修复，不删除测试。

## 6. 明确外部阻塞

- 跨物理机网络、真实交换机/防火墙、跨 host 时钟差异；
- 物理掉电、torn write、控制器或盘缓存掉电；
- 24h 连续运行；
- Kubernetes/operator、HSM/KMS、远程不可抵赖审计；
- 生产默认从 weighted 切到 HashiCorp 的外部决策与演练；
- 正式性能资格、100k/1M 写路径矩阵和 2–4h RAID/EC 长稳态。

本文件是执行计划与复审，不是功能或性能 PASS。
