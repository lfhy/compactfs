# 真实网络隔离与多数派丢失在 HEAD `570b006f` 的复验（2026-12-09）

## 范围

本记录只是**同宿主、root、真实 veth/netns 与 iptables DROP** 的产品进程复验，
把当前 HEAD 上的两条引擎隔离门禁重新跑通并绑定证据。它不是跨物理机、物理掉电、
正式性能或 24h retention 资格。

- HEAD：`570b006f`（`bench(files): record the 8-writer group-commit lane and its negative result`）。
- 产品二进制：同一 HEAD 用 `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` 构建。
- 隔离根：`/srv/compactfs-xfs/disk4/netns-head-570b006f`（每个 fixture 自建子目录并清理）。
- 三个 Meta 进程 + RF3 Data 进程均为真实产品 ELF；网络故障来自 netns 内 veth down
  或 Raft 端口的 iptables DROP，不是进程内 relay。
- 本轮的 Authority group-commit capability 在 `cmd/server` 中没有启用（默认关闭），
  因此这三条门禁同时构成对 `transactBatchMany` 重构的回归验证。

## 命令

```bash
CGO_ENABLED=0 GOWORK=off \
COMPACTFS_META_WEIGHTED_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_WEIGHTED_NETNS_WORK_ROOT=/srv/compactfs-xfs/disk4/netns-head-570b006f \
  go test ./cmd/server -run 'TestMetaWeightedNetworkIsolationNetNS$' -count=3 -timeout 40m

CGO_ENABLED=0 GOWORK=off \
COMPACTFS_META_HASHICORP_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/netns-head-570b006f \
  go test ./cmd/server -run 'TestMetaHashiCorpNetworkIsolationNetNS$' -count=3 -timeout 40m

CGO_ENABLED=0 GOWORK=off \
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/netns-head-570b006f \
  go test ./cmd/server -run 'TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=3 -timeout 40m
```

## 结果

| gate | 隔离方式 | 三次耗时 | 结果 |
|---|---|---:|---|
| `TestMetaWeightedNetworkIsolationNetNS` | netns veth down | 12.03 / 11.73 / 10.63s | 3/3 PASS（包 34.409s） |
| `TestMetaHashiCorpNetworkIsolationNetNS` | netns veth down | 15.63 / 19.60 / 19.46s | 3/3 PASS（包 54.726s） |
| `TestMetaHashiCorpIptablesNetworkIsolationNetNS` | Raft 端口 iptables DROP | 8.19 / 7.80 / 8.95s | 3/3 PASS（包 24.958s） |

每条 gate 依次覆盖：

1. **单 follower 隔离仍有多数派**：leader 继续提交，被隔离 follower 的 cut 不前进；
   网络恢复后该 follower 追平 leader 的 applied cut。
2. **两个 follower 同时隔离 = leader 失去多数派**：leader 的 `Active` 必须为 false
   （三条 gate 都轮询到该状态），一次认证写请求必须被拒绝；HashiCorp iptables
   gate 还额外断言拒绝前后的 `Last/Committed/Applied/HeadHash` 完全不变
   （不是“本地提交后回滚”）；weighted/hashicorp netns gate 只断言拒绝结果。
3. **恢复网络后另一多数派选出新 leader**：新 leader 的 term 更高，cut 前进。
4. **旧 leader 重连后是 follower**：`Active=false`，一次针对旧端点的写必须以
   明确错误被拒绝，且旧端点不得前进到 replacement 的 cut 之后。

## 关键证据样本

Weighted（第三次 run）：旧 leader 在 term 2 的 `Last=15`；隔离期间一次写被拒；
重连后同一端点 `Role=follower Term=3 Active=false Last=15`，replacement
`meta-1 Term=3 Last=24`，写错误为 `metadata authority is not the active leader`。
三次 run 均为“rejected + cut 未前进”。

HashiCorp（三次 run）：旧端点 `Role=follower Term=3 Active=false Last=25`，
replacement `Term=4 Last=36`，写错误为
`volume: unavailable: Meta is not active quorum leader`，前后 cut 完全一致。

iptables DROP gate 的三次 run 同样记录到 3 次 stale 写被拒，且旧端点不前进。

## 结论与仍 OPEN

- 在 HEAD `570b006f` 上，weighted 与 HashiCorp 两个引擎的“leader 隔离 / 多数派
  丢失 / 新 leader / 旧 leader 拒绝写”都通过了真实 netns 或端口级 DROP 的
  三进程、三次复验；包含对 `transactBatchMany` 重构的回归。
- **仍 OPEN**：跨物理机、物理掉电、长时间分区、网络抖动/半分区、动态成员变更、
  外部 supervisor 编排、24h retention 与正式性能资格。同宿主 netns 结果不能外推。

## 追加：单向分区（2026-12-09，`CPFS_IPTABLES_ASYMMETRIC=1`）

同一 iptables gate 增加两段默认关闭的单向分区，仍然只使用真实产品 ELF 三 Meta
+ 三 RF3 Data，隔离根同上：

```bash
CGO_ENABLED=0 GOWORK=off \
COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 \
CPFS_IPTABLES_ASYMMETRIC=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CPFS_META_HASHICORP_PROCESS_WORK_ROOT=/srv/compactfs-xfs/disk4/netns-head-570b006f \
  go test ./cmd/server -run 'TestMetaHashiCorpIptablesNetworkIsolationNetNS$' -count=3 -timeout 30m
```

结果：`-count=3` PASS 12.47 / 12.37 / 13.40s（包 38.257s）。

1. **只断出站**：被隔离 leader 的 AppendEntries/RequestVote 请求发不出去，但 peer 的
   心跳仍能到达它。一次认证写被拒（`metadata authority is not the active leader` /
   `leadership lost while committing log: input/output error`），拒绝前后
   `Committed/Applied/HeadHash` 不变；隔离保持期间另外两 voter 选出更高 term 的
   replacement（本 run term 4→5）；解除后经 replacement 写读成功，旧成员追平。
2. **只断回包**：rule 是 `-m conntrack --ctstate ESTABLISHED -s <peer> -d <self> -j DROP`，
   匹配 peer 发往被隔离节点的已建立连接的入站流量。这里有一个测试装置教训：最初按
   `--dport <leader Raft 端口>` DROP 入站，leader 主动 dial 时的响应落在临时源端口上，
   规则根本不匹配，于是“被隔离 leader 仍能写”是假阴性而不是产品 split-brain；改成
   整条 established flow 后，写被拒且 `Committed/Applied/HeadHash` 不变，解除后集群
   恢复可写、被拒文件不可见。失去全部入站回包也可能让 raft 判定 transport 失败并
   step down，因此测试不假定角色不变，而是重新发现当前 published leader 后再写读。

**边界**：这两段仍只是同宿主 netns/iptables、单次单向分区；不覆盖长时间单向分区、
半开连接、跨物理机、物理掉电或动态成员。跨机与掉电仍 OPEN，不能用本段替代。

