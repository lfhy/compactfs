# Auth 原生 Authority 快照接线（2026-11-30）

Auth 过去只注册 Apply/Watermark；真实 Authority image capture 会因缺少 snapshot participant 拒绝，已有假 domain 的种子测试不能代替原生账号状态恢复。本步新增 [`Server.SnapshotParticipant`](../fs/cluster/auth/authority_snapshot.go)，并在 [`registerAuthAuthority`](../cmd/auth/ha.go) 的既有 weighted/HashiCorp 组装入口注册。

原生图像使用 `CPFSANS` 加二进制版本字节1、排序且带长度的四张 typed 表及 SHA256，完整大小最多32MiB。包含原 header、namespace、credential/墓碑、revocation feed、审计和 applied marker 原始字节，包括最后 payload hash；不重新编码已有记录或重编号。Auth bbolt schema2、卷格式、WAL/命令格式均不变。新图像版本未知、超限、重复/乱序记录、缺表/嵌套表及未知表/metadata key 均拒绝。

Capture 从一个 native read Tx 读取一致状态并要求精确 Authority domain cut，最终大小计算包含全部表头与摘要。Restore 在 applyMu 下用一个 bbolt Update 替换并校验，只有事务成功才发布 RAM pointer，不替换打开的 DB 文件。不能额外获取 mutationMu：本地 mutation 可能持它等待 Authority gate，FSM callback 又在该 gate 内。没有注入真实 Commit/Sync I/O 错误；测试证明验证失败/取消的事务回滚及原 RAM 保持，不能扩成硬件持久化保证。

恢复必须精确匹配 signing generation、MetaNodeID 和完整 NodeKeys；保持 namespace/credential revision、永久 Disabled/Deleted/Retired 单调性、完整连续 revocation prefix 与 watermark，最新 feed 必须与 credential/namespace 的有效禁用状态相符。多 namespace 必须开启 MultiUser，同 cut 的原 marker/hash、typed 状态和 feed 必须一致。历史 seed 可有非1的 revision，不假设每个账号都从 feed 产生。此前永久禁用 AK 可被自洽的更高 revision/feed 复活的候选漏洞，已用真实失败负控暴露并修复，原件保留。

HashiCorp 重启可先恢复旧 snapshot2，再重放保留 tail3；native3 保持不回退：在检查事务内通过私有 sentinel 回滚，既不覆盖 DB 也不发布旧 RAM。Authority 原前缀校验、最后 payload hash 重放验证和 activation watermark 门禁仍必需。运行时倒退另由原 Authority 拒绝；不能把 native-ahead 的 nil 返回当作可直接激活的证明。

本图像用于同 generation 的 consensus snapshot/迁移种子；包含全部身份秘密，仅交给受保护的存储/运输。普通 Auth 灾备 Restore 的升 generation、用户 AK 永久退休和独占新目标语义继续使用原接口。此步不改其行为，也不以 snapshot callback 替代 operator stop/drain/fence。

## 真实测试与范围

2026-12-03 的同一真实 Auth 加权源→三成员 HashiCorp 进程回归进一步使用
`PrepareHashiCorpAuthorityRootSet` 发布并校验正常根和错误 native generation
负控根，再由 `PrepareHashiCorpAuthoritySeed` 写入 child `hashicorp/` 状态；原先
测试内复制顶层 migration/target 文件的路径已移除。normal 5.313s、race 36.079s
通过。该修复只绑定真实进程使用 canonical root staging，不增加 operator rollout、
weighted-WAL/native conversion、跨目录原子、跨机或掉电资格。

旧注册缺失、候选 feed/MultiUser/Disabled 语义失败及早期 runtime peer mismatch 都保留在 `/srv/compactfs-xfs/disk4/cpfs-auth-native-snapshot-20261130.ffLMQI`；无旧证据改写。最终组合基于完整 `48d75e99`，隔离根 `/srv/compactfs-xfs/disk4/cpfs-auth-native-final-20261130.tlUGrx`。只改两份生产 Go 和三个测试 Go。

实际一个 weighted source 进程用真实 Auth Apply 撤销并捕获非零 image，经公开 planner/manifest 发布与 fresh seed 启动三个 mTLS HashiCorp 进程。核完整 native digest、sequence/head、原 marker、可用控制 grant、已撤销 AK 被拒，以及新追加。默认完整测试进一步验证 snapshot2/tail3 重启保留 native3，冲突 marker 拒绝；缺 tail 三个成员在现有 durable-log preflight 拒启，不能宣称该分支已证明另一种 activation 拒绝机制。

运行时用 test-only held listener，在 Start 返回后检查 native3/Authoritycut2 且 Active/Ready=false，再明确放行入站；断言必须出现跨 cut5 的真实 runtime 回调，本次实际观察 `Before3/Cut5/After5/Runtime=true` 并追至6，撤销仍有效。普通和 actual-race 完整进程测试已退出0，未筛掉失败子case。早期把 held 基线误设成 Authority3、及父进程 Encode/Decode 退出竞态漏报真实子进程错误的失败均保留；后者只补错误回传，closed pipe 本身不授负控通过。

受影响包及完整默认进程 normal/race 六项目标检查全部退出0；最终原 receipt SHA `e8d623ee0efaf3ea566d3f54b6ebaa689aecc6cfa9d097a508d5aaeb8fc5517d`。主树1453项完整 Go/module/构建源输入逐项等同，复用这些目标证据；主树 full/vet/纯 Go trimpath 构建另行全部退出0（58.917/1.078/2.547s），原件为 `main-integration-v2/qa-results.json`，SHA `40f94528594cef35813e3b61db1e8fd95cf0878d1b97770a267d892fad01b162`，实际 ELF SHA 见同目录 `elf-sha256.txt`。第一次主树检查使用了过长 TMPDIR，Unix socket 超限，并出现另一个 fixture 的临时端口占用；该 FAIL 原件保留在 `main-integration`，未删除测试，改用短 disk4 隔离路径后完整命令通过。正常 CGO_ENABLED=0，race=1，全部GOWORK=off；运行数据/TMPDIR只在disk4隔离目录，没有/data1或用户服务操作。

证据是同宿主 loopback 真实多进程 Authority 与原生 Auth API/数据库组合，不是完整 Auth CLI 运维 rollout、跨物理机、物理掉电或吞吐资格。Meta/Auth 独立 source cut/fence 编排、完整 WAL/native 迁移/回滚、在线重建写入、正式 old/current 对比及约20×写差距仍 OPEN。
