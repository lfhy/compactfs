# HashiCorp 快照覆盖 WAL 缺口的重启修复（2026-11-30）

真实三进程快照恢复测试发现：落后 follower 安装快照并追平后，停止重开被静态配置扫描拒绝。HashiCorp Raft 的 InstallSnapshot 可以保留一个旧日志尾和新的快照后 tail，两者之间有已被快照覆盖的合法缺口；旧扫描逐 index 调 GetLog，把缺口误当损坏。跨成员 producer identity 是另一独立故障，本步不合入其半成品。

[`Node.Start`](../utils/hashicorpraft/node.go) 在 bootstrap 预检前建立原 validating snapshot store；[`prepareBootstrap`](../utils/hashicorpraft/bootstrap.go) 只信其实际 Open 成功、完整验证的快照。验证包括 FileSnapshotStore CRC、静态配置、大小、版本、identity、payload SHA256 和 envelope 的 Raft index/term，不调用 native Restore。按上游 List 的 term/index 顺序选择第一个可用快照；坏的新文件可退到有效旧文件，不能取全部文件的最大 index 掩盖所选快照之后缺日志。

新增 [`raftstore.Store.VisitLogs`](../utils/raftstore/store.go) 在单个只读事务中按实际持久记录遍历，验证 8 字节非零有序 key、JSON 和 key/record index 一致。每个 decoded Log 及其 Data/Extensions 由回调独立拥有，可以保留；回调不得重入 Store/Close，错误立即原样传播并释放事务。没有暴露新的 DB 指针、修改磁盘格式或写入边界。

[`validateDurableConfigurations`](../utils/hashicorpraft/binding.go) 检查所有实际旧/新日志，包括快照以下的历史 configuration。只有缺口完全被可信 snapshot cut 覆盖才接受；首条记录之前 cut 以上缺口、tail 中缺口、已有错误配置、损坏 key/JSON/index 与非 missing 错误仍拒绝。遍历工作量取决于实际记录数量，避免合法巨大 index 空洞导致逐号扫描。

## 实测范围

证据目录 `/srv/compactfs-xfs/disk4/cpfs-hashicorp-snapshot-gap-20261130.dxmNw2`。旧生产源码搭配相同真实 Node.Start 回归退出 1，日志 `covered-gap-old-fail.log`：有效 snapshot5、旧 config1、缺2..5、tail6 被误拒。新夹具在独占停止态库中构造 InstallSnapshot 允许的形态，随后真实启动/恢复/重开；它本身不是跨成员网络 InstallSnapshot 的替代证明。

最终 focused normal/race、完整 hashicorpraft/raftstore normal/race 全退出 0（3.779/5.967/9.036/11.745 秒）。覆盖 11 种启动拒绝、callback 未被调用及库所有权释放、完整恢复与 identity/bootstrap 原字节、2^40 cut 的两个实际记录、MaxUint 边界、回调取消及独立内存所有权。另有三个多快照 case，覆盖 term 优先及坏新快照回退。原命令、环境、日志 SHA 和 patch/source 绑定在 `target-receipt.json`、`source-binding.json`；最终 patch SHA256 为 `e6847b88e7624b193e16e0fffe4a9a753981e324dc6f8c34be26f8a707b183e3`。

主树 QA 在 `main-integration/qa-results.json`，受影响包 normal/race、全仓 test、vet、纯 Go trimpath 构建均实际退出 0；receipt SHA256 为 `23e3c1fa66fadab6b9419714407749fe3661a48ff4eedb5750a73f96a3fb44f1`。源码、模块和 ELF 原 SHA256 另存 `source-and-elf.json`。所有正常 Go 命令 CGO_ENABLED=0/GOWORK=off，race=1；数据和 TMPDIR 仅 disk4 隔离目录，没有 /data1 操作。

此步修复本地重启与有界启动扫描，不授文件吞吐、跨物理机或物理掉电资格。跨成员 producer 映射、Auth native snapshot 完整组合、operator drain/fence、WAL/native 迁移、正式 old/current 对比和约 20× 写差距仍 OPEN。
