# Started 三成员目标的 root-set 回滚产品 CLI 负向（2026-12-09）

本文记录一个测试范围的闭合：已启动并越过 source cut 的三成员 HashiCorp
Authority 目标，必须通过真实产品命令 `server migration-authority-root-set
rollback` 被整体拒绝，而不是只在库函数层验证。没有修改生产代码、卷格式、Sync、
RF3、Lease/Fencing 或网络协议。

## 起点与边界

HEAD `c750c5b9` 已有真实三进程 seeded target：生产 seed 路径生成三个 root，
peer-pinned mTLS 集群选主并向 `namespace` 提交 `source.Applied+1 = 4`，三个成员
全部 apply 后干净停止。上一轮证明 legacy 逐目录 `RollbackAuthorityMigration`
拒绝每个成员。本轮补的是产品 CLI 的 root-set 入口。

仍然只覆盖同宿主真实进程；跨物理机、物理掉电、生产 supervisor/operator drain
和正式性能不在本次证据内。

## 实现与断言

扩展 [hashicorp_started_rollback_process_linux_test.go](../fs/cluster/authority/hashicorp_started_rollback_process_linux_test.go)：

1. 复用同一真实三进程 fixture，在 `namespace=4` 并干净停止后执行。
2. 写出 canonical target manifest、member→destination 和 member→quarantine
   两个 canonical JSON map。
3. 用真实产品 ELF 运行：

   ```text
   compactfs server migration-authority-root-set rollback \
     -c <empty.toml> \
     --source <stopped weighted source> \
     --target-manifest <target.json> \
     --destination-dirs <destinations.json> \
     --quarantine-dirs <quarantines.json>
   ```

4. 要求命令非零退出，并在任何 rename 前失败，错误包含
   `fresh Authority root contains authority.db`。这是 `validateHashiCorpAuthorityRoot`
   的 started-root preflight；`RollbackHashiCorpAuthorityRootSetToQuarantines`
   先验证全部 root 再进入共享 quarantine 循环。
5. 每个成员的 quarantine 路径都不存在；每个 root 的 `authority.db` 与
   `hashicorp/raft.db` SHA-256 前后完全一致。

测试还保留同一 fixture 的 legacy 逐成员拒绝，以及停止后重启、重新选主并追平
`namespace=4` 的正向路径。

## 实测

环境：Linux 同宿主，产品二进制为当前 HEAD 的纯 Go build。

```text
binary sha256 1c4e0e41b03f5497c0995b935a5efbb25c5e395cc364469d2e8126916272c39d
```

- focused normal，`CPFS_PRODUCT_BINARY=$PWD/bin/compactfs`，`-count=2`：
  1.343s；两次 CLI 子测试均 PASS，三成员 legacy 回滚全部拒绝，重启 leader
  分别在 authority-3 和 authority-1。
- focused race，`CGO_ENABLED=1`：21.021s PASS。
- 不带产品二进制时，CLI 子测试明确 SKIP；库级 legacy 负向仍执行并 PASS。

## 结论与仍 OPEN 的项

闭合范围：已启动的三成员目标通过真实产品 root-set rollback CLI 被整体拒绝，
失败发生在 quarantine 之前，durable Authority 与 Raft 状态保持不变。

仍 OPEN：

- 生产 supervisor/operator drain，而不是 fixture 自有进程停止；
- 跨物理机、物理掉电与长稳态；
- 动态成员变更/真实 removal API；
- 正式性能资格。

这些边界不能由本机 loopback 或缩短生命周期替代。
