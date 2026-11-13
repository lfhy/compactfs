# FUSE mutation child 所有权

`Node.Create/Mkdir/Mknod/Symlink` 返回权威创建结果后，由 go-fuse v2.12.1 bridge 在成功路径统一安装 child、登记协议 NodeID、lookup 引用和文件句柄。`Node.Unlink/Rmdir` 返回权威删除结果后，也由 bridge 移除 child。本次删除 Node 中四次提前 `AddChild` 和两次重复 `RmChild`，避免两个层次重复修改同一棵 inode 树。

旧行为有可复现的生命周期问题：Create 已发布目录项，但首个 `OpenData` 返回 EIO 时，提前安装的 child 没有成功 Create 回复所对应的内核 lookup 引用。修复保留权威 Namespace 中已创建的名字，不回滚已经接受的创建；它只把 child 登记留给后续成功 Lookup。最终 FORGET 可以回收该 child，不留下隐藏的引用或失败的 FH。

这一步改动局限于 FUSE 适配器。[Node 回调](../export/fuse/node.go) 的 parent 失效 fence、准入、完成 context 和共享存储持久化边界不变；Link/Rename 继续使用原 bridge 行为。没有新增选项、格式或 CLI，Afero/NBD 仍通过同一 core 工作。本次未更改线上二进制、配置或 `/cpfs` 挂载。

## 真实 bridge 与内核验证

[新增测试](../export/fuse/child_ownership_test.go) 通过真实 raw bridge 覆盖 bbolt、pebble、native 三引擎，共 18 个末级用例：

- 四种创建后的 Lookup 复用稳定身份；两次精确 FORGET 分别归还引用，之后可按权威目录项重建。
- 已接受 Create 的数据打开失败返回 EIO，保留目录项但不预装 child/FH；发布前取消不创建名字。
- 硬链接全部删除后，已打开旧 inode 保持 Nlink=0；同名重建得到独立 inode，释放旧 FD 不删除新名字。

远端 typed-unlink 回归也改为经过 raw bridge，继续核对每次删除只有一次 metadata RPC。旧 b387 基线仅加入同一测试，三个引擎均在“失败回复已预装 child”断言处实际失败；候选修复后三个均通过。完整记录见[证据 JSON](fuse-child-ownership.json)。

| 验证 | PASS 末级用例 | SKIP | FAIL |
|---|---:|---:|---:|
| 全仓普通测试 | 2111 | 27 | 0 |
| FUSE/core/option/cluster files/Afero/blk race | 621 | 25 | 0 |
| 实际挂载普通版：9 个顶层测试 | 88 | 0 | 0 |
| 实际挂载 race 版：同一选择 | 88 | 0 | 0 |

普通产品与测试保持 `CGO_ENABLED=0 GOWORK=off`；race 使用 CGO=1。全仓 vet、trimpath 产品构建和两份挂载 test ELF 均通过。未挂载阶段的 27/25 个 opt-in skip 保留，不算作已执行挂载回归。

实际内核选择包括创建后立即读、硬链接、打开后删除与目录替换、目录枚举无缺口、exclusive 缓存的迟到回复、目录与 mmap、parent wire fence、mmap fault 取消和写穿失败。两组各 101 个含父组 PASS 事件，对应 88 个末级 PASS；parent-wire 负对照均无 INCONCLUSIVE。精确 FORGET 计数由 raw bridge 测试证明，不能用自然内核回收时机代替。mmap 取消用例有意强卸自己的 fixture；其余资源清理由各自 harness 验证，不声称整个选择都只普通卸载，也不声称 stock CLI 有显式 ServeDone。

这些是所选内核回归，不是完整 xfstests 全通过的结论。测试结束后没有遗留本次 owned 挂载、活 Unix socket 或挂载测试进程，生产文件哈希和 `/cpfs` 挂载签名不变。

## 来源与性能边界

候选从 78abb4f 分离，主树采用前为 b387067；期间的差别是文档。补丁 SHA256 为 `c78908b9cedd34177b352006b169ecaeafe46c5c3f6d3b6071d1303a3a015070`。QA 的 1134 项源码清单前后逐项一致；主树三份变更源码与候选逐字一致。候选构建没有 `vcs.*` stamp，采用完整源码清单、补丁与 ELF 哈希绑定，不声称是 clean VCS-stamped 二进制。主树 758 项 Go/module 文件与候选一致，主树产品构建也通过；主树 ELF 为 `9f1d769f33f57e33f951b395eed6b2aaa52f1ec3ef8e46187407f353f741e730`，其 b387 dirty VCS/module 构建信息与候选不同，故两份 ELF 哈希不同，未为求相同而修改构建参数。

证据位于 `/data1/compactfs-fuse-child-owner-khft5zk4`，旧版 RED 位于 `/data1/compactfs-fuse-child-owner-red-mjdcpgo2`；仓库 JSON 保存入口文件、日志和三份 ELF 的 SHA256。独立采用检查 41 项通过。原 QA receipt 只描述它自己的未挂载阶段，后续 mounted receipt 单独描述实际内核执行。

删除重复簿记减少了冗余锁、map 和 change-counter 工作，但尚未测得本次改动的端到端吞吐收益。它不改变已记录的 XFS 差距，也不把 warm stat 的零 metadata RPC 解释为元数据引擎 QPS；后续性能定位另行测量。
