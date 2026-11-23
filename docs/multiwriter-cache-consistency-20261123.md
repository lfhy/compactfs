# 远端 strict 双 FUSE 缓存一致性真实矩阵

日期：2026-11-23。本报告记录当前主线 `ef98deb` 上真实串行执行的 strict
双挂载矩阵；它把“真实旧 FD、rename、unlink、同名重建、truncate、append、
不同区间和重叠区间”从未执行状态提升为同一物理主机、loopback、真实内核
FUSE 的功能 PASS，但不代表所有缓存模式或跨物理主机均已闭合。

## 源码与可复现绑定

| 项目 | 值 |
| --- | --- |
| Clean detached source | `/srv/compactfs-xfs/disk4/cpfs-cache-current-20261123/src` |
| HEAD | `ef98deb805b51a41280820b2ee30301b796574b2` |
| Tree | `179a9efc799ce700b641dad2993c0a067f734daa` |
| Harness | `scripts/verify-cache-consistency.py`，SHA-256 `2a9671c82ad2706d59d919623e8c71e2efb2c8189a1046abcd02fce9d1cd2d4a` |
| Product binary | SHA-256 `1ba2c43e1116710e96a501c7b574464938705266dd7350ceb71e5e09ec2f4a65` |
| CGO / workspace | `CGO_ENABLED=0`、`GOWORK=off`、`GOENV=off` |
| Raw report | `/srv/compactfs-xfs/disk4/cpfs-cache-current-20261123/evidence/report.json`，SHA-256 `97364a8ced8ff778140f81b0c34e3ce4c4e13b0b73fb21e50d7416d661781750` |
| Run window | `2026-11-23T12:42:21.120810651Z` 至 `12:43:00.314863944Z` |

构建来自 fresh detached checkout；运行前后 source porcelain 均为空，HEAD/tree
一致。产品二进制运行前后 SHA-256 不变，报告内 provenance 验证通过。命令：

```sh
python3 -B scripts/verify-cache-consistency.py \
  --execute \
  --source-root /srv/compactfs-xfs/disk4/cpfs-cache-current-20261123/src \
  --build-binary \
  --work-root /srv/compactfs-xfs/disk4/cpfs-cache-current-20261123/work \
  --report /srv/compactfs-xfs/disk4/cpfs-cache-current-20261123/evidence/report.json
```

## 拓扑与策略

- 一 Gateway、一独立 Auth、三 Meta voter、三 RF3 Data、两套真实
  `fuse.compactfs` 挂载。运行中 leader 为 `meta-3`，term 1。
- 两个挂载均使用 `--consistency strict`、客户端 metadata TTL 0、关闭内核
  metadata cache；mount-a 走 direct，mount-b 走 proxy。
- 集群监听端口为 38379（Gateway）、56683（Auth）、41377/38301/56899（Meta）、
  40975/51061/38107（Data）；这些是两个挂载及其 helper 共用的服务端端口，
  不是 mount-a/mount-b 各自的监听端口。运行后这些端口均关闭。
- strict 挂载对 `MAP_SHARED` 返回 `ENODEV`，证明 Linux 可见的 DIRECT_IO 路径。

## 结果

- Report status `pass`，verdict `PASS`，`failures=[]`。
- 62 operations、40 commands；49 个 required checks 全部 PASS，1 个 RF3
  inventory check 明确标记为 observational，没有 missing/failed required check。
- 初始/外部写/truncate/扩展后，旧 FD 的 fstat、pread/EOF 与 fresh read 一致；
  整文件 SHA-256 为权威读回。
- rename 后旧名立即 `ENOENT`，新名保持同 inode，旧 FD 正文保持；unlink 后
  旧 FD 的 Nlink 为 0 且正文仍可读；同名 recreate 发布新 inode，fresh read 只
  看到新正文，旧 FD 不重定向。
- 两个 helper 的 append 真实重叠：各 16 条完整记录、总文件 1,140,736 bytes、
  SHA-256 `a943421450789f837ca483cdd7a3da1cbd233b0f6d6cf4f54ab3f905b93c5d2e`，
  两挂载读回一致且记录边界未被撕裂。
- 不同 1 MiB 区间并发写后两窗口均保留；最终 3 MiB 文件在两挂载 SHA-256
  均为 `e31419fedf80e726a2542b9b299815a652beee64b97a6232e980d95ef63fa167`。
- 同 1 MiB 区间两个 writer 的真实 pwrite 区间重叠；两者都返回成功/fsync，
  最终窗口精确等于 writer `a` 的完整 payload（`3937cfd8...06930d29`），没有
  撕裂混合；两挂载最终整文件均为 `08987447...1e509df2`，read 前后 stat 稳定。

关键 required check 分群如下；精确 50 条记录与 observed payload 在 raw report：

| 分群 | 覆盖 |
| --- | --- |
| topology/strict | `cluster-topology`、两挂载 strict config、mount count、helper identity、DIRECT_IO negative control |
| old FD/body | 初始旧 FD、外部写、truncate、扩展、fstat/pread/EOF、fresh read |
| namespace | rename 旧名/同 inode/旧 FD、unlink/nlink 0、同名 recreate/new inode |
| append | seed、旧 FD immediate visibility、real overlap、receipts、atomic record boundaries、A/B full readback |
| ranges | distinct-window overlap/commit/A/B readback；same-window overlap/outcome/no-torn-payload |

## 清理与共享挂载

报告 cleanup 为 `clean`，`errors=[]`、残留自有进程/挂载均为空；两个自有挂载、
10 个自有进程、2 个 helper 和 30 个短命令有去重后所有权记录。运行后独立复查：

```text
findmnt /srv/compactfs-xfs/disk4/cpfs-cache-current-20261123  # 无输出
ss -ltn | rg ':(38379|56683|41377|38301|56899|40975|51061|38107)\b'  # 无输出
```

用户原有 `/cpfs` 保持 `fuse.compactfs` 挂载；报告记录运行前后比较一致，归一化
快照 SHA-256 均为 `0cc1d597cf7a438a9d877e0851f282b03c0e9ba316e83dde967cd63700f91472`。
本次没有启动、停止或修改 `/cpfs`。

## 不作外推的边界

- 单物理主机、loopback；不是跨机、任意网络分区或物理掉电测试。
- 本矩阵只证明 strict、客户端 TTL 0、关闭 kernel metadata cache 的双 FUSE。
  正 TTL 的客户端缓存与内核 attr/dentry 租约可以叠加近 2×TTL；已在途响应或
  eventual 落后可能更久，已授予的 kernel lease 不能撤回。
- 默认本地 cached FUSE 与 SDK/Afero/NBD 或另一挂载之间仍没有页失效协议；
  多主机 NBD guest page cache 也未覆盖。
- RF3 inventory 是 observational，未与 seed payload chunk 一一对应；完整文件
  SHA-256 才是正文正确性证据。
- pathname unmount 与 mount-ID/source/type/owner 检查之间不是原子条件操作；
  harness 被 `SIGKILL` 时无法执行清理。活动扫描只限当前 mount namespace，
  不能排除并发替换或新建 session 的子进程。
- 这是功能正确性矩阵，不是吞吐、延迟或扩展性基准。

## 验收影响

第 14 项可升级为“strict 远端双挂载真实 PASS”，并移除“真实双挂载旧 FD/
rename/unlink/truncate 未执行”的旧缺口。整体缓存一致性仍需保留为部分完成：
正 TTL、本地 cached FUSE 跨导出页失效、跨主机 NBD 与跨物理主机网络故障不在
本报告范围。
