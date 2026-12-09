# 当前 HEAD old/current 2×(1,000/10,000) 对比（`eb89fbb8`，2026-12-09）

本轮把正式旧/新对比绑定到当前写路径 HEAD `eb89fbb8`，声明并实际运行
2 轮 × 1,000、10,000。已有的 dispatcher/verifier 支持 `--rounds/--scales`，本步只
执行并记录，不改脚本、集群或确认边界。

## 1. 为什么是 2 轮而不是 3 轮

按用户确认的口径“每个独立基准矩阵最多 1,000,000 个文件对象/操作记录（累计）”，
脚本在 dry-run 中给出保守下限：

- 3 轮 × (1k,10k)：逻辑操作 965,097 + leader create Authority/Raft 44,000×1.5 =
  下限 **1,031,097**，`status=known_exceeds_limit`；
- 2 轮 × (1k,10k)：逻辑操作 643,398 + 44,000 = 下限 **687,398**，
  `status=not_proven`（低于上限，但不含副本、native KV、backend 文件和工件）。

因此 2 轮是当前上限下可合法声明的最大矩阵；没有为了凑 PASS 改配置，也没有把
`not_proven` 的 floor 当作完整预算。

## 2. 两侧身份与运行环境

| 项 | 值 |
| --- | --- |
| legacy | `f761ef6e81df0251e7d88975bea052b35d62916c`，tree `12c5a669cb345c45d94996a6805a4b35e434297f`，clean detached |
| current | `eb89fbb8`，clean detached worktree |
| current product ELF SHA-256 | `5658d8d3a94642231c4f583d360def9460719e0d926b8813e52a0e26bed2e3f5` |
| current client ELF SHA-256 | `728acfb9561238fbef9815a9e0ecec130eac0a9de55760985f8b65c6865d7b0f` |
| 运行根 | `/srv/compactfs-xfs/disk4/oldcmp-eb89fbb8-3x2`（未使用 `/data1`） |
| wall time | 1,892.196 s |
| CPU / Go | Xeon Gold 6336Y，go1.26.0，GOMAXPROCS=2，GOGC=200 |
| 网络 | current 走 loopback TCP；legacy 无网络数据路径 |

current 为三 Meta + 三 RF3 Data 的真实多进程集群、单 SDK writer、raw codec、
1 MiB chunk、backend sync、无写回缓存；legacy 为单进程 native Afero +
`WithSyncBackend(true)`。两侧 client 与确认边界不同，ratio 只描述当前形态，不是
同协议提速。

## 3. 结果（paired median，ops/s）

| 操作 | 1k current | 1k legacy | 1k ratio | 10k current | 10k legacy | 10k ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| create | 474.8 | 8,635.1 | 0.055 | 485.5 | 7,953.8 | 0.061 |
| write | 119.3 | 1,234.9 | 0.0966 | 116.8 | 1,233.4 | 0.0947 |
| append | 69.9 | 1,152.2 | 0.0607 | 70.3 | 1,108.1 | 0.0634 |
| random_write | 102.9 | 1,189.4 | 0.0866 | 101.6 | 1,118.9 | 0.0908 |
| random_read | 306.3 | 33,536.9 | 0.0091 | 309.5 | 34,084.5 | 0.0091 |
| stat | 1,203.2 | 925,576.7 | 0.0013 | 1,206.2 | 911,333.5 | 0.0013 |
| list | 80,221.5 | 3,344,084.4 | 0.024 | 83,568.6 | 2,964,398.1 | 0.0282 |
| open | 695.3 | 328,595.7 | 0.0021 | 691.6 | 319,385.0 | 0.0022 |
| sync | 540.6 | 198,493.0 | 0.0027 | 521.4 | 189,251.6 | 0.0028 |
| rename | 477.0 | 281,924.8 | 0.0017 | 482.8 | 286,103.0 | 0.0017 |
| delete | 498.9 | 428,474.9 | 0.0012 | 499.9 | 467,877.7 | 0.0011 |

10,000 规模下 current 的写路径与 2026-12-07 `d06f8e03` 资格运行一致（write
117.34→116.8、append 70.71→70.3、random_read 295.1→309.5），说明本次
create-with-lease cleanup 合并没有改变单 writer 产品路径的确认成本；cw=1 时没有
兄弟 create 在飞，即便有 `coalesce` 标记也会立即调度。create/rename/delete 等行是
本次矩阵新覆盖的操作，历史运行没有同项数值。

## 4. 正确性与工件

`comparison-2x2.json` 的 10 项 correctness 全部为真：

- 每个 legacy/current 子报告 `success=true`；
- 每轮每个 scale 两侧各一次，且每轮包含全部 11 个 action 的唯一 c=1 stage；
- random-read 全量字节比较、write/append 抽样校验通过；
- 两侧 operation/success/payload 计数等于声明 scale，list 条目等于 scale；
- current product 与 client ELF 在所有轮次各只有一份 SHA-256；
- legacy helper ELF/链接 provenance 保持单本身份；
- 每轮 legacy 卷和 current 集群根都是新建；
- 执行前两侧 source commit/tree 均 clean。

报告：`/srv/compactfs-xfs/disk4/oldcmp-eb89fbb8-3x2/reports/comparison-2x2.json`，
SHA-256 `d4bc50ffbcf0fa89394dd1d81905cb00dcc01074f5c1be8693d704887c3ce8a5`。
原始日志、两侧 worktree 和运行工件保留在该 disk4 隔离根；仓库只提交本记录。

## 5. 边界

- 同宿主 loopback、单 writer；不是跨物理机、物理掉电或正式性能资格。
- 宿主机仍有 `/data1` 活负载，绝对吞吐受共享主机背景负载影响；本次未 drop page cache。
- legacy 与 current 的协议、client 和确认边界不同，ratio 不是“分布式开销”的纯归因。
- 不覆盖 RAID/EC、在线重建、多 writer 扩展性、24h retention；这些状态不变。
- 百万级文件数量正式资格仍只引用已记录的 `709218d` 1M 运行，不用本次 10k 外推。

