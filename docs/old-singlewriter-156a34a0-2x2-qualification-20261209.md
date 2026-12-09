# 当前 HEAD old/current 2×(1,000/10,000) 对比（`156a34a0`，2026-12-09）

本轮把正式旧/新对比绑定到五条线复核时的 current HEAD `156a34a0`（工作树 clean，
detached）。声明并实际运行 2 轮 × 1,000、10,000；`rounds`/`scales` 与报告完全一致，
没有为了凑 PASS 改配置，也没有把 3 轮或 100k 写进声明。协调器与产品源码未改动。

## 1. 轮次与计数口径

按用户确认的“每个独立基准矩阵最多 1,000,000 个文件对象/操作记录（累计）”：

- 3 轮 × (1k,10k)：逻辑操作 965,097 + leader create Authority/Raft 44,000×1.5 =
  保守下限 **1,031,097**，`status=known_exceeds_limit`；
- 2 轮 × (1k,10k)：逻辑操作 643,398 + 44,000 = 下限 **687,398**，
  `status=not_proven`（低于上限，但未计副本、native KV、backend 文件与工件）。

所以 2 轮是当前上限下可合法声明的最大矩阵。`file_record_floor` 明确保留
`not_proven`，没有被当作完整预算或执行资格。

## 2. 两侧身份与运行环境

| 项 | 值 |
| --- | --- |
| legacy | `f761ef6e81df0251e7d88975bea052b35d62916c`，tree `12c5a669cb345c45d94996a6805a4b35e434297f`，clean detached |
| current | `156a34a0aecc3fb25e373924b024232f29d69c5f`，tree `cf749f856a559b21e84f5a2d0b5fc37248b5a81c`，clean detached |
| current product ELF SHA-256 | `3c30ec536c209f604249b233af324582b4b4f3592b8303aa08f26c4b3a2d661a` |
| current client ELF SHA-256 | `d4a861c97d1aec8dd0af144fb704e52f062ea9fc13e0ea380d7e3b3a03f7ebcd` |
| legacy helper | 链接注入 `f761ef6e…/12c5a669…/adf8b7a5…` provenance，ELF SHA-256 `a8bd54580fef4550…` |
| 运行根 | `/srv/compactfs-xfs/disk4/oldcmp-156a34a0-3x2`（未使用 `/data1`） |
| 报告 | 同目录 `report-2x2.json`，SHA-256 `61c44232dceedbdfbf5270aa8cfa85e9333dbd89515546dec1283ea136cd89d1` |
| wall time | 1,958.739 s（2026-12-09T13:30:06Z → 14:02:45Z） |
| CPU / Go | Xeon Gold 6336Y，go1.26.0，GOMAXPROCS=2，GOGC=200 |
| 网络 | current 走 loopback TCP；legacy 无网络数据路径 |

current 为三 Meta weighted Raft + 三 RF3 Data 的真实多进程集群、单 SDK writer、
raw codec、1 MiB chunk、`sync=backend`、无写回缓存；legacy 为单进程 native Afero +
`WithSyncBackend(true)`。两侧 client、RPC 粒度和确认边界不同，ratio 只描述当前形态，
不是同协议提速或纯分布式开销归因。

## 3. 结果（paired median，ops/s）

| 操作 | 1k current | 1k legacy | 1k ratio | 10k current | 10k legacy | 10k ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| create | 450.3 | 8,546.2 | 0.0527 | 462.2 | 7,790.3 | 0.0593 |
| write | 114.7 | 1,156.9 | 0.0992 | 113.5 | 1,232.2 | 0.0921 |
| append | 68.5 | 1,080.7 | 0.0633 | 65.2 | 1,085.6 | 0.0600 |
| random_write | 101.0 | 1,116.0 | 0.0905 | 98.4 | 1,112.7 | 0.0885 |
| random_read | 287.9 | 35,708.0 | 0.0081 | 290.9 | 29,074.7 | 0.0100 |
| stat | 1,137.2 | 907,400.7 | 0.0013 | 1,145.8 | 879,223.8 | 0.0013 |
| list | 69,187.8 | 3,494,467.7 | 0.0198 | 80,365.5 | 2,825,675.1 | 0.0284 |
| open | 649.0 | 326,118.5 | 0.0020 | 665.7 | 307,985.7 | 0.0022 |
| sync | 532.6 | 190,938.5 | 0.0028 | 477.8 | 186,519.8 | 0.0026 |
| rename | 446.2 | 354,222.1 | 0.0013 | 451.8 | 230,578.5 | 0.0020 |
| delete | 454.2 | 327,501.2 | 0.0014 | 474.2 | 396,048.7 | 0.0012 |

10,000 规模 current 写路径与 2026-12-07 `d06f8e03` 资格运行一致（write
117.34→113.5、append 70.71→65.2、random_read 295.1→290.9），说明此后合入的
create-with-lease cleanup、deferred-grant、fused-release 等改动没有改变单 writer
产品路径的确认成本量级；差异在同一宿主背景负载波动范围内，不做逐项提速归因。

## 4. 正确性与工件

`report-2x2.json` 的 10 项 correctness 全部为真：

- 每个 legacy/current 子报告 `success=true`；
- 每轮每个 scale 两侧各一次，且每轮包含全部 11 个 action 的唯一 c=1 stage；
- random-read 全量字节比较、write/append 抽样校验通过；
- 两侧 operation/success/payload 计数等于声明 scale，list 条目等于 scale；
- current product 与 client ELF 在所有轮次各只有一份 SHA-256；
- legacy helper ELF/链接 provenance 保持单本身份；
- 每轮 legacy 卷和 current 集群根都是新建；
- 执行前两侧 source commit/tree 均 clean。

`success=true`、`errors=[]`，22 个 stage 无失败。原始日志、两侧 detached worktree、
每轮 fresh cluster/volume 和报告保留在 disk4 隔离根；仓库只提交本记录。

## 5. 边界

- 同宿主 loopback、单 writer、adapter-normalized；不是跨物理机、物理掉电或正式性能资格。
- 宿主机仍有 `/data1` 活负载，绝对吞吐受共享主机背景负载影响；未 drop page cache。
- legacy 与 current 的协议、client 和确认边界不同，ratio 不是“分布式开销”的纯归因。
- 不覆盖 RAID/EC、在线重建、多 writer 扩展性、24h retention；这些状态不变。
- 百万级文件数量正式资格仍只引用已记录的 `709218d` 1M 运行，不用本次 10k 外推。
- 本轮产品源码 `156a34a0` 之后只有测试/文档提交（`52b637ea`、`ce8f7aac`），
  产品二进制身份以报告中的 `3c30ec53…` 为准。

