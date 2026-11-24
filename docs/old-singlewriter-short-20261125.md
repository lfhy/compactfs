# Old single-writer / current c=1 短矩阵

日期：2026-11-25。以当前提交 `9694af83152def700a449be686ef9e93a5a18d50`
（tree `e360e06edbb4d4336464be402990dbfa5d97fbcb`）运行参数化的 2 轮 ×
`n={1000,10000}` 对比。legacy 是精确 `f761ef6e81df0251e7d88975bea052b35d62916c`
的 Native Afero/bbolt/Local 单进程；current 是三 Meta、三 RF3 Data、一个 SDK writer
的分布式产品。两边都使用 4 KiB write payload、1 KiB append payload；current 每次操作
仍等待既有 backend/RF3/Authority 确认边界。

原始报告：
`/srv/compactfs-xfs/disk4/cpfs-oldcurrent-9694af8-2x1k10k-cache.json`，SHA-256
`0df0c568254843ddc75efa3a24af40a45a824a72d3cdfc81a77ccf5daa7c7045`。
工作目录、二进制和每阶段 raw 报告均在 disk4；报告 `status=pass`、`success=true`、
`errors=[]`，总耗时 1943.9s，4 个 legacy/current 配对全部成功且清理完成。

中位吞吐（ops/s；list 为 entries/s）如下：

| n | operation | legacy | current | current/legacy |
|---:|---|---:|---:|---:|
| 1,000 | append | 1,828.278 | 69.254 | 0.037879 |
| 10,000 | append | 1,874.060 | 66.483 | 0.035475 |
| 1,000 | random_write | 1,933.591 | 82.641 | 0.042740 |
| 10,000 | random_write | 1,926.188 | 81.427 | 0.042274 |
| 1,000 | write | 2,401.014 | 76.710 | 0.031949 |
| 10,000 | write | 2,245.461 | 75.793 | 0.033754 |
| 1,000 | create | 15,724.095 | 593.326 | 0.037734 |
| 10,000 | create | 14,184.755 | 585.885 | 0.041304 |
| 1,000 | stat | 939,658.779 | 1,383.934 | 0.001473 |
| 10,000 | stat | 902,886.786 | 1,370.057 | 0.001517 |
| 1,000 | list | 3,576,451.786 | 72,322.156 | 0.020222 |
| 10,000 | list | 3,061,371.725 | 74,687.933 | 0.024397 |

current 写类 p50 约 11.9–15.0 ms，元数据读/同步 p50 约 0.7–3.4 ms。current 吞吐在
1k 与 10k 接近，说明本次窗口的主要成本是每操作的同步提交/网络/RF3/Authority 往返，
不是文件数量扫描；任何后续 group commit 或批量化必须保留“确认即持久”边界，不能通过
关闭 Sync、降低副本或减少校验换取数字。

## 资格边界

生产者报告使用了 `--allow-nondetached`，因此 report 的 `current_source.detached=false`。
独立 `verify-old-singlewriter-formal.py` 按当前 HEAD/tree 和完整 run root 校验时明确返回
`status=fail`：`FormalVerificationError: current source must be detached`。这次结果是
绑定当前 HEAD 的真实短矩阵和性能定位证据，不升级验收矩阵第 2/19 项正式资格；要升级，
必须从同一 clean detached current checkout 重跑并让 verifier 通过。它只覆盖同机 loopback，
不覆盖跨物理机、网络分区、物理掉电或完整 3×(1k,10k,100k) 历史矩阵。
