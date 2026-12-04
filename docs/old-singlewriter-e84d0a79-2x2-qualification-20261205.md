# 当前 HEAD old/current 2×(1,000/10,000) 对比（2026-12-05）

本轮按每个独立矩阵最多 1,000,000 个文件对象/操作记录的口径，声明并实际运行了 2 轮 × 1,000、10,000；脚本保守下限为 687,398（逻辑操作 643,398 + leader create Authority/Raft 记录 44,000），低于上限但仍明确标为 `not_proven`，因为它不含副本、native、backend 和工件记录。默认脚本的 3×(1k,10k,100k) 保持不变，历史累计账本不改。

两侧均为 clean detached checkout。legacy 是 `f761ef6e81df0251e7d88975bea052b35d62916c`（tree `12c5a669cb345c45d94996a6805a4b35e434297f`），current 是本次 HEAD `e84d0a79bbe9baf7a30fb1958925005779bc765a`（tree `68d464c68906b43765b48c07fc154a80eb6b0853`）。运行根为 `/srv/compactfs-xfs/disk4/cpfs-oldcmp-e84d0a79-2x2/work/cpfs-oldcmp-oz54loy2`，没有使用 `/data1`。总 wall time 为 1,308.593s，四个 current stage 与四个 legacy stage 均 `success=true`、零失败；producer 报告 SHA-256 为 `47e9fe0a7edec85580f5d4bb38a3c3a197d4f480a6a3d26ca634a0a7c143b39d`，独立 verifier 输出 SHA-256 为 `06b8ecdf1da03f1ed0843999ac2e9adbda4ae28b6bdecb98624b9c512774eb90`，verifier `status=pass`。

四次 current/legacy 中位数（ops/s）如下，数值来自 raw stage，不能外推跨机、掉电或多 writer 扩展性：

| 操作 | current | legacy | current/legacy |
| --- | ---: | ---: | ---: |
| write | 180.169 | 2,320.931 | 0.07764 |
| append | 102.681 | 1,839.832 | 0.05581 |
| random_read | 420.565 | 73,858.366 | 0.00569 |
| random_write | 153.344 | 1,897.335 | 0.08085 |
| stat | 1,886.655 | 922,768.040 | 0.00204 |
| list | 86,466.299 | 3,527,081.788 | 0.02452 |

这轮只绑定同宿主 loopback、单 SDK writer、三 Meta/三 RF3 Data 与各自确认边界；它证明当前 HEAD 的可复核运行结果和差距，未证明正式性能目标达成，也未关闭 HashiCorp 默认 engine 切换、owner drain/fence、WAL/native materialization、started fenced rollback、在线 RAID/EC、跨物理机或物理掉电。

原始报告和 verifier 输出保留在上述 disk4 隔离根；本仓库只提交本记录，不提交运行数据、二进制或临时目录。
