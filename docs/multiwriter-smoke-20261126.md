# 2026-11-26 Multi-Writer smoke after hot-path changes

`815dde1` 的 clean binary 在 `/srv/compactfs-xfs/disk4` 隔离目录完成了一轮同宿主
loopback smoke。命令使用 `scripts/benchmark-multiwriter.py --profile smoke`，共 33
个 stage，`success=true`、0 failures；runner 清理后
`still_running_owned=[]`（owned 248、startup 8、writer 236）。本轮未启用 pprof，
没有访问或修改 `/data1`。

报告与摘要保留在隔离盘：

- report: `/srv/compactfs-xfs/disk4/cpfs-apply-replication-smoke-20261126.json`
  (`8b55a58cd9cc9f60c6579ca620d971522de9da997489a0187bb87d02c018457b`)
- summary: `/srv/compactfs-xfs/disk4/cpfs-apply-replication-smoke-20261126-summary.json`
  (`b25b5fdf75a2d82a2412cb59a787198c6ecf7ffc69235c2b0367939a0c13ba34`)
- raw work root: `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-rjg3b8ku`
- binary SHA-256: `b1159f58a9946bd08b37e8c8162c2cfe2d34c850d8a7a3f8b59aac5563cacdb9`

观察到的主要 stage wall time 为：seed-smoke-meta 2.368s（1000 entries）、
seed-smoke-data 12.883s（1000 × 65536 B）、read-c1 4.920s、read-c2 3.018s、
randomwrite-c2 11.830s、write-c1 14.883s、write-c2 13.382s、append-c1 13.882s、
append-c2 14.133s。该数据只用于当前提交的正确性和无回归记录；它是单宿主
loopback、一轮、共享宿主的诊断样本，没有同参数 clean before/after 对照，因此
不构成正式吞吐、跨物理机、掉电或生产性能资格。`datanext` 等无关活动进程未被
停止或修改。
