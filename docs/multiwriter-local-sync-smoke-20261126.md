# 2026-11-26 Multi-Writer smoke after Local directory-sync barrier

`83d1415` 的 clean binary 在 `/srv/compactfs-xfs/disk4` 隔离目录完成一轮完整
同宿主 loopback smoke：33 stages、`success=true`、0 failures；runner 清理后
`still_running_owned=[]`（owned 248、startup 8、writer 236）。本轮没有访问或修改
`/data1`，无关的 `datanext` 活动进程未停止。

- report: `/srv/compactfs-xfs/disk4/cpfs-local-sync-smoke-20261126.json`
  (`4d2673730c2695170ff193f0808cf66af0ba33fc5492baa3d50954ef7eb89eb1`)
- summary: `/srv/compactfs-xfs/disk4/cpfs-local-sync-smoke-20261126-summary.json`
  (`9994049310f30c3e23f27581b94ed41a528c621e1ce69d033adc10ddeaf3cb8d`)
- raw work root: `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-4501zydi`
- binary SHA-256: `fa4376aedd7a0b8e85960198c63541e60bc5f0bf41351720e5cb7927186bbf4f`

主要 stage wall time：seed-smoke-meta 2.370s、seed-smoke-data 13.098s、read-c1
4.870s、read-c2 3.018s、randomwrite-c2 11.911s、write-c1 15.034s、write-c2
13.332s、append-c1 13.731s、append-c2 14.182s。数据验证、CAS 单赢家、快照和
owned cleanup 均完成。

这是一轮绑定 `83d1415` 的同机正确性/无回归样本；它没有 clean before/after
同参数资格矩阵，不能解释为端到端吞吐提升，也不覆盖跨物理机网络、物理掉电或
生产性能资格。目录 syscall 局部 A/B 见 [Local hot path](local-directory-sync-hotpath-20261126.md)。
