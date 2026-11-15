# FUSE 目录句柄表无锁读取筛选（2026-11-16）

本轮检查 `export/fuse/raw.go` 的目录句柄表。`OpenDir` 和 `ReleaseDir` 才会修改 `dirs`，而每个 `READDIR`/`READDIRPLUS` 请求都会在 `rawFileSystem.mu` 下读取一次。候选用不可变原子快照承载句柄表：低频的打开/释放复制小表并发布新快照，读请求直接加载快照；测试代码的直接表注入保留互斥锁回退。该方案没有改变目录句柄关闭、FUSE NodeID、lookup 引用或 FORGET 记账。

候选通过 `export/fuse` 普通测试、`CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse`，并用同一 `/data1/cpfs-known-parent-bench-20261115/baseline-volume`、100,000 项目录、raw/4 MiB/local worker、`kernel-metadata-cache=false` 做六轮 fresh 交错 A/B。每格执行两遍完整目录校验，错误和返回项数均为零。原始收据为 [`/data1/cpfs-dirtable-ab-20261116/report.json`](/data1/cpfs-dirtable-ab-20261116/report.json)；基线和候选二进制分别为 `/data1/cpfs-dirtable-base.bin`、`/data1/cpfs-dirtable-candidate.bin`。

| 工作负载 | 候选配对中位数 | 胜出轮数 |
| --- | ---: | ---: |
| `readdir` | **−1.93%** | 2/6 |
| `readdir-stat` | **−0.96%** | 2/6 |

无锁快照的复制成本和原子加载成本超过了省下的短互斥区，候选已撤回，主线继续使用简单的互斥保护句柄表。该方向没有提交源码；生产 `/cpfs` 挂载未触碰。当前独占热测的 `readdir-stat` 差距仍位于内核 FUSE VFS 属性路径，不能通过这个用户态句柄表优化消除。
