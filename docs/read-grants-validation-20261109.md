# CDC 读取计划批量签票

本页保留当时源码快照的包名、版本和测量记录；下方当前复现命令与源码导航已按现有目录调整。

2026-11-09 对同一个 128 叶子、RF3 读取计划比较两种协商格式。旧格式逐叶子、逐副本向 Auth 签票，共 384 次；`grant_format=2` 按 Data 节点和 storage incarnation 合并，每张票最多 256 个精确对象，本例只需 3 次。写入仍按原来的 upload/attempt 范围授权。

凭据在响应字典中只传一次，叶子引用字典项，避免批量票据重复内嵌造成响应体平方增长。旧客户端不请求新格式，新客户端也接受旧服务端的 inline 响应；未知格式和字典引用显式拒绝。

| 128 叶子、RF3，单计划并发 | 旧格式 | 批量格式 |
| --- | ---: | ---: |
| Auth Issue 次数 | 384 | 3 |
| 控制响应字节 | 543,515 | 214,860–214,877 |
| 计划完成时间 | 418.8–420.3 ms | 8.0–8.4 ms |

这里对每次 Issue 注入固定 **1 ms 人工延迟**，使用真实 HMAC 签票、热 bbolt placement 和 JSON 编码；每例 3 次迭代、重复 3 轮。叶子原文只有 18 字节，不传输文件数据、不包含 fsync，也不代表跨物理机文件吞吐。CPU 为 Xeon Gold 6336Y，Go 1.26.0，纯 Go，无 FPGA。源码基于 `e0455f1` 加当时批量签票工作树；完整条件和原始样本见[JSON](read-grants-validation-20261109.json)。

回归覆盖 128 叶子的真实认证 WebSocket 响应、逐对象验票、跨空间和未授权对象拒绝、256 对象分页、Auth 中途失败不发布半计划，以及新旧请求/响应组合。正常测试、相关 race 和 vet 均通过。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' \
  -bench '^BenchmarkDirectReadPlanIssuerRTT$' -benchtime=3x -count=3 -benchmem
```
