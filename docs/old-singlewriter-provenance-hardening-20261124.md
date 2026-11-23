# 旧/当前单 Writer 对比工具的 provenance 加固（2026-11-24）

## 结果

`compare-old-singlewriter.py` 现在为新的正式运行发布并绑定：

- 纳秒 UTC 开始/结束时间；
- 运行中的 coordinator 文件 SHA-256、绝对 cwd 和 `argv`；
- current 侧实际客户端 ELF 的不可覆盖保留副本及 SHA-256。

`verify-old-singlewriter-formal.py` 现在会解析并核对 coordinator `argv` 与最终
report 的 legacy/current source、work root、output、rounds/scales、payload/append
大小、verify interval、GOMAXPROCS、GOGC 和固定 legacy commit。两者还验证
coordinator 文件与固定 current source 的 tracked blob 一致。verifier 对历史
整秒 producer 继续保留量化降级，不会把新口径倒填到旧 report。

## 安全与兼容边界

- coordinator 副本只使用 `O_NOFOLLOW`、独占临时文件、同目录 hard-link 发布和
  目录 `fsync`，目标已存在时拒绝覆盖。
- argv 绑定的是生产者报告与最终 report 的一致性，不是独立 kernel 进程审计；
  这不改变 old/current 两侧客户端和 RPC 路径本质不同的边界。
- 这项改动只服务未来正式重跑，不把历史 3×3 的 `INCOMPLETE` 升级为 PASS，也不
  改变 producer 的 workload、持久化边界或任何原始 artifact。

## 回归

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/compare-old-singlewriter_test.py
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-old-singlewriter-formal_test.py
git diff --check
```

结果分别为 `Ran 41 tests ... OK`、`Ran 58 tests ... OK` 和通过。测试使用临时目录
和合成 raw/report；没有启动集群，也没有生成新的性能数字。
