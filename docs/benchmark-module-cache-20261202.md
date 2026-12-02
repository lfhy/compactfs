# Benchmark 模块缓存隔离修复（2026-12-02）

`benchmark-multiwriter.py` 为保证 HOME/GOCACHE 隔离，把子进程 `HOME` 指向本次工作目录。此前没有传递父进程的 `GOMODCACHE`，Go 因而在空 HOME 下重新下载 `klauspost/compress` 等依赖；最新失败目录 `cpfs-multiwriter-benchmark-2xf_jdri` 在进入产品集群前终止，不能作为性能结果。

现在 runner 在替换 HOME 前解析父环境已有的 `GOMODCACHE`（显式环境变量优先，否则执行一次 `go env GOMODCACHE`），只在目录存在时复用。HOME、GOCACHE、工作目录、数据和进程仍保持本次运行的隔离；模块缓存只用于读取已有依赖。环境报告增加 `gomodcache`，便于审计。

`scripts/benchmark-multiwriter_test.py` 新增真实构造 runner 的回归，断言子环境保留父模块缓存且 HOME 已隔离。该修复不改变 workload、轮次、文件数、Sync、RF3、quorum 或 PASS 口径，也不把 dirty-source 诊断升级为资格结果。
