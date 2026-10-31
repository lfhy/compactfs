# 持续性能优化记录

用户于 2026-10-31 授权设置 goal 并持续优化。起点 `51d5aae`，保留 pure Go、独立算法 worker、本地 fsync 可恢复、去重、配额及异步提交语义；分步 commit，不 push。全局 GOPROXY 保持 `https://goproxy.cn`，不创建 `/root/go.work`。

本轮原始证据位于 `/data1/compactfs-optimize-20261031-yo_olxa2`，包含基线及各阶段二进制、命令、fio CRC、mdtest、CPU/RSS 和 profile。完整结果、条件与限制见[本轮报告](benchmark-optimization-20261031.md)及[JSON](benchmark-optimization-20261031.json)。

## 已保留

| 候选 | 实现与验证结果 | commit |
| --- | --- | --- |
| 共享 FD 解压 | 只读输入 + 每次重试独立 memfd、封印和长度/CRC 校验；CPU gzip 空 SSD 缓存读约 1794 → 2742 MiB/s | `3947e6f` |
| 有界异步 raw 回填 | 8 个 chunk 的 clean 回填上限、脏写优先、满队列跳过；第三次完整读约 6.4–6.6 GiB/s | `73a22c7` |
| 元数据删除 | 已知 manifest 直接删除索引，避免全局扫描；mdtest 10000 文件删除 mean 6098 → 16044 ops/s | `a938d3a` |
| 覆盖写旧数据延迟加载 | 完整覆盖不读旧 backend；10 GiB 三轮前台 542 → 3041 MiB/s，完整 backend 排空 528 → 1619 MiB/s | `2710deb` |
| 按 FD 发布本地对象 | 已打开 inode 的直接硬链接，保留源文件/目标目录同步与不支持时的回退 | `05c25dd` |
| 纯 Go gzip 解码器 | 已有依赖，保留标准错误和完整校验；实际 FPGA 数据微基准约 187 → 278 MB/s | `c87bf31` |
| 预取容量约束 | 修复 32 并发时重复解压约 9 倍的缓存抖动；预取最多占用半个窗口 | `f1a6526` |
| 本地 raw backend FD 范围读 | 免整块加载、无额外编码缓存复制，单独范围指标 | `922b64a` |
| 无 raw 写回异步 direct I/O | 关闭 raw 写回缓存也协商异步读取；raw backend 约 2.1 → 6.5 GiB/s，新增写入也完整验证 | `d4ca791` |
| 缩小 FPGA 发送环 | 4 × 1 MiB H2C，保留 32 KiB C2H；三轮纯内存压缩中位数 352 → 449 MiB/s，随后验证 10 GiB 完整链路 | `345d7a4` |
| clean 回填强杀恢复 | 回填进行中 SIGKILL，确认没有 dirty 元数据，重挂完整读取和队列验证 | `c671e27` |
| 有界标准 gzip 编码器复用 | 最多 4 个空闲实例、输出及错误状态解除、失败后恢复和级别更改互通；保留标准编码的数据读取效率 | `ff153fb`、`bd52df0` |

## 未保留

- 共享目录创建/同步状态：两组测试，一组固定 NUMA CPU 和 GOMAXPROCS=16，三轮中位数收益约 0.36%，有波动。`7814cb3` 已通过 `6b707d0` 回退。
- 解码器 reset 池：约 0%–1% 差别，未增加池与所有权复杂度。
- 64 相对 32 读取并发：约 2328 / 2329 MiB/s，资源增多，默认不提高。
- 512 / 256 KiB MaxWrite：缓存热读比 1 MiB 更慢；旧版 backend 读取的局部收益已由异步 direct I/O 修复解决。
- 显式大页建议：主机 THP 已是 always，没有重复设置。
- 更换 CPU gzip 编码实现：实际 4 MiB / 50% 数据微基准约 601 → 1575 MB/s，worker CPU 用时约减少一半，但三轮文件写入无稳定提升，新编码对象的空缓存读取慢约 7%。`97a4585` 的替换已在 `bd52df0` 中撤回，保留标准库编码与有界复用；不以单项微基准替代文件系统表现。

## profile 与边界

新基线 `profile-cache.py`：10 GiB none / 50% 写入 1698.18 MiB/s，物理写入约输入的 1.009 倍。8 秒 FUSE profile 采到 6.41 CPU 秒，系统调用 61.15%、XXH3 17.94%、memmove 14.20%；这些是 CPU 采样占比，不是墙钟耗时。后续写入仍主要受持久化系统调用、FUSE 缓冲复制和哈希影响，没有取得与读取相同幅度的稳定提升。

本轮按“候选有实测、无稳定收益即回退；剩余方向涉及硬件/固件或架构重写”收敛。仍可能有进一步收益，但需要单独设计 FD/mmap 解压缓存租约、分段追加缓存及 GC/崩溃恢复，或 SDK/FPGA DMA 生命周期；不以删除 fsync、放宽校验、无限积压来冒充优化。

完成条件包括最终合并版的 nocgo 全量测试、vet、关键包 race，10 GiB CPU/FPGA/none fio CRC、关闭 raw 写回及完全关闭缓存的新写入、raw 回填、CPU/FPGA 强杀恢复，更新报告和本机静态二进制。`--writeback=false` 仅关闭 raw 缓存，完全关闭还需 `--cache=`；两种口径在报告里分别记录。具体执行记录以报告为准。
