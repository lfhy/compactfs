# FUSE 较低后台窗口筛选（2026-11-16）

此前只测过将 `MountOptions.MaxBackground` 从主线默认 128 提高到 1024。本轮检查相反方向，将默认候选降为 64，试图减少 profile 中的调度和排队开销。该参数只改变 FUSE 请求准入窗口，不改变 metadata、缓存租约或持久化确认边界。

## 真实回归

报告为 [`/data1/cpfs-maxbg64-ab-20261116/report.json`](/data1/cpfs-maxbg64-ab-20261116/report.json)。base 使用当前主线，candidate 只把默认窗口改为 64；两侧独立 `/data1` raw/local 卷，100,000 个空文件、单目录、`--kernel-metadata-cache=false`，每次重新挂载，6 轮交错，每次遍历 3 遍，所有项目和错误计数通过。

| 工作负载 | base 中位项/s | candidate 中位项/s | 变化 | candidate 胜出 |
| --- | ---: | ---: | ---: | ---: |
| `readdir` | 500,636 | 501,812 | +0.23% | 4/6 |
| `readdir-stat` | 410,014 | 408,851 | -0.28% | 1/6 |

一个名字遍历的微小正值没有在带属性遍历中复现，候选已撤回，默认窗口保持 128。该结果不足以支持通过请求限流解决 Go 调度热点。
