# FUSE 后台请求窗口筛选（2026-11-16）

本轮筛选将默认 `MountOptions.MaxBackground` 从 128 提高到 1024，试图扩大内核并发 metadata 请求窗口。该参数只改变排队上限，不改变 FUSE lookup、属性租约或提交确认边界。

同一 `/data1` 100,000 项 raw/local 卷、`kernel-metadata-cache=false` 完成四轮 fresh 交错 A/B，报告为 [`/data1/cpfs-bg-ab-20261116/report.json`](/data1/cpfs-bg-ab-20261116/report.json)，每项完整返回且错误为零：并发 16 随机 `stat` 中位 **−3.64%**（1/4 胜），P1 `readdir-stat` 中位 **+2.74%**（3/4 胜）。窗口扩大没有形成跨负载收益，候选已撤回，主线保持 128。
