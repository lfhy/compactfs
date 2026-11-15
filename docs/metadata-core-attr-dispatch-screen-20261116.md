# core `Attr` 分派筛选（2026-11-16）

本轮检查 FUSE `GetAttr` 经过 `fs/core.FileSystem.Attr` 后的闭文件 regular inode 路径。候选在 `GetChunk` 后直接返回属性，条件为无 staging、regular file 且全局无打开句柄；这与后续 `currentAttr` 的原返回分支等价，没有改变写回、句柄或属性一致性边界。

候选通过 core/export focused 测试，并在同一 `/data1` 100,000 项 raw/local 卷、`kernel-metadata-cache=false` 下完成六轮 A/B。收据为 [`/data1/cpfs-attr-ab-20261116/report.json`](/data1/cpfs-attr-ab-20261116/report.json)，P1/P16 各 6 轮、每项 200,000 次、错误为零：P1 中位 **−0.46%**（3/6 胜），P16 中位 **+2.22%**（3/6 胜）。结果未形成稳定收益，候选已撤回，主线继续走统一 `currentAttr` 分派。
