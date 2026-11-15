# 空一致性缓存 wrapper 快路径筛选

候选在 `metadataCache == nil` 时让 FUSE mutation wrapper 直接调用底层 bridge，绕过空指针 fence 方法和 `defer`。带独占元数据缓存的挂载仍保留完整 begin/end、属性版本和失败门禁。

受控报告为 [`/data1/cpfs-mutation-nil-controlled-ab-p1-base-20261116/report.json`](/data1/cpfs-mutation-nil-controlled-ab-p1-base-20261116/report.json) 至 p3 的对应文件；三轮均无错误且退出正常，base 二进制 SHA-256 为 `fc1435c6ae64dfed606ed1712f548933f775365e4116afdaa0fbf50562c9d90b`，candidate 为 `5175167a657c08c834e2427b826b7e4dbf8a51835370e5cf4395bd1101b3cccf`。

| 操作 | P1 配对中位 | P16 配对中位 |
| --- | ---: | ---: |
| create | −0.77% | 0.00% |
| unlink | −1.78% | +2.53% |
| rename | −0.29% | +8.32% |

只有高并发 rename 显示稳定方向，跨操作收益不足，因此主线保留原一致性 wrapper；不会因局部空路径微基准或单一工作负载改变确认边界。
