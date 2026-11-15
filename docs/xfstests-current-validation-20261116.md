# 当前 FUSE generic xfstests 验证

2026-11-16 在 Linux 6.12、当前主线挂载 helper 上分别使用 bbolt、native 和 Pebble 元数据引擎执行了项目维护的 27 项 generic 元数据范围。每个用例使用独立的 `/data1` 测试卷、FUSE 挂载和 runner 清理证据，挂载参数为 `rw,nosuid,noatime`，设备用例显式启用 `--allow-dev`。

三个引擎的最终结果均为 **27 PASS、0 FAIL、0 NOTRUN、0 HARNESS_ERROR**。bbolt 的 26 项批量报告保存在 [`/data1/cpfs-xfstests-current-20261116-r2/cpfs-xfstests-p42e2x36/report.json`](/data1/cpfs-xfstests-current-20261116-r2/cpfs-xfstests-p42e2x36/report.json)，其中 `generic/423` 首次因 runner 路径过长使 AF_UNIX 地址超过 Linux 108 字节限制；将该单项移到短根目录 `/data1/cpfs423` 后独立报告为 [`/data1/cpfs423/cpfs-xfstests-bt20hnwe/report.json`](/data1/cpfs423/cpfs-xfstests-bt20hnwe/report.json) 并通过。`generic/002` 在清理残留测试 FUSE 挂载后移到短根目录 `/data1/cpfs002` 重跑并通过，报告为 [`/data1/cpfs002/cpfs-xfstests-jt5vixht/report.json`](/data1/cpfs002/cpfs-xfstests-jt5vixht/report.json)。native 全部 27 项报告为 [`/data1/cpfsnative/cpfs-xfstests-1jrnve_c/report.json`](/data1/cpfsnative/cpfs-xfstests-1jrnve_c/report.json)，Pebble 全部 27 项报告为 [`/data1/cpfspebble/cpfs-xfstests-rto5_e71/report.json`](/data1/cpfspebble/cpfs-xfstests-rto5_e71/report.json)。

本轮先清理了两个明确属于旧测试的 `fuse.rawBridge` 挂载；生产 `/cpfs` 和其他非 compactfs 挂载未触碰。此前 `generic/002` 的 `df -T` 卡住属于该残留环境问题，不能计入产品 FAIL。结果覆盖的是维护范围，不等于上游完整 suite 或所有文件系统能力已经认证；后续扩大范围仍需保持短路径和残留挂载检查。
