# FUSE 目录 `max_write` 粒度诊断（2026-11-15）

本轮检查把 FUSE 挂载参数 `max_write` 从 1 MiB 方向提高到 4 MiB 是否能扩大首次 `READDIRPLUS` 请求。使用同一已构建的 native/raw 产品二进制、同一 100000 文件卷复制条件和同一 8192 字节 `getdents64` helper，结果没有采用。

| 样本 | helper 秒 | daemon 回调区间总和 | write 包装区间总和 | PLUS 请求 | 请求大小 |
| --- | ---: | ---: | ---: | ---: | --- |
| qualification-v5 | 0.514789298 | 231770834 ns | 9654703 ns | 4168 | 4096 B |
| `--max-write 4194304` | 0.539186446 | 244412304 ns | 9971813 ns | 4168 | 4096 B |

第二次挂载的 mountinfo 仍显示 `max_read=1048576`，每个阶段记录的请求大小也仍为 4096 字节。它没有减少 FUSE 往返，单个资格样本还较慢；两者不是同轮交错正式 AB，因此只作为排除性诊断，不能把差值称为稳定回退或吞吐结论。

完整字段、fresh 重挂和普通关闭均由既有 qualification runner 校验，产品源码、生产挂载和 `/usr/bin/compactfs` 均未修改。原始结果、阶段记录、运行器和 SHA-256 见 [摘要 JSON](metadata-readdir-maxwrite-diagnostic-20261115.json)。

当前瓶颈仍在 4168 次逐页 `READDIRPLUS` 以及每个条目的 go-fuse bridge 查找和 inode 引用登记；继续优化需要改变这条逐项桥接路径并保留一致性门禁，调大 `max_write` 不是有效杠杆。整体目标仍未完成。
