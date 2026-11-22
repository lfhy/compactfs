# `/data1` 第五轮可恢复清理（2026-11-23d）

日期：2026-11-23。操作发生在提交 `5a3d74c` 的干净工作树之外，只移动
`/data1` 上已由只读盘点确认属于旧 CompactFS 生成的 cache/backend payload；
没有修改产品源码、卷格式或证据 JSON。

原始只读盘点和 SHA 清单位于：

- `/srv/compactfs-xfs/disk4/cpfs-data1-inventory-20261123b.md`
- `/srv/compactfs-xfs/disk4/cpfs-data1-inventory-20261123b-safe.json`
- `/srv/compactfs-xfs/disk4/cpfs-data1-inventory-20261123b.sha256`

## 操作

将下列 8 个叶目录移动到
`/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123d-1795382577/files/`
下，并保留原绝对路径目录结构：

| 原路径 |
|---|
| `/data1/fpga-compression-optimize-20261031-235541/compactfs-writeback-recovery-y9nz7633/cache` |
| `/data1/fpga-compression-optimize-20261031-235541/compactfs-writeback-recovery-y9nz7633/backend` |
| `/data1/fpga-sixgb-20261101-133035/compactfs-fpga-wmyqh6z2/r1-cores4-fe31til3/cache` |
| `/data1/fpga-sixgb-20261101-133035/compactfs-fpga-wmyqh6z2/r1-cores4-fe31til3/backend` |
| `/data1/fpga-minlz-20261101-ivc6h9nl/fuse-125/fuse-write/cache` |
| `/data1/fpga-minlz-20261101-ivc6h9nl/fuse-125/fuse-write/backend` |
| `/data1/fpga-minlz-20261101-ivc6h9nl/fuse-250/fuse-write/cache` |
| `/data1/fpga-minlz-20261101-ivc6h9nl/fuse-250/fuse-write/backend` |

父目录中的 `results.json`、`metadata.log`、FIO/read/write JSON 和目录结构均保留。
`datanext2-s3-2t-20261118`、`tiered-vgpu`、models、AI、media-gateway、
jcache、xfstests、FPGA 源码/bitstream/报告以及所有其他 `NEEDS-REVIEW` 路径未触碰。

## 校验与容量

- 移动前 14,088 个普通文件、10,349 个目录、0 个符号链接。
- 归档后 14,088 个普通文件、10,361 个目录；多出的 12 个目录是目标映射的
  中间父目录。
- 逻辑文件字节 `42,567,997,235`；盘点按组去重的 allocated 估计为
  `42,320,044,032` 字节。
- 14,088 个源文件和归档文件分别生成 `sha256sum` 清单，两者逐字相同；
  `sha256-diff.txt` 为空，清单自身 SHA-256 为
  `0732344a2e9704cf9d69423845faba579ebe3b94aa8df46193e5982530df3980`。
- `df -B1 /data1` used：`2,412,738,011,136 -> 2,370,395,283,456` 字节；
  available：`1,426,142,384,128 -> 1,468,485,111,808` 字节；used inode：
  `9,013,679 -> 8,989,306`。
- 移动用 `mv` 逐叶完成。字节内容完整，但 Minlz 两组原有的跨叶硬链接身份
  没有保留；归档可能比原组去重分配多占物理块。该限制已写入归档 README
  和 `summary.json`。
- 归档 README、summary、源路径清单、树快照、源/归档文件 SHA 清单均有
  `manifest.sha256`，`sha256sum -c` 全部通过。

恢复必须停写、使用显式空目标，并先按 `source-files.sha256` 复核；不要覆盖
非空目录。完整恢复命令和限制见
`/srv/compactfs-xfs/disk4/cpfs-evidence-archive/data1-cleanup-20261123d-1795382577/README.md`。

这不是物理删除：42.3 GB 仍占用 disk4。若需真正回收，须另行确认后删除归档。
本次只读盘点没有发现 `/data1` 上被删除但仍由 fd/mmap 持有的隐藏大文件；约
2.2 TB 主体仍是活动 `datanext2` 与 `tiered-vgpu`，不能当作测试垃圾清理。
