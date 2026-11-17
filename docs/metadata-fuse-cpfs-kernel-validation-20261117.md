# 可选 cpfs FUSE 内核传输验证

本记录验证 `cpfs` 作为可选 FUSE 字符设备传输时，不影响默认的标准 FUSE。测试没有改动仓库外的生产挂载；模块源码和构建产物均位于 `/data1` 临时目录。

## 构建与并存

- 内核：`6.12.0-211.73.1.el10_2.x86_64`，构建使用对应 `/usr/src/kernels`，`make -j1` 成功。
- 模块：`/data1/compactfs-cpfs-kernel-build-20261117/module/cpfs.ko`，SHA-256 `4c3c101a7b32f02e7f84ff9aa34527a98ab10e8e2908d44ac4095dcb906d653b`。
- `modinfo` 名称和别名为 `cpfs`、`devname:cpfs`、`fs-cpfs`、`fs-cpfsblk`、`fs-cpfsctl`；`insmod` 成功。
- 加载后 `/proc/modules` 同时包含 `cpfs` 和系统 `fuse`；`/dev/cpfs` 与 `/dev/fuse` 同时存在，标准 FUSE 设备未被替换。

## 实际挂载与语义

使用当前二进制创建无压缩、无缓存、无写回的独立卷，指定 `--fuse-kernel=cpfs` 后，挂载信息为 `SOURCE=compactfs FSTYPE=cpfs`。在挂载点上实际完成了文件创建、写入、目录创建、重命名、读取、删除和目录删除；随后用 `fusermount3 -u` 卸载成功。标准 `--fuse-kernel=fuse` 也在同一环境成功挂载和卸载。

实现只替换 direct mount 的设备路径和 filesystem type：默认仍使用 `/dev/fuse` 与 `fuse.<Name>`，自定义设备/type 必须显式 direct mount。FUSE wire、core 元数据语义和同步确认边界没有变化；FUSE、Afero、NBD 仍复用 `fs/core`。

## 粗略传输对照

同一 `/data1` XFS、同一无写回配置下，独立卷各执行 CREATE、RENAME、UNLINK，单线程和 16 并发各 3000（并发总计 48000）操作。一次粗略结果如下，不能作为稳定性能结论：

| 操作 | cpfs 1 worker | fuse 1 worker | cpfs 16 workers | fuse 16 workers |
| --- | ---: | ---: | ---: | ---: |
| CREATE | 13,938/s | 11,844/s | 30,083/s | 34,221/s |
| RENAME | 11,124/s | 14,871/s | 23,667/s | 23,277/s |
| UNLINK | 20,143/s | 24,231/s | 31,686/s | 31,771/s |

该模块当前是独立命名的 FUSE 内核副本，没有宣称减少协议或获得 XFS 性能；后续若要优化，必须在相同挂载、缓存、确认边界下做交错多轮基准。验证结束后已卸载测试卷并移除 `cpfs` 模块，系统标准 `fuse` 保留。
