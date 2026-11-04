# bbolt/Pebble 切换、备份与恢复验证

2026-11-04，Linux `/dev/fuse`，本地 `/data1` XFS/NVMe 隔离目录。
生产实现基于 `9dcda7b`；本次补充原生引擎崩溃测试、双引擎内核目录回归及路径校验。
[原始结果](verification-metadata-engines-20261104.json)保留实际路径和命令。
运行目录为 `/data1/compactfs-engine-verification-20261104-ZZijz5`，保留日志、卷、配置与验证脚本。

## 实际挂载与命令

gzip、64 KiB raw 窗口、FastCDC 4/8/32 KiB，256 MiB SSD cache，local fsync。
每次迁移后使用新的 raw/编码缓存目录，关闭解码内存缓存和 raw 读取回填；backend 保持相同。
数据为 2,000 个分层小文件、一个约 16 MiB 文件和一个 128 KiB 随机文件。
在 Pebble 挂载中执行跨目录 rename、unlink 和新建，再做反向迁移和备份。

| 真实挂载阶段 | 引擎 | 校验文件数 | 校验字节数 |
| --- | --- | ---: | ---: |
| 初始写入 | bbolt | 2,002 | 18,087,168 |
| metadata migrate 后修改 | Pebble | 2,002 | 18,181,581 |
| metadata migrate 反向转换 | bbolt | 2,002 | 18,181,581 |
| metadata export/import | Pebble | 2,002 | 18,181,581 |
| Pebble 来源 backup → rebuild | bbolt | 2,002 | 18,181,581 |

每阶段逐文件检查 SHA-256、长度、稳定 inode、权限以及完整目录名称集合。
显式 `compactfs sync` 后排空后台队列，队列错误为 0；format 确认卷 ID、FastCDC 参数与实际引擎。
独立导出镜像的 SHA-256 与 JSON 输出一致，rebuild 同时验证 backend 备份摘要和对象依赖。
所有本次创建的挂载和进程均已退出，数据库和源库保留。
这是功能验证；宿主页缓存未清空，不代表冷 NVMe 读取或吞吐基准。

仓库提供同类可重复验证，始终创建新工作目录，只清理自己创建的进程和挂载：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 scripts/verify-metadata-transfer.py --binary bin/compactfs --root /data1
```

## 生产原生引擎的崩溃恢复

`fs/meta/engine_crash_linux_test.go` 测当前 Namespace/bucket 引擎，区别于 `fs/meta/pebble` 的独立原型。
两种引擎各建 100 万文件，保存 format、inode/目录索引、权限和 chunk 引用。
Pebble 先 Flush，之后 rename/unlink/chunk 变更进入 WAL，再显式 Sync。
父进程在后续不承诺持久的 tail 更新中 SIGKILL，重开检查所有已确认记录、卷 ID、索引一致性及可选尾记录。
两种引擎均通过；完整造数、崩溃及校验耗时分别约 5.92 s、32.12 s，不能当作重开时间或性能对比。
未模拟断电、损坏介质或 fsync I/O 故障。

```bash
COMPACTFS_META_CRASH_FILES=1000000 CGO_ENABLED=0 GOWORK=off \
  go test ./fs/meta -run '^TestNativeEngineCrashRecovery$' -count=1 -v
```

## READDIRPLUS 与边界

两种引擎各实际挂载一个 10,000 项目录，完整遍历六轮，交替预热非连续子集，逐项检查顺序、无重漏。
同时验证 VFS Entry/Attr 缓存命中和 xattr ENOSYS 能力缓存；两个引擎均通过。

```bash
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=0 GOWORK=off \
  go test ./export/fuse -run '^TestMountedDirectoryNoGaps$' -count=1 -v
```

常规及 race 测试还覆盖 FUSE Node/Handle、Afero、blk 的 fixed/FastCDC、raw writeback、backend 同步、
两种引擎互相备份恢复，以及活动进程所有权锁、目标不覆盖、错误输入、资源释放和并发关闭。
auto 不初始化无 Pebble manifest 的非空目录，迁移路径禁止相同、嵌套及 symlink 父路径绕过。

当前生产 Pebble 复用 Namespace 的全量 RAM 索引，未承诺其内存随百万文件保持恒定。
本轮没有新增生产 L1，也没有将独立按需原型的性能数字用作真实 FUSE 指标。
