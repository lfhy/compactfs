# FUSE 元数据最终集成回归（2026-11-12）

固定产品版本 `46d241ec248d0658b028fdb961183005a72b32f1`，从干净隔离 worktree 构建实际 `core` / `export/fuse` 挂载 helper。上游 xfstests 固定为 `d07dca72d2455f4ba8c660ad4c008541ccccb707`，运行期间未修改该版本源码、上游脚本或预期输出。结果见[精简原始记录](xfstests-metadata-validation-20261112.json)。

| 引擎与挂载策略 | PASS | FAIL | NOTRUN | HARNESS_ERROR |
| --- | ---: | ---: | ---: | ---: |
| bbolt，显式 allow-dev，27 项 | 27 | 0 | 0 | 0 |
| Pebble，显式 allow-dev，27 项 | 27 | 0 | 0 | 0 |
| bbolt，默认 nodev，002 控制 | 1 | 0 | 0 | 0 |
| Pebble，默认 nodev，002 控制 | 1 | 0 | 0 | 0 |

共 56 PASS，无重跑。56 个 helper 全部正常退出、完成 core 关闭，raw/queue pending 和错误计数为零；全部自有挂载卸载，源码与上游受跟踪文件前后保持干净。allow-dev 的实际 flags 为 1058，默认为 1062，分别核对了 nodev 缺席与存在。完整日志、逐例 xunit、关闭报告和摘要 SHA 保留在 `/data1/compactfs-final-main-iezIBNEI`，JSON 给出每项路径与四轮报告摘要。

## 覆盖与配置

选定的 27 项为：

```text
002 005 006 023 024 025 035 080 088 126 184 215 221 236 245
257 309 313 360 423 471 532 637 676 736 755 799
```

范围经过[轻量用例审查](xfstests-scope-audit-20261112.json)与[设备用例审查](xfstests-device-scope-audit-20261112.json)，包括硬链接、symlink、renameat2、打开后覆盖、时间戳、目录 cookie/rewind、statx、mmap 与特殊节点。原先失败的 035、221、236、309、471 在本轮两引擎均 PASS；原先因缺少 symlink/device 前置条件而 NOTRUN 的选定用例也实际执行通过。

每例使用独立新卷、Local backend、raw codec、4 MiB chunk，4 workers、queue 32、decoded cache 32 MiB、4 read workers、ahead 0，backend 同步；未启用 staging、history 或自动备份。helper 直接使用生产 SDK，预挂载自己的 `/dev/fuse` FD，提供 plain `fuse` 和唯一 source。它不是产品 CLI 挂载，不能据此声称 CLI 的 subtype、daemon 或部署流程已复测。

27 项显式允许设备，以实际执行 184 的自建 null 字符设备访问。423 的自建块设备仅 stat，不打开；不配置 scratch、不格式化块设备。默认 nodev 另外分别验证。仅调整本次新建目录，不访问现有 `/cpfs` 或用户块设备。

## 与 Go 回归和性能证据的关系

同一集成产品已完成纯 Go `go test ./...`、`go vet ./...`、trimpath 构建及含 opt-in 实际 FUSE 挂载的七包 race；命令、日志 SHA 与源码摘要见[变更游标验证](metadata-changes-validation-20261112.json)的 `main_integration`。Lookup 的集成检查另见[RAM 查询记录](lookup-ram-performance-20261112.json)。

时间戳、raw 取消、打开后删除、原子 rename、symlink 和设备节点的修复共用 core 语义。RAM 读锁与 Lookup 优化保留了本轮覆盖的行为；本轮没有测量吞吐、磁盘峰值或网络延迟。RAM 微基准与写者争用取舍分别见[Lookup](lookup-ram-performance-20261112.md)和[拓扑修改](metadata-topology-progress-20261112.md)，不能用 xfstests 耗时推导性能。

早期时间戳、目录和打开后覆盖失败记录保持原样；隔离旧 mmap 夹具及其影响 `df` 的失败尝试也保留于各步 JSON。此前 `81f5a14` 冻结 feature 栈的通过结果保留在 `/data1/compactfs-final-stack-7nr0436p`，本报告绑定最终主树产品，不用旧结果代替此次复验。

## 复现与限制

在上述产品版本和已构建的上游 revision 中执行：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/xfstests-mount scripts/xfstests-mount.go
python3 scripts/verify-xfstests.py \
  --xfstests /path/to/built/xfstests --mount-helper bin/xfstests-mount \
  --root /data1 --engine bbolt --allow-dev \
  --tests generic/002 generic/005 generic/006 generic/023 generic/024 \
          generic/025 generic/035 generic/080 generic/088 generic/126 \
          generic/184 generic/215 generic/221 generic/236 generic/245 \
          generic/257 generic/309 generic/313 generic/360 generic/423 \
          generic/471 generic/532 generic/637 generic/676 generic/736 \
          generic/755 generic/799
```

将引擎改为 `pebble` 重复完整列表；两种引擎另分别去掉 `--allow-dev`、仅运行 `generic/002` 验证默认 nodev。每例限时 120 秒，保留所有失败，不按组名扩大范围。

**这是选定的 27 个轻量元数据用例通过，不是完整 xfstests 认证。** 本轮不覆盖远端多客户端、客户端缓存、集群恢复、掉电、staging/history 或大规模压力。ACL/xattr、FUSE cwd/O_PATH 独立引用与部分 SDK 尾斜杠边界仍有缺口。FUSE 挂载进程的内存元数据副本、网络订阅和 pending 属性事件尚未接入；Namespace journal 只是基础，不改变默认强一致读取。
