# 目录与包依赖

模块路径为 `github.com/lfhy/compactfs`。根目录保留 `main.go`，可复用代码使用
公开包，不使用 `internal`。子目录按职责分组；Go 包名以目录的最后一级为准。

```text
compactfs/
  main.go                 CLI 入口
  cmd/                    命令解析、配置和组件组装
  fs/                     共享文件读写引擎、FUSE 节点与挂载诊断
  block/                  固定容量稀疏卷
    nbd/                  NBD 协议、客户端与 Linux 内核挂接
  chunk/                  分块、内容寻址、去重与对象提交
  cache/                  编码对象 SSD 读缓存
    writeback/            原始块持久缓存、脏数据保护与恢复
    readcache/            解码块内存缓存、同块请求合并与有界预取
  backend/                对象读写抽象与本地实现
  metadata/               命名空间、事务接口与 append-only 引擎
  codec/                  编解码组合、预测、FPGA 调度与 CPU 回退
    encoder/              编码接口和纯 Go 算法
    decoder/              解码接口和纯 Go 算法
    worker/               独立算法进程、RPC 与进程监督
  utils/              进程内有界任务池
  disk/                   本地文件与目录持久化原语
  quota/                  容量与压缩比统计
  scripts/                构建、基准与恢复验证脚本
  docs/                   使用说明和实测报告
```

## 包边界

- `cmd` 组装组件；库包不导入 `cmd`。
- `block` 通过 `fs.File` 复用文件存储引擎，NBD 通过 `nbd.Device` 接口操作卷。
  `block/nbd` 不导入父包 `block` 或 `fs`，可单独使用协议实现。
- `fs` 组合 `metadata`、`chunk`、`cache`、`cache/writeback`、`cache/readcache` 与 `utils`，
  负责读写顺序、原始写回、预取和配额检查。
- `chunk` 组合 `backend`、`cache` 和 `codec`，负责不可变对象的提交和读回。
- `cache/writeback` 使用 `chunk` 的标识和 `disk` 的持久化原语。
  `chunk` 使用父包 `cache`，因此 `cache` 不反向导入 `cache/writeback`。
- `codec` 组合 `codec/encoder` 与 `codec/decoder`；`codec/worker` 调用 `codec`。
  编码器和解码器不导入父包，`codec` 不反向导入算法 worker。
- `utils` 只依赖标准库，管理进程内任务；算法进程的生命周期由
  `codec/worker` 管理。
- `disk` 为 backend、元数据和写回缓存提供共享持久化原语，保留为独立基础包。

`backend` 的 Local/Memory 实现及 `metadata` 的 Log/Memory 引擎继续和接口放在
同一包。现阶段它们共用包内实现细节，调用方也能直接使用统一接口；增加目录
不会自动形成更好的依赖边界。

`fs` 当前仍包含共享文件引擎和 FUSE 适配。NBD 使用 `fs.File`，无需挂载 FUSE，
但仍会引入 go-fuse 编译依赖。若进一步拆分，需要先提取节点属性、写回状态和
诊断接口，再将 FUSE 适配移入单独的包；仅移动目录无法解除这些依赖。

## 本次导入路径调整

| 原路径（模块内） | 当前路径 | Go 包名 |
| --- | --- | --- |
| `nbd` | `block/nbd` | `nbd` |
| `writeback` | `cache/writeback` | `writeback` |
| `worker` | `utils` | `utils` |

`codec/worker` 的包名仍为 `worker`。以上调整只涉及源码路径；CLI 子命令、TOML
配置项、诊断 JSON 字段和磁盘中 `<cache>/writeback` 的布局保持原有含义。
历史机器报告保留当时实际执行的命令和包名，文档中的复现命令使用当前路径。
