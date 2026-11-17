# Eventual Meta 双物理机功能验证（2026-11-17）

第二次全新目录运行通过：本机 Home 在远端副本首次离线和被 `SIGKILL` 后继续完成命名空间修改及 RF3 backend 写入；副本经远端 Gateway 固定服务路由重启追平，最终 Home sequence、持久 ACK、回收前缀均为 118，outbox 为 0 字节。停止服务后，两端完整原始命名空间摘要一致，包含 12 个原始 xattr 记录。首轮因工具混合 SSH stderr 与 JSON stdout 而失败，原报告保持 `success=false`，没有重写为通过。

本轮使用真实 CLI 服务进程和 SDK，不创建 FUSE 挂载。RF3 Data 均在源物理机，远端目标只接收命名空间元数据；此结果不代表跨机 Data 冗余、完整集群备份、自动切主或性能测试。逐项证据见[精简 JSON](eventual-meta-crosshost-validation-20261117.json)，与另行执行的[双 FUSE 验证](eventual-meta-fuse-validation-20261117.md)分别记录。

## 两次版本与原始证据

| 项目 | 首轮：保留工具失败 | 第二轮：通过 |
| --- | --- | --- |
| source commit | `1894af4f89585e927cb2b93062af5d0c00232b72` | `5b119bf1c2d90708210ce6eb6bce9ec7d71d6b72` |
| 产品 SHA-256 | `69c229cf74fe308ece07f5e6d95875f9129a6070dc573bdc2b0f76a7a51b70b2` | `d40a79f4710bc3fb86c54ccb856713d502c1f54d02ff9198d1488cf30570c4ff` |
| runner SHA-256 | `b2c2a1dc901d8d8a22a0cde288ef7c4c9fef4affd662cc6657a7f301c92a8f11` | `27add50aa90989371da1300ddd1d7803e41ac9bcaee8b760ad8e7c5d0ed35821` |
| 原始 report SHA-256 | `a9f826f429d123eaef13b6a9e70b98d637ed7dd6be63667eebbdd35a1a540e85` | `77625cf30d07665f5f34f7af201087a9f626204672913a4b0cb417f31d122102` |
| UTC 窗口 | `08:46:12`—`08:46:48` | `08:52:58`—`08:53:35` |
| 本机隔离目录 | `/data1/compactfs-eventual-crosshost-f5lxa9k7` | `/data1/compactfs-eventual-crosshost-4w06imh9` |
| 远端隔离目录 | `/root/compactfs-eventual-crosshost-53zt94_d` | `/root/compactfs-eventual-crosshost-81l7_v89` |

两个产品均由 Go 1.26.0、`CGO_ENABLED=0 GOWORK=off`、`-trimpath` 构建，并核对对应 `vcs.revision` 和 `vcs.modified=false`。SDK probe 在本机同样以纯 Go 构建后复制至远端，两轮 probe SHA-256 均为 `61a8cbe714ff7ee4dcb0bf60f55304210fe5339d50a82aa89359d12a3e206e99`。每轮保存原始 report、stdout/stderr、PID 代数、数据库、Data 目录及后置清理核验文件；产品和 probe 复制后重新核对 SHA-256。上表时间仅定位功能证据，不用于计算吞吐。

首轮已经完成三阶段修改、完整 payload 校验、ACK/回收、TCP 路径检查和两端停机 digest 进程。远端 SSH 登录 banner 写入 stderr，监督器却将 stderr 与 stdout 合并到一个文件，导致整段 `json.loads` 拒绝。修复只将有限远端 probe 的 stdout/stderr 分开保存，完整 stdout 直接解析，没有过滤 banner 或重新执行结果未知的修改。第二轮使用全新两端目录和凭据。首轮的补充核验只解码已保留输出并检查清理状态，未重跑修改或 digest。

## 拓扑与确认边界

源机出口地址为 `192.168.68.254`：Home 监听 `127.0.0.1:18100`，三个 Data 监听 `127.0.0.1:18103`、`:18104`、`:18105`。远端 `192.168.41.100` 只向 NIC 暴露 Gateway `:18101`；目标副本监听 `127.0.0.1:18102`，通过自己的 Gateway 注册为 `kind=meta`、`role=follower`、ID `replica-copy`。Home 的唯一 peer 为：

```text
replica-copy@http://192.168.41.100:18101/v1/services/meta/replica-copy
```

复制使用已有 HMAC RPC 的真实 HTTP/WebSocket，SSH 只部署和监督进程。两轮均记录并核对 owned Home 的 NIC→Gateway `ESTABLISHED` 连接、Gateway 接收的源机 NIC 对端，以及 Gateway→副本的两端 loopback 连接。第二轮具体连接为 `192.168.68.254:56172 → 192.168.41.100:18101` 和 `127.0.0.1:58946 → 127.0.0.1:18102`，完整 PID/start_ticks/PGID 与套接字记录保存在精简 JSON。Gateway 服务清单只包含固定 follower；默认 `/v1/control` 返回 503，没有把复制专用目标选作默认 Meta。

初始化保留默认生成的 Consensus 字段，以显式 `--meta-consistency=eventual` 选择 Home，`--external-auth=false` 使用现有内置认证路径。原生元数据引擎、raw codec、1 MiB chunk、proxy 数据路径、backend 同步边界固定；client metadata cache、staging/writeback、解码读缓存和 read-ahead 关闭，宿主页缓存保留。SDK 的 backend sync 确认 RF3 对象与 Home 元数据/outbox 的本地持久边界，不等待异步目标 ACK。目标不提供文件读取，也没有复制 placement index 或 Data 对象。

远端为 x86_64，复制本机已构建的产品和 probe，不使用远端旧 Go 工具链。SSH 往返中点估计的两轮时钟偏移分别约 `+0.856 ±0.861s` 和 `+0.830 ±0.834s`，均在工具 20s 保守阈值内；没有调整机器时钟。mesh key 只写入 owned 目录内的 0600 TOML，不放在服务 argv 或本摘要中。

## 工作负载、ACK 与完整性

每阶段创建一个独立目录和四个确定性随机 payload，每文件 1,048,576 字节。逐文件执行 create/write、backend sync/close、rename、含非 UTF-8 名字与二进制值的 set/get xattr、hard-link/unlink alias、临时文件 create/unlink，再重新打开源端 data handle 完整读取并核对字节和 CRC32C；最后重命名阶段目录。三阶段共 12 个 payload、12 MiB；所有文件句柄和 SDK client 均在最终状态采样前关闭。

| 第二轮阶段状态 | local sequence | ACK | trimmed through | outbox 字节 |
| --- | ---: | ---: | ---: | ---: |
| 首次目标离线，修改已成功 | 42 | 0 | 0 | 40253 |
| 首次启动追平 | 42 | 42 | 42 | 0 |
| 目标被 SIGKILL 后，新增修改已成功 | 80 | 42 | 42 | 37266 |
| 同 native DB 重启追平 | 80 | 80 | 80 | 0 |
| 最后在线修改并追平 | 118 | 118 | 118 | 0 |

独立 HMAC `eventual.status` 经固定 Gateway route 分别确认目标 durable sequence 为 42、80、118。两轮确定性 payload 的 CRC32C（Castagnoli）相同：

| 阶段 | kept-000 | kept-001 | kept-002 | kept-003 |
| --- | --- | --- | --- | --- |
| 首次离线 | `143a8d62` | `991f32ab` | `ff130ab5` | `0857b6c7` |
| 强杀期间 | `a76a5705` | `10f3201c` | `1916181c` | `3c8bf3b8` |
| 重启后在线 | `c8a030b0` | `0097a06e` | `2ef288fd` | `c40d684b` |

正常停止 Home 和目标后，probe 分别重新打开两端 native 引擎，校验 `Snapshot.Validate` 并计算完整原始 bucket/key/value 摘要。排序后，每个二进制分量以 BE64 长度前缀编码，包含原始非 UTF-8 xattr 名字和值；只省略脚本明确列出的复制控制 buckets 和空 buckets，避免 `Snapshot` JSON 省略 `Entry.Xattrs`。两端均为 schema 7、60 records、16 inodes、15 dentries、12 chunk records、12 xattrs、0 orphans。

| 运行 | Home 与目标相同的 SHA-256 |
| --- | --- |
| 首轮既有原始输出的后置核对 | `ab461212c7a79d2616ea8a365acb21c5599ad2c9544f98ff480027f7d46f42c1` |
| 第二轮原始通过报告 | `e6927a4b5817645c17d088c58dc57141cc60c1d97dbfc4128b7b8ac74e73cbd1` |

## 资源收尾与复现

强杀前核对本次 token marker、binary、owned-root 参数、PID start_ticks 和独立 PGID，只向目标自身进程组发送 SIGKILL。该目标的 SSH 监督器预期退出码为 247；两轮其余服务和有限 digest probe 均正常退出 0，`cleanup_errors=[]`。有限 probe 的 stdout/stderr 分开保存，SSH EOF 监督器只终止自己的子进程组并等待回收。

两轮独立后置核验均确认：所有记录的 PID 代数和八个本机 controller PID 已消失，远端无 owned binary/probe/supervisor，源端 `18100/18103–18105` 和远端 `18101–18102` 在 TCP/TCP6 中没有残留记录。日志、数据和两份失败/通过原始报告均保留，没有删除用户资源、创建挂载、安装程序或修改宿主系统配置。精简 JSON 绑定原报告与后置核验文件 hash，并扫描两轮私有角色凭据、owner token、mesh key、incarnation、Home epoch 和 volume ID，未发现私密值进入这两个文档。

可在第二轮 source commit 的干净 checkout、同一显式授权的两台机器和空闲端口上，使用已验证二进制重新运行；脚本总是创建新目录并保留历史尝试：

```bash
python3 -B scripts/verify-eventual-cluster.py \
  --binary /root/compactfs/bin/compactfs-eventual-final \
  --source-sha 5b119bf1c2d90708210ce6eb6bce9ec7d71d6b72 \
  --binary-sha256 d40a79f4710bc3fb86c54ccb856713d502c1f54d02ff9198d1488cf30570c4ff \
  --files 4 --mib 1 --port-base 18100
```

该验证没有覆盖网络分区、断电、快照重建、多用户或独立 Auth，也没有从复制目标提供文件服务、比较 placement/backend 对象镜像，不能外推为完整灾备或长期容量与吞吐保证。
