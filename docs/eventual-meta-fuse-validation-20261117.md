# Eventual Meta 双远端 FUSE 实测

2026-11-17 在同一物理机上，用一个 Home、三个真实 Data 进程、一个复制专用副本和两个独立远端 FUSE 客户端完成了功能验证。副本首次离线和被 `SIGKILL` 后，两个挂载仍完成创建、重命名、硬链接、二进制 xattr、删除和 payload fsync；副本从同一 native DB 重启后追平。最终 Home 序列、ACK 和回收前缀均为 55，outbox 为 0 字节。

本记录是单机 loopback 网络与真实内核 FUSE 的小型功能验证，没有执行 xfstests，不是性能测试，也不是断电恢复验证。复制专用副本没有提供文件服务；本轮没有执行提升、自动切主、独立离线全量 namespace 比对或三份物理对象的逐份离线比对。客户端缓存的一秒 TTL 不等于强一致性或任意场景的失效时限证明。

## 产品与原始证据

产品固定为提交 `aeb8b2f9817ad774f10d6145f6231e8f9bdd7c0a`，不是后续文档提交的 HEAD。原 `bin/compactfs` 未覆盖；运行前复制到本轮独占目录，副本与原件的 SHA-256 相同，结束后原件摘要仍相同。`go version -m` 记录 `go1.26.0`、`CGO_ENABLED=0`、该 revision 和 `vcs.modified=false`。

| 对象 | SHA-256 |
| --- | --- |
| 产品二进制 | `7c7b3731798cc6f30b34539b1f89b0d7d60ee90253df778b77e91c90e3fa323f` |
| `run.py` | `95399528e32be946019c9294c8ef9fec80f8eb5a6e8c2560d7b340867df71885` |
| `workload.py` | `164e34b317e51218fef1721ae65c8c4b281c7c6b84adbbdbe7df1de9f51a4e21` |
| 原始 `report.json` | `d78f59480e5d1acd65e6ab492a72935bd543c1e10051d6c4467153a6423f6c90` |

原始目录为 `/data1/compactfs-eventual-fuse-aeb8-j0oc6m54`，保留 runner、workload 源码、完整 JSON、`build-info.txt`、各进程日志、Home/副本 native DB 和三个 Data 目录。新生成的角色凭据只留在该私有目录；本文件和[精简 JSON](eventual-meta-fuse-validation-20261117.json)不收录 AK/SK、token、mesh key 或实际 incarnation/HomeEpoch 值。执行窗口为 `2026-11-17T08:36:26Z` 至 `08:36:36Z`，只用于定位证据，不据此计算吞吐。

## 环境、参数与实际挂载

宿主内核为 `Linux 6.12.0-211.73.1.el10_2.x86_64`，架构 `x86_64`。使用标准 `/dev/fuse` 和 `--fuse-kernel fuse`，未加载或卸载模块、未修改 sysctl。HOME 独立设为本轮目录的 `home`，服务与挂载均显式传入 `-c ''`，避免继承用户 TOML。初始化命令没有 `-c`，保留 init 默认生成的 Consensus 配置，由显式 `--meta-consistency eventual` 在 Raft 分支之前选择 Home。

以下为实际 argv 的路径缩写：`RUN=/data1/compactfs-eventual-fuse-aeb8-j0oc6m54`，`BIN=$RUN/compactfs`。`HOME_EPOCH` 取本轮 `meta.json` 的 `eventual/<incarnation>/<dedicated source principal>/<AuthEpoch>`，source principal 为 `meta-a`；此处省略实例值。精简 JSON 以 shell 转义字符串保存逐服务 argv，保留空字符串参数。

```bash
"$BIN" server init --directory "$RUN/credentials" \
  --data-nodes 3 --compute-nodes 0 --meta-server http://127.0.0.1:45067

META_COMMON=(server meta -c '' --cluster-config "$RUN/credentials/meta.json"
  --metadata-engine native --meta-consistency eventual --external-auth=false
  --cache= --writeback=false --metadata-backup=false --codec raw --worker-mode local
  --chunk-size 64KiB --read-cache-bytes 0 --read-ahead 0 --sync-mode backend
  --maintenance-interval 0)

"$BIN" "${META_COMMON[@]}" --listen 127.0.0.1:45067 \
  --metadata "$RUN/home-meta/namespace.db" --cluster-index "$RUN/home-meta/placement.db" \
  --replica-peers copy@http://127.0.0.1:43255 --replica-retry 100ms --replica-timeout 2s

"$BIN" "${META_COMMON[@]}" --listen 127.0.0.1:43255 \
  --metadata "$RUN/replica-meta/namespace.db" --replica-only --replica-id copy
```

副本第一次启动与 `SIGKILL` 后的启动使用相同 argv 和 DB 路径。三个 Data 分别使用 `data-1.json`、`data-2.json`、`data-3.json`，监听 `127.0.0.1:33067`、`:39743`、`:53067`，各自的持久目录为 `$RUN/data-1` 至 `$RUN/data-3`，命令格式如下；没有 Gateway 或独立 Auth 进程。

```bash
"$BIN" server data -c '' --cluster-config "$RUN/credentials/data-N.json" \
  --listen 127.0.0.1:PORT --directory "$RUN/data-N" --heartbeat 100ms
```

两个挂载各持一个独立前台客户端，会话使用同一生成的 `client.json`。挂载点均为本轮新建、空且无已有挂载的目录。实际参数如下，`N` 分别为 1、2；数据走 Meta 的 proxy 路径，Home 使用 raw 64KiB chunk，SSD cache、staging/writeback、解码读缓存和 read-ahead 均关闭。

```bash
"$BIN" mount -c '' --foreground --server http://127.0.0.1:45067 \
  --cluster-credentials "$RUN/credentials/client.json" \
  --consistency eventual --home-epoch "$HOME_EPOCH" \
  --client-metadata-cache-ttl 1s --data-route proxy --fuse-kernel fuse \
  --cache= --writeback=false --metadata-backup=false --read-cache-bytes 0 \
  --read-ahead 0 --sync-mode backend "$RUN/mount-N"
```

两条真实 `/proc/self/mountinfo` 分别为 mount ID 759、设备 `0:62` 和 mount ID 802、设备 `0:63`，类型均为 `fuse.compactfs`，source 均为 `compactfs`。两者实际选项均为 `rw,nosuid,nodev,noatime`，super options 为 `rw,user_id=0,group_id=0,default_permissions,allow_other,max_read=1048576`。完整原文保存在精简 JSON；`max_read` 是 FUSE 协商上限，不能当作 64KiB 存储 chunk 大小。

## 工作负载与确认边界

三个阶段使用各自唯一目录，每个阶段只执行一次。每阶段从第一个挂载创建目录和 `before` payload，fsync 并关闭 FD，再从第二个挂载完整读取；随后由第二个挂载重命名为 `kept`，由第一个挂载创建硬链接，再由第二个挂载经硬链接设置含 `0xff` 和 NUL 的 `user.eventual-smoke` 值。另一挂载核对 inode、nlink 和 xattr 后删除 alias。临时文件由一侧创建、另一侧删除；第二个挂载另外写入、fsync `from-second` payload，由第一个挂载核对。最后重命名目录，并从两个挂载完整核对两份 payload、xattr、nlink 和删除状态。

每次 payload 写入均检查完整字节相等、CRC32 IEEE 和 SHA-256。每个阶段的 `kept` 为 196681 字节，`from-second` 为 131185 字节，均跨越多个 64KiB chunk。各阶段 CRC 如下，逐 payload SHA-256 见精简 JSON。

| 阶段 | `kept` CRC32 IEEE | `from-second` CRC32 IEEE |
| --- | --- | --- |
| 首次副本离线 | `d4e5ca0b` | `f82705ac` |
| 副本被 SIGKILL 后 | `bf60ea45` | `cf0158eb` |
| 同 DB 重启后在线 | `9d3d65f8` | `9fe56592` |

Home 的 `--sync-mode backend` 和无 staging 配置维持 RF3 backend 对象写入以及 Home metadata/outbox 本地持久确认；payload fsync 不等待异步副本 ACK。ACK 表示目标本地持久交付，回收另由完整 peer 集合的 ACK 前缀约束。本轮对 `/replicationz` 的采样发生在工作负载关闭所有 FD 后；该诊断中的引擎游标本身不替代 Namespace RAM publication 屏障，跨客户端可见性另由实际路径和内容读取验证。

写入、创建、重命名等修改没有重试；只对只读观察进行有界轮询。每个工作负载由单独的受控子进程执行，超时会失败并关闭本轮资源，不重新执行未知结果的修改。

## 三阶段复制结果

首次离线用一个绑定但未监听的自有 socket 保留目标端口；Home 与三个 Data 就绪后才挂载。之后仅杀死本轮副本进程，再从同一 DB 重启。

| 观察点 | Home 本地序列 | 副本 ACK | outbox 字节 | 已回收至 |
| --- | ---: | ---: | ---: | ---: |
| 初始就绪，目标离线 | 4 | 0 | 3068 | 0 |
| 首轮修改结束，目标仍离线 | 21 | 0 | 19774 | 0 |
| 首次启动目标并追平 | 21 | 21 | 0 | 21 |
| SIGKILL 后第二轮修改结束 | 38 | 21 | 16643 | 21 |
| 相同 DB 重启目标并追平 | 38 | 38 | 0 | 38 |
| 在线第三轮修改追平 | 55 | 55 | 0 | 55 |
| 关闭 FD、正常卸载并 join 后 | 55 | 55 | 0 | 55 |

这些结果证明本轮副本离线期间的文件操作不等待副本确认，目标恢复后能够消费保留的 outbox，并在 ACK 后回收。没有模拟机器断电、磁盘丢失、网络分区、长期积压容量耗尽或多 Home。

## 进程归属与清理

Home PID 为 `1845051`，三个 Data 为 `1845052`、`1845053`、`1845056`，两个前台挂载为 `1845175`、`1845217`。首个副本 PID `1845268` 被定向 `SIGKILL`，退出码 `-9`；同 DB 重启 PID 为 `1845303`，最终正常退出。三个 workload PID 为 `1845253`、`1845298`、`1845332`，均关闭全部 FD 并退出 0。信号发送前验证所持 Popen PID 的 start ticks 和独占 PGID；未按进程名查找或杀进程。

两个挂载按反序执行 `fusermount3 -u`，第一次均返回 0，挂载进程均退出 0 并 join。没有使用 force/lazy 卸载。之后捕获最终 ACK 55、outbox 0，再停止 Home、副本和三个 Data；正常服务均退出 0。全部 11 个自有进程已 join，两个自有挂载点均从 mountinfo 消失，cleanup errors 为空。数据、日志和原始报告保留，没有删除本轮数据库。

执行前后 `/cpfs` 的 mountinfo 原文逐字相同：

```text
557 74 0:64 / /cpfs rw,nosuid,nodev,noatime shared:837 - fuse.compactfs compactfs rw,user_id=0,group_id=0,default_permissions,allow_other,max_read=1048576
```

该证据限定为已有 `/cpfs` 挂载记录未变；本轮没有访问其文件、卸载它或重启其服务。它不声称整个宿主的所有后台状态均保持不变。

## 复核与复现

可对原始目录执行只读摘要核对：

```bash
RUN=/data1/compactfs-eventual-fuse-aeb8-j0oc6m54
sha256sum "$RUN/compactfs" "$RUN/run.py" "$RUN/workload.py" "$RUN/report.json"
python3 -m json.tool "$RUN/report.json" >/dev/null
```

独立重现应把冻结的 `run.py` 复制到新建的 `/data1/compactfs-eventual-fuse-aeb8-*` 目录再运行，并保留同一 aeb8 产品。runner 会验证原 `bin/compactfs` 的 revision/hash、拒绝已有 owner 标记、生成全新凭据并另选自有端口；它不会在上述已完成目录重放工作负载，也不会修改内核环境以绕过 FUSE 不可用。后续版本的结果必须另立记录，不能回填到本轮证据。
