# DataVolume 与去重功能验证（2026-11-18）

稳定 DataVolume 路由、先查内容再编码、RF3 发布、整卷迁移和协调备份已接入，见[实现说明](data-volume.md)。本次全量 Go 检查、相关 race 和真实多进程 FUSE 功能回归通过；[精简证据 JSON](data-volume-validation-20261118.json)保留原始报告哈希、实际 payload 计数、失败尝试和清理结果。这不是吞吐基准。

## 版本与范围

测试二进制以 `a4b78492ac0269d04754ae0c551e8ba8bfd33039` 加本次未提交源码构建，Go 1.26.0、Linux/amd64、`CGO_ENABLED=0 GOWORK=off`、`-trimpath`，`vcs.modified=true`。不是干净基线的测试结果。

| 输入/报告 | SHA256 |
| --- | --- |
| `compactfs-final` | `f8031c81ff9840bc5b17a94af1bcd2cfaa6a2066bd474ccc1b9e93d8dba65f3c` |
| `go-source-manifest-final.json`，1030个 Go/模块文件 | `e6d425c249aa939047d085da3a421ed257fb3d14066b698f14faefb71cd411a3` |
| `scripts/verify-gateway-cluster.py` | `abc99e3c2bdff3094c81810fc1efb65b334e96d6084b26098ed87a41a7e62bd2` |
| `gateway-fuse-routes-report.json` | `e38d7a012b75b557c9a89d8fb4e1cf329b7f7f7ea8a7849b6e109115b6dad5ee` |

原始文件及私有测试配置保留在 `/data1/compactfs-datavolume-validation-fsjyNgoE`；凭据不进入仓库。测试结束逐项复核源码清单，无 Go/模块文件遗漏或变化。

## Go 验证

以下检查通过，原始日志哈希见 JSON：

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=1 GOWORK=off go test -race ./fs/chunk ./fs/meta \
  ./fs/cluster/files ./fs/cluster/placement ./fs/cluster/backup \
  ./fs/replica ./cmd/server
```

全量检查后，placement 的 Sync 失败重试恢复修正另跑全包 race；最终给非 Raft/eventual Store 构造器补传 Region 后，另跑 `cmd/server` 测试、vet 和产品构建。最终真实 FUSE 使用上述最终二进制。

覆盖内容包括 fixed/CDC、不同 codec 的 canonical 复用、首次并发 miss、三个元数据引擎重开/历史/复制、namespace 隔离、RAM 路由不增加 bbolt 事务、预留释放、迁移中断/重试和完整/单空间备份。迁移测试验证 Meta 重启后旧 Ref 跟随同一 DataVolumeID，并验证 descriptor GC 在对象仍有根时保留旧副本、根消失后全部回收。

真实 HTTP/WebSocket 的 gzip 数据集每文件208,896字节：fixed 为4个唯一对象、12个物理 payload 共13,053字节；CDC 为7个唯一对象、21个 payload 共13,755字节。第二次相同文件写入未调用编码器、未发客户端 Data GET/PUT，实际 payload 长度/hash 核验通过。它们与下述 raw/FUSE 数据集分开记录。

## 真实 FUSE 与独立服务

在新建目录启动3个对等 Gateway、独立单成员 Raft Auth、单成员 Raft Meta、3个磁盘 backend Data 和真实 FUSE 客户端；均为同机 loopback。Meta 无 staging/read cache，chunk 为1MiB、codec 为 raw；成功边界为三份 Data 持久对象/描述符及单成员 Meta 的 namespace/placement 持久提交。

执行命令：

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-gateway-cluster.py \
  --binary /data1/compactfs-datavolume-validation-fsjyNgoE/compactfs-final \
  --work-root /data1/compactfs-datavolume-validation-fsjyNgoE \
  --mib 1 --namespaces \
  --report /data1/compactfs-datavolume-validation-fsjyNgoE/gateway-fuse-routes-report.json
```

退出码0、`success=true`，11项检查通过，包括跨 Gateway direct/proxy、不同 AK 的同空间共享、跨空间同路径/inode 隔离、reader 拒绝修改、错误 SK/空间声明拒绝，以及 Auth 故障门禁、同库重启、Gateway 从实例配置恢复 peers、Meta 同库重启后的实际读写。

两个 FUSE 客户端依次向不同文件写入同一份1,048,576字节数据并 `fsync`，随后删除第一个文件，再从另一挂载完整比对幸存文件：

| 时点 | 每个 Data 的 payload 数 | 每个 Data 的 payload 字节 | 三节点合计字节 |
| --- | ---: | ---: | ---: |
| 首次写入完成 | 2 | 2,097,104 | 6,291,312 |
| 第二文件相同内容写入后 | 2 | 2,097,104 | 6,291,312 |
| 删除首文件且读回幸存者后 | 2 | 2,097,104 | 6,291,312 |

第二文件新增物理 payload 为0字节。两份实体包含 FUSE 分段写入过程中留下的旧前缀表示，因此不能把当前物理总量写成恰好三倍逻辑文件长度。当前保守 GC/默认 Raft 关闭在线物理 GC 的边界仍适用；统计不含 inventory、元数据库、目录或文件系统分配块开销。后续命名空间和重启负载结束时每个 Data 为8个 payload、2,277,395字节，不与上表去重窗口混算。

## 就绪条件与保留的失败

首轮因旧脚本固定服务 ID 与默认 Meta leader bootstrap 入口形成的启动依赖而超时。工具现从生成配置读取物理 ReplicaID，Data 初始化通过 Meta 所属 Gateway 的固定服务路径。

后两轮在 Auth 重启后写入得到 EIO；增加本机 health 检查仍失败。一次 SDK 诊断轮先在初始挂载处失败，未取得原始失败 RPC，因此不宣称已捕获 EIO 的确定因果链。等待全部 Gateway 观察到当前 generation/term 的 leader 后，独立诊断轮及最终完整轮都通过，支持入口路由尚未收敛的解释。

维护脚本现在对 Auth/Meta 初启与重启同时等待本机健康及三个 Gateway 当前 leader 路由。最终观察为 Auth term1→2、Meta term1→2，generation 均为1；各入口观察值保存在 JSON。这里等待只读就绪条件，未重放结果未知的修改，也未修改产品认证或写入逻辑。全部六次尝试的报告与哈希分别保留。

## 清理与限制

独立核对无本次目录下残留挂载或产品进程；测试前后 `/cpfs` mountinfo 完全一致。未更新生产二进制或重挂生产卷。本次没有跨物理机带宽、xfstests 全集、新性能对照或断电结论；eventual namespace 副本不自动包含 placement，不能由此推导完整服务自动切主。
