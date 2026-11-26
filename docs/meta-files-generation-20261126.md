# Meta Files 服务代际绑定

Authority 的新 term/activation 可能先于 100 ms 生命周期轮询、旧 Files 退役与下一次 FenceAll 生效。
旧服务若只调用当前 Authority.Check，会把新代的 Active 当作自身准入；已进入的 direct 请求也可能
在 placement 发布之后跨代进入原生 mapping 事务，此时旧 durable lease 仍可能完全有效。

[服务代际](../cmd/server/meta_service_generation.go)从 runtime loop 的同一 Status 捕获
ClusterID、NodeID、Incarnation、Epoch、Term、Activation，整个 default/动态 namespace 生命周期固定。
Files Gate 在一次 fresh ViewBarrier 的同一 view 中比较这些字段；健康检查使用原子发布的
Files/gate bundle，完成该 Gate 和 placement.Ready 后再复核发布指针。旧 bundle 即使尚未被轮询
移除，也不能借新代的 quorum 就绪返回成功。复制和管理 RPC 仍由 Other 路径提供，不经过 Files Gate。
metadata cache epoch 同样固定于该服务，避免旧 RAM namespace 借用新代的缓存身份。

可选本地接口 [ServerConfig.DirectCommitAdmission](../fs/cluster/files/server.go) 组合进原
leaseAdmission：严格 replica.Engine.Update 在 Authority.Transact 的序列化 prepare 内先执行
纯 Status 代际检查，再执行原 durable lease Validate。不得在该 callback 中递归 Check/ViewBarrier。
检查之后的换 term 仍由原 ProposeInTerm 拒绝。普通 direct.commit 与合并的 direct.publish_commit
共用这个 mapping 提交入口；不合并原有 placement/namespace 事务，也不减少 Sync/quorum/RF3。
配置必须同时具备 Store、durable lease mode/manager，以及实际原生 namespace engine 的
CommitAdmissionEngine 能力，memory、eventual/HomeEngine 或隐藏 Namespace 的 Access 均不能假装支持。

这不是为所有 Engine.Update 安装的全局 guard。generic metadata、兼容 HTTP、后台写回、
以及混用路径产生的预先 flush/孤儿回收仍需单独关闭跨代边界。dirty/staging/history/orphan owner
不能简单豁免：CloseLocal 可能提交旧 RAM 引用，最后引用的 ReapOrphan 也可能写元数据。
当前 namespaceServices.Close 在 Files 关闭失败后仍会尝试 Runtime.Close，后者及 core Close 的
sync.Once 可能固化首次错误；可重试脏 owner 退役是后续独立工作，本步不包装所有 Update/Sync/Close。

## 回归与证据范围

真实认证 Files WebSocket、三 Data HTTP、native bbolt namespace/placement/writerlease FSM 使用
一个本地 weighted voter，加一个离线零权重 observer 的高 term vote 触发实际 step-down/re-election。
同一个原始 direct.publish_commit 在 RF3 placement 发布后、原生 prepare 前换代；故意不调用
FenceAll，确认旧 lease 的完整 record、Fence、Epoch 未变且原 Validate 仍成功。代际 guard 必须
返回 ESTALE，mapping/version/size/正文及 Authority 的 namespace apply watermark 不变，
已发布 canonical Ref、原 plan 与 durable owner 保留，并能显式 abort、Close、归还 cleanup 预算。
这是本地真实协议因果回归，不是多个 OS 进程或跨主机的故障资格；watermark 来自 Authority 状态，
不是独立读取原生存储标记。

仅删除 direct callback 执行块、保留原 Validate 的精确负控实际提交了旧请求：namespace
10→15，size 4096→8192，mappingChanged=true，publishedRefInstalled=true；目标断言失败
(package 0.425 s)。恢复 direct.go SHA 与固定版本一致。focused 普通 files/cmd 为 0.423/0.007 s，
focused race 为 1.472/1.028 s，均通过。首轮 cmd 编译遗漏 private scope 的 authority 字段访问，
原失败保留，修正后重验；没有用编译失败充当负控。

主树受影响包 31.408 s、全仓 test 38.740 s、相关 race 47.892 s、vet 0.989 s、纯 Go
trimpath build 2.715 s，全部 exit 0。独立现有三 HashiCorp Meta/三 RF3 Data 产品 netns 门禁
普通 16.027 s、实际 race 产品加 race harness 38.109 s，均通过，binary/三份 harness SHA
前后不变，自有进程、netns、bridge 和相关 route 清理一致。产品门禁确认生产组装与既有分区、
failover、native lease admission 路径，没有注入上述新增 pre-FenceAll 代际时序。

产品 source archive 基于 eb557a9 加同一完整补丁，710 个生产 Go/mod/sum 输入与主树逐项
相同；不声称 archive binary 与带 VCS 信息的主树 ELF 相同。全部测试运行 CGO=0，race=1，
GOWORK=off；短 TMPDIR 与运行数据均在 disk4，没有写入 /data1。上述耗时是功能门禁时间，
不是性能测量。

[摘要 JSON](meta-files-generation-20261126.json)绑定源码、命令、ELF 与原始结果；证据根为
`/srv/compactfs-xfs/disk4/cpfs-files-generation-20261126.c8bcnd6d`。
最终 manifest 54 项，SHA-256
`ddc8fe58711f114f8e2976e129040b0ec9f6e1a35b4e09c938ed1b78bcb4fc6b`。

该修复不增加 wire 方法、CLI/TOML 或卷/WAL/snapshot 格式；现有 FUSE/Afero/NBD 共用的 direct
客户端自动经过服务器准入，无客户端升级要求。生产默认仍为 weighted，HashiCorp 为显式 opt-in。
本步没有性能基准或吞吐结论，不改变正式 dcdfbae 10k write 对照中约 24.5 倍的差距；
跨物理机、物理掉电、完整 operator rollout/native drain 与 RAID/EC 故障中写入仍未闭合。
