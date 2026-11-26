# direct.publish_commit 状态锁边界筛选：未采纳（2026-11-27）

本候选 **NOT_ADOPTED**。真实三对 A/B 的 c1 中位数为 112.644→112.287 ops/s（−0.3169277%），c8 为 139.316→132.977（−4.5500876%），c8 三对均负。预声明要求 c8 至少 +5%、至少两对正向且 c1 回退不超过 3%；前两项未满足。三样本、共享宿主且无置信区间，不能据此宣称稳定生产回退，也不能把正确性 PASS 称为提速。

基线为 `6c3e5538f67e66e3676c4860563a8ef1f482236a`。主树已精确撤回候选拥有的八份 Go 文件和一份指南，恢复 1376 项 Go/module 输入，与原 cc1 和 clean 6c3 的基线 map 逐项相同。当前 `direct.publish_commit` 仍在原 `Server.mu → file.mu` 范围内执行 placement Publish 与 native mapping commit；namespace convoy、长 publish/append 路径及正式旧/current 性能差距仍 **OPEN**。完整候选只保留在 disk4 的私有 P/source；没有新增保留于主树的本地或分布式接口、配置、依赖、CLI、wire 或卷格式。

P 为 `/srv/compactfs-xfs/disk4/cpfs-publish-commit-lock-20261127.hl7sdgat`。冻结证据索引 `final-evidence-index.json` 含 325 项引用，SHA-256 为 `b24a8568eac15e54cd29def8009929da59207697ba18317b05510ef3ae2c642d`；另绑定两份各 409 引用的产品清单和 933 引用的首审。引用集合重叠，不作唯一文件数求和。公开 JSON 保存完整输入、门禁、SDK/ELF 和采纳条件绑定；原日志与身份材料只留隔离目录。

## 私有候选和确定性回归

含五份 production Go 源码的补丁 SHA 为 `5c63a53faa705453ecb1340727196be81ad8cec34d237a5c332cba6cc19a9185`。候选在短状态锁内固定 session epoch、handle/file/lease，取得文件锁后建立有界本机 publisher owner 与 mutation pin；原 Store.Publish 和 commitDirect 仅持文件锁执行。dropLease 遇在飞 owner 只标 retired，保留 lease 表项、Prepared、MaxPlans 和 cleanup permit；结束先放文件锁，再取状态锁安装结果、移交原清理并结束 mutation。旧 direct/HTTP 等待不持状态锁，HTTP 唤醒后重做 fresh Gate 和完整准入；原两次持久事务、native generation/Lease Validate、CAS、expiry、Sync、RF3 与丢 ACK 不重放边界保持。owner 是本机资源所有权，不是分布式租约；cleanup 移交不等于 durable Release 完成。

候选的真实认证 RPC 回归在 placement/native 两个受控等待点证明：同 inode legacy 请求保持等待，无关 GetAttr 可进展。只移除专用路由的精确旧路径负控，在两个点均因无关 GetAttr 截止失败，原件保留。placement 暂停点在 Authority.Transact 成功后、Store.Publish 返回前；native 暂停点在调用原 native 方法之前，不能称 quorum 事务内部暂停。这些新单位回归使用一个真实本地 weighted voter、原生 bbolt namespace/placement/writerlease 和三个 Memory Data HTTP endpoint，与后述真实磁盘多进程产品门禁分开。

v1→v2 唯一 Go 变化是旧取消测试的必要同步适配：旧“取 state 锁即可 join publisher”假设已失效；改为 cancel 前捕获实际 publisher.done，观察服务端 context 取消后等待 done，再执行原 namespace/version/watermark、lease 与 placement 断言。655 份旧测试字节不变，一份旧测试适配，两份新测试保留；没有删除或放宽断言。owner.done 在原 Publish/native 方法返回和清理移交后关闭，但早于 endMutation，不据此宣称 mutation 计数已为零或 Release 已持久化。v1/v2 全包普通及 race 均通过，两轮旧路由负控均按预期失败；全部原件、旧 pending 草稿及首审不改写。

## 候选门禁与来源

以下均为 driver wall 秒；完整记录区分包内时间，不能当 workload 吞吐分母。

| 候选输入 | affected | full | race | vet | build | full 包/缓存 |
|---|---:|---:|---:|---:|---:|---|
| v1，1379 项，map `8a47b386…fed59c` | 24.361 | 37.916 | 54.519，8 包 | 0.994 | 2.612 | 54 / 34 |
| v2，1379 项，map `55c2874a…a2c266` | 24.485 | 23.334 | 47.059，files 包 | 0.697 | 0.131 | 54 / 53 |

v2 是测试同步适配后的重新验证，不把 v1 的八包 race 重标成 v2 八包重跑。两轮 root 门禁均 exit 0 且输入前后不变；候选 root ELF 为 `253a85459592ab0a1e0bac39dd21650cdcefbd7da201642fe1e66625cec95e92`，带基线加 modified feature 的 VCS 信息，不能称未来 clean commit 的 ELF。

| 真实多进程产品门禁 | v1 wall 秒 | v2 wall 秒 |
|---|---:|---:|
| weighted 普通 | 13.072 | 13.061 |
| weighted 实际 race 产品+harness | 38.670 | 38.379 |
| HashiCorp netns 普通 | 17.098 | 16.448 |
| HashiCorp netns 实际 race 产品+harness | 26.371 | 26.084 |

两轮均实际 PASS、非 SKIP、exit 0、清理成功且 source unchanged。v1/v2 纯产品 ELF 都是 `55847ac0364fbad900ed36fc9addf464f4e9ad4cabf2a029ab5e4152c431e16b`，实际 race ELF 为 `2a559db8d4ec9020023830afc30bc4ef5e44dfac4808a512699b642734a1602e`。最终 v2 产品清单 SHA 为 `3953b8682b06dcb0fb2c63f8d6844ad1c424517625d9d4c729a6c7fde2068cb8`。这些是同宿主功能/生命周期资格，不是跨物理机、掉电或吞吐资格。

## 预声明三对 A/B

两侧均为 3 Meta，实际权重 1/1/1、priority 100/80/60，1 Auth（weight 1、priority 100）、3 RF3 Data 和 1 Gateway，同宿主 loopback。256 B raw，fixed 最大 1 MiB；GOMAXPROCS=2、GOGC=200，每次 CreateData→WriteAt→Sync(true)→Close，不减少 Sync/quorum/RF3/Lease。每 case c1/c8 各 400 次，顺序 base1、candidate1、base2、candidate2、base3、candidate3；缓存未丢弃，用户服务未停止，数据只在 disk4 隔离目录，未操作 /data1。所有 Go 门禁和产品进程结束后才进入计时。

| 配对 | c1 base | c1 candidate | c8 base | c8 candidate |
|---|---:|---:|---:|---:|
| 1 | 110.905 | 111.356 | 138.318 | 132.977 |
| 2 | 113.405 | 112.287 | 139.733 | 131.484 |
| 3 | 112.644 | 112.628 | 139.316 | 137.188 |
| 中位数 | 112.644 | 112.287 | 139.316 | 132.977 |

c8 配对观察为 −3.8614%、−5.9034%、−1.5275%，0/3 正向；c1 的 ≤3% 回退条件通过，但整体采纳条件未过。确定性 namespace 进展用例只对候选通过，不能改变这次提速筛选结论；主树原 convoy 继续开放，不以此功能回归为理由把候选当作提速合入。

AB base 为 1376 项输入/720 项 production projection，candidate 为 1377/721；最终临时 main/product 为 1379/721。AB 只应用五份生产源码的补丁，省略两份新测试并保留旧取消测试的基线版本，三份测试差异逐 SHA 声明。candidate 与最终产品的生产投影和纯 ELF 一致，完整输入 map 不相同；production projection 含 module 文件，不是纯 Go 文件数。AB 两侧 server 都用 `-buildvcs=false -trimpath`，SDK 保留共同原 flags。

实际导入 producer SHA 为 `2130215d34a1a9be85f36530f5881ba2034190284313e36c7e230e32ea6c1221`；原 SDK 源 SHA 为 `3fc6f11524f2591aec35f53b152d36d6bff647e1465446336e017e6fd17297b7`，没有诊断插桩。SDK ELF 按 variant 绑定：base `8282cb446b714e0be2695c96aea36590db7d5d28c7fce9ebb484e5e8c27d27e5`，candidate `ec5dcb1edc0d3085e06f6d99075e8f7d7904a0697cfb11040a937e0ac40be6d3`，不称二者字节相同。六 case 前后共 12 次 guards 均核 Go/module、producer、server ELF/buildinfo、plan 与工具。吞吐取实际 worker 计时区间并集；6 位 wall/3 位 rate 用舍入区间交集核对，不用 setup、启动或清理总 wall 计算。

冻结审计器首次且仅一次运行，exit 0、PASS 1553 检查、933 项 artifact 引用、0 issues，SHA 为 `15d009ffe6983bab1093efb5a563eef5996af8797c38fafb8b1df02fcd3e2574`。4800 条测量写、5184 条标为 setup_only 的非测量操作，共 9984 条操作记录，0 失败、156 次完整抽样读回；全部 measured 写入 checksum 独立重建。最终每 case 每 Data 1600 个共同路径逐 SHA 核对，六 case 共 28800 物理文件，已记录的 server PID/starttime/PGID、8 个声明端口及工作目录挂载清理通过。RF3 证据只含最终路径/字节与每 measured write stage 的 producer 检查摘要，历史 stage 路径列表、逐成功 mapping 覆盖及 API receipt 持久性关联仍不完整；原 false flags 保留。SDK flags 从已绑定 producer 重建，不冒充独立 build subprocess transcript。宿主流量含无关负载，直方图分位为 bucket 上界。

## 回退与未完成项

采纳决定为 NOT_ADOPTED，原首审、screen、两轮负控和候选源码全部保留。回退后 baseline full/vet/trimpath build 再通过，54 包均缓存；1376 项输入前后与原 map 相同。回退 root ELF 为 `358dde1a8d7668828800a61bea2b93991ecd66895f7928c020ba1e15559973a8`，对应文档修改前 clean 6c3，不冒称未来文档提交的 binary。

当前长 publish/append 状态锁、正式旧/current 差距、真正 group commit、generic/HTTP/background dirty owner 退役、完整 rollout、RAID/EC 在线故障重建写、跨物理机与真实掉电仍 OPEN。下一选点仅审查显式 native 域的 Authority 两事务合一，尚未实现；snapshot 安装和恢复顺序必须保持原路径，不允许用 ahead-of-prefix 旁路获取较早确认。相关既有边界见[前一未采纳状态锁筛选](files-state-wakeup-screen-20261127.md)、[现有 publish_commit 协议](direct-publish-commit-20261126.md)与[验收总表](multiwriter-acceptance-matrix.md)。
