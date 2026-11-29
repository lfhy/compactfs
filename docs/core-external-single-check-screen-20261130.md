# External 单次 CAS 候选筛选：NOT_ADOPTED（2026-11-30）

候选去掉无 History 的 `commitExternal` 前置 `Namespace.Get` 和重复版本比较，把 no-shrink/quota 准入放在原 `Namespace.Modify` 的最新 owned Entry 上。正确性检查通过，但真实三对 c1 吞吐中位只提升 **1.1052%**，未达到运行前固定的5%门槛。**不采用，源码及新增候选测试从未合入主树**；完整候选保留在 disk4，不改旧样本、不追加替补样本，也不凭分配/比较次数降低宣称解决约20×差距。

候选范围仅 [`fs/core/external.go`](../fs/core/external.go) 行为、[`fs/meta/store.go`](../fs/meta/store.go) 的 Modify 契约注释、一个候选测试和三份维护文件。History 保留前置 Get/CAS/Set，原 pre-drain、post-publication admission、SyncMetadata、Lease/Fencing、quorum、RF3 与四类持久 command 均保留。该候选没有提出减少一次持久提交。主树继续原路径，无新接口、选项或卷格式。

## 固定矩阵与结果

基线完整提交 `bb0a7911f77523d58139581c74f8911b501ec8b3`；每个新集群为3个等权 weighted Meta、3个 RF3 Data、外置 Auth/Gateway，同宿主 loopback。顺序固定 C/B、B/C、C/B；每 case 64次 warm write，然后 c1、c8各1000次4KiB raw/1MiB chunk写，执行 CreateData→WriteAt→Sync(true)→Close，全部测量文件完整读回。一个基线 SDK/producer供两种产品共用；GOMAXPROCS=2、GOGC=200、CGO_ENABLED=0、GOWORK=off，不清 OS cache，不停止用户负载。

| 对 | c1 基线 ops/s | c1 候选 ops/s | c1 增益 | c8 增益 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 129.469 | 130.906 | +1.109600% | +0.648510% |
| 2 | 128.064 | 127.129 | −0.729987% | −0.599176% |
| 3 | 127.331 | 128.738 | +1.105212% | +0.776146% |

百分比从各 raw worker 最早 timed start 到最晚 finish 的未舍入窗口重算，表中 ops/s 是报告显示精度。原门槛：c1三对中位≥5%、至少两对正增益，c8中位≥−5%，操作/完整性失败为0。实际 c1中位1.1052116088297481%、2/3正；c8中位0.648510051115414%。吞吐门失败；705/705 来源、操作、日志及恢复一致性检查通过，二者不可混称为性能 PASS。

12000次 measured writes、12000次显式 fullread 均0失败；另384次 warm writes和192次写内抽样 fullread计入预算。每个 case 原始 Authority/Raft全链、域watermark、native marker/hash、RF3完整字节及最终空 Lease 核验通过。两种产品每 case 每副本8426条完整 Authority command，含初始化/目录/volume/cleanup；按2064个包含warm文件计算4.082364341次/文件/副本，仅为 whole-case 观察，不是 timed op 的 fsync/Tx 归因。正常 cleanup release/revoke时序可以不同，未用逐类完全相等或command降低作合入门槛。

## 来源、真实 QA 与预算

隔离候选 `/srv/compactfs-xfs/disk4/cpfs-external-finalqa-20261130.rdsnrn33/source`，完整1454项 Go/module/asm/syso/c/h源清单 SHA `4906369b449c4b423aca2fd7064cad5205ca3363433a1158967ca4bca2d397b1`，QA前后不变。实际 normal/race go-list分别覆盖6804/6960项依赖与测试构建输入，全部逐文件复核。目标 focused normal/race各20×11叶、受影响 core/meta/quota/replica/Files normal/race、full Go、vet、纯 Go trimpath build 七项全部退出0；原件 `correctness-receipt.json` SHA `f85551317793f53b18a400e9ffa6cf4faab8c7c590c5751593f21e97e4ae08c6`。旧 production 真实双比较机制失败保留在早期 `cpfs-external-single-check-20261130.Diorli`，不把其余正确性本应通过的旧路径说成缺陷。

完整 patch `final-candidate.patch` SHA `927ebd0cde85c8a6b63bac79abc3447daa607a3a0b0a5fd78ec4b2d0430c7972`，生产 patch与最初冻结的 `6ecc236b14746b02a2e5015852b5815c42ca07acd92bd52526dd5f8fe23b8883` 完全相同。基线/候选实际产品ELF SHA分别为 `fc5cbd4023b016a08c196a5e781e2fd133ae53206dcc8b591b6e8d41cb7bbb93` / `3c721eded75d5a56778a8713e64908d389b98103a987affa22ef89a535c31e1f`；实际子进程 `/proc/exe`、PID/starttime/PGID绑定逐项核对，全部owned进程/端口已释放。

screen根 `/srv/compactfs-xfs/disk4/cpfs-core-external-screen-20261130.Ih0qx0`：

- `plan.json` SHA `a44cae4afd99c737fd9c98a082d347281255a138f2268090750829f60eb281cd`；`commands.json` SHA `d7c1f83bd55082cfc1703304058429d0c7dc2d8f88ef8010702e8f274f0a434a`。
- `screen-audit.json` SHA `dc7c9613f5d64ed88b5fd97eda4e2f5321bbcca794ccbc8d5cd20547e298cef0`；`final-ledger.json` SHA `6399d32a06da730f38ba35ada9a8ca83253160d11cbcb15d2899ccf1e6b05303`。
- QA adapter真实原receipt正例及76个篡改拒绝，未从normalized自身推断成功；原label/argv/env/exit/log/SHA/完整源/afterQA条件逐字段交叉核对。
- 准备期私有reader曾因删除expiry分类后遗留unused变量编译失败；只修该绑定，保留失败源码/log/inputs，原成功产品和SDK重核后复用，新reader重新build0。发生于0个case时，不是测量替补。原helper/草案和预算少计抽样读的纠正sidecar也保留，旧screen证据未改写。

最终累计 **599310** = 80622个本artifact常规文件 + 494112条停止后的所有 Meta/Auth/Data/native bbolt leaf KV + 24576条logical写/读（含192个抽样读）；包括审计和ledger自身。每下一case前预留150000、case上限1200秒；全部六case在cap1000000内完成。原始文件、DB、日志和全部失败证据继续保留；无/data1或用户服务操作。后续独立诊断预算明确携带本次599310，不通过新目录重置已耗预算。

本次仅同宿主诊断；正式 old/current、百万文件资格、跨机、物理掉电、完整operator迁移与约20×写差距均仍 OPEN。下一独立候选是对本地已Marshal payload的RPC整帧重复编码做字节等价优化，先完成所有权/签名/大小/取消边界测试，再按剩余累计预算预声明新矩阵；本次不授该候选任何收益结论。

主树没有候选 Go 变更；提交前仍另行运行受影响 core/meta、`go test ./...`、`go vet ./...`、纯 Go trimpath build，全部退出0（9.490/59.033/0.533/1.369s）。QA原件 `/srv/compactfs-xfs/disk4/cpfs-core-screen-rejection-qa-uw4w1sdc/qa-results.json`，SHA `8f82ad518ce424bb2cdc3707b8b6eb7ac1762ccc241405093ac26005e2eb4fb8`；1453项主树 Go/build源输入前后相同，等于基线 `b618343798090b90e3c5933cd398c04b36ba228dc351e205c2c5fbf9261ab093`。文档链接、gofmt-l和diff-check通过；无测试删除。
