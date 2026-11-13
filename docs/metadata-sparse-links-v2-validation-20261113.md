# 稀疏反向索引 V2：RAM 通过，真实创建未过门槛

候选没有采用。它只为 promoted 硬链接 inode 保存反向名字集合，普通单名复用 Entry 的 canonical；相对[稀疏首版](metadata-sparse-links-validation-20261113.md)，V2在构建时先查已有集合，命中后直接插入，不再读取 Entry。输入 canonical 在首、中、尾及外部伪造 Nlink 均有新测试；没有修改磁盘 schema、KV、队列接收、取消或 Sync 边界。

**真实单并发创建三对收益为 +5.50953%、−1.50557%、−3.79907%，配对中位 −1.50557%，未满足每对至少 +3% 的预设门槛。** 16并发创建有收益，也不覆盖这两对失败。完成全部固定矩阵后停止，没有追加轮次或修改门槛；主树产品源码与生产挂载不变。[摘要JSON](metadata-sparse-links-v2-validation-20261113.json)绑定原始证据。

## 冻结与资格

基线为 `03fba373930e3f8982bc8050d8144c1a2b3ff5f8`，候选补丁SHA256为 `c64705ff986e8955b20cc1b1ea08ce67ef84d8c5694371b1cb19a2d1d517fe07`。最终源码先冻结，再运行新测试15叶、meta665叶和相关race93叶，全部无跳过/失败；这些范围重叠，不相加。候选760项Go/module输入、基线759项，测试、构建及所有计时后均未变；先前内联V1/V2和稀疏首版封存源也未变。

RAM仍用相同bench `049109c02593ec30fde1e14abaa4bbcb20b588110bbedd4bc2552cd84842de98`，两个实际版本分别编译test ELF，AB/BA/AB六新进程、七组各500ms、共42行。Go1.26、CGO0、GOWORKoff、CPU0–7/GMAX8、默认GC；亲和不表示独占。fixture的合法Nlink和完整逻辑Snapshot/全名字校验都在计时外，没有旧样本池化。

128/1024单名构建B/op从60,744/484,056降至48/48，allocs从269/2070降至1/1。四别名构建三对耗时变化为+0.69623%、−0.05097%、−0.15509%，配对中位−0.05097%，通过不超过5%回退的门槛。Namespace setup B/op下降31.00044%、配对耗时下降13.36438%；但alias churn的1/4常驻名耗时配对中位分别增加1.98665%/2.40221%，分配次数仍64/64，单名rename仍86。字节和每对结果完整保留，不能把累计分配当持有堆、RSS或FUSE吞吐。

全仓普通测试2126叶通过、27个测试skip及11个package skip事件；vet通过；meta/core/fuse完整race1059叶通过、25个测试skip。两个产品均CGO0、trimpath、buildvcs=false构建，以源码清单和ELF绑定，不能冒称测量时已经是clean release。随后实际内核普通/race各9个顶层、88叶、101通过事件，无跳过或失败。该选集不是完整xfstests或独立降权DAC验证；MmapFaultCancellation的自有强卸载与正式矩阵36次普通关闭分开，ParentLateWire的INCONCLUSIVE原样留在日志。

## 真实 FUSE / XFS

新owned根先独立执行六例、每例两个API的32768次校准，最短0.290345748秒，按原公式一次选定共同N=565248。校准有12个native普通关闭代际及66命令；其吞吐与CPU不混入正式分母。正式18例36窗完成，共20,348,928次成功API，创建/删除各10,174,464次；最短5.36542811秒，没有小于3秒的窗口。

每例有十万不变文件 `base/d000000`，目标文件位于独立父目录 `work/j000000`，不是同父目录基集；三actor路径深度/长度、空普通文件0644、UID/GID、Nlink一致。native/raw/4MiB、无history/staging/writeback/backup、backend Sync、内核元数据缓存开启；CPU0–7/GMAX8，daemon GODEBUG未设置，只有helper使用asyncpreemptoff=1。18例按预设顺序交错baseline/candidate/XFS、P1/P16和三轮，没有额外Go或性能工作负载与之重叠。

API计时外分别执行真实目录fsync、完整字段/Info校验、正常关闭及fresh无reseed重开，再删除并同步，最后重新打开全量核对名字不存在和基集digest。Info覆盖type/mode/size/nlink/uid/gid；inode/time/完整digest来自普通及FORCE_SYNC快照，不声称另做了第二份Info digest。36个native代际全部ordinary umount与stock Wait/进程wait0，未单独观测ServeDone；六个XFS新owned目录使用新helper进程验证，不重挂宿主XFS。

| 工作负载 | 三对candidate吞吐收益 | 配对中位收益 | mixed CPU/op配对中位变化 | 同轮XFS/candidate配对中位倍数 |
|---|---|---:|---:|---:|
| create P1 | +5.50953%、−1.50557%、−3.79907% | −1.50557% | −0.58877% | 4.68460× |
| create P16 | +13.47062%、+9.20554%、+5.62220% | +9.20554% | −5.77325% | 3.54870× |
| unlink P1 | +0.24271%、+0.98554%、+0.73352% | +0.73352% | +1.26262% | 2.96067× |
| unlink P16 | +0.97514%、+9.24293%、+6.10113% | +6.10113% | −0.27445% | 2.05833× |

每对先求C/B，再对三个比例取中位；不是组中位速率的比值。create P1的baseline/candidate速率中位为17,204.37/17,635.77ops/s，组中位之比为正，但其配对中位为负，不能替换判定口径。四格各三对，共12个C/B吞吐配对；18是case总数。native mixed CPU/op为API邻接区间helper RUSAGE加daemon进程ticks，包含observer/异步工作及ticks量化；XFS只有helper CPU，daemon/mixed为null，不能当相同范围总CPU直接比较。

预设采用门槛要求create P1/P16每对至少+3%、unlink每对至少−2%、四格mixed CPU/op配对中位回退不超过5%，以及全部时长、正确性和清理守卫。仅create条件失败；其余通过。因此不合入，也不以单名内存下降或P16收益宣称达到XFS。

## 证据与剩余工作

RAM/QA根 `/data1/compactfs-sparse-v2-n4UEBFki`，真实矩阵根 `/data1/cpfs-sparse-v2-fuse-yn0m_bt9`。最终汇总核对1721项冻结绑定、2项生产文件、198命令双日志和36个daemon日志；根代理另行检查真实PID/socket/mount均无残留、`/cpfs`及生产二进制/配置未变。核验项不是文件系统测试数。 独立审核首稿曾把`{tree:[],baseline:[]}`误判为非空来源变化，原报告保留；更正为核对各子列表后通过，没有改源或重跑工作负载。

上轮稀疏首版的未执行守卫曾把started文件名顺序写反。本轮增加只读补证，按runner实际的`calibration-started`/`formal-started`及结果目录确认全部不存在，未执行结论不变；旧记录未重写，补证路径与SHA见新JSON。

整体目标仍未达到。此轮证明省去单名反向集合能够改善内存构造及部分多并发场景，但不能据此定位单并发创建主因。后续需要独立采样真实create流程；现有Open中的一次有界RAM查询同时承担owner注册的门禁顺序，没有证据支持直接删掉它。不得把旧unlink profile或静态查询次数当作create的实测CPU原因。
