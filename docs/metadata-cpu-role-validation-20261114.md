# FUSE 客户端与服务进程的 CPU 分配筛选

固定8例全部完成，5120万次chmod零错误。四轴没有全部通过预设门槛，固定4+4策略未采用，也未扩为更多样本。没有产品代码、默认参数或生产部署变化，整体XFS目标仍未达到。[JSON](metadata-cpu-role-validation-20261114.json)保留全部8行、4对精确比值及证据。

两组复用相同已验证产品与helper；shared让helper/daemon均使用CPU0–7，split让helper用0–3、daemon用4–7。seed/control均用0–7，各进程GOMAXPROCS保持8。CPU亲和不是预留；每角色CPU数、竞争、缓存、唤醒及迁移均有变化，不能归因为单一调度机制。

每例新建完整100k空文件并预先持久化。hot1024目标×6250遍，wide100k×64遍；P1/P16各一对，每例640万次。顺序AB/BA/BA/AB，固定51.2M操作，800k种子创建另计。完整字段验证和普通卸载后同卷fresh通过，共16代。

下表为split/shared耗时比，小于1表示split较快；API门≤1.00，连续API→Sync门≤0.95，四轴均满足才考虑另立确认计划。单pair不构成稳定提速证据。

| 轴 | API秒 shared / split | API耗时比 | API→Sync秒 shared / split | 连续耗时比 | 两门 |
| --- | ---: | ---: | ---: | ---: | --- |
| hot-P1 | 88.361002 / 85.914650 | 0.972314 | 88.361200 / 85.914832 | 0.972314 | 未通过 |
| hot-P16 | 27.986124 / 27.066718 | 0.967148 | 27.986505 / 27.066936 | 0.967142 | 未通过 |
| wide-P1 | 91.960159 / 90.836867 | 0.987785 | 91.960408 / 90.837042 | 0.987784 | 未通过 |
| wide-P16 | 30.139991 / 32.234989 | 1.069509 | 30.140272 / 32.235283 | 1.069509 | 未通过 |

最短API窗27.066718222s，全部超过采前1s要求，无失败替换、改N或补采。执行/正确性/源资源守卫/短窗失败才立即停止；性能门在固定8例后统一判定。

API结束、worker join后立即执行预开的子目录→wide→挂载根三目录fsync，触发本产品SyncMetadata/引擎Sync；API→Sync连续计时，之后才进行observer、normal/FORCE全字段与摘要验证、目录FD关闭和fresh。native默认50ms后台同步/512队列等保持不变。raw4MiB、worker4/read4、32MiB读缓存、backend同步、无staging/history/backup；本地缓存与原通知边界不变。只有helper/seed启用asyncpreemptoff=1，daemon默认GC，无profile、forcedGC或dropcache。

taskset在exec前设置掩码；实际核对稳定枚举的全部TID。helper初期5ms轮询、首次完整快照后250ms采样，内存仅留first/last及有界异常；daemon在API前/Sync后核对。全部screen样本均有helper和daemon两侧完整快照。采样非原子、非每个调度瞬间，observer自身CPU逐例记录，未扣除墙钟；邻接helper/daemon观察含Sync等工作，不代表精确API CPU或等待比例。

资格Q4另计404096次chmod/400k种子/8代，session20364实际exit0；独立检查2263项零不符。Q4只作工具与正确性资格，不池入性能分母。S8的session44739实际exit0，独立检查2938项零不符，核176份日志；未二次遍历数据集。独立指检查器对原件/代数重算，不是第三方负载重跑。

最终同时核两阶段及两个检查器的148个PID和148个owned SID已清空，12个socket/挂载路径与14个tmp路径无残留。12个已关闭测试集保留供复核。源1581项、Qready1584项、Sready1591项绑定未变；777个Go文件与go.mod/go.sum仍逐字等于baseline92a59dc。生产二进制/配置及/cpfs、/mnt/model、/data1原始mount行未变。

检查器内Prepared mid-run为标签误写：精确SHA实际在首个Q样本前已进入Qready；执行收据明确更正，冻结源码及原结果未改。普通fresh为umount/stockWait/processwait0后原卷新daemon，不等于显式ServeDone、掉电或完整xfstests。六个metadata读计数不包含SETATTR，API成功数不作wire计数。

旧XFS全8CPU基线只作背景，不进入本轮A/B分母，没有限制XFS为4CPU的对照，也没有绑定用户应用或更改host全局策略。
