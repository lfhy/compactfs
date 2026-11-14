# Native 插入单次比较筛选（2026-11-14）

候选未采用。准备阶段耗时下降约2.2%–6.0%，完整属性流水线约1.4%–3.4%；采前固定的四个耗时门槛失败，因此没有构建产品CLI或进入真实挂载。主线只新增二进制键与冻结快照回归测试，不把RAM收益写成FUSE/XFS提速，整体目标仍未达成。

逐输入、源码/ELF/日志SHA、全部48配对、12格及资格收据见[JSON](metadata-native-put-compare-validation-20261114.json)。外部原件在 `/data1/cpfs-compare-uxayqjxn`。

## 候选与正确性

基于 `3a97930400bc87932458f5fed357f8d5266af8be` 的两个隔离工作树。仅将 `nativePut`、`nativeTreeOwner.putPrivate` 的先 `<` 再 `>` 改成一次 `strings.Compare`；Get/Delete保持原样。nil分支、取得所有权的位置、等键替换、旋转、高度、冻结和代数策略均不变。

新构建的两份纯Go测试ELF中，两函数的 `runtime.cmpstring` 静态调用点各由2变1；这不是动态执行次数。旧实现左分支原本只比较一次，不能声称每节点CPU减半。

双方使用逐字相同的 `TestNativePutCompareBinaryKeysAndFrozenViews`：原始字节桶和键、NUL/非UTF8/长公共前缀、等键独立backing覆盖、functional到private路径、旧View跨两次发布，以及ForEach回调内跨冻结边界写入。独立map与bytes.Compare作为期望，不从树借用值反推正确答案。AVL随机旋转、重试/取消/损坏/恢复等沿现有整包测试覆盖。

## 固定数据与执行

沿用实际Namespace回调基准的12格：准备/公共Put，以及完整编码、RAM发布、native准备和隐藏可选方法的unknown-Tx控制；各1/16/256回调。100k native根由公共Put构造并压紧；Namespace仅含目标inode及真实父目录。seed时间为零，更新Mode和固定mtime，ctime取实际时钟、atime保持零。这不是纯chmod、完整100k Namespace发布或真实FUSE负载。

CPU0–7、GOMAXPROCS=8、默认GC、CGO_ENABLED=0、GOWORK=off，测试进程各300ms/格，四对顺序B/C、C/B、C/B、B/C，共8个新进程、96行。TMP均在owned根，无并行压测、profile、drop-cache或样本替换。每格取C四样本ns/op中位除B四样本中位，不是配对比值的中位。

属性及native流水线六格要求C/B≤0.97，其中流水线256更严格为≤0.95；其余六控制格≤1.03；每格B/op和allocs/op中位均不得增加。所有正确性、frame/容量指标和资源守卫也必须通过；失败停止，不调门槛或补采。

## 全部中位结果

| 格 | B ns/op | C ns/op | 耗时下降 | C/B门槛 | 通过 |
| --- | ---: | ---: | ---: | ---: | --- |
| attrs-1 | 1327.5 | 1298 | 2.222% | ≤0.97 | 否 |
| attrs-16 | 12917 | 12403 | 3.979% | ≤0.97 | 是 |
| attrs-256 | 158100 | 148575 | 6.025% | ≤0.97 | 是 |
| put-1 | 1333.5 | 1301.5 | 2.400% | ≤1.03 | 是 |
| put-16 | 12667 | 12125 | 4.279% | ≤1.03 | 是 |
| put-256 | 157427.5 | 148897.5 | 5.418% | ≤1.03 | 是 |
| pipeline-1 | 1907 | 1879.5 | 1.442% | ≤0.97 | 否 |
| pipeline-16 | 21066.5 | 20625.5 | 2.093% | ≤0.97 | 否 |
| pipeline-256 | 295434 | 285523.5 | 3.355% | ≤0.95 | 否 |
| unknown-1 | 1980.5 | 1955.5 | 1.262% | ≤1.03 | 是 |
| unknown-16 | 22050.5 | 21465 | 2.655% | ≤1.03 | 是 |
| unknown-256 | 310811.5 | 300395.5 | 3.351% | ≤1.03 | 是 |

四个失败格为attrs-1及pipeline-1/16/256。所有allocation门通过，allocs/op均不变；两项256格B/op中位仅低1字节，属于报告精度层级，不据此宣称内存优化。pipeline-1第四对C/B=1.015765有小回退；put-16第四对C/B=0.833253的大正结果也完整保留，没有裁样。

完整旧/新根、编码frame及操作顺序校验在计时外；slice capacity只作为公共Put参照的保留容量线索，不是RSS、唯一backing所有权或物理分配计数。单独准备阶段不含前台编码/发布；完整流水线仍不含真实队列、WAL、磁盘和fsync，不能给出持久吞吐或FUSE收益。

## 资格与终态

B/C各完成普通和race整包测试，每次748个PASS事件、零skip/fail（包含父测试与子测试，不是748个叶子）。两测试ELF构建和fresh objdump通过。最终主线只加入共同测试，另跑普通/race整包及meta vet，全退出0；没有跨层运行时变更，未构建产品CLI。

QA脚本的completed字段本身不构成尾守卫：parent独立检查1561项冻结输入、日志和ELF、TMP、所有子SID、生产文件及原始mountinfo后才签ready。micro结束后再次核对，离线审计从8份stdout独立复算96行、48配对及12格联合门槛，2306 checks零差异。该审计者也编写了原runner，独立的是重算而非源码作者。首检查器因派生ns/callback中位580.35与580.3499999999999的浮点表示报1处差异，原件保留；仅派生中位比较加1e−12绝对容差，原始指标一致性和全部门槛仍精确比较，没有重采。解析器预检只借旧R7文本验证读取器，未混入R9样本。

全部自有子会话清空、QA及micro TMP移除；`/usr/bin/compactfs`、生产配置、`/cpfs` 与 `/mnt/model` 保持原样。未部署或push，无新XFS、真实挂载或xfstests结果。运行时仍使用原先两次关系比较；下一步候选必须重新冻结、验证和采样。
