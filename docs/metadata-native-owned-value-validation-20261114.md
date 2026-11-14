# Native 属性值所有权筛选（2026-11-14）

**候选拒绝，运行时未合入。** 12格RAM微筛中三个预设耗时门槛失败；分配和保留容量均通过也不能覆盖联合gate失败。停止产品构建、mounted与FUSE筛选，无新XFS对照，整体目标未达。
全部72行原始数值、12格B/C中位数、完整门槛与实际artifact SHA见[JSON](metadata-native-owned-value-validation-20261114.json)。不重采、不替换，不把原R6样本当本轮证据。

## 候选与采前修订

基线为79251db4a1836736511cf8387ccc874783cc5c79。最初p0只让native保留UpdateAttributes私有编码，静态检查发现可能长期保留短值的cap128缓冲；该原稿未运行Go、未freeze或采样，原件保留。采前改为stack[128]调用同一appendEntry，再Clone一次得到紧凑owned值，native免第二次clone；普通encodeEntry及其他调用保持原路径。
实测候选共改attributes.go/native_tree.go/store.go。仅UpdateAttributes选择紧凑前端编码，影响包括非native引擎；只有具备包私有能力的native Tx免后续复制，unknown/scoped不unwrap、仍用公共Put。值归回调所有且永不改写，可跨延迟执行、重试、frame和旧View保留；公共Put复制、Get/Range返回隔离不变。
编码字节、验证/错误顺序、大小/操作数限制、取消、queue/ack、RAM发布、attempt重做、frame边界和失败前缀不变。没有新公开API/schema/WAL。候选提取编码器时也将普通encodeEntry的cap128分配前移到校验之前，错误返回顺序相同，但失败路径分配成本未单独测量；此改动同样未采用。紧凑编码、完整流水线/opaque控制和全部门槛均在首个数据前固定；source-freeze1549输入SHA为ea35c4688abb34a13abbf108a4dddbb6de37f0d9532f2b8e6ae85ab1679d8b71。

## 功能资格与夹具

外部baseline/candidate的fs/meta普通测试分别659/681 PASS，均0 SKIP/FAIL；共同两组4叶和candidate专用22叶已包含其中，不能重复相加。共同测试实际捕获Namespace回调，核对输入/后续更新所有权、失败重做与重试、unknown/public Scope回退复制、已执行但拒绝时RAM及存储不发布。专测另覆盖字节等价/验证、返回隔离、限额、旧View与分帧部分追加恢复。未运行候选全仓/race/mounted资格。
100k native根为零seed时间的空inode+dentry及父目录，经真实公共Put重建压紧；旧值期望另Clone，避免根和值预期一起被改写漏检。小Namespace只含目标count个inode和真实父，并非100k热Namespace发布规模。UpdateAttributes改Mode及固定显式mtime，ctime真实取时、atime仍零；这不是纯chmod或真实三时间完整数据集。
六格prepare仅调用预先捕获的真实UpdateAttributes回调及同键值公共Put控制；另六格完整流水线每迭代实际编码/发布→有界捕获当组回调→prepare，native/unknown-Tx各1/16/256。小Namespace不重建，每次prepare均从相同100k根开始，计时内不积累树或回调历史。
全部旧/新键值、frame次序、最终返回/发布属性和长度/容量在计时外核验；容量另与实际公共Put构造的参照根比较。两类计时均不含真实queue等待/批定时器、WAL/I/O/fsync/FUSE，ns/op不是精确on-CPU时间。

## 原定门槛与12格结果

现有Xeon Gold6336Y/amd64、Linux6.12、Go1.26；CPU0–7/GOMAXPROCS8、CGO0/GOWORKoff、默认GOGC/GODEBUG/GOMEMLIMIT。未用FPGA，RAM元数据无chunk/codec或磁盘同步吞吐。两个独立Go进程按B→C，每格400ms/count3，共72行；count3是同进程重复，不是六个独立进程或显著性证明。
预设：prepare属性各格C/B耗时≤1，16/256另≤0.98，每callback至少减少48B/1alloc；完整native pipeline同样要求。公共Put和完整unknown-Tx各格耗时≤1.05且B/alloc不增。所有格changed/live backing capacity不得高于baseline，且每原始行不高于真实公共Put参照；extra-root-cap≤0。

| 格/callbacks | ns/op B→C | C/B | B/op B→C | alloc/op B→C | changed cap B→C | 耗时门 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| attrs-1 | 1317→1307 | 0.992406985573 | 1376→1328 | 25→24 | 48→48 | PASS |
| attrs-16 | 12490→12245 | 0.980384307446 | 9632→8864 | 171→155 | 768→768 | FAIL |
| attrs-256 | 155150→151755 | 0.978117950371 | 78560→66272 | 1376→1120 | 12288→12288 | PASS |
| put-1 | 1322→1356 | 1.025718608169 | 1376→1376 | 25→25 | 48→48 | PASS |
| put-16 | 12439→12931 | 1.039553018731 | 9632→9632 | 171→171 | 768→768 | PASS |
| put-256 | 153948→163855 | 1.064352898381 | 78560→78560 | 1376→1376 | 12288→12288 | FAIL |
| pipeline-1 | 1920→1882 | 0.980208333333 | 1576→1448 | 28→27 | 48→48 | PASS |
| pipeline-16 | 21379→20892 | 0.977220637074 | 12832→10784 | 219→203 | 768→768 | PASS |
| pipeline-256 | 289766→289295 | 0.998374550499 | 129776→97008 | 2144→1888 | 12288→12288 | FAIL |
| unknown-tx-pipeline-1 | 1975→1984 | 1.004556962025 | 1592→1512 | 29→29 | 48→48 | PASS |
| unknown-tx-pipeline-16 | 22337→22670 | 1.014908000179 | 13088→11808 | 235→235 | 768→768 | PASS |
| unknown-tx-pipeline-256 | 305724→317350 | 1.038027763604 | 133872→113394 | 2400→2400 | 12288→12288 | PASS |

三个失败完整保留：attrs16为0.980384307446>0.98；公共Put256为1.064352898381>1.05；完整native pipeline256为0.998374550499>0.98。其他九格通过，联合gate为FAIL；不据此宣称两种控制回退的因果或追采。
各格B/alloc及容量门均通过：prepare属性每callback减少48B/1alloc，完整native流水线减少128B/1alloc；这不能与此前真实profile常见64B复制等量外推。B/C部分ctime varint长度不同，所有原始len/cap数值原样保留。changed cap均为48/768/12288B，root cap均为4000032/4000272/4004112B（按1/16/256）；两树相同、extra为0。
容量只表示本次最终slice backing线索，不是RSS/inuse heap或独立底层分配计数；frame/root共享同值，不能相加。ns/callback、B/alloc每callback和所有printed metrics在JSON保留。
实际functional与micro外层均exit0；独立微筛解析1895项、0不符，所有72行/源码1549/日志/生产与已知资源守卫通过。完成不等于gate通过；不构建R7产品、不挂载、不新增FUSE或XFS样本。

## 主线保留与最终资格

主线只保留两份共同测试/基准及本报告，三份候选runtime与22叶专测不合入。最终主线全仓2233 PASS/28 SKIP/0 FAIL、meta race659/0/0、vet exit0；这些来自不变的baseline运行时，不能与候选681普通资格混淆。
主线385运行时Go/module输入逐SHA仍等于此前f217eae37d810d26b8a4ee5d456031337010d8715fb3e66cebaac855335f78e2的已构建源码：本轮复用build身份，没有新构建R7 CLI产品，两个预留产品路径均不存在。主线收据保留三个TMPDIR残留检查后只清owned路径的记录，实际外层exit0/SID空及最终目录移除另核。
功能、微筛及主线QA源码/生产两文件未变，main另核生产挂载不变；未部署、无权限或持久化语义放宽，不称完整xfstests或整体XFS达标。测试/基准作者参与报告，独立性仅指另一次原始artifact/公式复核。
