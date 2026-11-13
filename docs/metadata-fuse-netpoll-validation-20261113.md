# runtime-netpoll：RAM FUSE 负向验证（2026-11-13）

12例一次完成、0错误，但候选在P1/P16全部六个配对中均降低吞吐，配对中位分别为−13.31%/−11.31%。本轴拒绝外部fork，不引入产品。完整12行、全部配对、分开的helper/daemon CPU和冻结证据见[机器报告](metadata-fuse-netpoll-validation-20261113.json)。

## 唯一变化与范围

stock为官方go-fuse v2.12.1；外部候选只改 `fuse/fusefd.go`：在NewFile前设O_NONBLOCK，以 `SetReadDeadline(time.Time{})` 验证runtime poll注册且不设置超时，读通道改为RawConn.Read，EINTR重试、EAGAIN交Go poll等待，写仍Control。两版共同RAM Node/TTL/权限/helper业务逐字不变，每代仍只有一个FUSE FD。真实 `/proc/<pid>/fdinfo` 确认候选FUSE FD同时具有NONBLOCK和本进程eventpoll tfd注册，stock观察中两者均无；HTTP socket使用epoll不代替FUSE FD证据。

daemon/helper均GOMAXPROCS8、CPU0–7；十万文件、P1/P16、至少2秒且至少两个完整pass。Entry/Attr TTL1小时、SetAttr wire TTL0，仍为无持久化RAM属性控制组。三轮AB/BA/AB，中轮P先后反转。4例32文件smoke（2代×P1/P16）仅证明此小功能路径；正式12例共630万成功API，最短2.0547秒。未添加修改重试、替换样本、profile或扩大矩阵；额外SETATTR共2次，原因未知。

## 保留的结果

吞吐列是各组三点中位数；变化列为同轮候选/stock配对。CPU/op变化只指混合观察窗口：helper API邻接RUSAGE_SELF与daemon较宽HTTP观察，绝不是精确API/syscall CPU。逐项helper/daemon值和上下文切换保留在JSON。

| 并发 | stock ops/s中位数 | netpoll ops/s中位数 | 三轮吞吐变化 | 配对中位 | 配对混合CPU/op中位变化 |
| --- | ---: | ---: | --- | ---: | ---: |
| 1 | 92,180 | 80,050 | -13.31%, -10.29%, -13.86% | -13.31% | +62.23% |
| 16 | 435,940 | 386,620 | -10.65%, -15.10%, -11.31% | -11.31% | -27.64% |

P16的观察CPU/op下降没有抵消吞吐回退，P1观察CPU/op同时增加。预先门槛要求一个并发的三轮均提升至少10%、另一并发各轮不得低于−3%，且混合观察CPU/op各轮不得增加超过10%；该候选未通过，不继续fork投入。RawConn.Read串行同FD读取、handler仍可并发是源码事实，本轮没有证明读锁就是吞吐损失原因。

## 清理、证据与限制

6代正式及2代smoke全部普通卸载、等待Serve结束后报告并观察进程wait=0；自有PID/socket/mount均无残留，源/ELF及生产挂载/文件守卫通过。结果raw保持原样。外部根为 `/data1/compactfs-fuse-netpoll-ram-0t4058h2`：正式raw SHA `221742d2b8730fd7f38d7d8116381729aea999f6704b7f03845437013e9221d9`，summary SHA `f0892333827bfb9e7494de17f2228cb3b0abd45428933d966d7c446de167e678`；其余runner/plan/binary/receipt绑定见JSON引用。

这里只覆盖短header/attr元数据回复；没有同轮XFS、真实core/WAL持久化、产品全量回归，也没有payload/splice/retrieve/IOCTL/提前中断/abort或非Linux正确性验证。三对筛选不是统计显著性或数学上限；[先前受污染GMAX探索](metadata-fuse-gmax-exploration-20261113.md)独立保留，不混合条件、比值或默认值结论。产品继续使用官方依赖原路径。
