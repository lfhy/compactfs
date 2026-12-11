# Current-HEAD group-commit screening（`615aa1fc`，2026-12-11）

本文记录 clean 当前 HEAD 上一次同 ELF、同矩阵的 weighted Authority group-commit
off/on 筛选。它是同宿主 loopback 诊断，不是随机化重复、100k/1M、跨机、物理掉电、
torn-write、24h 或正式性能资格，也不新增 PASS。

## 1. 身份与矩阵

| 项 | 值 |
|---|---|
| source commit | `615aa1fcc14d96d28228a0faf0421c22ca1746ff` |
| parent | `ecd838920f47297ad1ee645c10402730d5fd2312` |
| clean source | `git status --short` 为空 |
| product ELF SHA-256 | `0d4d04d1da2c9e445f3d8ff29f8b2e0d31c33dc9eb4d7ba6a77e5cc9ddc5f707` |
| client SHA-256 | `4ca1d5da6aa18a61ebbc10172c03ce1a327f7fecb3792a5cd2c2fd1ea8b95693` |
| runner SHA-256 | `b0d46723b31d4742e154447b9ff75971bd0d2b66837442ace06350ae72be095e` |
| topology | 单 Gateway + Auth + 三 weighted Meta voter + 三独立 RF3 Data，全部 loopback TCP |
| workload | `writepath`，10,000 个 4 KiB 文件，8 个独立 SDK writer 进程 |
| sync | strict metadata reads、RF3 backend commit、显式 `File.Sync(true)`，0 failure、full readback |

两格都由 runner 从同一 clean source 新建隔离根并分别构建 ELF；两次得到的 product
ELF、client 和 harness SHA-256 完全一致。唯一计划差异是每个 Meta 是否收到
`--authority-group-commit-window 250us --authority-group-commit-callers 8`。

## 2. 实跑结果

执行顺序为 off、on；每格使用新的三 Meta、三 Data、Auth、Gateway 与 writer 进程。
这不是交错或随机化重复，因此以下差值只用于判断是否值得继续投入。

| lane | wall | files/s | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|
| off | 74.684548s | 133.897 | 46,763us | 73,739us | 84,703us |
| on 250us | 82.467143s | 121.260 | 52,662us | 81,414us | 97,298us |
| on 相对 off | +10.421% | -9.437% | +12.615% | +10.408% | +14.870% |

- off：10,000/10,000 操作成功、0 failure、`full_readback=true`。
- on：10,000/10,000 操作成功、0 failure、`full_readback=true`。
- 两格都声明一个 RF3 checkpoint、20,000 个新后端对象的跨三 Data 内容关联；
  runner 明确说明这只是 checkpoint 内容关联，不是每次成功写的 receipt transcript。
- 两格各记录 16 个 owned process（三 Meta、三 Data、Gateway、Auth 及 8 writers），
  结束后 `still_running_owned=[]`，没有残留 CompactFS 进程。
- 每格 namespace/regular-file/操作记录均为 10,000，低于每个独立矩阵
  1,000,000 对象/记录的硬上限。该 profile 没有执行 100k/1M、RAID/EC、
  SIGKILL、跨物理机或掉电矩阵。

## 3. 结论与边界

当前产品 create+lease 与 publish 路径都声明共享的 `namespace`/`writerlease`
domain。多个 scalar writer 因此不能安全合并进同一 Authority range；250us 窗口
没有转变为一个可跨 caller 合并的写入批次，反而给共享-domain caller 增加调度和
重试延迟。本轮结果是明确负向：group commit 继续保持默认关闭，不把这一格写成
吞吐优化，也不为凑收益放宽 domain 匹配、关闭 Sync 或改变 lease/fence/CAS。

## 4. 证据

- off root：`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-h1h8gk0s`
- off `report.json` SHA-256：`2968a83d730d43aaf92a5d1420479c16798ac2c7ebb3e50666744dfe18d5bfb5`
- off `report-summary.json` SHA-256：`513bb400578b0e25c15f05454ee8a0ed20a8964b9e88be67c2abf70fe0686985`
- on root：`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-b4xudvh3`
- on `report.json` SHA-256：`76da00a007680cef76b34aa7ede7670ef5cf9c9a715ed32e21c82c058cd5f2bb`
- on `report-summary.json` SHA-256：`e1573f98b85f5c3afcb85aee3e14067321f4a870783ac0a2ebbb18b6fc70d136`

所有实验数据只写 `/srv/compactfs-xfs/disk4`；未读取、停止或清理 `/data1`
上的活负载。跨物理机、物理掉电、100k/1M、32+ writer 尾延迟、24h 与正式性能
仍 OPEN。
