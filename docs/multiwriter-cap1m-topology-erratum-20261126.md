# `709218d` 百万文件报告的拓扑勘误

[原百万文件报告](multiwriter-cap1m-709218d-qualification.md)的环境表，以及保留 raw/summary，
将 Meta 权重错误写成 120/100/80。startup argv 引用的三份保留配置均为 **1/1/1**，
优先级 **100/80/60**；voter 数量 3 正确。初始化 argv 的 `@1@100` 等字段与配置一致，
原 `709218d` 解析器也明确第三段是 weight、第四段是 priority。

独立只读补审绑定 108 个文件输入，62 项检查、0 失败；root 在给旧 MD 加注释前逐份重算
全部 SHA，确认无变化。输入包括 public MD/JSON、原始报告/summary/manifest、三份 Meta
配置、原审计程序和结果、97 份四阶段 worker JSON，以及原 Git runner blob。
另有原解析器和初始化接线的 Git blob 语义绑定。配置依据是保留 argv 引用的文件路径，
不是 exec 当刻配置内容的签证。

原 20 项审计 PASS 保留为历史事实，但其中 Raft 检查只核 voter 数、leader、head 和
ready/applied，没有校验 weight/priority。**原拓扑元数据完整资格撤回**。旧 raw、summary、
manifest、worker、配置、审计结果及公开资格 JSON 均不修改；旧 MD 只加顶部勘误，正文保留。
这是对此前三报告族勘误之外的独立补审，不能外推为所有历史报告都已核完。

四阶段从保留 worker 复算支持原性能数值，未重测：

| 阶段 | 原报告速率 | 本次处理 |
|---|---:|---|
| Seed | 429.873 files/s | 保留；setup-only |
| Lookup | 3,559.473 ops/s | 保留 |
| Stat | 1,761.788 ops/s | 保留 |
| List | 72,250 entries/s | 保留原显示舍入 |

本次未重跑原审计、产品、百万文件 workload 或二进制重建，也没有重新验证 inode sidecar、
双 Writer、崩溃或旧源码身份。原 bench worktree 目前已切换到其他 HEAD，原文最后的复算
命令只是历史记录，不能从该路径当前代码重建并宣称是 `709218d`；`/tmp` 也不符合当前约束。
如需新的重建，应从精确 Git revision 在 disk2/disk4 新隔离目录生成源码并另行绑定结果。

补审根：`/srv/compactfs-xfs/disk4/cpfs-cap1m-metadata-audit-20261126.im32cuvx`。
原件 SHA、实际字段、原 20 项审计范围及未重验项见
[机器记录](multiwriter-cap1m-topology-erratum-20261126.json)。

文档发布前，全仓 `go test ./...` 1.925 s（54 个 ok 包，全部 cached）、
`go vet ./...` 0.438 s、纯 Go `go build -trimpath -o bin/compactfs .` 1.267 s，均 exit 0，
CGO_ENABLED=0、GOWORK=off、短 disk4 TMPDIR。另核本地链接、JSON、原正文和其余
107 份历史输入 SHA。构建只是当前代码门禁，不能当作旧 `709218d` 二进制重建。
