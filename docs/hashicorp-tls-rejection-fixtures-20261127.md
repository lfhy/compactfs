# HashiCorp TLS rejection fixture 修复

主树恢复性能候选后，全量 `go test ./...` 真实失败：一项指纹篡改预期返回 nil，另一项故障转移后的身份探针在 TLS 握手前收到非 TLS 数据。原失败源码为 `956d48f` 的 1379 个 Go/module 输入，完整 stdout/stderr 与中断门禁保留，不覆盖成 PASS。

第一项测试把随机指纹前缀固定改为 `00`；若原指纹已以 `00` 开头，输入完全不变。原失败没有记录指纹，不能断言该次恰是这个值。修复须保证合法指纹确实改变，并用固定 `00` 输入提供精确负控。
第二项在杀死 leader 后仍遍历原三地址，可能连接已释放、可被复用的旧端口。原日志未记录被连接地址/占用者，不能补造具体归属；修复绑定已验证存活的 survivor，并将错误 TLS、错误目标证书与超时保持为失败。

测试 accept-loop 在真实 `secureStream.Accept` 完成身份校验后发送私有 sentinel。客户端以 sentinel 判断接纳，以已验证目标上的关闭判断拒绝；不再用任意读取错误或超时推定身份结果。所有 listener、连接、goroutine 必须有明确所有权并等待退出，去除全局保留连接。

独立只读复审无阻断：确认 5 个 owned 文件逐字冻结、完整主树 map 相等、720 生产输入未改、三个负控与 normal/root 门禁原件一致。

本步仅修改测试与维护文档。生产 TLS、canonical hello、静态 pin、Raft/Authority/Lease/Fencing、quorum、RF3、Sync 与卷格式不变，不新增公共分布式接口，也不声称写入性能改善。

四个新边界测试覆盖 256 种指纹首字节、身份决定超时、dead-first 自有明文端点过滤，以及错误目标证书。657 份原测试逐字保持，2 份 fixture 适配，新增 2 个测试文件；1381 个 Go/module 输入，720 个生产/module 输入与 H 完全一致。

三个精准负控只恢复相应旧构造/分支语义：

| 负控 | 实际预期失败 | package / wrapper 秒 |
| --- | --- | ---: |
| 指纹首字节固定为 00 | 固定 00 输入未改变 | 0.002 / 0.700845 |
| 不过滤 exited target | 自有 dead-first 明文端口触发非 TLS 握手错误 | 0.005 / 0.449981 |
| 超时仍当接纳 | 未完成身份决定却返回 nil | 2.005 / 2.702605 |

三次均 exit 1，原日志保留，逐次恢复候选字节。最终定向 normal package/wrapper 2.674/3.004361s、exit 0，1381 输入前后不变。dead-first/错误 pin 的控制端点只验证探针；生产拒绝由原真实三进程 TLS failover 另行验证，不能混淆。

根门禁已完成：affected/full/相关包完整 race/vet/build 分别 6.258337/7.360232/9.111071/0.599679/1.250564s，均 exit 0、1381 输入逐次前后不变；全量中 54 包 ok，53 cached。实际命令、环境与原日志见[机器报告](hashicorp-tls-rejection-fixtures-20261127.json)。根 ELF 为提交前 parent956 + 测试/文档改动构建，不声称由将来的干净提交编译。

常规验证 `CGO_ENABLED=0 GOWORK=off`，race 为 `CGO_ENABLED=1`。TMPDIR、Go cache/module cache 与本任务运行数据均使用 disk4 隔离目录；不写 `/data1`，不停止用户服务。同宿主真实 TLS 多进程与 SIGKILL 只覆盖相应边界，不冒充跨物理机或物理掉电。

性能优化继续：Raft same-cut ACK 候选已经撤回，原候选和拒绝记录保留，待本独立修复提交后重新绑定文档恢复门禁及 owned 持久化等待诊断；整体性能差距与其余 Multi-Writer 验收仍 OPEN。
