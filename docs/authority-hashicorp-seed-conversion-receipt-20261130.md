# HashiCorp seed 的 conversion receipt 绑定（2026-11-30）

`PrepareHashiCorpAuthoritySeed` 现在接受可选的 `ConversionReceiptPath`；CLI 对应 `compactfs server migration-authority-seed prepare --conversion-receipt <receipt.json>`。路径存在时，executor 在创建任何目标成员目录前读取并严格验证 receipt，绑定 Authority migration、target manifest、source fence ID/source cut、weighted membership digest、CPFSAIM1 artifact digest/size 以及 image 的 applied/head cut；任一漂移都 fail closed，目标目录保持未写入。

seed 仍然只生成每成员独立的 HashiCorp fresh identity、raft store 和 snapshot。其 bootstrap marker 与 seed inventory 保持 `initializing`，真实 `Node.Start` 完成 CPFSAIM1 restore 后才会产生 completed state；本步没有把 initializing inventory 接入启动门禁，也不复制 weighted `authority.db`、WAL 或 native participant 数据。

source runtime 的 durable fence 可能记录当前 source engine，而 conversion receipt 记录切换后的 target engine；校验绑定相同 fence ID/source cut，并按 target engine 规范化 fence digest，避免把运行时停止证明和目标转换证明混为两份记录。该路径仍是离线、同主机可测的 seed 证据，不提供跨物理机或掉电保证。后续仍需 receipt-aware `Node.Start` restore、native 参与者事务、operator drain/fence 及 quarantine/rollback 编排。
