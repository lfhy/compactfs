# HashiCorp receipt-gated seed process（2026-11-30）

`TestPrepareHashiCorpAuthoritySeedStartsThreeMembers` 现在走真实 weighted
source cut/fence/membership、CPFSAIM1 artifact、三成员 fresh seed 和 conversion
receipt。receipt 在任何 seed target 写入前验证；seed 仍发布 initializing inventory。

测试随后启动三个真实 mTLS HashiCorp Authority helper，等待每个成员的
`Node.Start` 完成 bootstrap marker、恢复三个 native participant 域并收敛应用 cut；
再读取 completed all-member inventory，把同一 bound receipt/inventory/target 按
receipt→inventory→target 顺序发布到三个 Authority runtime 目录。全部进程冷退出后
重新启动，显式 receipt startup gate 通过，集群重新选主并继续写入；normal 与 CGO1
race 均通过。

这是同一宿主 loopback/真实多进程与 mTLS 证据，不是跨物理机、掉电、weighted WAL
重解释或 operator drain/fence 资格。native domains 使用测试 fixture 的 canonical
digest，不能替代正式 native manifest/运维回滚演练。
