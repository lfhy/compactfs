# Auth 首个命名空间权限策略修复（2026-11-30）

原实现成功创建第一个命名空间后，默认用户的 principal alias 仍可签票；要求精确 originating AK 的 MultiUser 策略要等到下一次 mutation 才生效。原因是 bbolt 写事务中的 `Bucket.Stats().KeyN` 来自已落页状态，遗漏该事务刚插入的 namespace。

[`store.go`](../fs/cluster/auth/store.go) 改用当前事务的 cursor 检查第二个 namespace key。namespace、MultiUser header、撤销 feed 与 native applied marker 仍在原单个 Update 中提交，成功后才发布 RAM snapshot；没有增加共识命令或改变 Sync 边界。各副本按原 ordered Apply 执行同一派生规则。

打开旧 schema 2 数据库时，若实际已有多个 namespace 则单向修复 header.MultiUser=true。保持所有非 header 原始记录，包括完整 applied marker、sequence/hash、credential、墓碑、撤销 feed 和审计；启动配置中的旧 MultiUser=false 不会使其回退。不改卷格式、Auth schema 或记录编码版本，也不从旧 JSON 重建账号。default-only 库继续兼容原 alias；Meta 服务 alias 保留控制面语义。

[`multiuser_apply_test.go`](../fs/cluster/auth/multiuser_apply_test.go) 使用真实 HTTP/WebSocket 管理和签票：首次 CreateNamespace 后立即拒绝用户 alias、接受精确 client AK 和 Meta 服务 alias；随后重开仍保持策略。第二例构造旧实现留下的 false header，重开后逐 bucket/key/value 比较所有非 header 原始记录，并检查直接 Issue 同样不能绕过策略。

## 实测与证据

隔离目录为 `/srv/compactfs-xfs/disk4/cpfs-auth-multiuser-20261130.5o9g8uvl`，TMPDIR 为其中 tmp-path.txt 指向的独占 disk4 目录。没有使用 /data1。旧生产代码加相同回归测试，两例均真实失败，日志 `old-focused.log`、命令和退出码 `old-focused.json` 保留。最终源码加强了所有非 header 记录原字节比较；最终定向 normal、受影响 Auth/cmd-auth normal 与 race 已退出 0。

主树最终六项 QA 均实际退出 0：定向回归、Auth/cmd-auth 包测试、两包 race、`go test ./...`、`go vet ./...`、纯 Go trimpath 构建。普通测试/构建使用 CGO_ENABLED=0，race=1，全部 GOWORK=off。完整命令、耗时、环境和日志 SHA256 见 `final-qa-results.json`，其 SHA256 为 `f1d17049622a80fbafc85e2c42cdcde4c68ac92a7f3bb250c90a6d4196c3c98a`；源码和 ELF SHA256 另存 `final-source-and-elf.json`。受影响 Go 文件 gofmt、差异空白与新增本地链接均检查。独立只读审查未发现 blocker。

该步修复权限生效窗口并允许后续 native snapshot 校验合法多 namespace 状态，不是性能提速或 HashiCorp 完整迁移证明。约 20× old/current 写差距、正式当前 HEAD 对比、operator drain/fence、WAL/native 转换、跨物理机和物理掉电继续 OPEN。
