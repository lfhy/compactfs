# 批量 close 锁序切片复用（2026-12-04）

`direct.publish_commit_close_batch` 在成功拿到 K 个 `sharedFile.mu` 后，原实现又复制并按 inode 重新排序同一批文件，仅用于 defer 解锁。本步复用加锁时已经排序的 `lockOrder`，删除第二次切片分配和排序。重试时仍在每次身份校验后重填并排序，避免等待期间句柄/lease 变化造成旧指针复用；锁的获取与逆序释放保持一致。

Lease、CAS、Authority proposal、native Apply/Sync、RF3 receipt、mapping publication、Close 和未知结果恢复边界均未改变。此项只优化本地批量准备路径，不声称端到端文件吞吐或正式 old/current 性能资格；没有运行新的性能矩阵。

验证：

- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'Test(CreateDataWithLeaseBatch|DirectPublish|.*Publish.*Close|.*Batch.*Close)' -count=1`：PASS，28.723s。
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -count=1`：PASS，155.486s。
- `CGO_ENABLED=0 GOWORK=off go test ./...`：PASS，`fs/cluster/files` 109.404s。
- `CGO_ENABLED=0 GOWORK=off go vet ./...`：PASS。
- `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`：PASS。

测试和构建没有写 `/data1`，没有停止用户服务，也没有修改 engine2 worktree。
