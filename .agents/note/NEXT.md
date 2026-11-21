# 恢复与下一步

1. 先读根 AGENTS、CURRENT、ISSUES、最近提交和[验证环境](../../docs/multiwriter-environment.md)，检查 git status。
2. 优先修复远端原子追加：由 Meta 在有界上传计划内选择 EOF，完整上传不可变 chunk，最后一次 CAS 发布 size 和全部引用。已确认忙可重试，未知提交状态不能重放。
3. 接线 Native/SDK 和 Afero，再用两个客户端进程和 FUSE 验证同 inode 同时追加和完整记录。复用临时目录、端口、凭据和恢复门禁。
4. 后续分别验证安全的同文件 disjoint window 并发、显式 writer fencing、严格组故障回归、阵列及更大的可复现基准。
