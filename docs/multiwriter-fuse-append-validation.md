# 两个 FUSE 挂载的远端追加对照

继续使用[实际验证环境](multiwriter-environment.md)及 [Native/Afero 追加测试](multiwriter-append-validation.md)的部署。两独立 FUSE 客户端经不同 Gateway，同一 inode 起始大小为 1,048,559 字节。每个 writer 写 24 条 4 KiB 记录，比较两挂载的所有记录、长度和完整内容。每轮在两 writer 写入前对齐开始，未约束写入完成的顺序。一个句柄先清除 O_APPEND 校验固定 offset 不扩长；另一个在普通打开后用 F_SETFL 启用追加。

| 同机版本 | 结果 |
| --- | --- |
| Native/Afero 改造后、FUSE 接入前 | 48 个 syscall 都返回 4096，最终文件只有 1,146,863 字节，少 24 条；runner 明确失败。 |
| 接入 WRITE 当前 flags 后 | 48 条都保留；最终文件 1,245,167 字节，两挂载一致。Meta term 1 强杀，原目录重开 term 2，第三个新挂载确认所有字节。 |

受测产品 SHA256 `c448d085e74ee505e6c74368c80df954a24e6e70ee87c78925b34b5e9edeaf8d`。基线与候选的本机原始报告位于 `/data1/cpfs-multiwriter-Racp62/fuse-append-before.json` 和 `fuse-append-final.json`。两轮为行为对照，无吞吐结论。内核可拆分大请求；FUSE 回包也没有承载全局追加位置的字段。

重跑：按 [Native/Afero](multiwriter-append-validation.md)的构建命令生成产品与 helper，向同一 runner 追加 `--fuse-append`。再执行根 go test/vet/build，以及 `COMPACTFS_TEST_FUSE=1` 的 `./export/fuse` 普通和 race 回归（race 同时包含 `./fs/cluster/files`）。宿主有两个失联的已有挂载导致 `df -Th` 失败；复验在 `unshare -m --propagation private` 中，仅从子命名空间的挂载视图移除那两个死挂载；宿主挂载仍保留。没有挂载任何生产卷。

私有命名空间内普通挂载回归退出码 0（3.333 s），挂载 race 回归退出码 0（FUSE 63.877 s、files 17.991 s）。根普通全量 test、vet 和纯 Go 产品构建均通过。
