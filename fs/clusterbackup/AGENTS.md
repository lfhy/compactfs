# clusterbackup：协调集群备份与离线恢复

继承[根约定](../../AGENTS.md)和 [fs 指南](../AGENTS.md)。

- Checkpoint 必须由共享文件入口先 backend drain，再持统一 authority barrier 捕获 namespace、placement、authority 三个同 seq 镜像。不能把独立时刻的两库快照包装为协调备份；Capture 不再调用任何会递归取得 authority gate 的操作。
- 上传在屏障释放后进行；三镜像和不可变对象根列表写入有版本、长度、XXH3-128 的 manifest，manifest 最后发布。发现与保留只依赖独立备份 backend 中的 manifest，不依赖在线 placement index。
- Restore 只写全新目录：先验证镜像、namespace/placement 引用及每个 Data 对象，再更新新 incarnation/epoch 并原子发布整目录。恢复后 authority 仍不 Ready；runtime 必须完成 Data 门禁更新/ACK、Recover、Activate。
- 持久 raw/staging 必须先排空，备份拒绝仍依赖本地 raw 或未消费 history journal 的 namespace。恢复不改源、不覆盖已有目标；损坏、未知版本、未完成上传不能作为可用备份。
- 通过 backend.Backend 复用独立 Local 目录或 S3；镜像用磁盘临时文件与流式 checksum，记录数、对象大小、镜像和 manifest 大小有界。
- 在线入口只接受 admin 控制 RPC；调用方必须先在共享文件服务 quiesce 中排空活动句柄和 backend，再进入统一 authority barrier。备份上传不得占用该屏障。离线恢复的 members 至少覆盖三个不同 Data nodeID/storage incarnation，并逐对象验证一个完整副本；输出配置必须匹配恢复后的新 incarnation/epoch，且不覆盖原配置。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/clusterbackup ./fs/clusterstore ./fs/clustermeta`；生命周期追加同包 race。真实 Local、双 DB、一致性屏障、失败上传/恢复、损坏/未知格式和源保留须覆盖。
