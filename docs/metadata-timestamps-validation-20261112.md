# FUSE 元数据时间语义验证

三种时间现在由共享 Namespace 独立保存：atime、mtime、ctime；FUSE 和 Afero 不再用 mtime 代替其他时间。默认 noatime，普通读取不增加元数据写事务。显式 utimens/Chtimes 保留未设置的字段，UTIME_NOW/OMIT、Unix epoch、负秒和远超 UnixNano 范围的年份都有回归覆盖。

数据写入携带 Namespace 内的顺序票据，mtime/ctime 分别排序。延迟编码、raw 写回和引用替换不能覆盖较新的显式时间、chmod 或 link ctime。创建、删除和 rename 的父目录时间随目录事务更新；失败不发布 RAM 状态。journal 精确保留原始时间，恢复先按日志顺序重新建立票据，再提交引用。

这一步将 metadata schema 升为 v4、历史编码升为 CPFSHV03、复制批次升为 v2、默认/命名空间文件协议升为 v3/v4；卷和 codec registry 仍为 v2。新编码使用 presence、带符号秒和纳秒，不自动读取或迁移旧 schema。只操作新测试卷，未更新已安装程序或已有挂载。

独立实现树通过完整纯 Go 测试、vet、构建和相关包 race。主树合入 Lookup、共享 mmap 与写回取消修复后再次完成全量纯 Go 测试、vet、构建及六个相关包 race。真实内核 utimens、link、rename、noatime，以及 journal 强杀恢复、备份迁移和延迟写入的精确时间检查分别保留原始证据。

实际上游 xfstests 提交 `d07dca72d2455f4ba8c660ad4c008541ccccb707` 中，generic/221、236、309 在 bbolt/Pebble 均通过。主树修正预挂载 helper 的 MS_NOATIME 后扩展到每引擎 26 例，结果各为 **19 PASS、1 FAIL、6 NOTRUN、0 HARNESS_ERROR**：035 的打开后删除仍失败，005/023/024/025/360 需要 symlink，184 需要设备节点。这是这一步的真实结果，后继功能另行验证，不将 NOTRUN 计为通过，也不等同于完整 xfstests 认证。

初次主树 opt-in race 暴露了两个独立问题：写回队列取消及测试程序与 FUSE 同进程 mmap 的 Go runtime 等待。前者已经独立修复；后者由独立测试夹具修改解决。原始失败日志保留，未以重跑覆盖。源码、日志、二进制及逐例报告摘要见[原始记录](metadata-timestamps-validation-20261112.json)。本轮没有正式磁盘吞吐对比。
