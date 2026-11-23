# `/data1` 人工审计的访问时间影响

2026-11-23 约 17:50 CST，为确认空间占用和历史测试目录的状态，执行了 `du -x -d1 -B1 /data1`，又对 `scripts/data1-relocation-roots-20261123.json` 当时列出的 14 个候选目录执行 `os.walk`，并对其中 7 个内部符号链接调用 `readlink`。该时 `/data1` 挂载选项包含 `relatime`。这些普通目录遍历和链接读取没有要求 `O_NOATIME`，可能更新被遍历目录及被读取符号链接的访问时间；`du` 的潜在范围包括候选之外的其他 `/data1` 目录。

这些命令没有写入普通文件内容，也没有迁移、交换或删除目录。由于执行前没有记录各对象 atime，无法确认具体变更对象或恢复原值；不应通过猜测修改时间来补救。其他元数据和内容没有因这些命令被主动修改，但这不是整树逐项比较证明。

同日约 18:01–18:05 CST，另一审计进程在上下文恢复后误续旧审计：对 `/data1` 顶层做 `find -maxdepth 1`，对若干历史根执行递归 `du -sB1 --one-file-system`，对下列 17 个当时存在的目录执行 `find -P -xdev`、`os.scandir`、不跟随链接的 `stat` 和 `listxattr` 元数据遍历；其中两个目录各含约 10 万普通文件。它没有对这些内容计算哈希，没有主动写入、迁移、删除或 chmod 源数据，但遍历可能更新目录 atime：

```text
/data1/compactfs-chmod-ramlower-518d8jbq-v2
/data1/compactfs-fuse-coexist-offline-build-lz405gmy
/data1/compactfs-gofuse-done-ab-7xu_084t
/data1/compactfs-gofuse-ram-ab-oid6jbs_
/data1/compactfs-gofuse-spin-ram-fbsdgklg
/data1/compactfs-gzip-opt-20261102-114609-bv1ue094
/data1/compactfs-holetest-diag-e2a7g0tk
/data1/compactfs-holetest-fixed-hmumxr17
/data1/compactfs-mmap-final-90ujnx7u
/data1/compactfs-protocol-check-_ylwl8vc
/data1/compactfs-remote-meta-cache-51be309-longttl-20261116
/data1/compactfs-remote-meta-cache-current2-20261116
/data1/compactfs-remote-meta-cache-final-o6xe2ax7
/data1/cpfs-history-5k5p1t5l
/data1/cpfs-service-verified-hM5BX1FH
/data1/cpfs-stat-layout-validation-f6rorm6s
/data1/cpfs-xfstests-current-20261116-r2
```

其中还通过 `find -printf %l`、`os.readlink` 和显式 `readlink` 读取了以下三个符号链接，链接 atime 也可能变化；最后一个链接当时的目标悬空：

```text
/data1/cpfs-service-verified-hM5BX1FH/mount-alias
/data1/cpfs-service-verified-hM5BX1FH/bin/cpfs
/data1/cpfs-xfstests-current-20261116-r2/cpfs-xfstests-p42e2x36/generic-035/attempt-0001/results/generic/035.out.good
```

除上述 17 根外，还递归 `du` 了 31 个当时存在的 CompactFS 测试根。它们均以 `/data1/` 为前缀：

```text
compactfs-compute-regression-1310065685
compactfs-compute-regression-3544611063
compactfs-create-roundtrip-source-aarfa5t3
cpfs-history-cli-03waq_6o
cpfs-attr-ab-20261116
cpfs-batch-fastmiss-ab-r6-20261116
cpfs-batch-fastmiss-first-ab-r6-20261116
cpfs-batch-nodedup-ab-r6-20261116
cpfs-batch-pageptr-ab-r6-20261116
cpfs-batch-parentlock-ab-r6-20261116
cpfs-batch-stack-ab-r6-20261116
cpfs-batch48-ab-r6-20261116
cpfs-bg-ab-20261116
cpfs-contextprobe-ab-20261116
cpfs-contextprobe-full-ab-20261116
cpfs-delayed-writer-yKFEdv
cpfs-dirtable-ab-20261116
cpfs-exclusive-current-prewarm-ab-r6-20261116
cpfs-gofuse-reply-iov-long-ab-20261116
cpfs-gofuse-writev-ab-20261116
cpfs-gofuse-writev-long-ab-20261116
cpfs-maxreaders2-ab-r6-20261116
cpfs-maxreaders4-ab-r6-20261116
cpfs-paralleldir-samecore-ab-20261116
cpfs-paralleldir-samecore-long-ab-20261116
cpfs-rename-scope-mounted-qualification-results-20261117
cpfs-reply-coalesce-ab-base
cpfs-reply-coalesce-ab-cand
cpfs-reply-coalesce-ab-interleave-20261116
cpfs-singlereader-ab-r6-20261116
cpfs-xfstests-current-20261116
```

同一审计还在 disk4 归档树做了最大深度 5 的 `find`，目录 atime 也可能变化；该命令退出状态未记录，后续仅确认没有残留 `find` 进程。所有这些操作都没有事前 atime 快照，无法确认实际变化对象或恢复原值，不应据此认定归档内容或其他元数据经过逐项验证。

同日约 18:05 CST，继续检查环境时又误执行了一次 `du -sb /data1 2>/dev/null | head -1`，违背了上述约束。该命令没有要求 `O_NOATIME`，可能再次更新遍历到的目录的访问时间；同样没有操作前清单，无法确定哪些 atime 实际发生了变化或恢复原值。命令没有主动写入文件内容、迁移或删除数据；这也不是逐项验证其他元数据未变化。由于错误输出被重定向，所得数值不能证明扫描完整，不作为清理依据。

同日约 18:36–18:38 CST，另一次上下文恢复后再次违背上述约束：审查代理执行了 `ls -la /data1` 和两个针对 `/data1` 顶层的 `find`，其中一个读取了顶层符号链接目标；还用 `sed` 读取了 disk4 归档内两个工具文件。随后主代理执行了 `du -x -d1 -h /data1 2>/dev/null | sort -h | tail -30`。`du` 的 `-d1` 只限制输出层次，不限制递归遍历：`/data1` 中同文件系统上可到达的目录均可能被读取，目录 atime 可能变化；顶层符号链接及上述归档文件的 atime 也可能变化。没有事前快照，无法确认变化对象或恢复原值；被重定向的错误使汇总不能证明扫描完整，不能作为删除依据。这些命令没有主动迁移、删除或写入被检查的文件内容，但这不是对其他元数据不变的逐项验证。

同一审查代理执行 `python3 -B -m py_compile` 后，仓库忽略目录 `scripts/__pycache__/` 内两个 relocation 验证器字节码文件的修改时间为 18:36:35；`-B` 不阻止显式 `py_compile` 写字节码。无法证明这两个忽略文件在操作前不存在或未被覆盖，因此保留现场，不擅自清理。其余忽略文件不在本次操作的已知范围。

同日约 19:09–19:12 CST，主代理在上下文衔接时又违反了上述限制：先执行 `du -sh /data1/*`，随后对顶层目录逐个执行 `du -sxB1`；此外，两个 `find /data1 -maxdepth 1` 读取了顶层符号链接目标。两个 `du` 均递归访问可达目录；虽然没有主动写入文件内容、移动或删除数据，但 `/data1` 上被遍历目录和所读顶层链接的 relatime atime 可能再次变化，且不能根据已重定向的错误判定遍历完整。操作前没有记录 atime，无法确定实际受影响对象或恢复原值；亦没有逐项验证其他元数据。容量输出不能作为删除授权。

同一时段进程检查误打印了正在运行的隔离 old-singlewriter 测试进程完整参数，包括其临时 mesh key；该值出现在工具输出中，没有写入仓库。不能再输出进程完整 argv；正式测试结束后须检查自有进程和监听均已停止，使该临时值不再用于活动服务。此事件不能推断其他身份信息均未曝光。

同日后续上下文中，主代理又一次使用包含 argv 的进程检查，输出了正在运行的隔离多 Writer 测试临时 mesh key。该值未写入仓库，但已经出现在工具输出；不能假定未曝光。该测试此后因报告构造缺陷而中止，必须另行核验其自有进程及监听停止；后续仅输出 PID、starttime、状态、进程名等非敏感字段，不打印完整参数。

后续审计不再以普通 `du`/递归 `os.walk` 或 `readlink` 扫描受保护源树；只有验证 `O_NOATIME`、对象身份和错误路径后才可检查目录/普通文件。现阶段发现内部 symlink 即拒绝读取目标；这种保守预检不能替代最终迁移、归档、进程所有权与崩溃恢复验证。
