# old/current coordinator work-root guard（2026-12-04）

本步修复 `scripts/compare-old-singlewriter.py` 的验收编排边界。`benchmark-multiwriter.py` 已要求真实 workload 根目录解析后位于 `/srv/compactfs-xfs/disk2` 或 `disk4`；旧 coordinator 之前只在宽泛 `/srv/compactfs-xfs` 下做参数检查，`--allow-any-work-root --execute` 可能让 legacy 先创建目录、编译并启动，随后 current 子 runner 才拒绝同一根目录。这会留下部分对比工件，不能形成有效 A/B 结果。

现在 `execute` 在 file-record floor、`mkdtemp`、legacy build 和任一 workload 前调用 `validate_execute_work_root`。它复用 child 的规则：候选路径必须在 disk2/disk4 词法范围内，解析后的真实目录也必须在两棵根下，且必须已经存在。symlink escape、disk1/disk3、`/data1` 和宽泛 `/srv/compactfs-xfs` 都会 fail closed。`--allow-any-work-root` 只保留给 dry-run provenance 检查，不能放宽真实执行。

新增的 Python 回归不启动 Go、服务或 workload，验证宽根、显式 `--allow-any-work-root`、symlink escape 都在 floor/build/run 前拒绝；disk4 合法根先通过 root guard 再到既有 floor/工作目录门禁。脚本测试共 55 项，全部通过。该修复只保护证据和清理顺序，不改变产品、Sync、quorum、卷格式或性能数据。

正式 old/current 对比仍未运行：每个独立矩阵的 1,000,000 文件对象/操作记录上限需要完整保守预算；历史累计账本不改。跨物理机、掉电、RAID/EC 和 Multi-Writer 扩展性不由本步推出。
