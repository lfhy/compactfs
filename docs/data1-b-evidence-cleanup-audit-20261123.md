# `/data1` B 级证据与扩容清理复核（2026-11-23）

## 结论

本轮只读扩展审计没有发现可自动回收的大块数据。`/data1` 当前约 2.1 TiB
占用中，主体仍是活动 `datanext2`、`tiered-vgpu`、AI/模型/checkpoint、FPGA、
xfstests 和受保护的 CompactFS 证据，不能当作垃圾目录清理。

唯一明确的下一批 B 级候选仍是三个旧 Multi-Writer smoke evidence 根：

| 根 | HEAD | worktree admin | entries | 分配块 |
| --- | --- | --- | ---: | ---: |
| `/data1/cpfs-mw-evidence-329bfab-kSU5Cw` | `329bfabcbc238559490d92b1b1fde0eb7fef54f6` | `.git/worktrees/src1` | 1,895 | 82,821,120 B |
| `/data1/cpfs-mw-evidence-91cbf24-yLlwDY` | `91cbf24c84ca6591fde7d6995872506652c11198` | `.git/worktrees/src3` | 1,921 | 83,472,384 B |
| `/data1/cpfs-mw-evidence-a29db58-BKI20a` | `a29db5870ba6c870e47e212009a538a99b25bc9d` | `.git/worktrees/src` | 1,892 | 82,690,048 B |

合计 5,708 entries、5,382 个普通文件、326 个目录、248,983,552 B
（237.45 MiB）分配块。三者除被 `.gitignore` 忽略的 `src/bin/` 外均为 clean
registered detached worktree；`329bfab` 不在任何命名 ref 中，必须为每个精确
HEAD 保存并验证真实 Git bundle 后才能解除登记。

**执行更新：本批已于 2026-11-23 在正式 benchmark 仍运行于独立 disk1 时完成。**
三个根先整根归档到 disk4 并完成源/归档双向校验、HEAD bundle/clone 和实际恢复
演练，再以无 `--force` 的 `git worktree remove` 解除登记，最后用源 manifest
逐项 `unlink`/`rmdir`。原路径均 ABSENT，归档与删除日志见
[执行记录](data1-b-evidence-cleanup-20261123.md)。下面的门禁和恢复要求保留为
已执行协议与后续审计依据；归档是当前数据所有者，不得再次删除。

## 其它审计结果

- `/data1/cpfs-xfstests-current-20261116` 是明确的 `KeyboardInterrupt`
  失败产物，但只占 106,496 B（104 KiB）；成功证据已由另一 `-r2` 根提供。
- `/data1/compactfs-history-noreplace-x55rn5f8` 是 11.25 MiB 的脏 evidence
  worktree，含 5 个 staged 变更、953 个 index entry 和独有验证内容，不能按
  普通垃圾处理。
- 15 个 scratch/patch/backup 合计只有 192 KiB 分配，不能排除是唯一历史副本；
  102 个无引用小文件合计 560 KiB，来源未证明。以上都默认保留。
- 3 个零字节日志没有容量收益；顶层唯一 PPROF 有 4 个精确引用，不是孤立文件。
- 活动数据、76 个迁移 symlink、FPGA/QZ 资产和固定 Git 快照引用项均未触碰。

## B 级执行门禁

benchmark 及其所有后代完全退出后，才允许按以下顺序执行：

1. 重新验证 PID、进程引用、mount、worktree 登记、clean/ignored diff、
   HEAD/tree/index 与 manifest；任何变化都重做审计。
2. 在 disk4 新建唯一 staging，整根复制三个 wrapper、ignored binary 和空目录；
   单独复制 `src1`、`src3`、`src` 三个 admin 目录及空 `refs/`。
3. 为三个 HEAD 生成真实 bundle，验证 object closure，不把 preflight 哈希当作
   已保存证据。
4. 对 5,382 个文件做 source↔archive 双向 SHA 及有意义 metadata 比较，保存
   index digest、HEAD/tree 和 `.git`/`gitdir` 原始 bytes。
5. `sync -f` 后使用 `renameat2(RENAME_NOREPLACE)` 发布唯一 archive；再复验。
6. 复验通过后，才执行不带 `--force` 的三条精确 `git worktree remove`。
7. 使用限根、`lstat`、manifest 驱动逐文件 `unlink` 与自底向上 `rmdir`
   删除外层残余；禁止父目录、变量、glob 或递归 `rm -rf`。
8. 恢复必须同时覆盖 wrapper、三个 admin、原始 `.git` 指针和 HEAD bundle；
   `git worktree repair` 不能重建已删除的 admin/index/reflog。

跨盘归档是当前数据所有者，不是物理擦除；不能再次作为垃圾删除。

## 审计证据

机器审计保存在 disk4：

- `/srv/compactfs-xfs/disk4/data1-b-cleanup-audit-20261123T070500Z.cF8uLx/FINAL-REPORT.md`
- `/srv/compactfs-xfs/disk4/data1-expanded-audit-20261123T072135Z.kNSYOd/REPORT.md`
- `/srv/compactfs-xfs/disk4/data1-expanded-audit-20261123T072135Z.kNSYOd/SUMMARY.json`
- `/srv/compactfs-xfs/disk4/data1-expanded-audit-20261123T072135Z.kNSYOd/SHA256SUMS`

报告中的完整 inventory、SHA、Git object closure、admin index digest 和恢复步骤
是归档前必须重新核验的对象，不复制到本摘要以免产生第二份失真的清单。
