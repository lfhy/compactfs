# `/data1` 旧 FPGA/QZ 工件可恢复迁移（2026-11-23）

本轮按用户“可以挂载到其他盘”和继续清理 `/data1` 的要求，把 16 个已无进程、
worktree 或嵌套挂载引用的旧 FPGA/QZ 测试工件从 `/data1` 迁移到独立 NVMe
文件系统，并在原路径保留绝对符号链接。流程是先完整复制、逐文件与硬链接校验，
再用 `renameat2(RENAME_EXCHANGE)` 原子替换每个顶层目录，验证原路径的全部
226,953 个普通文件，最后才删除同盘 staging 中的旧目录。它不是物理擦除，
归档仍占用 disk1；但 `/data1` 的命名空间和空间占用已实际释放。

## 范围与安全门

迁移根：

`/srv/compactfs-xfs/disk1/data1-relocate-20261123j.OcyNDj`

源挂载为独立 XFS：`/dev/nvme3n1 -> /data1`，无候选嵌套挂载。精确纳入的 16 个
顶层目录为：

- `fpga-multialgo-20261101-155656`
- `fpga-algorithm-opt-20261101-xnr5z9nf`
- `fpga-minlz-20261101-ivc6h9nl`
- `fpga-algorithm-test-20261030`
- `fpga-sixgb-20261101-133035`
- `fpga-compression-optimize-20261031-235541`
- `fpga-qz01-fix`
- `fpga-qz01-rtlonly`
- `fpga-qz01-resetall`
- `fpga-qz01-fifo2048`
- `fpga-qz01-hls2025`
- `fpga-qz01-hls1536`
- `fpga-hls-regenerate`
- `fpga-hls-regenerate-1536`
- `qz01-hls-avoid-static`
- `qz01-hls-reset-patched`

复制前门禁确认这些源都是普通目录、不是 symlink、目标不存在。独立 `/proc`
扫描 0 个活动 cwd/fd/mmap/cmdline 引用；Git worktree 为 0；候选下无嵌套挂载。
`guard-before.txt` 中的普通 `pgrep` 会命中执行该 guard 的 shell 自身，因此该
自匹配不能当作文件使用者；复制后独立扫描的 `active-reference-check.txt`
结果为 `active_references=0`，worktree 和嵌套挂载均为空。

保护边界没有扩大：没有触碰 `datanext2-s3-2t-20261118`、`tiered-vgpu`、
`models`/AI、活动 `jcache*`/`media-gateway`、xfstests、`cpfs-xfs`、当前
Multi-Writer 证据或活动 worktree。

## 归档与完整校验

复制命令保持 all metadata、symlink target、sparse 与同一调用中的硬链接关系：

```bash
cd /
cp -a --reflink=never --parents -- "${exact_16_paths[@]}" "$relocate_root"
```

归档与原树均有：

| 指标 | 值 |
| --- | ---: |
| entries | 232,981 |
| 普通文件 | 226,953 |
| 目录 | 5,997 |
| symlink | 30 |
| Unix socket | 1 |
| 普通文件逻辑字节 | 40,214,187,903 |
| 硬链接组 | 1,466 |
| 硬链接路径 | 4,378 |

唯一非普通/目录/symlink 项是
`fpga-multialgo-20261101-155656/fs-pre-reboot/worker.sock` 的 0-byte Unix
socket，复制前后均由 `lstat` 识别，不应连接。归档 `du -sb` 为
39,640,995,370 B（硬链接去重后的逻辑计数），分配空间为
40,119,734,272 B。

`compare.json` 的独立比较结果：

- 缺失和额外路径：0；
- 普通文件 SHA-256 不同：0；
- type/mode/uid/gid/文件 size/mtime/symlink target 不同：0；
- 源与归档硬链接组成员集合相同，1,466 组全部相等；
- `passed=true`。

`source-files.sha256` 和 `archive-files.sha256` 逐字相同；
`source-hardlink-groups.tsv` 和 `archive-hardlink-groups.tsv` 逐字相同。
源和归档 metadata 清单本身 SHA 不同，唯一预期差异是目录 `size` 随目标文件系统
改变；比较器只对普通文件比较 size，对目录比较 type/mode/uid/gid/mtime/target。

## 原子发布与最终路径验证

每个原路径采用同文件系统 `renameat2(..., RENAME_EXCHANGE)`，把已存在目录和
预先创建的绝对 symlink 原子交换；旧目录随后在 `/data1` 内移入 unique staging。
16 个交换和 staging 移动全部成功后，先验证原路径 symlink 目标，再完整重算
226,953 个文件，才删除 staging 中的旧树。

- 16/16 原路径为绝对 symlink，`realpath` 精确指向迁移根下的对应目录；
- 发布后 `sha256sum -c --strict source-files.sha256`：
  226,953/226,953 OK，FAILED 0；
- 删除旧 staging 后再次完整执行同一校验：
  226,953/226,953 OK，FAILED 0；
- 通过原路径 `stat` 复核全部 4,378 个硬链接路径，与原归档 dev/inode 完全一致，
  1,466 组无错误；
- 最终原路径树仍有 226,953 普通文件、30 symlink、1 socket、精确
  40,214,187,903 普通文件字节；额外 16 个“目录”只是被遍历的 symlink 根。

QZ 组跨目录硬链接没有被拆开，也没有通过 `realpath`/`find -L` 重写内部绝对
自链。30 个内部 symlink 中，12 个相对链接全部有效；18 个绝对链接在迁移前
源清单中就已悬空，本次只逐字保留 target，不会创建原本不存在的目标。依赖
`/data1/<name>` 的有效内部链接继续通过新的 symlink 根解析。

## `/data1` 空间变化

| 指标 | 迁移前 | 迁移后 | 变化 |
| --- | ---: | ---: | ---: |
| `/data1` used | 2,320,938,237,952 | 2,290,138,906,624 | **-30,799,331,328** |
| `/data1` available | 1,517,942,157,312 | 1,548,741,488,640 | **+30,799,331,328** |
| `/data1` inode used | 1,562,077 | 1,332,024 | **-230,053** |
| disk1 used | 862,912,655,360 | 903,352,598,528 | **+40,439,943,168** |

`/data1` 释放的 30.799 GB 是实际 `df` 增量，小于普通文件逻辑字节 40.214 GB，
因为源树包含硬链接、XFS 分配和元数据开销；不能把两个数字混为同一个物理量。
disk1 增量包括归档数据、目录和硬链接元数据，归档仍占约 40.44 GB。这是可恢复
的跨盘迁移，不是全系统物理擦除。

迁移后 `/data1` 仍使用约 2.29 TB。主体仍是受保护的活动/用户数据，因此本轮
没有为了追求数字而触碰 `datanext2`、`tiered-vgpu`、AI/模型、xfstests 或
CompactFS 证据；后续候选必须继续逐叶审计和归档，不能按目录名前缀直接删除。

## 证据与哈希

证据都在迁移根的 `docs/`：

| 文件 | SHA-256 |
| --- | --- |
| `compare.json` | `d1f6033e0ebe39eb3c7af4d717d4d0493c176d074832760fedc5a46bd2e75aab` |
| `source-files.sha256` / `archive-files.sha256` | `ddf94e4d082b9070afd0f92da50db786fef9fa1d81bb90cb88df267d25261c2c` |
| `source-metadata.tsv` | `59da6247a58c201bf2d69e08aa9e83ab7c198aa68bcb5815578ba6eb4a947d77` |
| `archive-metadata.tsv` | `89c48158a41249742df4475e080d71b779ab673512c4433c3b99753c192760b0` |
| `source-hardlink-groups.tsv` / `archive-hardlink-groups.tsv` | `98dc11c41c688d3c595557dcc0912e722654c54efc13de5360aab25185c7cde7` |
| `path-files-sha256-check.txt` / `final-path-files-sha256-check.txt` | `bd1de867ba64d6ef47afda94ab2c22f252b87f6a631c21c7763dfdc0b005fde7` |
| `published-symlinks.json` | `0d0ccc0b28ccb76993bee37849751ca09b7e1a31cebd2530892f790507524905` |
| `active-reference-check.txt` | `34d56e6c92f47c64c45c9f7babc7819d5647ff0f552648e7eba6bd9579e9fe89` |
| `df-after.txt` | `92b340f5bd73a61b57c08de45248a97b0ead0b053c482b52f0ccd4915d7dff79` |

`guard-before.txt` 和 `df-before-delete.txt` 也留在证据根，保留原始 `df`/inode/
mount 快照。大型 manifest、check 输出与归档 payload 不复制进 Git。

## 恢复方法

数据已经保留在迁移根，不必“恢复”才能继续读取。若要把某个路径恢复成
`/data1` 上的真实目录而不是 symlink：

1. 停止所有可能访问该路径的进程；
2. 先确认 `archive-files.sha256` 全量校验通过；
3. 将原 `data1/<name>` symlink 临时改名，不直接覆盖；
4. 以 `cp -a --reflink=never` 将归档复制回新的空路径；
5. 比较 SHA、size/mode/mtime、symlink 和硬链接组；
6. 只有复制和校验成功后才删除临时 symlink 或归档副本。

不要删除迁移根后再期待 symlink 可用；迁移根和 disk1 文件系统是当前原路径的
实际数据所有者。

## 边界

- 本证据只证明上述 16 个静态旧工件的复制、硬链接保持、原子路径替换、删除前
  与删除后完整 SHA 一致；没有执行 FUSE、Raft、benchmark、RAID、掉电或硬件
  故障测试。
- 迁移跨两个 NVMe/XFS 文件系统，不是备份到独立机器或对象存储；disk1 故障会
  同时让原路径 symlink 失效。
- symlink 兼容旧绝对自链，但任何对 `/data1/<name>` 的 lstat-vs-stat 或“禁止
  symlink”安全策略会看到新的根类型；目前没有活动进程或 worktree 依赖该类型。
- `/data1` 的主要 2 TB 级空间仍然受保护，本轮没有宣称已经解决全部容量压力。

机器可读精简结果见
[`data1-relocation-20261123j-summary.json`](data1-relocation-20261123j-summary.json)。
