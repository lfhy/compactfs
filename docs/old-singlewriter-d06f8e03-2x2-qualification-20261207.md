# 当前 HEAD old/current 2×(1,000/10,000) 对比（2026-12-07）

本轮按每个独立矩阵最多 1,000,000 个文件对象/操作记录的口径，声明并实际运行
2 轮 × 1,000、10,000。生产者保守下限为 687,398（逻辑操作 643,398 + leader
create Authority/Raft 记录 44,000），低于上限但仍标记 `not_proven`，因为它不含
副本、native KV、backend 文件及工件记录。默认 3×(1k/10k/100k) 未变。

两侧均为 clean detached checkout。legacy 为
`f761ef6e81df0251e7d88975bea052b35d62916c`（tree
`12c5a669cb345c45d94996a6805a4b35e434297f`），current 为
`d06f8e0307477252afba336d9c6d17929e67e8fa`（tree
`673d9c39fccbf4d6792f096c2b8d3eef5fad8f12`）。运行根为
`/srv/compactfs-xfs/disk4/cpfs-oldcmp-d06f8e03-2x2.0DHkSa1E/work/cpfs-oldcmp-a1odhyio`，
没有使用 `/data1`。总 wall time 为 1,889.881s，四个 current stage 和四个 legacy
stage 均成功、零失败；current product ELF SHA-256 为
`a95201b452b8f5b30e3bd87a58a566f78e8b99468a4b20278150acc1d6247868`，client ELF
SHA-256 为 `17df120b77eeac36e8a7c133500c69f227f0e48542e610f9872f4ceff445ed6c`。

最终 producer 报告位于 `reports/comparison.json`，SHA-256
`186d32bdbd4698f60d3447031249a23197679b7efe3f1e88688d76c2ca842268`。独立
verifier 重散列 26 份 ELF/raw/final 工件并通过 18 项检查，输出
`reports/verification-pass.json`，SHA-256
`e0e40cef4e53af8db38f460824e7a8ece70045d144b8c07555566d86ed1f5951`。首次
verifier 调用误加 `--keep-current-work`，而默认 producer 已移除 raw work 目录，
因此按设计 FAIL；该原件保留为 `reports/verification.json`，SHA-256
`9bc0d3e03f5871a5b80c6978c3c8870548dbbbf6f80df3e96a96858e47c8994b`，没有
覆盖或改写成 PASS。

10,000 文件的四次 paired median（ops/s）如下；数值来自 raw stage，不能外推跨机、
掉电或多 writer 扩展性：

| 操作 | current | legacy | current/legacy |
| --- | ---: | ---: | ---: |
| write | 117.340 | 1,195.404 | 0.09816 |
| append | 70.707 | 1,057.312 | 0.06687 |
| random_read | 295.057 | 35,229.865 | 0.00838 |
| random_write | 100.497 | 1,078.724 | 0.09316 |
| stat | 1,225.892 | 894,214.527 | 0.00137 |
| list | 81,314.235 | 3,120,003.511 | 0.02606 |

该结果只绑定同宿主 loopback、单 SDK writer、三 Meta/三 RF3 Data 和各自确认边界。
宿主机同时运行既有 Data1 活负载，绝对吞吐会受到共享主机背景负载影响；本记录证明
声明矩阵、正确性、工件链和 verifier 结果，不把绝对数值或 host-to-host 差异宣称为
提速、正式性能目标达成或跨机容量结论。HashiCorp 默认 engine 切换、完整 started
rollback、在线 RAID/EC、跨物理机和物理掉电仍保持 OPEN。

原始报告、verifier 输出和所有运行工件保留在上述 disk4 隔离根；仓库只提交本记录，
不提交运行数据、二进制或临时目录。
