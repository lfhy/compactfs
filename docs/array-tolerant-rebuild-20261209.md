# RAID/EC 显式不可用成员的容忍重建（2026-12-09）

## 目的

sidecar v2 已经能持久化 `unavailable_members` 和 `pending_repairs`，但 `RunRebuild`
之前仍对任何缺失成员失败关闭。本步只允许运维显式声明的成员被跳过；未声明成员的
任何错误仍然失败关闭，不开放默认 degraded write。

## 行为

- `ArrayRebuildOptions.UnavailableMembers` 必须对应真实成员 ID；未知 ID、RAID0 或
  “全部成员都不可用”会在读取/发布状态前拒绝。
- 对每个对象，只有 `a.members(key)` 选中且被声明的成员会跳过：
  - 不初始化该成员 superblock；
  - 不写该成员分片；
  - 不写该成员 commit record。
- 其余成员继续走原 `Repair` 的 owner marker、mutation lock、校验和、逐成员分片和
  record 复制；任一未声明成员失败仍返回 `ErrArrayUnavailable`。
- 跳过发生时，state v2 记录 `{key, members}` 到 `pending_repairs`。
- 已完成的 state 如果仍有 pending repair，下次运行不会直接返回旧状态；只要 pending
  中至少一个成员已不再声明为不可用，就从 cursor 前重访这些 key。
- 重访成功会写回缺失分片和 record、必要时初始化替换成员，并从 `pending_repairs`
  移除该 key。重访失败仍进入 `failed`，保留 pending 和 cursor，可再次续跑。
- 已删除对象也按同一规则收敛 tombstone：跳过声明成员时记录 pending；成员恢复后
  先初始化可达成员，再复制 tombstone，避免旧 live record 复活。

`Repaired` 仍表示一次完整扫描中成功修复的对象数；纯 pending 重访不增加该计数，
收敛结果以 `pending_repairs` 清空和读回为证据。

## CLI

```bash
compactfs array rebuild -c /path/array.toml \
  --state-dir /srv/compactfs-xfs/disk2/rebuild-state \
  --unavailable-member member-01

# 成员恢复后，同一 state-dir 重跑；不传 --unavailable-member 即重访 pending
compactfs array rebuild -c /path/array.toml \
  --state-dir /srv/compactfs-xfs/disk2/rebuild-state
```

`--unavailable-member` 可重复；不能与 `--status` 同用。`--status --json` 会输出 v2
的 `unavailable_members` 和 `pending_repairs`。

## 测试

- `TestArrayRebuildTolerantECSkipsDeclaredMemberAndConverges`：EC(k=4,m=2)、6 成员、
  12 对象；成员 a 替换为空目录并声明不可用。重建完成，12 个 pending 均只列 a，a
  没有任何对象；其余成员读回全部 payload。随后无声明重跑，pending 清零，a 的
  superblock、分片和 record 全部收敛，逐成员 SHA 校验通过。
- `TestArrayRebuildTolerantFailsClosedOnUndeclaredMember`：只声明 a，但成员 b 真实
  down；首个对象返回 `ErrArrayUnavailable`，state=`failed`。恢复 b 后同一 state
  续跑到 complete 并保留 a 的 pending；无声明重跑后 pending 清零。
- `TestArrayRebuildTolerantConvergesTombstone`：对象删除后把 a 替换为空目录，容忍
  重建记录 a 的 tombstone pending；恢复后重跑初始化 a 并复制 tombstone，`Get`
  保持 not-found。
- `TestArrayRebuildRejectsUnknownUnavailableMember`：未知成员 ID 在创建状态文件前
  拒绝。
- `cmd/array` 真实 RAID5 产品 CLI：替换成员目录为空目录，`--unavailable-member`
  在线重建 complete 且 pending=9，读回全部 payload；同一 state-dir 无声明重跑后
  pending=0、unavailable 为空，读回一致。

结果：

- focused `fs/backend` PASS 0.319s；backend 全包 PASS 12.522s；`cmd/array` PASS 2.293s。
- focused race PASS 1.331s；CLI tolerant 测试 PASS 0.148s。

## 边界

- 同宿主真实 `backend.Local`/Memory 成员测试；不是物理热插拔、EIO、torn write、
  掉电或跨机证据。
- 只为显式声明的成员跳过写；不改变普通 `Repair`、degraded write 默认拒绝、Sync、
  RF3、Lease/Fencing、CPFSAO01、superblock、part key 或写确认边界。
- 不自动推断成员不可用，不提供 TTL/租约式跳过；错误声明会由读重建或后续 repair
  暴露，仍需 operator 维护准确声明。
- 生产 supervisor drain、动态成员变更、跨机、物理掉电和正式性能仍 OPEN。

