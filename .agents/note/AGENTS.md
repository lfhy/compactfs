2026-11-26 HashiCorp Pending 生命周期修复交接必须区分确定性 paused-Apply 回归、旧表达式负控与触发用 race EOF；没有 retirement 事件日志不能精确归因该次 EOF，也不能把状态 Active 说成已应用或可提前确认。

2026-11-26 inventory retry 回归使用固定不同秒的 observation，禁止依靠 clock sleep/重跑掩盖；记录 full-suite 原始失败并区分源码修复与待恢复的其他功能。

2026-11-26 正式旧/current对比笔记必须区分声明3×2资格PASS、历史3×3 INCOMPLETE与仍严重落后的吞吐；不得把c=1、共享宿主和不同确认路径扩展为多Writer或跨机资格。

# note：研发记忆

继承[研发交接约定](../AGENTS.md)。每个独立提交更新阶段、验证范围和剩余边界。环境和可复现实验放在 docs，未通过和未执行分开记录。
