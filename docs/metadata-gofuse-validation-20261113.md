# Go-FUSE 官方候选的属性请求验证

本轮保留 `go-fuse v2.12.1`。官方候选在极简 RAM 中约快 2%，但增加真实引擎
准入会访问的 `ctx.Done()` 后，P16 三轮均回退，暂不为此迁移产品 Raw API。
整体达到 XFS 的目标仍未完成；本轮只有外部实验和文档，没有产品依赖变更。
精确轮次及证据 SHA 见 [JSON](metadata-gofuse-validation-20261113.json)。

候选为官方 `v2.12.1-0.20261031204528-cddb59210b55`，其
[请求 I/O 回调复用提交](https://github.com/hanwen/go-fuse/commit/cddb59210b55ffa72f3f56546abb1b190a7b37ec)
将 fdCall 放在 pooled request 中，复用 read/write 回调并清除借用缓冲引用。
但目标不直接继承维护标签 v2.12.1，累计涉及 54 提交、140 文件，包括 RawFileSystem
的 cancel channel→context、Init/OnConnect 等 API 变化。只改 mod/sum 的隔离产品
构建实际失败，没有生成候选产品二进制；未将这次失败伪装成产品回归通过。

## 两组独立对照

两版本的 RAM Node 业务代码相同，只机械适配三个 raw 计数方法的参数。
第二组在双方相同位置、`ctx.Err()` 预检后各加一行 `_ = ctx.Done()`。
真实 Bolt UpdateAsync 的 send/cancel select 会访问 Done；新版请求 context 在
Done 时惰性创建取消状态，第一组没有覆盖这个路径。

| RAM chmod API 中位吞吐，次/s | v2.12.1 | 官方候选 | 变化 |
|---|---:|---:|---:|
| 仅 Err 预检，P1 | 92,976 | 95,106 | +2.29% |
| 仅 Err 预检，P16 | 436,651 | 445,922 | +2.12% |
| 显式 Done，P1 | 92,184 | 93,237 | +1.14% |
| 显式 Done，P16 | 434,545 | 425,093 | −2.18% |

Done 组 P16 逐轮为 −3.77%/−1.21%/−1.84%；P1 逐轮有正有负。两组使用自己的
配对基线，不将跨组差值精确归因于某次分配；也不把整体版本差异归因于单个提交。
这个参考仍没有 core、数据库和持久化，不提供产品吞吐或同持久语义的结论。

每组 12 个正式样本，100k 文件，AB/BA/AB 三轮；每个 API 窗口至少两秒、两个整
pass，0600/0644 交替。原 helper、挂载参数、TTL、CPU0–7/GOMAXPROCS8 一致。
每组计时共 660 万次成功 API 操作，完整名字/字段及正常缓存与 forced-fresh
对照均通过，计时内 LOOKUP/GETATTR 为零。每组观察到一个额外 SETATTR，原因
未跟踪，不能确定为信号重试；成功 API 数和协议请求数分别记录。

每组六个 daemon 均普通卸载、退出且无 PID/socket/mount 残留，主树 mod/sum
和生产 `/cpfs` 未改变。标准代理最初按 hash 解析 404，按实际 canonical pseudo
解析和下载最终成功；没有修改 GOPROXY、手填校验和或用本地 replace 冒充发布版本。

本轮没有迁移产品 API，因此没有声称候选经过产品全仓、race、完整挂载或 xfstests
回归。当前默认路径仍见[已保留的关闭文件属性优化](metadata-fastgate-validation-20261113.md)；
整体差距和最小 RAM/XFS 对照见[FUSE 成本验证](metadata-fuse-cost-validation-20261113.md)。
