# Files create/prepare control fusion（2026-12-02）

## 结论

whole-file fixed/raw measured write path 现在可以把 `create_data_with_lease` 与
`direct.begin_prepare` 合成一个可选控制请求
`direct.create_data_with_lease_begin_prepare`。正常新文件从三次串行
Client→Gateway→Meta 控制往返降为两次，同时保留两次 Authority range、四个
application commands、三条 native Apply/Sync、三个并发 RF3 PUT 和 final
publication/Close。

服务端只在 `CreateWithLease` 与 `BeginPrepare` 同时可用时广告独立的
`CreatePrepare` capability。旧客户端、旧 peer、非 weighted 引擎、不可用 history、
CDC、非 fixed/raw、无 durable lease 或缺少 prepared direct 的路径都在第一次
mutation 前保持原三请求流程。wire 和卷格式没有版本变化，新增字段和 method 均可
缺省。

## 请求与响应

融合 handler 组合既有 `handleCreateDataWithLease` 和
`handleDirectBeginPrepare`，没有复制或绕过任何一个 Authority range：

1. 外层 dispatcher 仍执行原有 Gate；融合 method 尚未加入
   `entryGateFolded`，因此不会把两次独立准入证明混成一次。
2. create 段按原逻辑把 namespace create 与首个 writerlease Acquire 绑定为
   `seq`/`seq+1` 的一个 ordered range，并在 range 内重复 generation admission。
3. create 成功后，prepare 段使用同一个已 durable 的 lease，将首窗口
   begin/prepare 的 RF3 票据返回；generation-bound issuer 仍用自身的 fresh
   Authority view 证明代际。
4. 成功响应同时携带已安装的 `Handle`/`Entry`、原 create lease
   `CreateDirect`、prepared `Direct` 和上传 `Object`。客户端复核 create/prepared
   plan 与 raw hash 后执行原来的 RF3 PUT 和 single final range。

## 失败边界

- 融合入口在任何 mutation 前拒绝时返回 `create_lease_fallback`，且不携带
  handle、entry、lease 或 object；客户端才可安全使用原 create+prepare 两请求。
- create 已成功但 prepare 返回 `fallback`/`busy` 时，服务端必须返回已创建的
  handle 和 exact create lease；客户端只在该 handle 上重试 begin/prepare，绝不
  再次 create。
- create 已成功但 prepare 明确失败时，响应保留同一个 handle，客户端返回可关闭
  的 `File`；不会回退到再次 create 或 scalar create。
- request 发出后的 transport error、ACK 丢失、取消、malformed response 或
   indeterminate 结果一律为 unknown，不自动重放，也不回退到第二个名字。
- 已提交但完整响应丢失时客户端拿不到 handle，不能伪造一次 Close；失败会保留原
  durable create，客户端/session Close 仍会排空已安装 handle 与 durable lease。
  测试先执行服务端 create+prepare，再丢弃完整应答，验证只发出一次融合请求、没有
  旧 create 重放，并验证 session Close 最终清空 handle、lease 和 session。
- fallback 只有在 clean ACK 且没有任何 handle/plan/entry/object 时才可重试；错误
  应答即使携带 fallback 字段也只是 unknown。busy/fallback 携带 object、或成功
  status 的 plan/object 不合法时进入 fail-closed，并保留 durable create handle。
- create 段的 sticky recovery/namespace poison、session/handle ownership、
  quota、Lease/Fencing/CAS、RF3 receipt、proposal quorum 和 native Sync 未改变。
  融合 method 在 dispatcher 中按 mutation 处理，因此写角色、recovery 和 metadata
  mutation cache 分类与原 create 一致。

## 验证

新增测试覆盖：

- mutation 分类与不可重放属性保持；
- 正常路径恰好一次融合 RPC、不再出现独立 create/begin-prepare，并仍严格保持
  两个 weight Raft range、四个 payload、三个 RF3 PUT 和 `durable_closed`；
- pre-mutation fallback 后走原 create+prepare 路径；
- create 成功后 prepare busy 只复用同一 handle 发 begin/prepare；
- create 成功后 prepare 明确错误仍返回可关闭 handle，且不再次 create；busy
  携带意外 object 时客户端拒绝继续 prepare；
- 服务端已提交而完整 ACK 丢失时不重放，后续 session Close 清理 handle/lease；
- `CreatePrepare` 在 reconnect 不能静默改变，其他 Volume capability 的严格比较
  保持。

受影响 `fs/cluster/files` 全包普通测试和定向 race 已通过。完整仓库 test/vet、
pure-Go build、产品三 Meta/三 RF3 端到端和 exact-ELF A/B 在提交前/后续门禁中
分别执行；本记录不宣称吞吐收益。跨机、真实网络分区、SIGKILL/reopen、物理掉电
和正式性能资格继续 OPEN。
