# Authority 未追加日志拒绝的错误分类

已修复 weighted Authority 将确定的追加前拒绝统一标记为 ErrIndeterminate、清空 activeTerm 的问题。真实旧码5叶中4叶失败：scalar/proof 的 prepare 内取消，以及 scalar/WAL-only 的真实 Node entry limit；下一正常请求被拒。WAL-only prepare 内取消本来已有 call.Err 检查，旧码正控通过。[机器记录](authority-weighted-preappend-refusal-20261203.json)保留完整来源、命令、SHA和原始FAIL。

[scalar/proof/Bootstrap共享路径](../fs/cluster/authority/weighted_authority.go)现在先映射原错误，仅在 proof.Index==0 且没有既有 ErrIndeterminate 时返回原错误、零结果及nil proof，不退休 activation。[WAL-only batch](../fs/cluster/authority/weighted_batch.go)对未分配任何indices采用同样规则。两种底层unknown sentinel均通过映射保留；任何非零索引或既有unknown维持原 activeTerm退休和 ErrIndeterminate。未改变成功/已提交路径，也不隐式重试prepare。不能笼统把所有零索引错误都称为确定失败。

[新回归](../fs/cluster/authority/weighted_preappend_test.go)每叶使用真实单voter weighted Node、独立Authority/native bbolt。取消发生在prepare已生成合法payload之后；limit场景的Authority payload合法，但encoded command超过启动前固定的Node limit。拒绝后检查Raft Last/Commit/Applied、journal/head/domain、Authority/native TxID、Apply/Sync及WAL Stage/Publish/Discard不变，prepare恰一次、无结果/proof；随后真实写在相同term/activation成功。节点和native资源沿原cleanup顺序关闭，不改变调用方reservation或精确Lease token所有权。

## 原始证据

基线干净 `018c85bec8c7790959863242d7346e7deecc06bb`，1,638个Go/module输入；只改2个生产文件，新增1个测试，1,636个父输入不变，最终1,639个输入。old/fixed仅两生产文件不同，四组fixed normal/race全部输入相同；主树每条门禁前后核对全部输入。

| 隔离运行 | compile exit | run exit | 整个测试进程秒 |
| --- | ---: | ---: | ---: |
| fixed-normal | 0 | 0 | 2.129280 |
| fixed-race | 0 | 0 | 3.180271 |
| fixed-writerlease-normal | 0 | 0 | 2.280195 |
| fixed-writerlease-race | 0 | 0 | 3.329529 |
| old-normal | 0 | 1 | 1.176847 |

Authority焦点覆盖新5叶和原admission变化、已提交取消、WAL Stage/pending/partial-range ownership；writerlease原7顶层包含 scalar已提交Stage取消、AcquireAfterRelease未知精确token、AcquireBatch未知/取消及重放。普通/race均通过。主树全包追加覆盖既有Bootstrap和失败proposal不mint proof测试。

这是本地adapter错误分类回归，单voter不是网络多数派或三产品进程资格。既有fatal可携带任意原错误，包括Authority或Raft unknown；双sentinel保守分支经过独立源码审查，本步没有单独构造prepare期间fatal的动态窗口。Bootstrap走相同实现，未新增专属取消fixture。独立审查不替代实际Go测试。

## 主树验证

普通CGO_ENABLED=0、race=1，全程GOWORK=off；TMPDIR仅短disk2自有目录。affected和race显式count=1，full遵循Go正常缓存规则。

| 命令 | exit | 秒 |
| --- | ---: | ---: |
| `go test -count=1 ./fs/cluster/authority ./fs/cluster/writerlease ./cmd/...` | 0 | 94.570612 |
| `go test -race -count=1 ./fs/cluster/authority ./fs/cluster/writerlease` | 0 | 139.719567 |
| `go test ./...` | 0 | 114.297492 |
| `go vet ./...` | 0 | 1.707858 |
| `go build -trimpath -o bin/compactfs .` | 0 | 4.411115 |

QA构建ELF绑定父提交018c85be与modified=true源码，不冒充最终clean提交的性能二进制。本步没有性能矩阵、吞吐增益、新分布式接口、CLI/TOML/导出选项或卷/wire/WAL/snapshot格式变更；FUSE/Afero/NBD共用核心接线不变。原quorum、Sync、RF3、Lease/Fencing和成功确认边界保留，无新增全局锁、mutex或TTL一致性机制。

普通/formal性能差距仍OPEN。HashiCorp产品initdone生产者、全成员转换消费者、授权前持久release intent、部分授权重试、started目标的新fenced rollback，以及RAID在线重建写入、跨物理机与物理掉电验收仍未闭合。后续每个独立性能矩阵上限1M；本步仅自有disk2测试数据，不触碰/data1、用户服务或engine2，不追认先前trace外层预检PASS。
