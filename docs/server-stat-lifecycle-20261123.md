# 远端 Stat 与最后句柄关闭的生命周期

先前 `getattr`/`file.stat` 在 `s.mu` 外调用共享文件 `Stat`，通过临时增加 `sharedFile.refs` 防止并发关闭。`refs` 同时用于判断真实打开句柄数量：当 Stat 与最后一个句柄关闭重叠时，关闭路径可能把临时读引用误认为其他句柄，跳过应有的 `CloseLocal`、`Close` 或 `Release`。读结束后仅减少引用，可能留下 refs=0 的打开文件，也会丢失应由关闭调用者得到的存储错误。零引用缓存对象的 unlink/替换也可能错误跳过资源关闭。

本修复不再把临时 Stat 计入句柄引用：

1. 在 `s.mu` 下检查服务状态、session/principal，`file.stat` 还核对精确 handle、文件指针和初次准入时的 session epoch。
2. 若命中共享文件，在 `s.mu -> f.mu` 顺序下尝试获取文件锁；成功后释放 `s.mu`，仅持 `f.mu` 完成 Stat。锁争用时释放状态锁并支持 context 取消，重试时重新检查会话和句柄。
3. `getattr` 重试时重新查找共享对象；若已消失则交给 core `GetAttr`，不使用旧指针。最后关闭或零引用命名清理仍按原路径等待 `f.mu`，因而看到的 `refs` 是真实句柄数，并由实际关闭操作向调用方传递失败、保留所有权供重试。

锁顺序与卷格式、对外协议及 Sync 确认边界不变；正常 `Server.Close` 仍先停止并等待 RPC。已准入读取可能先于并发关闭完成，这不是对关闭后强制取消所有旧读取的承诺。

## 验证及限制

`read_pin_lifecycle_test.go` 的受控确定性负控覆盖 `file.stat/getattr` 与 session close、`file.close_local`、`file.close`、`file.release` 的最后句柄竞争及各自失败重试、零引用 unlink 等路径；修复前 18 个组合不能正确执行最终关闭或传播 EIO，修复后通过。另在 `5b42a67` 隔离源码上负控不同 inode 的零引用目标被 `rename`/`rename_entry` 替换，四个成功/注入 EIO 组合均因过早跳过关闭而失败；候选代码定向重复普通 20 次及 race 10 次通过。还覆盖等待取消、无关 inode 进展、成功/失败关闭时 session epoch、已有其他真实句柄的非末关闭，以及等待期间 unlink 后回退 core。

`read_pin_rpc_test.go` 在真实 HTTP/WebSocket server、core 和 Local backend 上让真实文件 Stat 暂停，注入 `CloseLocal` 失败，通过 RPC 验证错误和句柄保留、重试，再关闭并用同一磁盘目录重启，核对完整已同步正文。注入的暂停/错误是测试包装器；这些测试不等于真实多进程网络分区或物理掉电。

整仓验证在本机 CPU 92–95、低调度优先级下执行，测试期间没有运行正式性能基准：

```text
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=4 go test -p=2 ./...     PASS
CGO_ENABLED=1 GOWORK=off GOMAXPROCS=2 go test -race ./fs/cluster/files -count=1  PASS
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=1 go vet -p=1 ./...       PASS
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=1 go build -trimpath -o bin/compactfs .  PASS
```

整仓测试绝大多数包使用 Go 测试缓存，变更包实测 6.406s；race 全包实测 20.020s。为满足 Unix socket 路径长度与 Auth 不接受 symlink 路径，整仓测试在独立 mount namespace 中把本次专用 disk4 临时目录 bind 到短路径，测试后私有挂载卸载成功。最初选择 CPU 96–99 超出当前进程允许的 affinity 导致 race/vet/build 尚未启动，改用允许的 CPU 后才得到以上结果。前述真实 RPC 重开定向测试在普通模式重复 5 次通过。

目前 `session.close` 仍可能在持 `s.mu` 时直接等待 `f.mu`，等待期间忽略 close 的 context 并可能阻塞其他 inode；底层 `core.File.Stat` 也可能等待自己的操作锁。`file.close*` 的共享文件锁等待已由[独立修复](server-close-wait-cancellation-20261124.md)改为短锁准入、可取消重试并在每次重试复核 session epoch/handle/file，但取得两把锁后的 core 关闭仍可能不响应 context。本文只证明 Stat 自身在等待服务端锁时能够取消；条件 `rename_entry` 对同 inode、零引用缓存对象重复加锁问题已由[独立修复](server-rename-same-inode-20261123.md)处理，不能由本次 Stat 测试掩盖。
