# 任务清单

> 规则：按顺序执行，一次一项；完成后勾选并运行验收命令。
> 不得修改验收标准、删除任务或改变顺序；需求变化先改 SPEC.md，再改本文件。
> 状态：[ ] 待办　[~] 进行中　[x] 完成　[!] 阻塞

对应规格：SPEC.md

## 阶段 0：准备
- [x] T0 初始化项目骨架
      - 范围：go.mod、carrier/、tunnel/、docs/design.md 骨架
      - 验收：`go build ./...` 与 `GOOS=js GOARCH=wasm go build ./...` 通过
      - 验证：`go build ./...`、`GOOS=js GOARCH=wasm go build ./...`、`go vet ./...` 均通过（2026-12-16）

## 阶段 1：传输核心（tunnel）
- [x] T1 Carrier 抽象 + 内存载体
      - 对应：AC-1
      - 范围：carrier/carrier.go、carrier/memory.go + 单测
      - 验收：`go test ./carrier/...`
      - 验证：`go test ./carrier/...` 通过（2026-12-16）
- [x] T2 Noise IK 握手 + record 加密
      - 对应：AC-2
      - 范围：tunnel/handshake.go、tunnel/record.go + 单测；引入 flynn/noise、golang.org/x/crypto
      - 验收：`go test ./tunnel/...`
      - 依赖：T1
      - 验证：`go test ./tunnel/...` 通过（2026-12-16）
- [x] T3 KCP 会话 + net.Conn 适配
      - 对应：AC-1
      - 范围：tunnel/kcp.go、tunnel/session.go（最小）+ 单测；引入 xtaci/kcp-go/v5
      - 验收：`go test ./tunnel/...`
      - 依赖：T2
      - 验证：`go test ./...` 通过（2026-12-16）
- [x] T4 yamux 多路复用 + control stream
      - 对应：AC-1
      - 范围：tunnel/mux.go、tunnel/control.go + 单测；引入 hashicorp/yamux
      - 验收：`go test ./tunnel/...`
      - 依赖：T3
      - 验证：`go test ./...` 通过（2026-12-16；T3 原始测试已改为经 yamux stream 进行）
- [x] T5 无缝切换 UseDirect
      - 对应：AC-3、AC-4
      - 范围：tunnel/session.go（切换逻辑）+ 单测
      - 验收：`go test ./tunnel/...`
      - 依赖：T4
      - 验证：`go test ./...`、`go test -race ./...`、`go vet ./...`、`GOOS=js GOARCH=wasm go build ./...` 均通过（2026-12-16）

## 阶段 2：中继接入 + WebRTC 直连 + 浏览器端
- [x] T6 WS 载体 + salt-linker 设备侧/好友侧接入
      - 对应：AC-6
      - 范围：`carrier/ws.go`（coder/websocket 封装，binary=数据 / text=加密控制）；`relay/device.go`（`/api/salt/link/{ep}/{token}`：WS → yamux.Server → http.Serve → `/api/salt/whip/` 接受好友 WS，断线重连）；`relay/whip.go`（`/api/salt/whip/{ep}` 拨号）；引入 coder/websocket
      - 验收：`go test ./carrier/... ./relay/...`；本地模拟 salt-linker（同 salt-linker 的 yamux.Client + ReverseProxy 逻辑）经 WS 中继建立 tunnel 会话并传输 yamux stream
      - 依赖：T5
      - 验证：`go test ./...`、`go test -race ./...`、`go vet ./...`、`GOOS=js GOARCH=wasm go build ./...` 均通过（2026-12-16）
- [x] T7 WebRTC DataChannel 载体 + 加密信令
      - 对应：AC-6
      - 范围：`carrier/datachannel.go`（pion/webrtc/v4）；`relay/direct.go`（offer/answer/candidate 经 `SendControl`/`RecvControl` 走 ws text；DC open 后 `UseDirect` + `WaitDirectFirst` + `CloseRelay`）；引入 pion/webrtc/v4
      - 验收：`go test ./relay/...`；本地两实例经模拟 salt-linker 建会话，DataChannel 建立后无缝切换到直连并关闭 ws，期间流数据不丢
      - 依赖：T6
      - 验证：`go test ./...`、`go test -race ./relay/...`、`go vet ./...`、`GOOS=js GOARCH=wasm go build ./...` 均通过（2026-12-16；并发 SendControl 增加互斥保证信令 nonce 顺序）
- [x] T8 浏览器端 wasm 载体注入 + Playwright 端到端
      - 对应：AC-7
      - 范围：`browser/`（wasm 入口 + syscall/js 桥接原生 WebSocket / RTCPeerConnection）；本地联调服务 + Playwright 脚本
      - 验收：浏览器端经本地 WS 中继与 Go 节点建立会话，并升级到 WebRTC 直连后无缝切换
      - 依赖：T7
      - 验证：`go test ./...`（含 Playwright 浏览器 e2e，重复 8 次稳定通过）、`go test -race ./...`、`go build ./...`、`GOOS=js GOARCH=wasm go build ./...`、`go vet ./...` 均通过（2026-12-16）

## 阶段 3：策略 / 多 linker / 恢复 / 会话调优
- [x] T9 会话配置、空闲回收与 keepalive 调优
      - 对应：AC-11
      - 范围：`tunnel/mux.go`、`tunnel/session.go`（`SessionConfig`：KeepAliveInterval / KeepAliveTimeout / IdleTimeout；按应用流活动计时；`ErrIdleTimeout`）+ 单测
      - 验收：`go test ./tunnel/...`
      - 依赖：T8
      - 验证：`go test ./tunnel/...`（idle/keepalive 用例重复 10 次稳定）、`go test -race ./tunnel/...` 通过（2026-12-16）
- [x] T10 直连策略与后台重试
      - 对应：AC-8
      - 范围：`relay/direct.go`（`relay.Policy`：auto / direct_only / relay_only；`RunDirect` 指数退避重试；`Session.CloseDirect`；直连断开且中继已关闭时会话及时关闭）+ 测试
      - 验收：`go test ./relay/...` 策略与重试用例通过
      - 依赖：T9
      - 验证：`go test ./relay/...`（策略/重试/直连断开用例 + 真实 salt-linker 策略子测试）、`go test -race ./relay/...` 通过（2026-12-16）
- [x] T11 多 linker 接入 + 好友侧故障转移
      - 对应：AC-9
      - 范围：`relay/device.go`（`DeviceConfig.LinkURLs` 并发连接多 linker）、`relay/whip.go`（`DialFailover` 按优先级尝试，失败/503/402/握手失败切下一个）+ 测试
      - 验收：`go test ./relay/...` failover 用例通过
      - 依赖：T10
      - 验证：`go test ./relay/...`（多 linker 设备、状态错误/握手失败切换、真实双 salt-linker 故障转移）、`go test -race ./relay/...` 通过（2026-12-16）
- [x] T12 Manager 自动重连 + 直连断开恢复
      - 对应：AC-10
      - 范围：`relay/manager.go`（`Manager`：建链/断线自动重连、按策略升级直连、`Session(ctx)` 获取当前新会话、`Close`）+ 测试
      - 验收：`go test ./relay/...` 恢复用例通过
      - 依赖：T11
      - 验证：`go test ./relay/...`（mock + 真实 salt-linker 恢复用例）、`go test -race ./relay/...` 通过（2026-12-16）
- [x] T13 真实 salt-linker 集成测试
      - 对应：AC-12（覆盖 AC-8/9/10）
      - 范围：`relay/saltlinker_test.go`（启动 `../salt-linker/salt-linker` 进程，临时 `--dir`，PocketBase API 创建 user/device/endpoint；覆盖中继/直连/策略/多 linker/恢复）
      - 验收：`go test ./relay/...` 真实 salt-linker 集成用例通过
      - 依赖：T12
      - 验证：`go test ./relay/...`（真实 salt-linker 策略/双 linker 故障转移/恢复）、`go test ./...` 全量通过（2026-12-16）

## 阶段 4：HTTP 服务访问 SDK（Go + JS）
- [x] T14 WebSocket 依赖切换为 `github.com/shynome/websocket`
      - 对应：AC-16
      - 范围：全部 `github.com/coder/websocket` 引用改为 `github.com/shynome/websocket`；`go.mod` 移出 coder/websocket，引入 shynome/websocket；确认浏览器 wasm 与原生测试均通过
      - 验收：`go test ./...`、`GOOS=js GOARCH=wasm go build ./...` 通过
      - 依赖：T13
      - 验证：`go build ./...`、`GOOS=js GOARCH=wasm go build ./...`、`go test ./carrier/... ./relay/...` 通过（2026-12-17；go.mod 为 github.com/shynome/websocket v1.9.1）
- [x] T15 Go gateway SDK（Client + Host）
      - 对应：AC-13
      - 范围：新增 `gateway/`（`Client`：解析 `<service>.<friend>.<domain>`、`Do`/`Handler`、每请求一条 yamux stream；`Host`：按 service 分发 `http.Handler`/上游反代、`ServeSession`）+ 单测
      - 验收：`go test ./gateway/...`
      - 依赖：T14
      - 验证：`go test ./gateway/...` 通过（2026-12-17；覆盖 GET/POST、headers、body、大 body、上游反代、本地 Handler、未知 friend/host/service 与 host 解析）
- [x] T16 JS SDK（wasm 桥接 + 服务暴露）
      - 对应：AC-14、AC-15
      - 范围：新增 `sdk/cmd/wellnet-wasm`（`WellNet.connect`/`net.fetch`、`WellNet.listen` 暴露服务，syscall/js 桥接 Request/Response 与 JS handler）+ `sdk/js/index.js` 薄 ESM 封装；浏览器/Node 共用
      - 验收：`GOOS=js GOARCH=wasm go build ./...`、`go test ./browser/...`
      - 依赖：T15
      - 验证：`GOOS=js GOARCH=wasm go build ./...` 通过；`go test ./browser/...` 的 Playwright/Node SDK 用例通过（2026-12-17）
- [x] T17 JS SDK 端到端（Playwright）
      - 对应：AC-14、AC-15
      - 范围：`browser/sdk_e2e_test.go`（浏览器 `WellNet.connect` + `net.fetch()` 访问 Go `gateway.Host`；浏览器 `WellNet.listen` 暴露 JS handler 服务并由访客访问）
      - 验收：`go test ./browser/...`
      - 依赖：T16
      - 验证：`go test ./browser/...` 通过（2026-12-17；Playwright `TestSDKBrowserFetchAndListen` 与 Node `TestSDKNodeFetchAndListen`，Node 另覆盖上游 URL 转发）
- [x] T18 文档与收尾
      - 对应：AC-16
      - 范围：`docs/design.md` 补 HTTP SDK / JS SDK / shynome websocket 说明；`AGENTS.md` 补命令与坑；更新任务勾选与验证记录
      - 验收：全量检查命令通过
      - 依赖：T17
      - 验证：`gofmt -l .` 无输出，`go test ./... && go build ./... && GOOS=js GOARCH=wasm go build ./... && go vet ./...` 全部通过（2026-12-17）
- [x] T19 统一 Go/JS 节点 API
      - 对应：AC-13、AC-14、AC-15
      - 范围：Go `gateway` 统一为 `Node`（`NewNode(NodeConfig{Friends, Services, Upstreams, Domain})`：`Do`/`Fetch`/`ProxyHandler`/`ServeSession`/`Close`，内部 client/host 不导出）；JS SDK 统一为 `WellNet.create(config)` → `node`（`friends` 出站 + `device` 入站，`device.peers` 支持多好友，移除 `connect`/`listen`）；同步 docs/README/SPEC
      - 验收：`go test ./gateway/...`、`go test ./browser/...`
      - 依赖：T18
      - 验证：`go test ./...`、`go build ./...`、`GOOS=js GOARCH=wasm go build ./...`、`go vet ./...` 通过（2026-12-17；Node SDK 用例验证同一节点同时 `friends`+`device`）
- [x] T20 JS SDK 改为单 `peers` 表 + per-peer 密钥
      - 对应：AC-14、AC-15
      - 范围：移除节点级 `identity` 与 `friends` / `device.peers` 拆表；`WellNet.create({domain?, direct?, peers, device?})` 中每个 `peers[name]` 独立配置 `identity`/`peerPublic`/`psk|pairingCode`，可选 `whipURLs` 出站、`transportMode` 覆盖 `device.transportMode`；入站按 `KeyTag(identity.public)` 分组 `Resolve` + 按 `peerPublic` `Verify`
      - 验收：`go test ./browser/...`
      - 依赖：T19
      - 验证：`go test ./...`、`go build ./...`、`GOOS=js GOARCH=wasm go build ./...`、`go vet ./...` 通过（2026-12-17；浏览器/Node SDK 用例覆盖 per-peer key、`transportMode` 覆盖与单节点双向）

## 完成定义
- [x] 所有 AC 通过
- [x] `go test ./... && go build ./... && GOOS=js GOARCH=wasm go build ./... && go vet ./...` 通过
- [x] 无调试代码、临时文件、被注释掉的代码
- [x] 阶段 4 新增 AC-13～AC-16 通过
