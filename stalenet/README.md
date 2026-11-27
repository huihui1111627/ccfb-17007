# StaleNet — 网关连接池空闲超时 / 僵死连接复用模拟

用真实 TCP 套接字复现并量化「网关复用了一条已被上游或中间设备悄悄关闭的
空闲连接」这一类线上 502 / connection reset，覆盖问题定位、错误归因、重试
安全和配置修复的完整闭环。所有组件都是真实网络栈上的进程内服务，请求真的
通过套接字发出，不做任何模拟打桩。

## 它能回答的四个问题

1. **哪些上游会撞车、什么间隔最危险、错误比例多少？**
   `internal/oracle` 根据网关/上游/中间设备三方超时和请求间隔分布做先验
   推演：求有效静默切断值 `cut = min(上游 idle, 中间设备 drop)`，在
   泊松到达下撞车概率 `P(gap>cut)=exp(-cut/μ)`，确定性 gapped 流量则为
   0/0.98。危险窗口是 `[cut, 网关 idle]`——只有当网关空闲回收比切断慢时
   才有死连接躺在池里被复用。预测比例与每上游实测的「底层碰撞率」同口径比对。

2. **每次错误到底是什么原因？**
   上游和中间设备把每次连接关闭/丢弃、每个真正收到的请求都写进真值事件
   日志（`internal/events`）。网关分类器（`internal/gateway/classifier.go`）
   只用自己看得到的证据打标签，归因器（`internal/attrib`）再用完整真值
   逐条裁决，产出混淆矩阵。网关对超时只能诚实地给出「黑洞或慢上游」的二义
   结论，真值日志负责区分：有 `request_received` 且无静默丢弃 = 网关自身
   超时；无 receipt 且连接被黑洞 = 请求根本没到达。

3. **非幂等 POST 能不能安全自动重试？**
   判据是「能否证明请求没有到达上游」。写前就 EOF/RST、无完整写出、无响应
   字节 → 可证明未到达，任何方法都安全；写后 reset、超时 → 无法证明，POST
   一律不自动重试。真值里用业务订单号（跨重试稳定）统计上游是否真的重复
   处理。安全策略与朴素策略各跑一遍对比：朴素策略会产生被明确标注的
   「无法证明安全」POST 重试，安全策略则为 0。

4. **每个上游该怎么配？修完真的有效吗？代价是什么？**
   `internal/recommend` 给出每上游建议：网关 idle 设为最短静默切断值的
   ~75%（留 reaper 扫描和时钟偏差余量）；对 FIN/RST 静默关闭启用复用前
   探测；中间设备场景按 `< drop/3` 配 TCP keepalive；`Connection: close`
   的上游无需调 idle。模拟里用推荐配置真跑，底层僵死/黑洞碰撞归零，同时
   仪表盘展示新建连接数（池 churn）和延迟的变化。

## 组件与真实套接字边界

```
traffic generator
      │ 真实 HTTP/1.1 请求
      ▼
gateway.Client ── per-upstream Pool（idle/maxLifetime、可选复用前探测、TCP keepalive）
      │ 真实 TCP
      ▼
middlebox.Box（可选；透明代理，RST 或 blackhole 静默掐空闲连接）
      │ 真实 TCP
      ▼
upstream.Server（自研 HTTP/1.1 循环；可配 idle 超时、FIN/RST、Connection: close、Keep-Alive 头）
```

- `internal/upstream` 真实 listener，watchdog 到点 `SetLinger(0)` 发 RST
  或普通 FIN；可在响应里带 `Connection: close` / `Keep-Alive: timeout=N`。
- `internal/middlebox` 真实双 leg 代理。`rst` 模式重置两侧；`blackhole`
  模式只关上游 leg、保留网关侧套接字并继续吞掉写入——网关写成功、读超时，
  收不到任何 FIN/RST，这是最隐蔽的形态。
- `internal/gateway` 不依赖 `net/http`，手写请求/响应帧，精确控制每条
  连接的生命周期、探测和重试。
- 32 个上游覆盖 6 种运行时默认超时（Go 90s / nginx 60s / Node 5s /
  Python 10s RST / Jetty 30s / Apache 5s RST）、3 个 RST 中间设备、
  3 个黑洞中间设备、2 个故障注入服务；流量含忙/正常/稀疏/突发/长空闲/
  确定性 gapped 六种形态。

## 运行

```bash
go build ./...
go test ./...                 # 单元 + 真实套接字端到端测试

go run ./cmd/sim -http :8080  # 启动仪表盘
# 浏览器打开 http://localhost:8080 ，用顶部按钮依次跑：
#   ① 基线(错误配置)  ② 仅加预复用探测  ③ 推荐配置
#   ④ 安全重试       ⑤ 朴素重试(POST)
```

仪表盘提供：每上游预测 vs 实测碰撞率、归因混淆矩阵、连接寿命分布与复用
时刻已空闲时长直方图（错误时刻用红线标注）、错误时间线、逐条真值裁决、
每上游配置建议和重试安全分析。事件另有 SSE 实时流 `/api/events/stream`。

## 关键工程结论

- **网关空闲超时必须比最短的静默切断短，且要留余量**，相等不够：异步
  reaper 扫描间隔和时钟偏差会泄漏少数连接。
- **复用前探测能消除 FIN/RST 的复用竞争，但对黑洞无效**——黑洞套接字
  读不到任何数据，探测会把「静默」误判为「健康」。黑洞只能靠更短的网关
  idle（在设备丢弃前自己回收）或有效的 TCP keepalive 防御。
- **超时在网关侧天然二义**：黑洞丢包和上游真慢表现完全相同，必须结合
  上游 receipt 日志才能区分，单看网关错误日志无法定论。
- **POST 自动重试的安全边界是 TCP 半开竞争**：即使网关观察到写失败，
  部分字节仍可能已到达上游。因此写后 reset/超时的 POST 不能自动重试，
  要靠幂等键或业务去重兜底。
