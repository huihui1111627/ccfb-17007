# staleconnlab — 网关空闲连接复用撞车模拟实验台

模拟"网关连接池里的空闲连接被上游或中间设备悄悄关闭，网关复用死连接导致
502 / connection reset"这一类问题。**所有连接都是真实 TCP 套接字，请求真实发出**，
通过带连接 ID 的全链路事件记录，把网关自己的错误判断和系统真值逐条对质。

## 它回答的四个问题

1. **给定超时配置，哪些上游会撞车、什么流量间隔最容易撞、错误比例多少？**
   `internal/predict` 在跑流量前做解析推演（杀手阈值 K、网关安全窗口 T、
   回收粒度 J、间隔分布 P(K<G≤T+J)），实验后与实测并排对比。
2. **每次错误到底是不是复用死连接？**
   `internal/truth` 用上游/设备事件做真值裁决，区分 `truth_stale` /
   `truth_blackhole` / `truth_upstream_slow` / `truth_upstream_5xx` /
   `truth_gw_timeout_other`，输出网关分类 vs 真值的混淆矩阵。
3. **非幂等请求能不能安全自动重试？**
   网关只对幂等方法（GET/HEAD/PUT/DELETE…）在连接类错误上重试，POST 永不自动重试。
   真值层逐条标注请求是否真的被上游收到（`Delivered`）。
4. **每个上游该怎么配？建议配置真能消除错误吗？代价多大？**
   `spec.Recommend` 按链路最短空闲超时生成每上游配置，阶段 B 实跑验证，
   并对比连接数、延迟、复用率的变化。

## 架构

```
load (泊松/忙闲/长空闲三种流量, 混入 POST)
  └─> gateway.Client  每上游独立连接池：空闲超时/最长寿命/复用前探测/TCP keepalive/LIFO
        └─> (可选) middlebox  真实 TCP 转发器：fin / rst / blackhole 三种静默掐流
              └─> upstream.Server  裸 TCP 手写 HTTP/1.1：
                    各自空闲超时、最长寿命、请求数上限、FIN/RST 关闭、是否发 Connection: close
                    可注入 500 和慢处理（用于检验真实故障与撞车的区分）
```

所有组件把动作写入同一个 `events.Store`，连接 ID（`X-Lab-Conn`）和请求 ID
（`X-Lab-Req`）贯穿网关、设备、上游三方。

### 关键目录

| 包 | 职责 |
|---|---|
| `internal/spec` | 拓扑生成（36 上游 × 6 语言画像）、流量画像、配置建议 `Recommend` |
| `internal/upstream` | 裸 TCP HTTP/1.1 上游，FIN/RST 关闭、寿命/请求数上限、故障注入 |
| `internal/middlebox` | 四层设备模拟，fin/rst/blackhole 三种掐流，keepalive 感知 |
| `internal/gateway` | 自实现连接池与 HTTP 客户端、错误分类、幂等重试、PreCheck、keepalive |
| `internal/load` | 三种流量形态发生器 |
| `internal/predict` | 纯配置推演：撞车概率、可检测性、用户可见错误率 |
| `internal/truth` | 全链路真值裁决、混淆矩阵、POST 重试安全统计 |
| `internal/stats` | 错误率/延迟/连接寿命分布/错误时刻-空闲散点聚合 |
| `internal/web` | 内嵌单页面板（原生 JS，无外部依赖） |

## 运行

```bash
# 默认：scale=0.02（75s 超时缩到 1.5s），A/B 各 45s，完成后 Web 面板保留
go run ./cmd/lab

# 自动化：跑完即退，事件转储 JSONL
go run ./cmd/lab -exit -durA 30s -durB 30s -dump events.jsonl -web ""

# 可选参数
#   -scale 0.02     时间缩放系数
#   -durA/-durB     两阶段模拟时长
#   -web 127.0.0.1:8088  面板地址，空串关闭
#   -seed 42        拓扑/流量随机种子
#   -dump f.jsonl   全部事件转 JSONL，供 jq/脚本离线分析
```

打开面板后可：按阶段切换、点选上游看**连接寿命分布直方图**、
**出错时连接已空闲多久直方图**、**错误时刻 × 空闲时长散点图**（颜色是真值类别）、
混淆矩阵、POST 安全统计和每上游配置建议及理由。

## 实验设计要点

- **两阶段对照**：阶段 A 所有上游一套朴素配置（池空闲 90s、无探测、无 keepalive）；
  阶段 B 换成 `Recommend` 生成的定制配置，上游和设备画像不变。
- **时间缩放**：所有真实世界超时统一乘 `Scale`，让 75s 级别的超时在 1.5s 内发生，
  几十秒就能跑出统计显著的样本；推演公式同样在缩放后的时间轴上计算。
- **三种设备掐流的可检测性不同**：FIN 能被 PreCheck 稳定捕获；RST 存在探测-写入竞态；
  blackhole 任何客户端探测都无效，只能靠 TCP keepalive 保活 NAT 流表 + 网关短超时规避。
- **PreCheck 不是银弹**：它只能证明探测那一刻连接活着。实验中能稳定复现
  "探测通过 → 对端恰在请求到达前关闭"的竞态残留，这是建议配置下错误率不为零的物理下限。

## 典型实测结论（默认配置，约 1.2 万次尝试）

- 阶段 A 整体错误率 ~3.6%，超短超时的 gunicorn 类上游单个可达 40%+；
  阶段 B 降到 ~0.2%，绝大多数上游归零，残留均为 PreCheck 竞态或真实注入故障。
- 归因一致率 ~100%：黑洞和上游真慢在网关侧都表现为超时，但真值层能用
  设备掐流事件 vs 上游 `up_request`+慢处理标记明确区分。
- POST 自动重试次数恒为 0；撞车且未送达的 POST 被单独计数（理论可安全重试，
  但真实网络无法普遍保证写入未达对端，策略上仍禁止）。

## 测试

```bash
go test -race ./...
```

覆盖：预测器解析公式、连接池 LIFO 复用/空闲回收/寿命回收/PreCheck、
真值裁决四类场景、中间设备黑洞（写成功读超时）与 FIN（读 EOF）的行为差异。
