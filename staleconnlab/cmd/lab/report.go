package main

import (
	"fmt"
	"sort"
	"strings"

	"staleconnlab/internal/spec"
	"staleconnlab/internal/stats"
	"staleconnlab/internal/truth"
)

func pct(x float64) string { return fmt.Sprintf("%6.3f%%", x*100) }

func printPhaseReport(phase string, e *experiment, r *phaseResult) {
	title := map[string]string{
		"A": "阶段 A：朴素网关配置（池空闲 90s，无复用探测，无 keepalive）",
		"B": "阶段 B：按链路超时定制的建议配置",
	}[phase]
	fmt.Println("\n" + strings.Repeat("=", 110))
	fmt.Println(title)
	fmt.Println(strings.Repeat("=", 110))
	hdr := fmt.Sprintf("%-22s %8s %8s | %10s %10s | %10s %10s | %7s %7s %6s",
		"上游", "请求数", "错误数", "预测错误率", "实测错误率", "预测stale", "实测stale", "p50ms", "p95ms", "复用率")
	fmt.Println(hdr)
	fmt.Println(strings.Repeat("-", 110))

	keys := make([]string, 0, len(r.Stats))
	for k := range r.Stats {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var aggReq, aggFail int
	var aggPred, aggActual float64
	for _, k := range keys {
		s := r.Stats[k]
		aggReq += s.Requests
		aggFail += s.Failed
		aggPred += s.PredErrorRate * float64(s.Attempts)
		aggActual += s.ErrorRate * float64(s.Attempts)
		fmt.Printf("%-22s %8d %8d | %10s %10s | %10s %10s | %7d %7d %5.1f%%\n",
			s.Upstream, s.Requests, s.Failed,
			pct(s.PredErrorRate), pct(s.ErrorRate),
			pct(s.PredStaleRate), pct(s.StaleRate),
			s.LatencyP50MS, s.LatencyP95MS, s.PoolReuseRate*100)
	}
	fmt.Println(strings.Repeat("-", 110))
	if aggReq > 0 {
		fmt.Printf("%-22s %8d %8d | %10s %10s | 加权平均预测 %.4f%% 实测 %.4f%%\n",
			"合计", aggReq, aggFail, "-", pct(aggActual/float64(max1(aggReq))),
			aggPred/float64(max1(aggReq))*100, aggActual/float64(max1(aggReq))*100)
	}
}

func max1(n int) int {
	if n <= 0 {
		return 1
	}
	return n
}

func printComparison(e *experiment) {
	fmt.Println("\n" + strings.Repeat("=", 110))
	fmt.Println("预测 vs 实测：错误率对照（按阶段 A 实测错误率 Top 10）")
	fmt.Println(strings.Repeat("=", 110))
	a, b := e.phases["A"], e.phases["B"]
	// 两个 stats map 的 key 都是 "phase|upstream"，先按 upstream 名建索引
	bByName := map[string]*stats.UpstreamStats{}
	for _, s := range b.Stats {
		bByName[s.Upstream] = s
	}
	type row struct {
		name                          string
		aPred, aAct, bPred, bAct      float64
	}
	var rows []row
	for _, sa := range a.Stats {
		sb := bByName[sa.Upstream]
		var bp, ba float64
		if sb != nil {
			bp, ba = sb.PredErrorRate, sb.ErrorRate
		}
		rows = append(rows, row{sa.Upstream, sa.PredErrorRate, sa.ErrorRate, bp, ba})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].aAct > rows[j].aAct })
	fmt.Printf("%-22s | %-21s | %-21s | %s\n", "上游", "阶段A 预测/实测", "阶段B 预测/实测", "下降幅度")
	fmt.Println(strings.Repeat("-", 110))
	for i, r := range rows {
		if i >= e.cfg.ResultTopN {
			break
		}
		drop := r.aAct - r.bAct
		fmt.Printf("%-22s | %8s / %8s | %8s / %8s | %s\n",
			r.name, pct(r.aPred), pct(r.aAct), pct(r.bPred), pct(r.bAct), pct(drop))
	}
}

func printAttributionSummary(e *experiment) {
	fmt.Println("\n" + strings.Repeat("=", 110))
	fmt.Println("错误归因：网关分类 vs 全链路真值（混淆矩阵，两个阶段合计）")
	fmt.Println(strings.Repeat("=", 110))
	agg := map[string]map[string]int{}
	totals := map[string]int{}
	matched, total := 0, 0
	for _, r := range []*phaseResult{e.phases["A"], e.phases["B"]} {
		for _, c := range r.Confusion {
			if agg[c.Truth] == nil {
				agg[c.Truth] = map[string]int{}
			}
			for gw, n := range c.GW {
				agg[c.Truth][gw] += n
				totals[c.Truth] += n
				total += n
			}
		}
		for _, v := range r.Verdicts {
			if v.Match {
				matched++
			}
		}
	}
	truths := make([]string, 0, len(agg))
	for t := range agg {
		truths = append(truths, t)
	}
	sort.Strings(truths)
	for _, t := range truths {
		parts := make([]string, 0, len(agg[t]))
		gws := make([]string, 0, len(agg[t]))
		for g := range agg[t] {
			gws = append(gws, g)
		}
		sort.Strings(gws)
		for _, g := range gws {
			parts = append(parts, fmt.Sprintf("%s=%d", g, agg[t][g]))
		}
		fmt.Printf("真值 %-22s 共 %5d 次 -> 网关判为: %s\n", t, totals[t], strings.Join(parts, ", "))
	}
	if total > 0 {
		fmt.Printf("\n逐条归因一致率: %d/%d = %.2f%%\n", matched, total, float64(matched)/float64(total)*100)
	}
}

func printRetrySafety(e *experiment) {
	fmt.Println("\n" + strings.Repeat("=", 110))
	fmt.Println("非幂等 POST 的重试安全分析")
	fmt.Println(strings.Repeat("=", 110))
	for _, phase := range []string{"A", "B"} {
		r := e.phases[phase]
		var total, delivered, failed, staleUndelivered, retried int
		for _, p := range r.Posts {
			total += p.TotalPOST
			delivered += p.DeliveredPOST
			failed += p.FailedPOST
			staleUndelivered += p.StaleUndelivered
			retried += p.RetriedPOST
		}
		fmt.Printf("阶段 %s: POST 共 %d，上游真实收到 %d，失败 %d，其中撞车且未送达（可安全重试但策略禁止）%d，被自动重试的 POST %d（应为 0）\n",
			phase, total, delivered, failed, staleUndelivered, retried)
	}
	fmt.Println("\n结论口径：")
	fmt.Println("  - stale_conn_reuse 类错误发生在写请求阶段，本实验中上游没有 up_request 事件 => 请求未送达，重试安全；")
	fmt.Println("    但真实网络里写成功只代表进了本机/对端内核缓冲，无法普遍保证，因此非幂等请求默认不自动重试。")
	fmt.Println("  - 黑洞类 gw_timeout：请求字节已发出，上游是否收到完全不可知 => 非幂等请求禁止自动重试。")
	fmt.Println("  - upstream_5xx / upstream_slow：上游已确认收到 => 非幂等请求禁止自动重试。")
}

// 供 Web 层使用的配置摘要
func (e *experiment) topologyView() any {
	type upView struct {
		Name        string `json:"name"`
		Profile     string `json:"profile"`
		IdleTimeout string `json:"idleTimeout"`
		MaxLife     string `json:"maxLife"`
		MaxRequests int    `json:"maxRequests"`
		CloseStyle  string `json:"closeStyle"`
		SendClose   bool   `json:"sendClose"`
		MBMode      string `json:"mbMode"`
		MBIdle      string `json:"mbIdle"`
		TrafficKind string `json:"trafficKind"`
		MeanGap     string `json:"meanGap"`
	}
	var out []upView
	trMap := map[string]spec.TrafficSpec{}
	for _, t := range e.trs {
		trMap[t.Upstream] = t
	}
	for _, u := range e.ups {
		mb := e.mbOf(u.Name)
		t := trMap[u.Name]
		out = append(out, upView{
			Name: u.Name, Profile: u.Profile,
			IdleTimeout: u.IdleTimeout.String(),
			MaxLife:     durOrNone(u.MaxLife),
			MaxRequests: u.MaxRequests,
			CloseStyle:  string(u.CloseStyle), SendClose: u.SendClose,
			MBMode:      string(mb.Mode),
			MBIdle:      durOrNone(mb.Idle),
			TrafficKind: string(t.Kind),
			MeanGap:     t.MeanInterval.String(),
		})
	}
	return out
}

func durOrNone(d interface{ String() string }) string {
	// spec 里 0 表示不限
	type zero interface {
		Nanoseconds() int64
	}
	if z, ok := d.(zero); ok && z.Nanoseconds() == 0 {
		return "none"
	}
	return d.String()
}

var _ = stats.UpstreamStats{}
var _ = truth.Verdict{}
