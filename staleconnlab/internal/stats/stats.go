// Package stats 从事件流聚合每个上游、每个阶段的实测指标，
// 供预测对比、控制台报告和 Web 页面使用。
package stats

import (
	"sort"

	"staleconnlab/internal/events"
	"staleconnlab/internal/truth"
)

type Histogram struct {
	EdgesMS []int64  `json:"edgesMS"`
	Labels  []string `json:"labels"`
	Counts  []int    `json:"counts"`
}

type UpstreamStats struct {
	Upstream        string `json:"upstream"`
	Phase           string `json:"phase"`
	Requests        int    `json:"requests"`
	Attempts        int    `json:"attempts"`
	Success         int    `json:"success"`
	Failed          int    `json:"failed"`
	Retries         int    `json:"retries"`
	ByClass         map[string]int `json:"byClass"`
	TruthByClass    map[string]int `json:"truthByClass"`
	ErrorRate       float64 `json:"errorRate"`
	StaleRate       float64 `json:"staleRate"`
	TimeoutRate     float64 `json:"timeoutRate"`
	FiveXXRate      float64 `json:"fiveXXRate"`
	PredErrorRate   float64 `json:"predErrorRate"`
	PredStaleRate   float64 `json:"predStaleRate"`
	PredTimeoutRate float64 `json:"predTimeoutRate"`
	LatencyP50MS    int64   `json:"latencyP50MS"`
	LatencyP95MS    int64   `json:"latencyP95MS"`
	MaxConnsSeen    int     `json:"maxConnsSeen"`
	TotalConns      int     `json:"totalConns"`
	PoolReuseRate   float64 `json:"poolReuseRate"`

	// 连接寿命分布（所有关闭的连接）
	LifeHist Histogram `json:"lifeHist"`
	// 错误发生时对应连接的空闲时长分布（撞车分析核心视图）
	IdleAtErrHist Histogram `json:"idleAtErrHist"`
	// 错误散点：(阶段内毫秒, 连接空闲毫秒, 真值, 网关分类, connID)
	ErrorScatters []Scatter `json:"errorScatters"`

	// POST 安全统计
	POST truth.PostSafety `json:"post"`
}

type Scatter struct {
	SincePhaseMS int64  `json:"sincePhaseMS"`
	IdleMS       int64  `json:"idleMS"`
	AgeMS        int64  `json:"ageMS"`
	Truth        string `json:"truth"`
	GWClass      string `json:"gwClass"`
	ConnID       string `json:"connId"`
	RequestID    string `json:"requestId"`
	Delivered    bool   `json:"delivered"`
}

func defaultEdges() []int64 {
	return []int64{0, 50, 100, 250, 500, 1000, 2000, 4000, 8000, 16000, 32000, 1e9}
}

func newHist() Histogram {
	edges := defaultEdges()
	labels := make([]string, len(edges))
	for i, e := range edges {
		if e >= 1e9 {
			labels[i] = "32s+"
		} else if i == 0 {
			labels[i] = "0"
		} else {
			labels[i] = labelMS(e)
		}
	}
	return Histogram{EdgesMS: edges, Labels: labels, Counts: make([]int, len(edges))}
}

func labelMS(ms int64) string {
	if ms >= 1000 {
		return msLabel(ms)
	}
	return itoa64(ms) + "ms"
}

func itoa(n int) string { return itoa64(int64(n)) }

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	for n > 0 {
		pos--
		b[pos] = byte('0' + n%10)
		n /= 10
	}
	return string(b[pos:])
}

func msLabel(ms int64) string {
	s := ms / 1000
	if s >= 60 {
		return itoa64(s/60) + "m" + itoa64(s%60) + "s"
	}
	return itoa64(s) + "s"
}

func (h *Histogram) add(v int64) {
	for i, e := range h.EdgesMS {
		if v <= e {
			h.Counts[i]++
			return
		}
	}
	h.Counts[len(h.Counts)-1]++
}

func percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return sorted[i]
}

// Build 聚合。verdicts 已含全部尝试的真值裁决。
func Build(evs []events.Event, verdicts []truth.Verdict) map[string]*UpstreamStats {
	key := func(phase, up string) string { return phase + "|" + up }
	m := map[string]*UpstreamStats{}
	get := func(phase, up string) *UpstreamStats {
		k := key(phase, up)
		s, ok := m[k]
		if !ok {
		s = &UpstreamStats{
			Upstream:      up,
			Phase:         phase,
			ByClass:       map[string]int{},
			TruthByClass:  map[string]int{},
			LifeHist:      newHist(),
			IdleAtErrHist: newHist(),
			ErrorScatters: []Scatter{},
		}
			m[k] = s
		}
		return s
	}

	// 连接与复用
	conns := map[string]int{}           // phase|up -> 拨号数
	reuseGet, totalGet := map[string]int{}, map[string]int{}
	var latencies = map[string][]int64{}

	for _, e := range evs {
		switch e.Kind {
		case events.EvGWDial:
			if e.ConnID != "" {
				s := get(e.Phase, e.Upstream)
				s.TotalConns++
				conns[key(e.Phase, e.Upstream)]++
			}
		case events.EvGWPoolGet:
			k := key(e.Phase, e.Upstream)
			totalGet[k]++
			if e.Reused {
				reuseGet[k]++
			}
		case events.EvGWConnClose:
			s := get(e.Phase, e.Upstream)
			s.LifeHist.add(e.ConnAgeMS)
		case events.EvGWResult:
			s := get(e.Phase, e.Upstream)
			s.Attempts++
			if e.Attempt == 1 {
				s.Requests++
			}
			if e.ErrClass == "" {
				s.Success++
			} else {
				s.Failed++
				s.ByClass[e.ErrClass]++
			}
			latencies[key(e.Phase, e.Upstream)] = append(latencies[key(e.Phase, e.Upstream)], e.LatencyMS)
		case events.EvGWRetry:
			get(e.Phase, e.Upstream).Retries++
		}
	}

	// 真值与散点
	posts := map[string]*truth.PostSafety{}
	for _, v := range verdicts {
		s := get(v.Phase, v.Upstream)
		s.TruthByClass[v.Truth]++
		if v.GWClass != "" {
			s.IdleAtErrHist.add(v.IdleMSAtErr)
			s.ErrorScatters = append(s.ErrorScatters, Scatter{
				SincePhaseMS: 0, // 下方用事件补
				IdleMS:       v.IdleMSAtErr,
				AgeMS:        v.AgeMSAtErr,
				Truth:        v.Truth,
				GWClass:      v.GWClass,
				ConnID:       v.ConnID,
				RequestID:    v.RequestID,
				Delivered:    v.Delivered,
			})
		}
		if _, ok := posts[key(v.Phase, v.Upstream)]; !ok {
			posts[key(v.Phase, v.Upstream)] = &truth.PostSafety{}
		}
	}
	// SincePhaseMS 从原始事件补
	scatterIdx := map[string]int{}
	for _, e := range evs {
		if e.Kind != events.EvGWResult || e.ErrClass == "" {
			continue
		}
		k := key(e.Phase, e.Upstream)
		idx := scatterIdx[k]
		s := m[k]
		if s != nil && idx < len(s.ErrorScatters) {
			s.ErrorScatters[idx].SincePhaseMS = e.SincePhaseMS
			scatterIdx[k] = idx + 1
		}
	}

	// POST 统计直接按 phase 聚合 truth 包结果
	for k := range m {
		var phaseV []truth.Verdict
		for _, v := range verdicts {
			if key(v.Phase, v.Upstream) == k {
				phaseV = append(phaseV, v)
			}
		}
		m[k].POST = truth.POSTStats(phaseV)
	}

	for k, s := range m {
		if s.Attempts > 0 {
			s.ErrorRate = float64(s.Failed) / float64(s.Attempts)
			s.StaleRate = float64(s.ByClass["stale_conn_reuse"]) / float64(s.Attempts)
			s.TimeoutRate = float64(s.ByClass["gw_timeout"]) / float64(s.Attempts)
			s.FiveXXRate = float64(s.ByClass["upstream_5xx"]) / float64(s.Attempts)
		}
		if tg := totalGet[k]; tg > 0 {
			s.PoolReuseRate = float64(reuseGet[k]) / float64(tg)
		}
		lat := latencies[k]
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		s.LatencyP50MS = percentile(lat, 0.5)
		s.LatencyP95MS = percentile(lat, 0.95)
		s.MaxConnsSeen = conns[k]
	}
	return m
}
