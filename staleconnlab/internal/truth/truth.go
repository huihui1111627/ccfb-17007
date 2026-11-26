// Package truth 用全链路事件（网关 + 上游 + 中间设备）对每一次网关尝试
// 做事后真值裁决，并与网关自己的错误分类逐条比对，输出混淆矩阵。
//
// 真值类别：
//
//	truth_stale       确实复用了已关闭连接（上游空闲/寿命关闭、或设备掐流在先）
//	truth_blackhole   设备黑洞，请求发出去石沉大海，表现为网关超时
//	truth_upstream_5xx 上游真实收到请求并返回 5xx
//	truth_upstream_slow 上游真实收到请求但处理太慢，撞上网关超时
//	truth_gw_timeout_other 网关超时但无上述证据
//	truth_ok          成功
//	truth_other       其它（建连失败、协议错误等）
package truth

import (
	"sort"

	"staleconnlab/internal/events"
)

const (
	Stale            = "truth_stale"
	StaleSuspected   = "truth_stale_suspected" // 复用连接报连接错误但无关闭事件，高度疑似撞车
	Blackhole        = "truth_blackhole"
	Upstream5xx      = "truth_upstream_5xx"
	UpstreamSlow     = "truth_upstream_slow"
	GWTimeoutOther   = "truth_gw_timeout_other"
	OK               = "truth_ok"
	Other            = "truth_other"
)

// Verdict 单次尝试的裁决结果与证据。
type Verdict struct {
	Phase       string   `json:"phase"`
	Upstream    string   `json:"upstream"`
	RequestID   string   `json:"requestId"`
	Attempt     int      `json:"attempt"`
	Method      string   `json:"method"`
	ConnID      string   `json:"connId"`
	GWClass     string   `json:"gwClass"`
	Truth       string   `json:"truth"`
	Evidence    []string `json:"evidence"`
	Delivered   bool     `json:"delivered"`
	IdleMSAtErr int64    `json:"idleMsAtErr"`
	AgeMSAtErr  int64    `json:"ageMsAtErr"`
	Match       bool     `json:"match"`
}

// index 保存一次实验运行所需的事件索引。
type index struct {
	closeBefore   map[string][]events.Event // connID -> 发生在前面的关闭事件
	upRequest     map[string]events.Event   // requestID -> 上游收请求
	upFaultSlow   map[string]bool
	upFault500    map[string]bool
	mbDrops       map[string]events.Event // connID -> 设备掐流
	attempts      []events.Event
}

func buildIndex(evs []events.Event) *index {
	idx := &index{
		closeBefore: map[string][]events.Event{},
		upRequest:   map[string]events.Event{},
		upFaultSlow: map[string]bool{},
		upFault500:  map[string]bool{},
		mbDrops:     map[string]events.Event{},
	}
	for _, e := range evs {
		switch e.Kind {
		case events.EvUpIdleClose, events.EvUpLifeClose:
			if e.ConnID != "" {
				idx.closeBefore[e.ConnID] = append(idx.closeBefore[e.ConnID], e)
			}
		case events.EvMBIdleDrop:
			if e.ConnID != "" {
				idx.mbDrops[e.ConnID] = e
			}
		case events.EvUpRequest:
			idx.upRequest[e.RequestID] = e
		case events.EvUpFault:
			if e.CloseReason == "injected_slow" {
				idx.upFaultSlow[e.RequestID] = true
			}
			if e.CloseReason == "injected_500" {
				idx.upFault500[e.RequestID] = true
			}
		case events.EvGWResult:
			idx.attempts = append(idx.attempts, e)
		}
	}
	return idx
}

// Build 对全部 gw_result 事件逐条裁决。
func Build(all []events.Event) []Verdict {
	idx := buildIndex(all)
	// 取每条连接的复用上下文（pool_get），用于空闲时长展示
	gets := map[string]events.Event{}
	for _, e := range all {
		if e.Kind == events.EvGWPoolGet {
			gets[e.ConnID] = e
		}
	}

	var out []Verdict
	for _, r := range idx.attempts {
		v := Verdict{
			Phase:     r.Phase,
			Upstream:  r.Upstream,
			RequestID: r.RequestID,
			Attempt:   r.Attempt,
			Method:    r.Method,
			ConnID:    r.ConnID,
			GWClass:   r.ErrClass,
		}
		if g, ok := gets[r.ConnID]; ok {
			v.IdleMSAtErr = g.ConnIdleMS
			v.AgeMSAtErr = g.ConnAgeMS
		}
		if _, delivered := idx.upRequest[r.RequestID]; delivered {
			v.Delivered = true
		}
		v.Truth, v.Evidence = idx.classify(r)
		v.Match = compatible(v.GWClass, v.Truth)
		out = append(out, v)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Phase != out[j].Phase {
			return out[i].Phase < out[j].Phase
		}
		return out[i].Upstream < out[j].Upstream
	})
	return out
}

func (idx *index) classify(r events.Event) (string, []string) {
	var ev []string

	// 成功路径
	if r.ErrClass == "" {
		if idx.upFault500[r.RequestID] {
			// 一般不会走到：5xx 在网关侧有独立分类
			return Upstream5xx, append(ev, "上游注入 500 故障且响应到达网关")
		}
		return OK, append(ev, "请求成功，完整响应已返回")
	}

	// 上游真实 5xx
	if r.ErrClass == "upstream_5xx" {
		if idx.upFault500[r.RequestID] {
			return Upstream5xx, append(ev, "up_fault 事件确认注入 500，上游确实处理了请求")
		}
		return Upstream5xx, append(ev, "响应状态码 5xx，连接复用正常")
	}

	// 超时类：黑洞 vs 上游真慢 vs 其它
	if r.ErrClass == "gw_timeout" {
		if drop, ok := idx.mbDrops[r.ConnID]; ok && drop.CloseStyle == "blackhole" {
			ev = append(ev, "中间设备黑洞掐流事件 mb_idle_drop(blackhole) 先于本次请求",
				"连接空闲 "+msLabel(r.ConnID, idx)+" 后复用，写成功但永远等不到响应")
			return Blackhole, ev
		}
		if idx.upFaultSlow[r.RequestID] {
			ev = append(ev, "up_fault(injected_slow) 确认上游收到请求且处理过慢",
				"上游 up_request 事件存在 => 请求确实送达")
			return UpstreamSlow, ev
		}
		if _, ok := idx.upRequest[r.RequestID]; ok {
			return GWTimeoutOther, append(ev, "上游已收到请求，无慢处理标记，疑似处理延迟接近超时阈值")
		}
		return GWTimeoutOther, append(ev, "网关超时且无设备黑洞/上游收包证据")
	}

	// 连接类错误：用连接上的关闭事件做真值裁决
	if r.ErrClass == "stale_conn_reuse" || r.ErrClass == "other_io_error" || r.ErrClass == "protocol_error" {
		if closes, ok := idx.closeBefore[r.ConnID]; ok && len(closes) > 0 {
			last := closes[len(closes)-1]
			ev = append(ev, "连接 "+r.ConnID+" 在本次复用前已有关闭事件: "+string(last.Kind)+
				" reason="+last.CloseReason+" style="+last.CloseStyle,
				"复用前连接已空闲 "+msLabel(r.ConnID, idx))
			if last.SentClose {
				ev = append(ev, "上游曾在响应中带 Connection: close（有告知）")
			} else {
				ev = append(ev, "关闭方未在协议层告知（静默/RST）")
			}
			return Stale, ev
		}
		if drop, ok := idx.mbDrops[r.ConnID]; ok {
			ev = append(ev, "设备掐流事件: "+drop.CloseStyle, "无上游关闭事件 => 连接在设备处死亡")
			if drop.CloseStyle == "blackhole" {
				return Blackhole, ev
			}
			return Stale, ev
		}
		if _, delivered := idx.upRequest[r.RequestID]; delivered {
			return Other, append(ev, "上游收到了请求但连接在响应途中异常，非复用撞车")
		}
		// 无关闭事件但网关在复用连接时报连接错误：最常见原因是 RST/关闭事件
		// 与请求在时间上紧贴、事件未及记录，或对端不经协议层直接销毁。
		// 这仍高度疑似撞车，但证据不充分，单独标注为"疑似"而非板上钉钉。
		return StaleSuspected, append(ev,
			"I/O 错误发生在复用连接上，但连接上没有先于请求的关闭事件",
			"高度疑似 RST/静默关闭与请求竞态（事件未及落盘），证据不足以完全确认")
	}

	if r.ErrClass == "dial_failed" {
		return Other, append(ev, "建连阶段失败，与连接复用无关")
	}
	return Other, append(ev, "未归类错误: "+r.ErrClass)
}

func msLabel(connID string, idx *index) string {
	// 简单标签，详细数值在 Verdict 字段里
	_ = idx
	if connID == "" {
		return "?"
	}
	return "(见 idleMsAtErr 字段)"
}

// compatible 网关分类与真值是否相容（用于混淆矩阵的"判对"口径）。
func compatible(gwClass, truth string) bool {
	switch truth {
	case OK:
		return gwClass == ""
	case Upstream5xx:
		return gwClass == "upstream_5xx"
	case Stale, StaleSuspected:
		return gwClass == "stale_conn_reuse" || gwClass == "protocol_error" || gwClass == "other_io_error"
	case Blackhole:
		// 黑洞在网关侧只能表现为超时，这是"分类正确但根因不可见"的典型
		return gwClass == "gw_timeout"
	case UpstreamSlow:
		return gwClass == "gw_timeout"
	case GWTimeoutOther:
		return gwClass == "gw_timeout"
	case Other:
		return gwClass == "dial_failed" || gwClass == "other_io_error" ||
			gwClass == "protocol_error" || gwClass == "gw_timeout"
	}
	return false
}

// Confusion 一行混淆矩阵。
type Confusion struct {
	Truth string         `json:"truth"`
	GW    map[string]int `json:"gw"`
	Total int            `json:"total"`
}

// Matrix 聚合混淆矩阵，key 为 truth -> gwClass -> 次数。
func Matrix(vs []Verdict) []Confusion {
	m := map[string]map[string]int{}
	for _, v := range vs {
		if _, ok := m[v.Truth]; !ok {
			m[v.Truth] = map[string]int{}
		}
		gw := v.GWClass
		if gw == "" {
			gw = "ok"
		}
		m[v.Truth][gw]++
	}
	var out []Confusion
	for t, rows := range m {
		total := 0
		for _, n := range rows {
			total += n
		}
		out = append(out, Confusion{Truth: t, GW: rows, Total: total})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Truth < out[j].Truth })
	return out
}

// PostSafety 统计非幂等 POST 的送达与重试情况。
type PostSafety struct {
	TotalPOST        int `json:"totalPOST"`
	DeliveredPOST    int `json:"deliveredPOST"`
	FailedPOST       int `json:"failedPOST"`
	StaleUndelivered int `json:"staleUndelivered"` // 撞车且上游没收到：理论上可安全重试但网关默认不敢
	RetriedPOST      int `json:"retriedPOST"`      // 发生了重试的 POST（应当为 0）
}

func POSTStats(vs []Verdict) PostSafety {
	var s PostSafety
	seen := map[string]bool{}
	for _, v := range vs {
		if v.Method != "POST" {
			continue
		}
		s.TotalPOST++
		if v.Delivered {
			s.DeliveredPOST++
		}
		if v.GWClass != "" {
			s.FailedPOST++
		}
		if v.Truth == Stale && !v.Delivered {
			s.StaleUndelivered++
		}
		// 重试只统计第 2 次及以后的尝试
		if v.Attempt > 1 && !seen[v.RequestID] {
			s.RetriedPOST++
			seen[v.RequestID] = true
		}
	}
	return s
}
