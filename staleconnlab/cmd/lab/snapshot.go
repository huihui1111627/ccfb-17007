package main

import (
	"staleconnlab/internal/events"
	"staleconnlab/internal/web"
)

// snapshot 组装 Web 面板需要的全部数据（加锁拷贝引用，序列化在 HTTP handler 侧）。
func (e *experiment) snapshot() web.Snapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()

	snap := web.Snapshot{
		Running:      e.running,
		CurrentPhase: e.curPhase,
		Topology:     e.topologyView(),
		Phases:       []string{"A", "B"},
	}

	phaseDump := map[string]any{}
	for name, r := range e.phases {
		phaseDump[name] = map[string]any{
			"stats":         r.Stats,
			"confusion":     r.Confusion,
			"predictions":   r.Predictions,
			"postSafety":    r.Posts,
			"verdicts":      r.Verdicts,
		}
	}
	snap.Stats = phaseDump

	recs := map[string]any{}
	for up, r := range e.recs {
		g := r.Spec
		recs[up] = map[string]any{
			"poolIdle":      g.PoolIdle.String(),
			"poolMaxLife":   durStr(g.PoolMaxLife),
			"preCheck":      g.PreCheck,
			"keepAlive":     g.KeepAlive,
			"keepAliveIdle": durStr(g.KeepAliveIdle),
			"keepAliveInt":  durStr(g.KeepAliveInt),
			"idleKill":      r.IdleKill.String(),
			"idleKiller":    r.IdleKiller,
			"reasons":       r.Reasons,
		}
	}
	snap.Recommendations = recs
	return snap
}

func durStr(d interface{ Nanoseconds() int64; String() string }) string {
	if d.Nanoseconds() == 0 {
		return "none"
	}
	return d.String()
}

// eventQuery 实现 web.EventSource，把内部 events.Store 适配成面板需要的原始事件查询。
type eventQuery struct{ store *events.Store }

func (q eventQuery) Query(phase, upstream, kind string, limit int) []any {
	f := events.Filter{Phase: phase, Upstream: upstream}
	if kind != "" {
		f.Kind = events.Kind(kind)
	}
	raw := q.store.Query(f)
	if len(raw) > limit {
		raw = raw[len(raw)-limit:] // 取最近的 limit 条
	}
	out := make([]any, len(raw))
	for i := range raw {
		out[i] = raw[i]
	}
	return out
}
