package main

import (
	"math/rand"
	"time"

	"staleconnlab/internal/events"
	"staleconnlab/internal/load"
	"staleconnlab/internal/predict"
	"staleconnlab/internal/spec"
	"staleconnlab/internal/stats"
	"staleconnlab/internal/truth"
)

// runPhase 执行一个实验阶段：
//  1. 按配置重建网关连接池
//  2. 运行推演（纯配置计算，不依赖流量）
//  3. 启动真实流量跑指定时长
//  4. 聚合统计、真值裁决与混淆矩阵
func (e *experiment) runPhase(phase string, gws []spec.GatewaySpec, dur time.Duration, rng *rand.Rand) *phaseResult {
	e.mu.Lock()
	e.running = true
	e.curPhase = phase
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.running = false
		e.curPhase = ""
		e.mu.Unlock()
	}()

	e.configurePools(gws)
	e.store.SetPhase(phase, time.Now())

	// ---- 推演 ----
	preds := map[string]predict.Prediction{}
	upMap := map[string]spec.UpstreamSpec{}
	for _, u := range e.ups {
		upMap[u.Name] = u
	}
	trMap := map[string]spec.TrafficSpec{}
	for _, t := range e.trs {
		trMap[t.Upstream] = t
	}
	gwMap := map[string]spec.GatewaySpec{}
	for _, g := range gws {
		gwMap[g.Upstream] = g
	}
	for _, u := range e.ups {
		preds[u.Name] = predict.Analyze(predict.Input{
			Up:    upMap[u.Name],
			MB:    e.mbOf(u.Name),
			GW:    gwMap[u.Name],
			Tr:    trMap[u.Name],
			Scale: e.cfg.Scale,
		})
	}

	// ---- 真实流量 ----
	gen := load.New(e.client, e.trs, e.cfg.Scale, rng)
	stop, wait := gen.Run()
	time.Sleep(dur)
	stop()
	wait()
	// 给在途请求和关闭事件一点落盘时间
	time.Sleep(300 * time.Millisecond)

	// ---- 聚合与真值（只统计当前阶段的事件，避免两个阶段互相污染） ----
	allEvents := e.store.All()
	phaseEvents := make([]events.Event, 0, len(allEvents)/2+64)
	for _, ev := range allEvents {
		if ev.Phase == phase {
			phaseEvents = append(phaseEvents, ev)
		}
	}
	verdicts := truth.Build(phaseEvents)
	st := stats.Build(phaseEvents, verdicts)
	// 回填推演值，便于并排对比（stats 条目自带 Upstream 名，预测 map 以名为 key）
	for _, s := range st {
		if p, ok := preds[s.Upstream]; ok {
			s.PredErrorRate = p.PredUserErrorRate
			s.PredStaleRate = p.PredStaleRate
			s.PredTimeoutRate = p.PredTimeoutRate
		}
	}
	posts := map[string]truth.PostSafety{}
	for _, s := range st {
		posts[s.Upstream] = s.POST
	}
	conf := truth.Matrix(verdicts)

	return &phaseResult{
		Stats:       st,
		Verdicts:    verdicts,
		Confusion:   conf,
		Predictions: preds,
		Posts:       posts,
	}
}
