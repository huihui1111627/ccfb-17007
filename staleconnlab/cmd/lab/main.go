// staleconnlab 主编排器：
//  1. 拉起 36 个上游 + 对应中间设备（全部真实 TCP 套接字，回环地址）
//  2. 阶段 A：朴素网关配置（池空闲 90s、无探测、无 keepalive）跑真实流量
//  3. 阶段 B：按每个上游链路超时给出的建议配置重跑
//  4. 每个阶段：先解析推演错误率，再跑实测，最后用全链路事件做逐条真值归因
//  5. 输出控制台报告 + Web 可视化（连接寿命分布、错误时刻/空闲散点、混淆矩阵）
package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"time"

	"staleconnlab/internal/events"
	"staleconnlab/internal/gateway"
	"staleconnlab/internal/middlebox"
	"staleconnlab/internal/predict"
	"staleconnlab/internal/spec"
	"staleconnlab/internal/stats"
	"staleconnlab/internal/truth"
	"staleconnlab/internal/upstream"
	"staleconnlab/internal/web"
)

type phaseResult struct {
	Stats       map[string]*stats.UpstreamStats
	Verdicts    []truth.Verdict
	Confusion   []truth.Confusion
	Predictions map[string]predict.Prediction
	Posts       map[string]truth.PostSafety
}

type experiment struct {
	mu       sync.RWMutex
	cfg      spec.RunConfig
	ups      []spec.UpstreamSpec
	mbs      []spec.MiddleboxSpec
	trs      []spec.TrafficSpec
	recs     map[string]spec.Recommendation
	phases   map[string]*phaseResult
	running  bool
	curPhase string
	store    *events.Store

	upSrvs []*upstream.Server
	boxes  []*middlebox.Box
	client *gateway.Client
}

func main() {
	var (
		scale    = flag.Float64("scale", 0.02, "时间缩放系数（真实超时 * scale = 模拟超时）")
		durA     = flag.Duration("durA", 45*time.Second, "阶段 A 模拟时长")
		durB     = flag.Duration("durB", 45*time.Second, "阶段 B 模拟时长")
		webAddr  = flag.String("web", "127.0.0.1:8088", "Web 面板监听地址，空字符串表示不启动")
		seed     = flag.Int64("seed", 42, "拓扑/流量随机种子")
		exit     = flag.Bool("exit", false, "跑完两个阶段后直接退出（自动化测试用）")
		dumpFile = flag.String("dump", "", "把全部事件以 JSONL 转储到该文件，供离线分析")
	)
	flag.Parse()

	cfg := spec.RunConfig{Scale: *scale, PhaseA: *durA, PhaseB: *durB, ResultTopN: 10}
	rng := rand.New(rand.NewSource(*seed))
	exp := &experiment{
		cfg:    cfg,
		store:  events.NewStore(500_000),
		phases: map[string]*phaseResult{},
		recs:   map[string]spec.Recommendation{},
	}
	exp.ups, exp.mbs, exp.trs = spec.BuildTopology(rng)
	for _, u := range exp.ups {
		exp.recs[u.Name] = spec.Recommend(u, exp.mbOf(u.Name))
	}

	if *webAddr != "" {
		srv := web.NewServerWithEvents(exp.snapshot, eventQuery{store: exp.store})
		go func() {
			fmt.Printf("Web 面板: http://%s/\n", *webAddr)
			if err := srv.ListenAndServe(*webAddr); err != nil {
				fmt.Fprintf(os.Stderr, "web server: %v\n", err)
			}
		}()
	}

	exp.startInfra()
	defer exp.stopInfra()

	// ---- 阶段 A：朴素配置 ----
	naive := spec.NaiveGatewaySpecs(exp.ups)
	ra := exp.runPhase("A", naive, cfg.PhaseA, rng)
	exp.mu.Lock()
	exp.phases["A"] = ra
	exp.mu.Unlock()
	printPhaseReport("A", exp, ra)

	// ---- 阶段 B：建议配置 ----
	recs := make([]spec.GatewaySpec, 0, len(exp.ups))
	for _, u := range exp.ups {
		recs = append(recs, exp.recs[u.Name].Spec)
	}
	rb := exp.runPhase("B", recs, cfg.PhaseB, rand.New(rand.NewSource(*seed+1)))
	exp.mu.Lock()
	exp.phases["B"] = rb
	exp.mu.Unlock()
	printPhaseReport("B", exp, rb)

	printComparison(exp)
	printAttributionSummary(exp)
	printRetrySafety(exp)

	if *dumpFile != "" {
		if err := dumpEvents(exp.store, *dumpFile); err != nil {
			fmt.Fprintf(os.Stderr, "dump events: %v\n", err)
		} else {
			fmt.Printf("全部事件已转储到 %s（%d 条）\n", *dumpFile, exp.store.Count())
		}
	}

	if *exit {
		fmt.Println("\n-exit 指定，实验结束退出。")
		return
	}
	fmt.Println("\n实验结束，Web 面板继续提供历史数据浏览（Ctrl-C 退出）。")
	select {}
}

func (e *experiment) mbOf(up string) spec.MiddleboxSpec {
	for _, m := range e.mbs {
		if m.Upstream == up {
			return m
		}
	}
	return spec.MiddleboxSpec{Mode: spec.MBNone}
}

// dialTarget 网关到某上游的实际拨号地址：有设备则连设备，否则直连上游。
func (e *experiment) dialTarget(up string) string {
	mb := e.mbOf(up)
	if mb.Mode != spec.MBNone && mb.ListenAddr != "" {
		return mb.ListenAddr
	}
	for _, u := range e.ups {
		if u.Name == up {
			return u.Addr
		}
	}
	return ""
}
