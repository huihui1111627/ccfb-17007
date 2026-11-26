package main

import (
	"fmt"

	"staleconnlab/internal/gateway"
	"staleconnlab/internal/middlebox"
	"staleconnlab/internal/spec"
	"staleconnlab/internal/upstream"
)

// startInfra 拉起全部上游服务和中间设备。组件只启动一次，
// 阶段切换只重建网关连接池（上游/设备的超时画像保持不变）。
func (e *experiment) startInfra() {
	// 1) 上游
	for i := range e.ups {
		srv := upstream.New(e.ups[i], e.cfg.Scale, e.store)
		if err := srv.Start(); err != nil {
			panic(fmt.Sprintf("upstream %s: %v", e.ups[i].Name, err))
		}
		e.upSrvs = append(e.upSrvs, srv)
		e.ups[i].Addr = srv.Addr()
	}
	// 2) 中间设备：Mode=none 的不启动，标记为空地址
	for i := range e.mbs {
		mb := &e.mbs[i]
		if mb.Mode == spec.MBNone {
			continue
		}
		var target string
		for _, u := range e.ups {
			if u.Name == mb.Upstream {
				target = u.Addr
			}
		}
		box := middlebox.New(*mb, target, e.cfg.Scale, e.store)
		if err := box.Start(); err != nil {
			panic(fmt.Sprintf("middlebox %s: %v", mb.Upstream, err))
		}
		e.boxes = append(e.boxes, box)
		mb.ListenAddr = box.ListenAddr()
	}
	// 3) 网关客户端（池在每个阶段开始时 Configure）
	e.client = gateway.NewClient(e.store, e.cfg.Scale)
}

func (e *experiment) stopInfra() {
	if e.client != nil {
		e.client.Stop()
	}
	for _, b := range e.boxes {
		b.Stop()
	}
	for _, s := range e.upSrvs {
		s.Stop()
	}
}

// configurePools 用一套网关配置重建所有连接池，并同步设备的 keepalive 感知。
func (e *experiment) configurePools(gws []spec.GatewaySpec) {
	gwMap := map[string]spec.GatewaySpec{}
	for _, g := range gws {
		gwMap[g.Upstream] = g
	}
	for _, u := range e.ups {
		g := gwMap[u.Name]
		e.client.Configure(g, e.dialTarget(u.Name))
	}
	for i := range e.mbs {
		mb := &e.mbs[i]
		if mb.Mode == spec.MBNone {
			continue
		}
		g := gwMap[mb.Upstream]
		for _, b := range e.boxes {
			// Box 没有暴露 upstream 名的 getter，用监听地址匹配
			if b.ListenAddr() == mb.ListenAddr {
				b.SetKeepAliveAware(g.KeepAlive && g.KeepAliveIdle > 0 &&
					g.KeepAliveIdle*3 <= mb.Idle)
			}
		}
	}
}
