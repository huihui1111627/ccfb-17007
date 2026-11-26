// Package load 按三种流量形态（平稳泊松、忙闲交替、长空闲后突发）驱动网关，
// 请求里按比例混入非幂等 POST，用于检验自动重试的安全性。
package load

import (
	"math/rand"
	"sync"
	"time"

	"staleconnlab/internal/gateway"
	"staleconnlab/internal/spec"
)

type Gen struct {
	client *gateway.Client
	specs  []spec.TrafficSpec
	scale  float64
	rng    *rand.Rand
}

func New(client *gateway.Client, specs []spec.TrafficSpec, scale float64, rng *rand.Rand) *Gen {
	return &Gen{client: client, specs: specs, scale: scale, rng: rng}
}

func (g *Gen) scaled(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(float64(d) * g.scale)
}

// Run 启动全部上游的流量，返回 stop 函数和等待函数。
func (g *Gen) Run() (stop func(), wait func()) {
	var wg sync.WaitGroup
	stopCh := make(chan struct{})
	stop = func() { close(stopCh) }
	wait = wg.Wait

	for _, ts := range g.specs {
		wg.Add(1)
		go g.runOne(ts, stopCh, &wg)
	}
	return stop, wait
}

var reqSeq int64

func (g *Gen) runOne(ts spec.TrafficSpec, stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	up := ts.Upstream
	local := rand.New(rand.NewSource(g.rng.Int63() + hashString(up)))

	switch ts.Kind {
	case spec.TrafficSteady:
		for {
			// 指数分布间隔 -> 泊松到达
			mean := g.scaled(ts.MeanInterval)
			wait := time.Duration(local.ExpFloat64() * float64(mean))
			if !sleep(stopCh, wait) {
				return
			}
			g.fire(up, ts, local)
		}
	case spec.TrafficBursty:
		for {
			// 忙窗口：固定小间隔连打
			onEnd := time.Now().Add(g.scaled(ts.BurstOn))
			for time.Now().Before(onEnd) {
				if !sleep(stopCh, g.scaled(ts.BurstGap)) {
					return
				}
				g.fire(up, ts, local)
			}
			// 闲窗口：这是连接被悄悄回收、下次复用撞车的高发时段
			if !sleep(stopCh, g.scaled(ts.BurstOff)) {
				return
			}
		}
	case spec.TrafficLongIdle:
		for {
			// 长空闲：必然超过链路上大部分空闲超时
			if !sleep(stopCh, g.scaled(ts.IdleGap)) {
				return
			}
			for i := 0; i < ts.FlurrySize; i++ {
				if !sleep(stopCh, g.scaled(ts.MeanInterval)) {
					return
				}
				g.fire(up, ts, local)
			}
		}
	}
}

func (g *Gen) fire(up string, ts spec.TrafficSpec, local *rand.Rand) {
	seq := nextReqSeq()
	method := "GET"
	var body []byte
	if local.Float64() < ts.PostRatio {
		method = "POST"
		body = []byte("non-idempotent-payload")
	}
	req := gateway.Request{
		Upstream:  up,
		RequestID: "req-" + up + "-" + itoa(seq),
		Method:   method,
		Path:     "/api/resource",
		Body:     body,
	}
	_ = g.client.Do(req)
}

func sleep(stop <-chan struct{}, d time.Duration) bool {
	if d <= 0 {
		d = time.Millisecond
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-stop:
		return false
	case <-t.C:
		return true
	}
}

func nextReqSeq() int64 {
	// 无原子也无所谓竞争正确性，这里简单用互斥保证 ID 唯一
	reqMu.Lock()
	reqSeq++
	n := reqSeq
	reqMu.Unlock()
	return n
}

var reqMu sync.Mutex

func hashString(s string) int64 {
	var h int64
	for _, b := range []byte(s) {
		h = h*131 + int64(b)
	}
	return h
}

func itoa(n int64) string {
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
