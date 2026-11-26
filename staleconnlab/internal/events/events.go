// Package events 是实验的统一事件记录层。网关、上游、中间设备的所有
// 关键动作都落一条带连接 ID / 请求 ID 的事件，事后由 truth 包做逐条归因比对。
package events

import (
	"sync"
	"time"
)

type Kind string

const (
	// 网关侧
	EvGWAttempt   Kind = "gw_attempt"   // 网关发起一次请求尝试（含重试，每次尝试一条）
	EvGWResult    Kind = "gw_result"    // 尝试结束（成功或失败，带错误分类）
	EvGWRetry     Kind = "gw_retry"     // 幂等重试调度（不计入尝试统计，仅记录决策）
	EvGWDial      Kind = "gw_dial"      // 新建连接
	EvGWPoolPut   Kind = "gw_pool_put"  // 连接归还连接池
	EvGWPoolGet   Kind = "gw_pool_get"  // 从连接池取连接（带复用判断、空闲时长）
	EvGWConnClose Kind = "gw_conn_close" // 网关关闭连接（原因）
	EvGWPreCheck  Kind = "gw_precheck"  // 复用前探测结果

	// 上游侧（真值）
	EvUpAccept      Kind = "up_accept"       // 上游 accept 一条连接
	EvUpRequest     Kind = "up_request"      // 上游完整收到一个请求
	EvUpResponse    Kind = "up_response"     // 上游发出响应
	EvUpIdleClose   Kind = "up_idle_close"   // 上游因空闲超时关闭连接
	EvUpLifeClose   Kind = "up_life_close"   // 上游因寿命/请求数上限关闭连接
	EvUpFault       Kind = "up_fault"        // 上游注入 500 / 慢处理

	// 中间设备侧（真值）
	EvMBFlow      Kind = "mb_flow"       // 设备建立一条转发流
	EvMBIdleDrop  Kind = "mb_idle_drop"  // 设备掐掉空闲流（fin/rst/blackhole）
)

// Event 一条扁平事件。不是所有字段对所有 Kind 都有意义，空值即不适用。
type Event struct {
	Seq       int64             `json:"seq"`
	Time      time.Time         `json:"time"`
	SincePhaseMS int64          `json:"sincePhaseMs"` // 相对阶段开始的毫秒数，画图用
	Phase     string            `json:"phase"`        // A / B
	Kind      Kind              `json:"kind"`
	Upstream  string            `json:"upstream"`
	ConnID    string            `json:"connId,omitempty"`   // 网关视角的连接 ID（X-Lab-Conn 头贯穿全链路）
	RequestID string            `json:"requestId,omitempty"`
	Attempt   int               `json:"attempt,omitempty"`
	Method    string            `json:"method,omitempty"`

	// 连接生命周期
	ConnAgeMS       int64  `json:"connAgeMs,omitempty"`       // 事件发生时连接年龄
	ConnIdleMS      int64  `json:"connIdleMs,omitempty"`      // 事件发生时连接已空闲多久（撞车分析的核心字段）
	ConnRequests    int    `json:"connRequests,omitempty"`
	Reused          bool   `json:"reused,omitempty"`
	PreCheckOK      bool   `json:"precheckOk,omitempty"`
	KeepAlive       bool   `json:"keepalive,omitempty"`

	// 请求结果
	StatusCode int    `json:"statusCode,omitempty"`
	ErrClass   string `json:"errClass,omitempty"` // 网关错误分类，见 gateway.ErrClass*
	ErrText    string `json:"errText,omitempty"`
	Retry      bool   `json:"retry,omitempty"`
	LatencyMS  int64  `json:"latencyMs,omitempty"`

	// 关闭事件
	CloseReason string `json:"closeReason,omitempty"` // idle_timeout / max_life / max_requests / mb_idle / peer_close / error ...
	CloseStyle  string `json:"closeStyle,omitempty"`  // fin / rst / blackhole
	SentClose   bool   `json:"sentClose,omitempty"`   // 是否发过 Connection: close

	// 设备
	MBMode string `json:"mbMode,omitempty"`
}

// Store 环形事件缓冲，线程安全。实验规模内（几十万条）内存完全够。
type Store struct {
	mu     sync.RWMutex
	events []Event
	next   int64
	phase  string
	t0     time.Time
}

func NewStore(capacity int) *Store {
	return &Store{events: make([]Event, 0, capacity)}
}

func (s *Store) SetPhase(phase string, t0 time.Time) {
	s.mu.Lock()
	s.phase, s.t0 = phase, t0
	s.mu.Unlock()
}

func (s *Store) Emit(e Event) Event {
	s.mu.Lock()
	e.Seq = s.next
	s.next++
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	e.Phase = s.phase
	if !s.t0.IsZero() {
		e.SincePhaseMS = e.Time.Sub(s.t0).Milliseconds()
	}
	s.events = append(s.events, e)
	s.mu.Unlock()
	return e
}

// Query 按可选条件过滤返回事件快照。
type Filter struct {
	Phase    string
	Upstream string
	Kind     Kind
	ConnID   string
}

func (s *Store) Query(f Filter) []Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Event, 0, 256)
	for _, e := range s.events {
		if f.Phase != "" && e.Phase != f.Phase {
			continue
		}
		if f.Upstream != "" && e.Upstream != f.Upstream {
			continue
		}
		if f.Kind != "" && e.Kind != f.Kind {
			continue
		}
		if f.ConnID != "" && e.ConnID != f.ConnID {
			continue
		}
		out = append(out, e)
	}
	return out
}

func (s *Store) All() []Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Event, len(s.events))
	copy(out, s.events)
	return out
}

func (s *Store) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.events)
}
