package simulator

import (
	"stalenet/internal/gateway"
)

// dispatcher routes each request to the gateway client that owns the
// upstream's connection pool, letting one traffic generator drive many
// differently-configured clients.
type dispatcher struct {
	clients map[string]*gateway.Client
	keyOf   map[string]string // upstream -> client key
}

func newDispatcher(clients map[string]*gateway.Client, keyOf map[string]string) *dispatcher {
	return &dispatcher{clients: clients, keyOf: keyOf}
}

func (d *dispatcher) Do(req gateway.Request) *gateway.Outcome {
	c := d.clients[d.keyOf[req.Upstream]]
	return c.Do(req)
}
