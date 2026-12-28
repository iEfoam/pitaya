package router

import (
	"github.com/topfreegames/pitaya/v2/cluster"
	"github.com/topfreegames/pitaya/v2/route"
	"testing"
	"time"
)

func TestAuditHealthRouting(t *testing.T) {
	r := New()
	r.ConfigureIsolation(time.Hour)
	nodes := map[string]*cluster.Server{"a": {ID: "a", Type: "game"}, "b": {ID: "b", Type: "game"}}
	if r.defaultRoute(nodes) == r.defaultRoute(nodes) {
		t.Fatal("no rotation")
	}
	r.Quarantine("a")
	for i := 0; i < 100; i++ {
		if r.defaultRoute(nodes).ID != "b" {
			t.Fatal("failed target selected")
		}
	}
	r.Quarantine("b")
	if r.defaultRoute(nodes) != nil {
		t.Fatal("expected unavailable")
	}
	r.isolated["a"] = time.Now().Add(-time.Second)
	if r.defaultRoute(nodes).ID != "a" {
		t.Fatal("recovery blocked")
	}
	rt := route.NewRoute("game", "demo", "ping")
	if r.CanRetry(rt) {
		t.Fatal("implicit retry")
	}
	r.AllowRetry(rt.String())
	if !r.CanRetry(rt) || r.CanRetry(route.NewRoute("game", "demo", "pay")) {
		t.Fatal("wrong retry scope")
	}
	r.AddRoute("game", routingFunction)
	if r.CanRetry(rt) {
		t.Fatal("custom route replay")
	}
}
