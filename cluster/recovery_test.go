package cluster

import (
	"github.com/topfreegames/pitaya/v2/protos"
	"testing"
	"time"
)

type placementFixture struct{ ServiceDiscovery }

func (placementFixture) GetServersByType(kind string) (map[string]*Server, error) {
	return map[string]*Server{"c": {ID: "c"}, "a": {ID: "a"}, "b": {ID: "b"}}, nil
}
func TestAuditPreferredEndpoint(t *testing.T) {
	ns := &NatsRPCClient{placement: placementFixture{}, server: &Server{Type: "game"}}
	addresses := []string{"n0", "n1", "n2"}
	for i, id := range []string{"a", "b", "c"} {
		ns.server.ID = id
		if ns.preferred(addresses) != addresses[i] {
			t.Fatal("unstable endpoint assignment")
		}
	}
	ns.server.ID = "absent"
	if ns.preferred(addresses) != "" {
		t.Fatal("absent member should not move")
	}
}
func TestAuditProbeShutdown(t *testing.T) {
	sd := &etcdServiceDiscovery{probePeriod: time.Millisecond, etcdEndpoints: []string{"127.0.0.1:0"}}
	sd.lifetime()
	sd.cancel()
	done := make(chan struct{})
	go func() { sd.watchEndpoints(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelled probe started dialing")
	}
}
func TestAuditReleaseOrder(t *testing.T) {
	sd := &etcdServiceDiscovery{releaseWake: make(chan struct{}, 1)}
	sd.ScheduleRelease("g", "u", 3)
	sd.ScheduleRelease("g", "u", 2)
	if v, _ := sd.releaseBacklog.Load("session-owners/g/u"); v != int64(3) {
		t.Fatal(v)
	}
}

// 用客户端补足已有订阅分布，现有服务端连接保持不动。
func TestAuditPassiveDistribution(t *testing.T) {
	eps := []string{"nats://n0", "nats://n1", "nats://n2"}
	ids := []string{"f", "e", "b", "a", "d", "c"}
	result := map[string]int{eps[0]: 4, eps[1]: 2}
	for _, id := range append([]string(nil), ids...) {
		ns := &NatsRPCClient{server: &Server{ID: id}}
		result[ns.assign(eps, ids, map[string]int{"n0": 4, "n1": 2})]++
	}
	for _, ep := range eps {
		if result[ep] != 4 {
			t.Fatal(result)
		}
	}
}

func TestAuditTargetedPush(t *testing.T) {
	s := &Server{ID: "g", Type: "gateway", Frontend: true}
	n := NatsRPCServer{server: s}
	p := &protos.Push{Uid: "player", SessionId: 7, FrontendId: "g"}
	user := GetUserMessagesTopic("player", "gateway")
	if s.pushTopic("player", p) != user {
		t.Fatal("legacy gateway")
	}
	n.EnableSessionPush()
	if s.pushTopic("player", p) != s.sessionPushTopic() {
		t.Fatal("missing stable subscription")
	}
	p.SessionId = 0
	if s.pushTopic("player", p) != user {
		t.Fatal("UID broadcast redirected")
	}
}
