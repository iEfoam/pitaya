package modules

import (
	"context"
	"github.com/google/uuid"
	"github.com/topfreegames/pitaya/v2/cluster"
	"github.com/topfreegames/pitaya/v2/config"
	"github.com/topfreegames/pitaya/v2/session"
	"os"
	"testing"
)

type auditBus struct{ cluster.RPCClient }

func (auditBus) BroadcastSessionBind(string) error { return nil }

// 真实租约和条件删除，手工控制两个网关的广播乱序。
func TestAuditTwoOwners(t *testing.T) {
	port := os.Getenv("PITAYA_TEST_ETCD_PORT")
	if port == "" {
		t.Skip("requires isolated etcd on loopback")
	}
	cfg := config.NewDefaultPitayaConfig().Cluster.SD.Etcd
	cfg.Endpoints = []string{"127.0.0.1:" + port}
	cfg.Prefix = "audit/" + uuid.NewString() + "/"
	var pools [2]session.SessionPool
	var listeners [2]*UniqueSession
	for i, id := range []string{"A", "B"} {
		sv := &cluster.Server{Type: "gateway", Frontend: true, ID: id}
		sd, err := cluster.NewEtcdServiceDiscovery(cfg, sv, make(chan bool, 1))
		if err != nil {
			t.Fatal(err)
		}
		if err := sd.Init(); err != nil {
			t.Fatal(err)
		}
		defer sd.Shutdown()
		defer sd.BeforeShutdown()
		pools[i] = session.NewSessionPool()
		u := NewUniqueSession(sv, nil, auditBus{}, pools[i])
		u.UseDiscovery(sd)
		if err := u.Init(); err != nil {
			t.Fatal(err)
		}
		listeners[i] = u
		s := pools[i].NewSession(auditConn{}, true)
		defer s.Close()
		if err := s.Bind(context.Background(), "player"); err != nil {
			t.Fatal(err)
		}
	}
	listeners[1].OnUserBind("player", "A")
	if pools[1].GetSessionByUID("player") == nil {
		t.Fatal("stale broadcast kicked B")
	}
	listeners[0].OnUserBind("player", "B")
	if pools[0].GetSessionByUID("player") != nil {
		t.Fatal("old session still active")
	}
	owner, _, err := listeners[1].owners.SessionOwner("gateway", "player")
	if err != nil || owner != "B" {
		t.Fatalf("owner=%q err=%v", owner, err)
	}
}
