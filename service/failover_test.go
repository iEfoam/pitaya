package service

import (
	"context"
	"github.com/golang/protobuf/proto"
	"github.com/nats-io/nats.go"
	"github.com/topfreegames/pitaya/v2/cluster"
	"github.com/topfreegames/pitaya/v2/conn/message"
	"github.com/topfreegames/pitaya/v2/protos"
	"github.com/topfreegames/pitaya/v2/route"
	"github.com/topfreegames/pitaya/v2/router"
	"github.com/topfreegames/pitaya/v2/session"
	"testing"
	"time"
)

type auditPicker struct{ cluster.ServiceDiscovery }

func (auditPicker) GetServersByType(string) (map[string]*cluster.Server, error) {
	return map[string]*cluster.Server{"a": {ID: "a", Type: "game"}, "b": {ID: "b", Type: "game"}}, nil
}

type auditTransport struct {
	cluster.RPCClient
	err     error
	targets []string
}

func (c *auditTransport) Call(_ context.Context, _ protos.RPCType, _ *route.Route, _ session.Session, _ *message.Message, sv *cluster.Server) (*protos.Response, error) {
	c.targets = append(c.targets, sv.ID)
	if sv.ID == "a" {
		return nil, c.err
	}
	return &protos.Response{}, nil
}

// 无响应、超时、定向路由和写请求必须分别处理。
func TestAuditReplayScope(t *testing.T) {
	for _, row := range []struct {
		name, method string
		failure      error
		pinned       bool
		want         int
	}{
		{"stateless", "ping", nats.ErrNoResponders, false, 2},
		{"timeout", "ping", nats.ErrTimeout, false, 1},
		{"owner", "ping", nats.ErrNoResponders, true, 1},
		{"write", "claim", nats.ErrNoResponders, false, 1},
	} {
		t.Run(row.name, func(t *testing.T) {
			rt := router.New()
			rt.SetServiceDiscovery(auditPicker{})
			rt.ConfigureIsolation(time.Minute)
			rt.AllowRetry("game.demo.ping")
			c := &auditTransport{err: row.failure}
			svc := RemoteService{rpcClient: c, router: rt}
			var pin *cluster.Server
			if row.pinned {
				pin = &cluster.Server{ID: "a", Type: "game"}
			}
			_, err := svc.remoteCall(context.Background(), pin, protos.RPCType_Sys, route.NewRoute("game", "demo", row.method), nil, &message.Message{Type: message.Request})
			if len(c.targets) != row.want || (row.want == 2 && (err != nil || c.targets[1] != "b")) || (row.want == 1 && err != row.failure) {
				t.Fatalf("calls=%v err=%v", c.targets, err)
			}
		})
	}
}

type auditPushSession struct {
	session.Session
	id int64
}

func (s auditPushSession) ID() int64 { return s.id }
func TestAuditStalePush(t *testing.T) {
	r := RemoteService{server: &cluster.Server{ID: "g"}}
	b, err := proto.Marshal(&protos.Push{FrontendId: "g", SessionId: 8, Uid: "player"})
	if err != nil {
		t.Fatal(err)
	}
	p := new(protos.Push)
	if err = proto.Unmarshal(b, p); err != nil {
		t.Fatal(err)
	}
	s := auditPushSession{id: 8}
	if !r.matchesPush(p, s) || !r.matchesPush(&protos.Push{Uid: "player"}, s) {
		t.Fatal("valid push rejected")
	}
	if r.matchesPush(p, auditPushSession{id: 9}) {
		t.Fatal("old connection push accepted")
	}
	r.server.ID = "another"
	if r.matchesPush(p, s) {
		t.Fatal("other gateway accepted push")
	}
}
