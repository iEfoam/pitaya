package cluster

import (
	"github.com/nats-io/nats-server/v2/server"
	"github.com/topfreegames/pitaya/v2/config"
	"github.com/topfreegames/pitaya/v2/session"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestAuditNats(t *testing.T) {
	n, e := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
	if e != nil {
		t.Fatal(e)
	}
	go n.Start()
	defer n.Shutdown()
	if !n.ReadyForConnections(3 * time.Second) {
		t.Fatal("startup")
	}
	cfg := config.NewDefaultPitayaConfig().Cluster.RPC
	cfg.Client.Nats.Connect = n.ClientURL()
	cfg.Server.Nats.Connect = n.ClientURL()
	sv := &Server{ID: "audit", Type: "game"}
	die := make(chan bool, 8)
	c, e := NewNatsRPCClient(cfg.Client.Nats, sv, nil, die)
	if e != nil {
		t.Fatal(e)
	}
	s, e := NewNatsRPCServer(cfg.Server.Nats, sv, nil, die, session.NewSessionPool())
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Init(); e != nil {
		t.Fatal(e)
	}
	defer c.conn.Close()
	if e = s.Init(); e != nil {
		t.Fatal(e)
	}
	defer s.conn.Close()
	done := make(chan struct{})
	exit := make(chan struct{})
	go func() {
		defer close(exit)
		for {
			select {
			case <-done:
				return
			default:
				c.IsConnected()
				s.IsConnected()
				runtime.Gosched()
			}
		}
	}()
	x := c.replaceConnection()
	y := s.replaceConnection()
	close(done)
	<-exit
	defer c.conn.Close()
	defer s.conn.Close()
	if x != nil || y != nil {
		t.Fatal(x, y)
	}
	c.Shutdown()
	s.Shutdown()
	time.Sleep(300 * time.Millisecond)
	buf := make([]byte, 1<<20)
	stack := string(buf[:runtime.Stack(buf, true)])
	if c.IsConnected() || strings.Contains(stack, "(*NatsRPCServer).processPushes(") || strings.Contains(stack, "(*NatsRPCServer).processKick(") {
		t.Error("NATS workers still running")
	}
	t.Log("client connected after shutdown", c.IsConnected(), "push/kick workers", strings.Count(stack, "(*NatsRPCServer).processPushes("), strings.Count(stack, "(*NatsRPCServer).processKick("))
}
