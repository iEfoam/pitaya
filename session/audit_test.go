package session_test

import (
	"context"
	"errors"
	"github.com/nats-io/nats.go"
	"github.com/topfreegames/pitaya/v2/networkentity"
	"github.com/topfreegames/pitaya/v2/session"
	"sync"
	"testing"
)

type dummyConn struct{ networkentity.NetworkEntity }

func (dummyConn) Close() error { return nil }

type sessionRace struct{}

func (sessionRace) together(a, b func()) {
	var w sync.WaitGroup
	w.Add(2)
	c := make(chan struct{})
	go func() { defer w.Done(); <-c; a() }()
	go func() { defer w.Done(); <-c; b() }()
	close(c)
	w.Wait()
}
func TestAuditInFlight(t *testing.T) {
	s := session.NewSessionPool().NewSession(dummyConn{}, true)
	sessionRace{}.together(func() {
		for i := 0; i < 50; i++ {
			s.SetRequestInFlight("r", "x", true)
			s.SetRequestInFlight("r", "", false)
		}
	}, func() {
		for i := 0; i < 50; i++ {
			s.HasRequestsInFlight()
		}
	})
}
func TestAuditCopyLock(t *testing.T) {
	s := session.NewSessionPool().NewSession(dummyConn{}, true)
	sessionRace{}.together(func() { s.SetRequestInFlight("r", "x", true) }, func() { s.GetRequestsInFlight() })
}
func TestAuditEncoded(t *testing.T) {
	s := session.NewSessionPool().NewSession(dummyConn{}, true)
	sessionRace{}.together(func() { s.Set("key", 1) }, func() { s.GetDataEncoded() })
}
func TestAuditUID(t *testing.T) {
	s := session.NewSessionPool().NewSession(dummyConn{}, true)
	sessionRace{}.together(func() { s.Bind(context.Background(), "one") }, func() { s.Close() })
}
func TestAuditSubscription(t *testing.T) {
	s := session.NewSessionPool().NewSession(dummyConn{}, true)
	sessionRace{}.together(func() { s.SetSubscriptions([]*nats.Subscription{}) }, func() { s.Close() })
}
func TestAuditLateBind(t *testing.T) {
	p := session.NewSessionPool()
	s := p.NewSession(dummyConn{}, true)
	p.OnSessionBind(func(_ context.Context, s session.Session) error { s.Close(); return nil })
	err := s.Bind(context.Background(), "one")
	if p.GetSessionByUID("one") == s {
		t.Errorf("closed session still indexed: count=%d bind=%v", p.GetSessionCount(), err)
	}
}
func TestAuditBindRollback(t *testing.T) {
	p := session.NewSessionPool()
	s := p.NewSession(dummyConn{}, true)
	p.OnAfterSessionBind(func(context.Context, session.Session) error { return errors.New("cancel") })
	err := s.Bind(context.Background(), "one")
	s.Close()
	if p.GetSessionByUID("one") == s {
		t.Errorf("failed bind still indexed: uid=%q count=%d bind=%v", s.UID(), p.GetSessionCount(), err)
	}
}

func TestAuditCallbacks(t *testing.T) {
	s := session.NewSessionPool().NewSession(dummyConn{}, true)
	sessionRace{}.together(func() { s.OnClose(func() {}) }, func() { s.GetOnCloseCallbacks() })
}
func TestAuditAlias(t *testing.T) {
	s := session.NewSessionPool().NewSession(dummyConn{}, true)
	s.Set("k", 1)
	data := s.GetData()
	data["k"] = 2
	if s.Get("k") == 2 {
		t.Error("getter leaked map")
	}
}
