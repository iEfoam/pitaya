package modules

import (
	"context"
	"github.com/topfreegames/pitaya/v2/session"
	"testing"
)

func TestAuditLeaseInvalidation(t *testing.T) {
	p := session.NewSessionPool()
	active := p.NewSession(auditConn{}, true)
	pending := p.NewSession(auditConn{}, true)
	if err := active.Bind(context.Background(), "player"); err != nil {
		t.Fatal(err)
	}
	u := UniqueSession{sessionPool: p}
	u.invalidate()
	if p.GetSessionByUID("player") != nil || p.GetSessionCount() != 1 {
		t.Fatal("invalid ownership retained")
	}
	pending.Close()
}
func TestAuditMissingOwner(t *testing.T) {
	p := session.NewSessionPool()
	s := p.NewSession(auditConn{}, true)
	if err := s.Bind(context.Background(), "player"); err != nil {
		t.Fatal(err)
	}
	u := UniqueSession{sessionPool: p}
	u.versions.Store(s.ID(), int64(5))
	u.checkOwners(4, nil)
	u.checkOwners(6, map[string]int64{"player": 5})
	if p.GetSessionCount() != 1 {
		t.Fatal("valid session evicted")
	}
	u.checkOwners(7, nil)
	if p.GetSessionCount() != 0 {
		t.Fatal("unowned session retained")
	}
}
