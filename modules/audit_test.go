package modules

import (
	"context"
	"github.com/topfreegames/pitaya/v2/cluster"
	"github.com/topfreegames/pitaya/v2/networkentity"
	"github.com/topfreegames/pitaya/v2/session"
	"testing"
)

type auditConn struct{ networkentity.NetworkEntity }

func (auditConn) Kick(context.Context) error { return nil }
func (auditConn) Close() error               { return nil }
func TestAuditDelayed(t *testing.T) {
	p := session.NewSessionPool()
	u := NewUniqueSession(&cluster.Server{ID: "B"}, nil, nil, p)
	s := p.NewSession(auditConn{}, true)
	if err := s.Bind(context.Background(), "u"); err != nil {
		t.Fatal(err)
	}
	u.owners = auditOwners{}
	u.versions.Store(s.ID(), int64(2))
	u.OnUserBind("u", "A")
	if p.GetSessionByUID("u") == nil {
		t.Error("delayed A notification removed current B session")
	}
}

type auditOwners struct{ ownership }

func (auditOwners) SessionOwner(string, string) (string, int64, error) { return "B", 2, nil }
