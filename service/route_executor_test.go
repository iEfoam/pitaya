package service

import (
	"context"
	"github.com/topfreegames/pitaya/v2/agent"
	"github.com/topfreegames/pitaya/v2/conn/message"
	"github.com/topfreegames/pitaya/v2/session"
	"testing"
	"time"
)

type queueFixture struct {
	agent.Agent
	id     int64
	result chan error
}

func (a *queueFixture) GetSession() session.Session                          { return auditPushSession{id: a.id} }
func (a *queueFixture) AnswerWithError(_ context.Context, _ uint, err error) { a.result <- err }
func TestAuditBoundedRoute(t *testing.T) {
	h := &HandlerService{}
	h.ConfigureExecutors(map[string]RouteExecutor{"g.auth.open": {Capacity: 1, Workers: 1, Timeout: time.Second}})
	q := h.executors["g.auth.open"]
	q.life, q.cancel = context.WithCancel(context.Background())
	a := &queueFixture{id: 1, result: make(chan error, 1)}
	msg := unhandledMessage{ctx: context.Background(), agent: a, msg: &message.Message{}}
	if q.submit(msg) != nil || q.submit(msg) == nil {
		t.Fatal("duplicate admission")
	}
	other := msg
	other.agent = &queueFixture{id: 2}
	if q.submit(other) == nil {
		t.Fatal("queue overflow")
	}
	j := <-q.jobs
	j.at = j.at.Add(-2 * time.Second)
	q.run(h, j)
	if <-a.result != context.DeadlineExceeded {
		t.Fatal("queue time excluded")
	}
	if q.submit(msg) != nil {
		t.Fatal("slot leaked")
	}
	q.cancel()
	if q.submit(other) != context.Canceled {
		t.Fatal("late work accepted")
	}
}
