package session_test

import (
	"sync"
	"testing"

	"github.com/topfreegames/pitaya/v2/networkentity"
	"github.com/topfreegames/pitaya/v2/session"
)

type countEntity struct{ networkentity.NetworkEntity }

func (countEntity) Close() error { return nil }

type countSuite struct{ t *testing.T }

func TestConcurrentSessionCount(t *testing.T) {
	suite := countSuite{t}
	suite.exercise(true)
	suite.exercise(false)
}

// Exercise both the metrics and shutdown readers while clients come and go.
// Remote sessions must never contribute to the frontend count.
func (s countSuite) exercise(frontend bool) {
	pool := session.NewSessionPool()
	first := pool.NewSession(countEntity{}, frontend)
	var want int64
	if frontend {
		want = 1
	}
	if n := pool.GetSessionCount(); n != want {
		s.t.Fatalf("frontend=%t: count=%d, want %d", frontend, n, want)
	}
	first.Close()
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 256; i++ {
			pool.NewSession(countEntity{}, frontend).Close()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 256; i++ {
			pool.GetSessionCount()
			pool.GetNumberOfConnectedClients()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		pool.CloseAll()
	}()
	close(start)
	wg.Wait()
	if n := pool.GetSessionCount(); n != 0 {
		s.t.Fatalf("frontend=%t: leaked %d sessions", frontend, n)
	}
}
