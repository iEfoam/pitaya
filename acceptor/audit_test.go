package acceptor

import (
	"runtime"
	"testing"
	"time"
)

func TestAuditStart(t *testing.T) {
	for _, a := range []interface {
		ListenAndServe()
		IsRunning() bool
		Stop()
	}{NewTCPAcceptor("127.0.0.1:0"), NewWSAcceptor("127.0.0.1:0")} {
		done := make(chan bool)
		go func() { defer close(done); a.ListenAndServe() }()
		deadline := time.Now().Add(time.Second)
		for !a.IsRunning() {
			if time.Now().After(deadline) {
				t.Fatal("not ready")
			}
			runtime.Gosched()
		}
		a.Stop()
		<-done
	}
}
