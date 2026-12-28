package pitaya

import (
	"sync"
	"testing"
)

func TestAuditShutdown(t *testing.T) {
	a := &App{dieChan: make(chan bool)}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); a.Shutdown() }()
	}
	wg.Wait()
	select {
	case <-a.dieChan:
	default:
		t.Fatal("shutdown missing")
	}
}
