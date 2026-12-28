package timer

import (
	"sync"
	"testing"
	"time"
)

func TestAuditOnce(t *testing.T) {
	entered := make(chan bool, 2)
	release := make(chan bool)
	tm := NewTimer(func() { entered <- true; <-release }, time.Nanosecond, 1)
	AddTimer(tm)
	defer RemoveTimer(tm.ID)
	var w sync.WaitGroup
	w.Add(2)
	go func() { defer w.Done(); Cron() }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("not scheduled")
	}
	go func() { defer w.Done(); Cron() }()
	select {
	case <-entered:
		t.Error("single timer entered twice")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	w.Wait()
}
