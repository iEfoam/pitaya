package session

import "testing"

func TestAuditCopiedLock(t *testing.T) {
	s := NewSessionPool().NewSession(nil, true).(*sessionImpl)
	s.SetRequestInFlight("a", "room", true)
	snap := s.GetRequestsInFlight()
	s.SetRequestInFlight("a", "", false)
	if !snap.mu.TryRLock() {
		t.Fatal("snapshot locked")
	}
	defer snap.mu.RUnlock()
	if snap.m["a"] != "room" || s.HasRequestsInFlight() {
		t.Fatal("snapshot aliases session")
	}
}
