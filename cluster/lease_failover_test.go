package cluster

import (
	clientv3 "go.etcd.io/etcd/client/v3"
	"sync/atomic"
	"testing"
	"time"
)

func TestAuditLeaseFence(t *testing.T) {
	sd := &etcdServiceDiscovery{leaseID: 2, heartbeatTTL: time.Second}
	sd.leaseReady.Store(true)
	var hits atomic.Int32
	sd.SetLeaseLostHandler(func() {
		if sd.LeaseReady() {
			t.Error("admitted during lease loss")
		}
		hits.Add(1)
		sd.cancel()
	})
	sd.lifetime()
	defer sd.cancel()
	if sd.invalidate(1) || !sd.LeaseReady() {
		t.Fatal("stale event changed current lease")
	}
	c := make(chan *clientv3.LeaseKeepAliveResponse)
	close(c)
	sd.watchLeaseChan(c)
	if hits.Load() != 1 || sd.invalidate(2) {
		t.Fatal("lost callback must run once")
	}
}
