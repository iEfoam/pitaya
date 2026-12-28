package cluster

import (
	"context"
	"errors"
	"github.com/topfreegames/pitaya/v2/protos"
	clientv3 "go.etcd.io/etcd/client/v3"
	"sync"
	"testing"
	"time"
)

type auditLease struct {
	clientv3.Lease
	release chan struct{}
	late    chan struct{}
}

func (l *auditLease) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	<-l.release
	return &clientv3.LeaseGrantResponse{ID: 42}, nil
}
func (l *auditLease) KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	close(l.late)
	return nil, errors.New("end")
}
func TestAuditLease(t *testing.T) {
	l := &auditLease{release: make(chan struct{}), late: make(chan struct{})}
	sd := &etcdServiceDiscovery{cli: &clientv3.Client{Lease: l}, stopChan: make(chan bool), grantLeaseTimeout: 20 * time.Millisecond, etcdDialTimeout: time.Second}
	err := sd.renewLease()
	sd.Shutdown()
	close(l.release)
	select {
	case <-l.late:
		t.Errorf("KeepAlive after shutdown, lease=%d err=%v", sd.leaseID, err)
	case <-time.After(time.Second):
		t.Log("no late operation")
	}
}
func TestAuditGrpc(t *testing.T) {
	g := &grpcClient{address: "passthrough:///127.0.0.1:0"}
	defer g.disconnect()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var wg sync.WaitGroup
	wg.Add(2)
	start := make(chan struct{})
	for i := 0; i < 2; i++ {
		go func() { defer wg.Done(); <-start; g.call(ctx, &protos.Request{}) }()
	}
	close(start)
	wg.Wait()
}
func TestAuditGrpcRemove(t *testing.T) {
	g := &grpcClient{address: "passthrough:///127.0.0.1:0"}
	defer g.disconnect()
	if err := g.connect(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var wg sync.WaitGroup
	wg.Add(2)
	start := make(chan struct{})
	go func() { defer wg.Done(); <-start; g.call(ctx, &protos.Request{}) }()
	go func() { defer wg.Done(); <-start; g.disconnect() }()
	close(start)
	wg.Wait()
}
