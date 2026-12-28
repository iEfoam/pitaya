package cluster

import (
	"context"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"testing"
	"time"
)

type auditKV struct {
	clientv3.KV
	entered chan bool
	release chan bool
}

func (k *auditKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	op := clientv3.OpGet(key, opts...)
	if op.IsKeysOnly() {
		close(k.entered)
		<-k.release
		return &clientv3.GetResponse{}, nil
	}
	return &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Key: []byte("servers/game/b"), Value: []byte(`{"id":"b","type":"game"}`)}}}, nil
}

type auditWatcher struct{ clientv3.Watcher }

func (auditWatcher) Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
	return make(chan clientv3.WatchResponse)
}
func TestAuditSync(t *testing.T) {
	k := &auditKV{entered: make(chan bool), release: make(chan bool)}
	sd := &etcdServiceDiscovery{cli: &clientv3.Client{KV: k, Watcher: auditWatcher{}}, server: &Server{ID: "a"}, serverMapByType: make(map[string]map[string]*Server), stopChan: make(chan bool)}
	sd.running.Store(true)
	sd.watchEtcdChanges()
	defer sd.Shutdown()
	older := make(chan error, 1)
	newer := make(chan error, 1)
	go func() { older <- sd.SyncServers(false) }()
	<-k.entered
	go func() { newer <- sd.SyncServers(true) }()
	select {
	case err := <-newer:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(k.release)
		<-older
		<-newer
		return
	}
	_, before := sd.serverMapByID.Load("b")
	close(k.release)
	if err := <-older; err != nil {
		t.Fatal(err)
	}
	_, after := sd.serverMapByID.Load("b")
	if !before {
		t.Fatal("setup failed")
	}
	if !after {
		t.Error("old snapshot deleted b registered by newer sync")
	}
}
