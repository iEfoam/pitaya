package cluster

import (
	"context"
	"github.com/google/uuid"
	"github.com/topfreegames/pitaya/v2/config"
	"os"
	"sync"
	"testing"
	"time"
)

// 只撤销测试自己创建的租约，验证重新注册前先隔离旧会话。
type leaseLossCase struct{ multi bool }

func TestAuditLeaseRevoked(t *testing.T)         { leaseLossCase{}.run(t) }
func TestAuditEndpointLeaseRevoked(t *testing.T) { leaseLossCase{multi: true}.run(t) }
func (c leaseLossCase) run(t *testing.T) {
	port := os.Getenv("PITAYA_TEST_ETCD_PORT")
	if port == "" {
		t.Skip("requires isolated etcd")
	}
	cfg := config.NewDefaultPitayaConfig().Cluster.SD.Etcd
	cfg.Endpoints = []string{"127.0.0.1:" + port}
	if c.multi {
		// 附加不可用的本地端点，覆盖多端点独立续租和停服取消。
		cfg.Endpoints = append(cfg.Endpoints, "127.0.0.1:0")
		cfg.Heartbeat.TTL = 3 * time.Second
		cfg.DialTimeout = time.Second
	}
	cfg.Prefix = "test/" + uuid.NewString() + "/"
	d, err := NewEtcdServiceDiscovery(cfg, &Server{Type: "gateway", ID: "test", Frontend: true}, make(chan bool, 1))
	if err != nil {
		t.Fatal(err)
	}
	sd := d.(*etcdServiceDiscovery)
	var once sync.Once
	fenced := make(chan struct{})
	sd.SetLeaseLostHandler(func() {
		if sd.LeaseReady() {
			t.Error("admission open during loss")
		}
		once.Do(func() { close(fenced) })
	})
	if err := sd.Init(); err != nil {
		t.Fatal(err)
	}
	defer sd.Shutdown()
	defer sd.BeforeShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Heartbeat.TTL+cfg.GrantLease.Timeout)
	defer cancel()
	old := sd.lease()
	if _, err = sd.cli.Revoke(ctx, old); err != nil {
		t.Fatal(err)
	}
	select {
	case <-fenced:
	case <-ctx.Done():
		t.Fatal("no fence")
	}
	for !sd.LeaseReady() {
		select {
		case <-ctx.Done():
			t.Fatal("no recovery")
		case <-time.After(20 * time.Millisecond):
		}
	}
	if sd.lease() == old {
		t.Fatal("expired lease reused")
	}
}
