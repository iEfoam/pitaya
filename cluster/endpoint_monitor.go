package cluster

import (
	"context"
	"github.com/topfreegames/pitaya/v2/logger"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"slices"
	"time"
)

// ConfigureProbe 在 Init 前配置独立探测预算，零值从发现超时推导。
func (sd *etcdServiceDiscovery) ConfigureProbe(period time.Duration) { sd.probePeriod = period }

// 复用单端点连接。Status 直接调用已建立的通道，避免维护客户端另起阻塞拨号。
func (sd *etcdServiceDiscovery) watchEndpoints() {
	life := sd.lifetime()
	period := sd.probePeriod
	if period <= 0 {
		period = sd.etcdDialTimeout / 10
	}
	if period <= 0 {
		return
	}
	peers := make([]*clientv3.Client, len(sd.etcdEndpoints))
	defer func() {
		for _, c := range peers {
			if c != nil {
				_ = c.Close()
			}
		}
	}()
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	successes := make([]int, len(peers))
	const stableSamples = 2
	for {
		select {
		case <-life.Done():
			return
		case <-ticker.C:
		}
		if life.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(life, period)
		ok := make([]bool, len(peers))
		var jobs taskGroup
		for i, ep := range sd.etcdEndpoints {
			jobs.start(func() {
				if ctx.Err() != nil {
					return
				}
				if peers[i] == nil {
					c, err := clientv3.New(clientv3.Config{Endpoints: []string{ep}, Context: life, DialTimeout: period, Username: sd.etcdUser, Password: sd.etcdPass, Logger: sd.cli.GetLogger()})
					if err != nil {
						return
					}
					peers[i] = c
				}
				if ctx.Err() != nil {
					return
				}
				resp, err := pb.NewMaintenanceClient(peers[i].ActiveConnection()).Status(ctx, &pb.StatusRequest{})
				ok[i] = err == nil && resp != nil && resp.Leader != 0 && len(resp.Errors) == 0
			})
		}
		jobs.Wait()
		cancel()
		if life.Err() != nil {
			return
		}
		active := make([]string, 0, len(peers))
		current := sd.cli.Endpoints()
		for i, valid := range ok {
			if !valid {
				successes[i] = 0
				continue
			}
			successes[i] = min(successes[i]+1, stableSamples)
			if successes[i] == stableSamples || slices.Contains(current, sd.etcdEndpoints[i]) {
				active = append(active, sd.etcdEndpoints[i])
			}
		}
		if len(active) > 0 && !slices.Equal(active, current) {
			sd.cli.SetEndpoints(active...)
			logger.Log.Warnf("etcd endpoints available %d/%d", len(active), len(peers))
		}
	}
}

// 失败绑定的清理不延长用户请求。队列按键合并，只删除原版本。
func (sd *etcdServiceDiscovery) ScheduleRelease(kind, uid string, rev int64) {
	sd.deferRelease("session-owners/"+kind+"/"+uid, rev)
	sd.wakeRelease()
}
func (sd *etcdServiceDiscovery) wakeRelease() {
	select {
	case sd.releaseWake <- struct{}{}:
	default:
	}
}
func (sd *etcdServiceDiscovery) flushReleases() {
	t := time.NewTicker(sd.syncServersInterval)
	defer t.Stop()
	for {
		select {
		case <-sd.lifetime().Done():
			return
		case <-sd.releaseWake:
		case <-t.C:
		}
		if sd.lifetime().Err() != nil {
			return
		}
		sd.retryReleases()
	}
}

// 多端点集群只使用一条续租路径。每次走当前健康端点，并按发起时刻保守计算到期时间。
func (sd *etcdServiceDiscovery) maintain(id clientv3.LeaseID) {
	life := sd.lifetime()
	remaining := sd.heartbeatTTL
	deadline := time.Now().Add(remaining)
	for life.Err() == nil {
		period := min(remaining/3, sd.etcdDialTimeout)
		if period <= 0 {
			break
		}
		select {
		case <-life.Done():
			return
		case <-time.After(period):
		}
		if life.Err() != nil {
			return
		}
		started := time.Now()
		if !started.Before(deadline) {
			break
		}
		ctx, cancel := context.WithTimeout(life, min(time.Until(deadline), sd.etcdDialTimeout))
		r, err := sd.cli.KeepAliveOnce(ctx, id)
		cancel()
		if life.Err() != nil || sd.lease() != id {
			return
		}
		if !time.Now().Before(deadline) || err == rpctypes.ErrLeaseNotFound {
			break
		}
		if err == nil && r != nil && r.ID == id && r.TTL > 0 {
			deadline = started.Add(time.Duration(r.TTL) * time.Second)
		} else {
			logger.Log.Warnf("lease renewal delayed: %v", err)
		}
		remaining = time.Until(deadline)
	}
	if life.Err() == nil && sd.invalidate(id) {
		sd.recoverLease()
	}
}

// 只读请求给故障端点预留有限时间，后一次仍受同一登录截止时间约束。
func (sd *etcdServiceDiscovery) readOwner(ctx context.Context, key string) (*clientv3.GetResponse, error) {
	first, cancel := context.WithTimeout(ctx, sd.etcdDialTimeout/3)
	r, err := sd.cli.Get(first, key)
	timedOut := first.Err() == context.DeadlineExceeded
	cancel()
	if err != nil && timedOut && ctx.Err() == nil {
		return sd.cli.Get(ctx, key)
	}
	return r, err
}
