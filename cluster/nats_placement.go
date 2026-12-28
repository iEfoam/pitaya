package cluster

import (
	"context"
	"github.com/nats-io/nats.go"
	"github.com/topfreegames/pitaya/v2/logger"
	clientv3 "go.etcd.io/etcd/client/v3"
	"net/url"
	"sort"
	"strings"
	"time"
)

// ConfigurePlacement 仅在 Init 前启用多地址客户端回迁。服务端订阅不参与主动换线。
func (ns *NatsRPCClient) ConfigurePlacement(sd ServiceDiscovery, interval time.Duration) {
	ns.placement = sd
	ns.interval = interval
}

// 同类型节点按稳定排序分配首选端点，备用地址完整保留。
func (ns *NatsRPCClient) preferred(endpoints []string) string {
	nodes, err := ns.placement.GetServersByType(ns.server.Type)
	if err != nil || len(endpoints) == 0 || nodes[ns.server.ID] == nil {
		return ""
	}
	ids := make([]string, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return endpoints[sort.SearchStrings(ids, ns.server.ID)%len(endpoints)]
}
func (ns *NatsRPCClient) balance() {
	eps := strings.Split(ns.connString, ",")
	if len(eps) < 2 {
		return
	}
	for i := range eps {
		eps[i] = strings.TrimSpace(eps[i])
		u, err := url.Parse(eps[i])
		if err != nil || u.Host == "" {
			return
		}
	}
	timer := time.NewTicker(ns.interval)
	defer timer.Stop()
	var previous string
	var cooldown time.Time
	for {
		select {
		case <-ns.balanceDone:
			return
		case <-timer.C:
		}
		target := ns.target(eps)
		if target == "" || target != previous {
			previous = target
			continue
		}
		if time.Now().Before(cooldown) {
			continue
		}
		ns.state.RLock()
		current := ns.conn
		ns.state.RUnlock()
		if current == nil || !current.IsConnected() || ns.onEndpoint(current, target) {
			continue
		}
		if ns.move(current, target, eps) {
			cooldown = time.Now().Add(2 * ns.interval)
		}
	}
}
func (ns *NatsRPCClient) onEndpoint(c *nats.Conn, target string) bool {
	u, err := url.Parse(target)
	if err != nil {
		return false
	}
	a, err := url.Parse(c.ConnectedUrl())
	return err == nil && a.Host == u.Host
}

// 先建立候选连接并核验稳定性。写锁等待既有 Request 返回，切换时不重放。
func (ns *NatsRPCClient) move(old *nats.Conn, target string, eps []string) bool {
	order := []string{target}
	for _, e := range eps {
		if e != target {
			order = append(order, e)
		}
	}
	next, err := nats.Connect(strings.Join(order, ","), nats.DontRandomize(), nats.Timeout(min(ns.connectionTimeout, ns.interval)), nats.MaxReconnects(ns.maxReconnectionRetries), nats.Compression(ns.websocketCompression), nats.ReconnectJitter(ns.reconnectJitter, ns.reconnectJitterTLS), nats.ReconnectWait(ns.reconnectWait), nats.PingInterval(ns.pingInterval), nats.MaxPingsOutstanding(ns.maxPingsOutstanding),
		nats.ClosedHandler(func(c *nats.Conn) {
			ns.state.RLock()
			active := ns.running && ns.conn == c
			ns.state.RUnlock()
			if active {
				select {
				case ns.appDieChan <- true:
				default:
				}
			}
		}), nats.LameDuckModeHandler(func(c *nats.Conn) {
			ns.state.RLock()
			active := ns.running && ns.conn == c
			ns.state.RUnlock()
			if active {
				go ns.replaceConnection()
			}
		}), nats.ReconnectHandler(func(c *nats.Conn) { logger.Log.Infof("RPC client reconnected to %s", c.ConnectedServerName()) }))
	if err != nil {
		return false
	}
	committed := false
	defer func() {
		if !committed {
			next.Close()
		}
	}()
	if !ns.onEndpoint(next, target) {
		return false
	}
	select {
	case <-ns.balanceDone:
		return false
	case <-time.After(ns.interval):
	}
	if next.FlushTimeout(ns.interval) != nil || next.Stats().Reconnects != 0 || !ns.onEndpoint(next, target) {
		return false
	}
	ns.transition.Lock()
	if ns.stopped {
		ns.transition.Unlock()
		return false
	}
	ns.state.Lock()
	if ns.running && ns.conn == old && next.IsConnected() && old.IsConnected() && !ns.onEndpoint(old, target) {
		ns.conn = next
		committed = true
	}
	ns.state.Unlock()
	ns.transition.Unlock()
	if committed {
		stats := old.Stats()
		logger.Log.Infof("NATS client moved from=%s to=%s sent=%d bytes=%d", old.ConnectedServerName(), next.ConnectedServerName(), stats.OutMsgs, stats.OutBytes)
		_ = drainAndClose(old)
	}
	return committed
}

// 首选地址依据服务端已占用的连接分配，避免迁移持有订阅的服务端。
func (ns *NatsRPCClient) ObserveServer(s *NatsRPCServer) { ns.passive = s }
func (ns *NatsRPCClient) target(eps []string) string {
	sd, ok := ns.placement.(*etcdServiceDiscovery)
	if !ok || ns.passive == nil {
		return ns.preferred(eps)
	}
	if !sd.LeaseReady() {
		return ""
	}
	ns.passive.state.RLock()
	c := ns.passive.conn
	ns.passive.state.RUnlock()
	if c == nil || !c.IsConnected() {
		return ""
	}
	src, err := url.Parse(c.ConnectedUrl())
	if err != nil || src.Host == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(sd.lifetime(), ns.interval)
	defer cancel()
	lease := sd.lease()
	const prefix = "rpc-placement/"
	if ns.lastReported != src.Host || ns.reportLease != int64(lease) {
		if _, err := sd.cli.Put(ctx, prefix+ns.server.ID, src.Host, clientv3.WithLease(lease)); err != nil {
			return ""
		}
		ns.lastReported = src.Host
		ns.reportLease = int64(lease)
	}
	r, err := sd.cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithSerializable())
	if err != nil {
		return ""
	}
	counts := map[string]int{}
	ids := make([]string, 0, len(r.Kvs))
	for _, v := range r.Kvs {
		counts[string(v.Value)]++
		ids = append(ids, strings.TrimPrefix(string(v.Key), prefix))
	}
	return ns.assign(eps, ids, counts)
}
func (ns *NatsRPCClient) assign(eps, ids []string, counts map[string]int) string {
	sort.Strings(ids)
	targets := map[string]string{}
	hosts := make([]string, 0, len(eps))
	for _, e := range eps {
		u, err := url.Parse(e)
		if err != nil || u.Host == "" {
			return ""
		}
		targets[u.Host] = e
		hosts = append(hosts, u.Host)
	}
	if len(hosts) == 0 {
		return ""
	}
	sort.Strings(hosts)
	for _, id := range ids {
		best := hosts[0]
		for _, h := range hosts[1:] {
			if counts[h] < counts[best] {
				best = h
			}
		}
		if id == ns.server.ID {
			return targets[best]
		}
		counts[best]++
	}
	return ""
}
