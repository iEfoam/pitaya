// Copyright (c) TFG Co. All Rights Reserved.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"

	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/topfreegames/pitaya/v2/config"
	"github.com/topfreegames/pitaya/v2/constants"
	"github.com/topfreegames/pitaya/v2/logger"
	"github.com/topfreegames/pitaya/v2/util"

	logutil "go.etcd.io/etcd/client/pkg/v3/logutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/namespace"
	"google.golang.org/grpc"
)

type etcdServiceDiscovery struct {
	leaseReady             atomic.Bool
	probePeriod            time.Duration
	releaseWake            chan struct{}
	keep                   <-chan *clientv3.LeaseKeepAliveResponse
	cancelKeep             context.CancelFunc
	lost                   func()
	releaseBacklog         sync.Map
	uncertain              sync.Map
	reconcile              func(int64, map[string]int64)
	lifecycle              sync.Once
	ctx                    context.Context
	cancel                 context.CancelFunc
	stopOnce               sync.Once
	revokeOnce             sync.Once
	leaseMu                sync.RWMutex
	syncMu                 sync.Mutex
	revision               int64
	listenerMu             sync.RWMutex
	workers                taskGroup
	ownsClient             bool
	cli                    *clientv3.Client
	syncServersInterval    time.Duration
	heartbeatTTL           time.Duration
	logHeartbeat           bool
	lastHeartbeatTime      time.Time
	leaseID                clientv3.LeaseID
	mapByTypeLock          sync.RWMutex
	serverMapByType        map[string]map[string]*Server
	serverMapByID          sync.Map
	etcdEndpoints          []string
	etcdUser               string
	etcdPass               string
	etcdPrefix             string
	etcdDialTimeout        time.Duration
	running                atomic.Bool
	server                 *Server
	stopChan               chan bool
	stopLeaseChan          chan bool
	lastSyncTime           time.Time
	listeners              []SDListener
	revokeTimeout          time.Duration
	grantLeaseTimeout      time.Duration
	grantLeaseMaxRetries   int
	grantLeaseInterval     time.Duration
	shutdownDelay          time.Duration
	appDieChan             chan bool
	serverTypesBlacklist   []string
	syncServersParallelism int
}

// NewEtcdServiceDiscovery ctor
func NewEtcdServiceDiscovery(
	config config.EtcdServiceDiscoveryConfig,
	server *Server,
	appDieChan chan bool,
	cli ...*clientv3.Client,
) (ServiceDiscovery, error) {
	var client *clientv3.Client
	if len(cli) > 0 {
		client = cli[0]
	}
	sd := &etcdServiceDiscovery{
		server:          server,
		serverMapByType: make(map[string]map[string]*Server),
		listeners:       make([]SDListener, 0),
		stopChan:        make(chan bool),
		stopLeaseChan:   make(chan bool),
		appDieChan:      appDieChan,
		cli:             client,
	}

	sd.configure(config)

	return sd, nil
}

func (sd *etcdServiceDiscovery) configure(config config.EtcdServiceDiscoveryConfig) {
	sd.etcdEndpoints = config.Endpoints
	sd.etcdUser = config.User
	sd.etcdPass = config.Pass
	sd.etcdDialTimeout = config.DialTimeout
	sd.etcdPrefix = config.Prefix
	sd.heartbeatTTL = config.Heartbeat.TTL
	sd.logHeartbeat = config.Heartbeat.Log
	sd.syncServersInterval = config.SyncServers.Interval
	sd.revokeTimeout = config.Revoke.Timeout
	sd.grantLeaseTimeout = config.GrantLease.Timeout
	sd.grantLeaseMaxRetries = config.GrantLease.MaxRetries
	sd.grantLeaseInterval = config.GrantLease.RetryInterval
	sd.shutdownDelay = config.Shutdown.Delay
	sd.serverTypesBlacklist = config.ServerTypesBlacklist
	sd.syncServersParallelism = config.SyncServers.Parallelism
}

func (sd *etcdServiceDiscovery) lifetime() context.Context {
	sd.lifecycle.Do(func() { sd.ctx, sd.cancel = context.WithCancel(context.Background()) })
	return sd.ctx
}
func (sd *etcdServiceDiscovery) lease() clientv3.LeaseID {
	sd.leaseMu.RLock()
	defer sd.leaseMu.RUnlock()
	return sd.leaseID
}
func (sd *etcdServiceDiscovery) SetLeaseLostHandler(f func()) {
	sd.leaseMu.Lock()
	sd.lost = f
	sd.leaseMu.Unlock()
}

// 禁止新登录，再关闭失去权威归属的连接。不得将旧 UID 覆盖回新网关。
func (sd *etcdServiceDiscovery) invalidate(id clientv3.LeaseID) bool {
	sd.leaseMu.Lock()
	if sd.leaseID != id || !sd.leaseReady.Swap(false) {
		sd.leaseMu.Unlock()
		return false
	}
	stop, notify := sd.cancelKeep, sd.lost
	sd.leaseMu.Unlock()
	if stop != nil {
		stop()
	}
	if notify != nil {
		notify()
	}
	return true
}
func (sd *etcdServiceDiscovery) watchLeaseChan(c <-chan *clientv3.LeaseKeepAliveResponse) {
	id := sd.lease()
	timer := time.NewTimer(sd.heartbeatTTL)
	defer timer.Stop()
	for {
		select {
		case <-sd.lifetime().Done():
			return
		case <-sd.stopChan:
			return
		case <-sd.stopLeaseChan:
			return
		case resp, ok := <-c:
			if ok && resp != nil && resp.TTL > 0 {
				timer.Reset(time.Duration(resp.TTL) * time.Second)
				continue
			}
		case <-timer.C:
		}
		if sd.lifetime().Err() == nil && sd.invalidate(id) {
			sd.recoverLease()
		}
		return
	}
}
func (sd *etcdServiceDiscovery) recoverLease() {
	for attempt := 0; sd.lifetime().Err() == nil; attempt++ {
		err := sd.renewLease()
		if err == nil || sd.lifetime().Err() != nil {
			return
		}
		logger.Log.Warnf("lease recovery attempt %d: %v", attempt+1, err)
		if attempt+1 >= sd.grantLeaseMaxRetries {
			select {
			case sd.appDieChan <- true:
			default:
			}
			return
		}
		select {
		case <-sd.lifetime().Done():
			return
		case <-time.After(sd.grantLeaseInterval):
		}
	}
}

// renewLease reestablishes connection with etcd
func (sd *etcdServiceDiscovery) renewLease() error {
	ctx, cancel := context.WithTimeout(sd.lifetime(), sd.grantLeaseTimeout)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		err := sd.grant(ctx)
		if err == nil && ctx.Err() == nil {
			err = sd.register(ctx, sd.server)
		}
		result <- err
	}()
	select {
	case err := <-result:
		if ctx.Err() == context.DeadlineExceeded {
			return constants.ErrEtcdGrantLeaseTimeout
		}
		return err
	case <-ctx.Done():
		return constants.ErrEtcdGrantLeaseTimeout
	}
}

func (sd *etcdServiceDiscovery) grantLease() error { return sd.grant(sd.lifetime()) }
func (sd *etcdServiceDiscovery) grant(parent context.Context) error {
	// grab lease
	ctx, cancel := context.WithTimeout(parent, sd.etcdDialTimeout)
	defer cancel()
	l, err := sd.cli.Grant(ctx, int64(sd.heartbeatTTL.Seconds()))
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	logger.Log.Debugf("sd: got leaseID: %x", l.ID)
	// this will keep alive forever, when channel c is closed
	// it means we probably have to rebootstrap the lease
	keepCtx, stop := context.WithCancel(sd.lifetime())
	installed := false
	defer func() {
		if !installed {
			stop()
		}
	}()
	var c <-chan *clientv3.LeaseKeepAliveResponse
	if sd.ownsClient && len(sd.etcdEndpoints) > 1 {
		first, e := sd.cli.KeepAliveOnce(ctx, l.ID)
		if e != nil {
			return e
		}
		if first == nil || first.ID != l.ID || first.TTL <= 0 {
			return errors.New("invalid initial lease reply")
		}
		ready := make(chan *clientv3.LeaseKeepAliveResponse, 1)
		ready <- first
		c = ready
	} else {
		c, err = sd.cli.KeepAlive(keepCtx, l.ID)
	}
	if err != nil {
		return err
	}
	// need to receive here as per etcd docs
	select {
	case <-ctx.Done():
		return ctx.Err()
	case _, ok := <-c:
		if !ok {
			return errors.New("lease closed")
		}
	}
	sd.leaseMu.Lock()
	defer sd.leaseMu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if sd.cancelKeep != nil {
		sd.cancelKeep()
	}
	installed = true
	sd.leaseID = l.ID
	sd.keep = c
	sd.cancelKeep = stop
	return nil
}

func (sd *etcdServiceDiscovery) addServerIntoEtcd(server *Server) error {
	return sd.putServer(sd.lifetime(), server)
}
func (sd *etcdServiceDiscovery) putServer(ctx context.Context, server *Server) error {
	_, err := sd.cli.Put(ctx,
		getKey(server.ID, server.Type),
		server.AsJSONString(),
		clientv3.WithLease(sd.lease()),
	)
	return err
}

func (sd *etcdServiceDiscovery) bootstrapServer(server *Server) error {
	return sd.register(sd.lifetime(), server)
}
func (sd *etcdServiceDiscovery) register(ctx context.Context, server *Server) error {
	if err := sd.putServer(ctx, server); err != nil {
		return err
	}
	if err := sd.syncSnapshot(ctx, true); err != nil {
		return err
	}
	sd.leaseMu.Lock()
	defer sd.leaseMu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if sd.lifetime().Err() != nil {
		return sd.lifetime().Err()
	}
	if sd.keep != nil && !sd.leaseReady.Swap(true) {
		stream := sd.keep
		id := sd.leaseID
		if sd.ownsClient && len(sd.etcdEndpoints) > 1 {
			sd.workers.start(func() { sd.maintain(id) })
		} else {
			sd.workers.start(func() { sd.watchLeaseChan(stream) })
		}
	}
	return nil
}

// AddListener adds a listener to etcd service discovery
func (sd *etcdServiceDiscovery) AddListener(listener SDListener) {
	sd.listenerMu.Lock()
	defer sd.listenerMu.Unlock()
	sd.listeners = append(sd.listeners, listener)
}

// AfterInit executes after Init
func (sd *etcdServiceDiscovery) AfterInit() {
}

func (sd *etcdServiceDiscovery) notifyListeners(act Action, sv *Server) {
	sd.listenerMu.RLock()
	listeners := append([]SDListener(nil), sd.listeners...)
	sd.listenerMu.RUnlock()
	for _, l := range listeners {
		if act == DEL {
			l.RemoveServer(sv)
		} else if act == ADD {
			l.AddServer(sv)
		}
	}
}

func (sd *etcdServiceDiscovery) writeLockScope(f func()) {
	sd.mapByTypeLock.Lock()
	defer sd.mapByTypeLock.Unlock()
	f()
}

func (sd *etcdServiceDiscovery) deleteServer(serverID string) {
	if actual, ok := sd.serverMapByID.Load(serverID); ok {
		sv := actual.(*Server)
		sd.serverMapByID.Delete(sv.ID)
		sd.writeLockScope(func() {
			if svMap, ok := sd.serverMapByType[sv.Type]; ok {
				delete(svMap, sv.ID)
			}
		})
		sd.notifyListeners(DEL, sv)
	}
}

func (sd *etcdServiceDiscovery) deleteLocalInvalidServers(actualServers []string) {
	sd.serverMapByID.Range(func(key interface{}, value interface{}) bool {
		k := key.(string)
		if !util.SliceContainsString(actualServers, k) {
			logger.Log.Warnf("deleting invalid local server %s", k)
			sd.deleteServer(k)
		}
		return true
	})
}

func getKey(serverID, serverType string) string {
	return fmt.Sprintf("servers/%s/%s", serverType, serverID)
}

func getServerFromEtcd(cli *clientv3.Client, serverType, serverID string) (*Server, error) {
	svKey := getKey(serverID, serverType)
	svEInfo, err := cli.Get(context.TODO(), svKey)
	if err != nil {
		return nil, fmt.Errorf("error getting server: %s from etcd, error: %s", svKey, err.Error())
	}
	if len(svEInfo.Kvs) == 0 {
		return nil, fmt.Errorf("didn't found server: %s in etcd", svKey)
	}
	return parseServer(svEInfo.Kvs[0].Value)
}

// GetServersByType returns a slice with all the servers of a certain type
func (sd *etcdServiceDiscovery) GetServersByType(serverType string) (map[string]*Server, error) {
	sd.mapByTypeLock.RLock()
	defer sd.mapByTypeLock.RUnlock()
	if m, ok := sd.serverMapByType[serverType]; ok && len(m) > 0 {
		// Create a new map to avoid concurrent read and write access to the
		// map, this also prevents accidental changes to the list of servers
		// kept by the service discovery.
		ret := make(map[string]*Server, len(sd.serverMapByType[serverType]))
		for k, v := range sd.serverMapByType[serverType] {
			ret[k] = v
		}
		return ret, nil
	}
	return nil, constants.ErrNoServersAvailableOfType
}

// GetServers returns a slice with all the servers
func (sd *etcdServiceDiscovery) GetServers() []*Server {
	ret := make([]*Server, 0)
	sd.serverMapByID.Range(func(k, v interface{}) bool {
		ret = append(ret, v.(*Server))
		return true
	})
	return ret
}

func (sd *etcdServiceDiscovery) bootstrap() error {
	if err := sd.grantLease(); err != nil {
		return err
	}

	if err := sd.bootstrapServer(sd.server); err != nil {
		return err
	}

	return nil
}

// GetServer returns a server given it's id
func (sd *etcdServiceDiscovery) GetServer(id string) (*Server, error) {
	if sv, ok := sd.serverMapByID.Load(id); ok {
		return sv.(*Server), nil
	}
	return nil, constants.ErrNoServerWithID
}

func (sd *etcdServiceDiscovery) InitETCDClient() error {
	logger.Log.Infof("Initializing ETCD client")
	var cli *clientv3.Client
	var err error
	etcdClientLogger, _ := logutil.CreateDefaultZapLogger(logutil.ConvertToZapLevel("error"))
	config := clientv3.Config{
		Endpoints:   sd.etcdEndpoints,
		DialTimeout: sd.etcdDialTimeout, DialKeepAliveTime: sd.heartbeatTTL, DialKeepAliveTimeout: sd.etcdDialTimeout, PermitWithoutStream: true,
		Logger:      etcdClientLogger,
		DialOptions: []grpc.DialOption{grpc.WithBlock()},
	}
	if sd.etcdUser != "" && sd.etcdPass != "" {
		config.Username = sd.etcdUser
		config.Password = sd.etcdPass
	}
	cli, err = clientv3.New(config)
	if err != nil {
		logger.Log.Errorf("error initializing etcd client: %s", err.Error())
		return err
	}
	sd.ownsClient = true
	sd.releaseWake = make(chan struct{}, 1)
	sd.cli = cli

	// namespaced etcd :)
	sd.cli.KV = namespace.NewKV(sd.cli.KV, sd.etcdPrefix)
	sd.cli.Watcher = namespace.NewWatcher(sd.cli.Watcher, sd.etcdPrefix)
	sd.cli.Lease = namespace.NewLease(sd.cli.Lease, sd.etcdPrefix)
	return nil
}

// Init starts the service discovery client
func (sd *etcdServiceDiscovery) Init() error {
	sd.running.Store(true)
	var err error

	if sd.cli == nil {
		err = sd.InitETCDClient()
		if err != nil {
			return err
		}
	} else {
		sd.cli.KV = namespace.NewKV(sd.cli.KV, sd.etcdPrefix)
		sd.cli.Watcher = namespace.NewWatcher(sd.cli.Watcher, sd.etcdPrefix)
		sd.cli.Lease = namespace.NewLease(sd.cli.Lease, sd.etcdPrefix)
	}
	if sd.ownsClient && len(sd.etcdEndpoints) > 1 {
		sd.workers.start(sd.watchEndpoints)
	}
	if sd.releaseWake != nil {
		sd.workers.start(sd.flushReleases)
	}
	sd.watchEtcdChanges()

	if err = sd.bootstrap(); err != nil {
		return err
	}

	// update servers
	syncServersTicker := time.NewTicker(sd.syncServersInterval)
	sd.workers.start(func() {
		defer syncServersTicker.Stop()
		for sd.running.Load() {
			select {
			case <-sd.lifetime().Done():
				return
			case <-syncServersTicker.C:
				sd.checkOwners()
				err := sd.SyncServers(false)
				if err != nil {
					logger.Log.Errorf("error resyncing servers: %s", err.Error())
				}
			case <-sd.stopChan:
				return
			}
		}
	})

	return nil
}

func parseEtcdKey(key string) (string, string, error) {
	splittedServer := strings.Split(key, "/")
	if len(splittedServer) != 3 {
		return "", "", fmt.Errorf("error parsing etcd key %s (server name can't contain /)", key)
	}
	svType := splittedServer[1]
	svID := splittedServer[2]
	return svType, svID, nil
}

func parseServer(value []byte) (*Server, error) {
	var sv *Server
	err := json.Unmarshal(value, &sv)
	if err != nil {
		logger.Log.Warnf("failed to load server %s, error: %s", sv, err.Error())
		return nil, err
	}
	return sv, nil
}

func (sd *etcdServiceDiscovery) printServers() {
	sd.mapByTypeLock.RLock()
	defer sd.mapByTypeLock.RUnlock()
	for k, v := range sd.serverMapByType {
		logger.Log.Debugf("type: %s, servers: %+v", k, v)
	}
}

// Struct that encapsulates a parallel/concurrent etcd get
// it spawns goroutines and receives work requests through a channel
type parallelGetterWork struct {
	serverType string
	serverID   string
	ctx        context.Context
	payload    []byte
}

type parallelGetter struct {
	cli         *clientv3.Client
	numWorkers  int
	wg          *sync.WaitGroup
	resultMutex sync.Mutex
	result      *[]*Server
	workChan    chan parallelGetterWork
}

func newParallelGetter(cli *clientv3.Client, numWorkers int) *parallelGetter {
	if numWorkers <= 0 {
		numWorkers = 10
	}
	p := parallelGetter{
		cli:        cli,
		numWorkers: numWorkers,
		workChan:   make(chan parallelGetterWork),
		wg:         new(sync.WaitGroup),
		result:     new([]*Server),
	}
	p.start()
	return &p
}

func (p *parallelGetter) start() {
	for i := 0; i < p.numWorkers; i++ {
		go func() {
			for work := range p.workChan {
				logger.Log.Debugf("loading info from missing server: %s/%s", work.serverType, work.serverID)
				var sv *Server
				var err error
				if work.payload == nil {
					if work.ctx == nil {
						sv, err = getServerFromEtcd(p.cli, work.serverType, work.serverID)
					} else {
						res, e := p.cli.Get(work.ctx, getKey(work.serverID, work.serverType))
						err = e
						if err == nil && len(res.Kvs) > 0 {
							sv, err = parseServer(res.Kvs[0].Value)
						} else if err == nil {
							err = constants.ErrNoServersAvailableOfType
						}
					}
				} else {
					sv, err = parseServer(work.payload)
				}
				if err != nil {
					logger.Log.Errorf("Error parsing server from etcd: %s, error: %s", work.serverID, err.Error())
					p.wg.Done()
					continue
				}

				p.resultMutex.Lock()
				*p.result = append(*p.result, sv)
				p.resultMutex.Unlock()

				p.wg.Done()
			}
		}()
	}
}

func (p *parallelGetter) waitAndGetResult() []*Server {
	p.wg.Wait()
	close(p.workChan)
	return *p.result
}

func (p *parallelGetter) addWorkWithPayload(serverType, serverID string, payload []byte) {
	p.wg.Add(1)
	p.workChan <- parallelGetterWork{
		serverType: serverType,
		serverID:   serverID,
		payload:    payload,
	}
}

func (p *parallelGetter) addWork(serverType, serverID string) {
	p.wg.Add(1)
	p.workChan <- parallelGetterWork{
		serverType: serverType,
		serverID:   serverID,
	}
}

// SyncServers gets all servers from etcd
func (sd *etcdServiceDiscovery) SyncServers(firstSync bool) error {
	return sd.syncSnapshot(sd.lifetime(), firstSync)
}

// 串行应用快照和 watch，跳过已由新快照覆盖的历史事件。
func (sd *etcdServiceDiscovery) syncSnapshot(parent context.Context, firstSync bool) error {
	sd.syncMu.Lock()
	defer sd.syncMu.Unlock()
	if parent.Err() != nil {
		return parent.Err()
	}
	ctx := parent
	if sd.etcdDialTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(parent, sd.etcdDialTimeout)
		defer cancel()
	}
	start := time.Now()
	var kvs *clientv3.GetResponse
	var err error
	if firstSync {
		kvs, err = sd.cli.Get(
			ctx,
			"servers/",
			clientv3.WithPrefix(),
		)
	} else {
		kvs, err = sd.cli.Get(
			ctx,
			"servers/",
			clientv3.WithPrefix(),
			clientv3.WithKeysOnly(),
		)
	}
	if err != nil {
		logger.Log.Errorf("Error querying etcd server: %s", err.Error())
		return err
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if kvs.Header != nil && kvs.Header.Revision < sd.revision {
		return nil
	}
	// delete invalid servers (local ones that are not in etcd)
	allIds := make([]string, 0)

	// Spawn worker goroutines that will work in parallel
	parallelGetter := newParallelGetter(sd.cli, sd.syncServersParallelism)

	for _, kv := range kvs.Kvs {
		svType, svID, err := parseEtcdKey(string(kv.Key))
		if err != nil {
			logger.Log.Warnf("failed to parse etcd key %s, error: %s", kv.Key, err.Error())
			continue
		}

		// Check whether the server type is blacklisted or not
		if sd.isServerTypeBlacklisted(svType) && svID != sd.server.ID {
			logger.Log.Debug("ignoring blacklisted server type '%s'", svType)
			continue
		}

		allIds = append(allIds, svID)

		if _, ok := sd.serverMapByID.Load(svID); !ok {
			// Add new work to the channel
			if firstSync {
				parallelGetter.addWorkWithPayload(svType, svID, kv.Value)
			} else {
				parallelGetter.wg.Add(1)
				parallelGetter.workChan <- parallelGetterWork{ctx: ctx, serverType: svType, serverID: svID}
			}
		}
	}

	// Wait until all goroutines are finished
	servers := parallelGetter.waitAndGetResult()

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if kvs.Header != nil {
		sd.revision = kvs.Header.Revision
	}
	for _, server := range servers {
		logger.Log.Debugf("adding server %v", server)
		sd.addServer(server)
	}

	sd.deleteLocalInvalidServers(allIds)

	sd.printServers()
	sd.lastSyncTime = time.Now()
	elapsed := time.Since(start)
	logger.Log.Debugf("SyncServers took : %s to run", elapsed)
	return nil
}

// BeforeShutdown executes before shutting down and will remove the server from the list
func (sd *etcdServiceDiscovery) BeforeShutdown() {
	if err := sd.revoke(); err != nil {
		logger.Log.Warnf("lease revoke failed, verify TTL expiry: %v", err)
	}
	time.Sleep(sd.shutdownDelay) // Sleep for a short while to ensure shutdown has propagated
}

// Shutdown executes on shutdown and will clean etcd
func (sd *etcdServiceDiscovery) Shutdown() error {
	sd.stopOnce.Do(func() {
		sd.running.Store(false)
		sd.lifetime()
		sd.cancel()
		close(sd.stopChan)
		sd.leaseMu.Lock()
		sd.leaseMu.Unlock()
		sd.workers.Wait()
		if sd.ownsClient && sd.cli != nil {
			_ = sd.cli.Close()
		}
	})
	return nil
}

// revoke prevents Pitaya from crashing when etcd is not available
func (sd *etcdServiceDiscovery) revoke() error {
	var err error
	sd.revokeOnce.Do(func() {
		sd.lifetime()
		sd.cancel()
		if sd.stopLeaseChan != nil {
			close(sd.stopLeaseChan)
		}
		if sd.cli == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), min(sd.revokeTimeout, sd.etcdDialTimeout))
		defer cancel()
		_, err = sd.cli.Revoke(ctx, sd.lease())
	})
	return err
}

func (sd *etcdServiceDiscovery) addServer(sv *Server) {
	if _, loaded := sd.serverMapByID.LoadOrStore(sv.ID, sv); !loaded {
		sd.writeLockScope(func() {
			mapSvByType, ok := sd.serverMapByType[sv.Type]
			if !ok {
				mapSvByType = make(map[string]*Server)
				sd.serverMapByType[sv.Type] = mapSvByType
			}
			mapSvByType[sv.ID] = sv
		})
		if sv.ID != sd.server.ID {
			sd.notifyListeners(ADD, sv)
		}
	}
}

func (sd *etcdServiceDiscovery) watchEtcdChanges() {
	ctx := sd.lifetime()
	chn := sd.cli.Watch(ctx, "servers/", clientv3.WithPrefix())
	sd.workers.start(func() {
		for sd.running.Load() {
			select {
			case <-ctx.Done():
				return
			case wResp, ok := <-chn:
				if !ok || wResp.Err() != nil {
					select {
					case <-ctx.Done():
						return
					case <-time.After(sd.grantLeaseInterval):
					}
					chn = sd.cli.Watch(ctx, "servers/", clientv3.WithPrefix())
					if err := sd.SyncServers(true); err != nil {
						logger.Log.Warnf("watch resync: %v", err)
					}
					continue
				}
				sd.syncMu.Lock()
				for _, ev := range wResp.Events {
					if ev.Kv.ModRevision > 0 && ev.Kv.ModRevision <= sd.revision {
						continue
					}
					svType, svID, err := parseEtcdKey(string(ev.Kv.Key))
					if err != nil {
						logger.Log.Warnf("failed to parse key from etcd: %s", ev.Kv.Key)
						continue
					}

					if sd.isServerTypeBlacklisted(svType) && sd.server.ID != svID {
						continue
					}

					switch ev.Type {
					case clientv3.EventTypePut:
						var sv *Server
						var err error
						if sv, err = parseServer(ev.Kv.Value); err != nil {
							logger.Log.Errorf("Failed to parse server from etcd: %v", err)
							continue
						}

						sd.addServer(sv)
						logger.Log.Debugf("server %s added by watcher", ev.Kv.Key)
						sd.printServers()
					case clientv3.EventTypeDelete:
						sd.deleteServer(svID)
						logger.Log.Debugf("server %s deleted by watcher", svID)
						sd.printServers()
					}
				}
				sd.syncMu.Unlock()
			case <-sd.stopChan:
				return
			}
		}
	})
}

func (sd *etcdServiceDiscovery) isServerTypeBlacklisted(svType string) bool {
	for _, blacklistedSv := range sd.serverTypesBlacklist {
		if blacklistedSv == svType {
			return true
		}
	}
	return false
}

func (sd *etcdServiceDiscovery) IsConnected(ctx context.Context) bool {
	if sd.cli == nil {
		return false
	}

	if !sd.LeaseReady() {
		return false
	}
	checkCtx, cancel := context.WithTimeout(ctx, sd.revokeTimeout)
	defer cancel()

	_, err := sd.cli.Get(checkCtx, "health-check", clientv3.WithLimit(1))
	return err == nil
}

// 复用服务发现的命名空间和租约，ModRevision 区分同一网关的多次登录。
func (sd *etcdServiceDiscovery) ClaimSession(parent context.Context, kind, uid, fid string) (int64, error) {
	ctx, cancel := context.WithTimeout(parent, sd.etcdDialTimeout)
	defer cancel()
	lease := sd.lease()
	if !sd.LeaseReady() || lease == 0 {
		return 0, errors.New("session ownership unavailable")
	}
	key := "session-owners/" + kind + "/" + uid
	// 将未确认写入与后续同网关的绑定区分开。过期请求不得覆盖已经更新的版本。
	before, err := sd.readOwner(ctx, key)
	if err != nil {
		return 0, err
	}
	token := fid + "\x00" + uuid.NewString()
	writeCtx, finish := context.WithTimeout(ctx, sd.etcdDialTimeout*2/3)
	defer finish()
	res, err := sd.cli.Txn(writeCtx).If(clientv3.Compare(clientv3.ModRevision(key), "<", before.Header.Revision+1)).Then(clientv3.OpPut(key, token, clientv3.WithLease(lease))).Commit()
	if err != nil {
		// 超时并不等于未执行。绝不重放写操作，仅允许原令牌证明已提交。
		confirmed, e := sd.readOwner(ctx, key)
		if e == nil && len(confirmed.Kvs) == 1 && string(confirmed.Kvs[0].Value) == token && sd.LeaseReady() && sd.lease() == lease {
			return confirmed.Kvs[0].ModRevision, nil
		}
		sd.uncertain.Store(token, key)
		sd.wakeRelease()
		return 0, err
	}
	if !res.Succeeded {
		return 0, errors.New("concurrent session claim")
	}
	if !sd.LeaseReady() || sd.lease() != lease {
		sd.deferRelease("session-owners/"+kind+"/"+uid, res.Header.Revision)
		return 0, errors.New("session lease changed")
	}
	return res.Header.Revision, nil
}
func (sd *etcdServiceDiscovery) SessionOwner(kind, uid string) (string, int64, error) {
	return sd.SessionOwnerContext(sd.lifetime(), kind, uid)
}
func (sd *etcdServiceDiscovery) SessionOwnerContext(parent context.Context, kind, uid string) (string, int64, error) {
	ctx, cancel := context.WithTimeout(parent, sd.etcdDialTimeout)
	defer cancel()
	res, err := sd.readOwner(ctx, "session-owners/"+kind+"/"+uid)
	if err != nil || len(res.Kvs) == 0 {
		return "", 0, err
	}
	fid, _, _ := strings.Cut(string(res.Kvs[0].Value), "\x00")
	return fid, res.Kvs[0].ModRevision, nil
}
func (sd *etcdServiceDiscovery) ReleaseSession(kind, uid string, rev int64) error {
	ctx, cancel := context.WithTimeout(sd.lifetime(), sd.etcdDialTimeout)
	defer cancel()
	key := "session-owners/" + kind + "/" + uid
	if !sd.LeaseReady() {
		sd.deferRelease(key, rev)
		return nil
	}
	err := sd.releaseRevision(ctx, key, rev)
	if err != nil {
		sd.deferRelease(key, rev)
	}
	return err
}
func (sd *etcdServiceDiscovery) releaseRevision(ctx context.Context, key string, rev int64) error {
	_, err := sd.cli.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key), "=", rev)).Then(clientv3.OpDelete(key)).Commit()
	return err
}

func (sd *etcdServiceDiscovery) LeaseReady() bool {
	return sd.leaseReady.Load() && sd.lifetime().Err() == nil
}

// 使用一个周期的总预算补偿失败删除，版本不相同视为已经被替换。
func (sd *etcdServiceDiscovery) retryReleases() {
	if !sd.LeaseReady() {
		return
	}
	ctx, cancel := context.WithTimeout(sd.lifetime(), sd.etcdDialTimeout)
	defer cancel()
	sd.uncertain.Range(func(k, v any) bool {
		key := v.(string)
		if _, err := sd.cli.Txn(ctx).If(clientv3.Compare(clientv3.Value(key), "=", k.(string))).Then(clientv3.OpDelete(key)).Commit(); err == nil {
			sd.uncertain.Delete(k)
		}
		return ctx.Err() == nil
	})
	sd.releaseBacklog.Range(func(k, v any) bool {
		if sd.releaseRevision(ctx, k.(string), v.(int64)) == nil {
			sd.releaseBacklog.CompareAndDelete(k, v)
		}
		return ctx.Err() == nil
	})
}

// 延迟到达的旧连接清理不能覆盖更高版本。
func (sd *etcdServiceDiscovery) deferRelease(key string, rev int64) {
	for {
		old, ok := sd.releaseBacklog.LoadOrStore(key, rev)
		if !ok || old.(int64) >= rev || sd.releaseBacklog.CompareAndSwap(key, old, rev) {
			return
		}
	}
}
func (sd *etcdServiceDiscovery) SetOwnershipCheck(f func(int64, map[string]int64)) {
	sd.leaseMu.Lock()
	defer sd.leaseMu.Unlock()
	sd.reconcile = f
}

// 通过线性一致快照兜底广播丢失。分批读取同一版本，失败时不使用不完整的结果。
func (sd *etcdServiceDiscovery) checkOwners() {
	sd.leaseMu.RLock()
	check := sd.reconcile
	sd.leaseMu.RUnlock()
	if check == nil || !sd.server.Frontend || !sd.LeaseReady() {
		return
	}
	ctx, cancel := context.WithTimeout(sd.lifetime(), sd.etcdDialTimeout)
	defer cancel()
	prefix := "session-owners/" + sd.server.Type + "/"
	start := prefix
	owned := make(map[string]int64)
	var revision int64
	const page = 512
	for {
		r, err := sd.cli.Get(ctx, start, clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)), clientv3.WithLimit(page), clientv3.WithRev(revision))
		if err != nil {
			return
		}
		if revision == 0 {
			revision = r.Header.Revision
		}
		for _, kv := range r.Kvs {
			fid, _, _ := strings.Cut(string(kv.Value), "\x00")
			if fid == sd.server.ID {
				owned[strings.TrimPrefix(string(kv.Key), prefix)] = kv.ModRevision
			}
		}
		if !r.More {
			break
		}
		start = string(r.Kvs[len(r.Kvs)-1].Key) + "\x00"
	}
	check(revision, owned)
}
