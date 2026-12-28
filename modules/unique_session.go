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

package modules

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/topfreegames/pitaya/v2/cluster"
	"github.com/topfreegames/pitaya/v2/logger"
	"github.com/topfreegames/pitaya/v2/session"
)

// UniqueSession module watches for sessions using the same UID and kicks them
type ownership interface {
	ClaimSession(context.Context, string, string, string) (int64, error)
	SessionOwner(string, string) (string, int64, error)
	ReleaseSession(string, string, int64) error
}
type UniqueSession struct {
	owners   ownership
	versions sync.Map
	joining  sync.Map
	Base
	server      *cluster.Server
	rpcClient   cluster.RPCClient
	sessionPool session.SessionPool
}

// NewUniqueSession creates a new unique session module
func NewUniqueSession(server *cluster.Server, rpcServer cluster.RPCServer, rpcClient cluster.RPCClient, sessionPool session.SessionPool) *UniqueSession {
	return &UniqueSession{
		server:      server,
		rpcClient:   rpcClient,
		sessionPool: sessionPool,
	}
}

// UseDiscovery 仅在发现服务支持线性一致的归属查询时启用版本校验。
func (u *UniqueSession) UseDiscovery(sd cluster.ServiceDiscovery) {
	u.owners, _ = sd.(ownership)
	if x, ok := sd.(interface {
		SetOwnershipCheck(func(int64, map[string]int64))
	}); ok {
		x.SetOwnershipCheck(u.checkOwners)
	}
	if x, ok := sd.(interface{ SetLeaseLostHandler(func()) }); ok {
		x.SetLeaseLostHandler(u.invalidate)
	}
}

// OnUserBind method should be called when a user binds a session in remote servers
func (u *UniqueSession) OnUserBind(uid, fid string) {
	if u.server.ID == fid {
		return
	}
	oldSession := u.sessionPool.GetSessionByUID(uid)
	if pending, ok := u.joining.Load(uid); ok {
		oldSession = pending.(session.Session)
	}
	if oldSession != nil {
		if u.owners != nil {
			v, ok := u.versions.Load(oldSession.ID())
			if !ok {
				return
			}
			owner, revision, err := u.owners.SessionOwner(u.server.Type, uid)
			if err != nil || owner != fid || revision <= v.(int64) {
				return
			}
		}
		oldSession.Kick(context.Background())
	}
}

// Init initializes the module
func (u *UniqueSession) Init() error {
	if u.owners != nil {
		u.sessionPool.OnAfterSessionBind(u.claim)
		return nil
	}

	u.sessionPool.OnSessionBind(func(ctx context.Context, s session.Session) error {
		u.kickOldSession(ctx, s)
		return u.rpcClient.BroadcastSessionBind(s.UID())
	})
	return nil
}

func (u *UniqueSession) kickOldSession(ctx context.Context, s session.Session) error {
	oldSession := u.sessionPool.GetSessionByUID(s.UID())
	if oldSession != nil {
		err := oldSession.Kick(ctx)
		if err != nil {
			logger.Log.WithFields(map[string]interface{}{
				"old_session_id": oldSession.ID(),
				"new_session_id": s.ID(),
				"uid":            s.UID(),
				"error":          err.Error(),
			}).WithError(err).Warnf("kicking old session failed, forcing close")
			oldSession.Close()
		}
	}
	return nil
}

// 广播只是提示，收到后以当前权威版本决定是否踢人。
func (u *UniqueSession) claim(ctx context.Context, s session.Session) error {
	uid, id := s.UID(), s.ID()
	rev, err := u.owners.ClaimSession(ctx, u.server.Type, uid, u.server.ID)
	if err != nil {
		return err
	}
	u.versions.Store(id, rev)
	var published atomic.Bool
	release := func() {
		if u.versions.CompareAndDelete(id, rev) {
			if x, ok := u.owners.(interface{ ScheduleRelease(string, string, int64) }); ok && !published.Load() {
				x.ScheduleRelease(u.server.Type, uid, rev)
				return
			}
			if err := u.owners.ReleaseSession(u.server.Type, uid, rev); err != nil {
				logger.Log.Warnf("release session: %v", err)
			}
		}
	}
	u.joining.Store(uid, s)
	defer u.joining.CompareAndDelete(uid, s)
	register := s.OnClose
	if x, ok := s.(interface{ OnBindingRelease(func()) error }); ok {
		register = x.OnBindingRelease
	}
	if err = register(release); err != nil {
		release()
		return err
	}
	if err = u.rpcClient.BroadcastSessionBind(uid); err != nil {
		release()
		return err
	}
	var owner string
	var current int64
	if x, ok := u.owners.(interface {
		SessionOwnerContext(context.Context, string, string) (string, int64, error)
	}); ok {
		owner, current, err = x.SessionOwnerContext(ctx, u.server.Type, uid)
	} else {
		owner, current, err = u.owners.SessionOwner(u.server.Type, uid)
	}
	if ctx.Err() != nil || err != nil || owner != u.server.ID || current != rev {
		release()
		return errors.New("session ownership changed")
	}
	published.Store(true)
	return nil
}

// 已经失效的租约不能作为继续游戏的身份凭据。
func (u *UniqueSession) invalidate() {
	u.sessionPool.ForEachSession(func(s session.Session) {
		if s.GetIsFrontend() && s.UID() != "" {
			s.Close()
		}
	})
}

// 只处理快照之前完成的归属，保留已经更新的会话。
func (u *UniqueSession) checkOwners(revision int64, owned map[string]int64) {
	u.sessionPool.ForEachSession(func(s session.Session) {
		uid := s.UID()
		v, ok := u.versions.Load(s.ID())
		if ok && uid != "" && v.(int64) <= revision && owned[uid] != v.(int64) && s.UID() == uid {
			s.Close()
		}
	})
}
