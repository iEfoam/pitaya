package service

import (
	"context"
	"errors"
	"github.com/topfreegames/pitaya/v2/logger"
	"sync"
	"time"
)

// RouteExecutor 的超时覆盖排队和执行，超出容量立即返回，不能占用普通调度器。
type RouteExecutor struct {
	Workers, Capacity int
	Timeout           time.Duration
}
type routeJob struct {
	msg unhandledMessage
	at  time.Time
	id  int64
}
type routeQueue struct {
	RouteExecutor
	jobs    chan routeJob
	pending sync.Map
	life    context.Context
	cancel  context.CancelFunc
	group   sync.WaitGroup
}

func (h *HandlerService) ConfigureExecutors(config map[string]RouteExecutor) {
	h.executors = make(map[string]*routeQueue, len(config))
	for name, c := range config {
		if name == "" || c.Capacity <= 0 || c.Workers <= 0 || c.Timeout <= 0 {
			panic("invalid route executor: " + name)
		}
		h.executors[name] = &routeQueue{RouteExecutor: c, jobs: make(chan routeJob, c.Capacity)}
	}
}
func (h *HandlerService) startQueues() {
	for _, q := range h.executors {
		q.life, q.cancel = context.WithCancel(context.Background())
		for i := 0; i < q.Workers; i++ {
			q.group.Add(1)
			go func() {
				defer q.group.Done()
				for {
					select {
					case <-q.life.Done():
						return
					case job := <-q.jobs:
						if q.life.Err() != nil {
							return
						}
						q.run(h, job)
					}
				}
			}()
		}
	}
}
func (h *HandlerService) StopQueues() {
	for _, q := range h.executors {
		if q.cancel != nil {
			q.cancel()
		}
	}
	for _, q := range h.executors {
		q.group.Wait()
	}
}
func (q *routeQueue) submit(m unhandledMessage) error {
	if q.life == nil || q.life.Err() != nil {
		return context.Canceled
	}
	id := m.agent.GetSession().ID()
	if _, busy := q.pending.LoadOrStore(id, true); busy {
		return errors.New("route already pending")
	}
	select {
	case q.jobs <- routeJob{m, time.Now(), id}:
		return nil
	default:
		q.pending.Delete(id)
		return errors.New("route queue full")
	}
}
func (q *routeQueue) run(h *HandlerService, j routeJob) {
	defer q.pending.Delete(j.id)
	m := j.msg
	ctx, cancel := context.WithDeadline(m.ctx, j.at.Add(q.Timeout))
	defer cancel()
	stop := context.AfterFunc(q.life, cancel)
	defer stop()
	start := time.Now()
	if ctx.Err() != nil {
		m.agent.AnswerWithError(m.ctx, m.msg.ID, ctx.Err())
		return
	}
	h.localProcess(ctx, m.agent, m.route, m.msg)
	if ctx.Err() != nil || start.Sub(j.at) > q.Timeout/2 {
		logger.Log.Warnf("route=%s queue_ms=%d handler_ms=%d deadline=%v", m.route.String(), start.Sub(j.at).Milliseconds(), time.Since(start).Milliseconds(), ctx.Err())
	}
}
