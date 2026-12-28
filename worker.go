package netivot

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type WorkerConfig struct {
	QueueName           string
	WorkerID            string
	TenantID            string
	LeaseMs             int64
	HeartbeatInterval   time.Duration
	PollInterval        time.Duration
	MaxPollInterval     time.Duration
	Concurrency         int
	ShutdownGracePeriod time.Duration
	OnError             func(error)
}

type PolledTask struct {
	TaskID      string
	TaskToken   string
	ExecutionID string
	StateName   string
	Payload     map[string]any
	Traceparent string
}

type TaskHandler func(ctx context.Context, task PolledTask) (map[string]any, error)

// StartWorker runs a pull-based worker loop with slot-before-poll backpressure,
// active lease fencing, panic recovery, full-jitter backoff, and graceful drain.
func (c *Client) StartWorker(ctx context.Context, cfg WorkerConfig, handler TaskHandler) error {
	if strings.TrimSpace(cfg.QueueName) == "" {
		return fmt.Errorf("netivot: WorkerConfig.QueueName must not be blank")
	}
	if strings.TrimSpace(cfg.WorkerID) == "" {
		return fmt.Errorf("netivot: WorkerConfig.WorkerID must not be blank")
	}
	if handler == nil {
		return fmt.Errorf("netivot: TaskHandler must not be nil")
	}
	if cfg.LeaseMs <= 0 {
		cfg.LeaseMs = 30_000
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = time.Duration(cfg.LeaseMs/3) * time.Millisecond
		if cfg.HeartbeatInterval < 50*time.Millisecond {
			cfg.HeartbeatInterval = 50 * time.Millisecond
		}
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 250 * time.Millisecond
	}
	if cfg.MaxPollInterval < cfg.PollInterval {
		cfg.MaxPollInterval = maxDuration(cfg.PollInterval*8, 2*time.Second)
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.ShutdownGracePeriod <= 0 {
		cfg.ShutdownGracePeriod = 10 * time.Second
	}

	reqOpts := &RequestOptions{TenantID: cfg.TenantID}
	sem := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup
	var activeMu sync.Mutex
	activeCancels := map[string]context.CancelFunc{}

	drain := func() error {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		timer := time.NewTimer(cfg.ShutdownGracePeriod)
		defer timer.Stop()
		select {
		case <-done:
			return ctx.Err()
		case <-timer.C:
			activeMu.Lock()
			for _, cancelFn := range activeCancels {
				cancelFn()
			}
			activeMu.Unlock()
			<-done
			return ctx.Err()
		}
	}

	currentBackoff := cfg.PollInterval
	for {
		// 1. Acquire concurrency slot BEFORE polling to prevent orphaned leased tasks.
		select {
		case <-ctx.Done():
			return drain()
		case sem <- struct{}{}:
		}

		res, err := c.PollTask(ctx, cfg.QueueName, cfg.WorkerID, cfg.LeaseMs, reqOpts)
		if err != nil {
			<-sem
			if ctx.Err() != nil {
				return drain()
			}
			if cfg.OnError != nil {
				cfg.OnError(err)
			}
			if !sleepWithJitter(ctx, currentBackoff) {
				return drain()
			}
			currentBackoff = minDuration(cfg.MaxPollInterval, currentBackoff*2)
			continue
		}

		if !res.Found {
			<-sem
			if !sleepWithJitter(ctx, currentBackoff) {
				return drain()
			}
			currentBackoff = minDuration(cfg.MaxPollInterval, currentBackoff*2)
			continue
		}

		currentBackoff = cfg.PollInterval
		payload := res.Payload
		if payload == nil {
			payload = map[string]any{}
		}
		task := PolledTask{
			TaskID:      res.TaskID,
			TaskToken:   res.TaskToken,
			ExecutionID: res.ExecutionID,
			StateName:   res.StateName,
			Payload:     payload,
			Traceparent: res.Traceparent,
		}

		taskCtx, cancelTask := context.WithCancel(context.Background())
		activeMu.Lock()
		activeCancels[task.TaskID] = cancelTask
		activeMu.Unlock()

		wg.Add(1)
		go func(t PolledTask, tCtx context.Context, tCancel context.CancelFunc) {
			defer wg.Done()
			defer func() {
				activeMu.Lock()
				delete(activeCancels, t.TaskID)
				activeMu.Unlock()
				tCancel()
				<-sem
			}()

			hbCtx, cancelHb := context.WithCancel(tCtx)
			defer cancelHb()
			var leaseLost atomic.Bool
			hbCallTimeout := minDuration(cfg.HeartbeatInterval, 5*time.Second)
			leaseWindow := time.Duration(cfg.LeaseMs)*time.Millisecond - cfg.HeartbeatInterval
			if leaseWindow < cfg.HeartbeatInterval {
				leaseWindow = cfg.HeartbeatInterval
			}
			go func() {
				ticker := time.NewTicker(cfg.HeartbeatInterval)
				defer ticker.Stop()
				consecutiveFailures := 0
				lastRenewedAt := time.Now()
				for {
					select {
					case <-hbCtx.Done():
						return
					case <-ticker.C:
						callCtx, cancelCall := context.WithTimeout(hbCtx, hbCallTimeout)
						renewed, hbErr := c.HeartbeatTask(callCtx, t.TaskID, t.TaskToken, cfg.LeaseMs, &RequestOptions{
							TenantID:    cfg.TenantID,
							Traceparent: t.Traceparent,
						})
						cancelCall()
						if hbErr != nil {
							if cfg.OnError != nil {
								cfg.OnError(hbErr)
							}
							consecutiveFailures++
							if consecutiveFailures >= 2 || time.Since(lastRenewedAt) >= leaseWindow {
								leaseLost.Store(true)
								tCancel()
								return
							}
							continue
						}
						consecutiveFailures = 0
						if !renewed {
							// Lease lost on coordinator -> fence off local handler immediately.
							leaseLost.Store(true)
							tCancel()
							return
						}
						lastRenewedAt = time.Now()
					}
				}
			}()

			var out map[string]any
			var hErr error
			func() {
				defer func() {
					if r := recover(); r != nil {
						hErr = fmt.Errorf("panic in task handler: %v", r)
					}
				}()
				out, hErr = handler(tCtx, t)
			}()
			cancelHb()

			if leaseLost.Load() {
				return
			}

			reportCtx, cancelReport := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancelReport()
			reportOpts := &RequestOptions{TenantID: cfg.TenantID, Traceparent: t.Traceparent}

			if hErr != nil {
				if _, fErr := c.FailTask(reportCtx, t.TaskID, t.TaskToken, hErr.Error(), reportOpts); fErr != nil && cfg.OnError != nil {
					cfg.OnError(fErr)
				}
				return
			}
			if _, cErr := c.CompleteTask(reportCtx, t.TaskID, t.TaskToken, out, reportOpts); cErr != nil && cfg.OnError != nil {
				cfg.OnError(cErr)
			}
		}(task, taskCtx, cancelTask)
	}
}

func sleepWithJitter(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	jittered := time.Duration(rand.Int63n(int64(d) + 1))
	timer := time.NewTimer(jittered)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}
