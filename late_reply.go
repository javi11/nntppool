package nntppool

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

func isArticleRead(payload []byte) bool {
	command, arg, ok := bytes.Cut(payload, []byte(" "))
	return ok && len(arg) > 0 && arg[0] == '<' &&
		(bytes.EqualFold(command, []byte("BODY")) || bytes.EqualFold(command, []byte("ARTICLE")) ||
			bytes.EqualFold(command, []byte("HEAD")) || bytes.EqualFold(command, []byte("STAT")))
}

var errReplySuperseded = errors.New("nntp: another attempt owns the reply")

// lateReplies belongs to the dispatcher of one article read. At most one
// attempt lingers alongside the current provider. Only owner is shared with
// the connection readers, to arbitrate writes and metadata callbacks.
type lateReplies struct {
	owner    atomic.Pointer[Request]
	deadline time.Time
	pending  *lateReply
	timedOut map[*providerGroup]bool
	miss     *missSet
	lastMiss *Response
	hasMiss  *bool
	lastErr  *error
}

type lateReply struct {
	group   *providerGroup
	req     *Request
	cancel  context.CancelFunc
	timer   *time.Timer
	started time.Time
}

func (l *lateReplies) deadlineFor(g *providerGroup, window time.Duration, now time.Time) time.Time {
	if !l.eligible(g, now) {
		return time.Time{}
	}
	deadline := l.deadline
	if deadline.IsZero() {
		patience := max(escalationFactor*window, 2*time.Duration(g.stats.lateTTFB.Load()))
		deadline = now.Add(min(maxAttemptTimeout, patience))
	}
	if !deadline.After(now.Add(window)) {
		return time.Time{}
	}
	return deadline
}

func (l *lateReplies) eligible(g *providerGroup, now time.Time) bool {
	return l != nil && l.pending == nil && g.p.AttemptTimeout <= 0 && !g.escalationSuppressed(now)
}

func (l *lateReplies) retain(g *providerGroup, req *Request, cancel context.CancelFunc, started time.Time) bool {
	if req.lateDeadline.IsZero() || !time.Now().Before(req.lateDeadline) || req.sentAt.Load() == 0 {
		return false
	}
	// Each retained request can block a whole FIFO pipeline. Keep this
	// capacity below the provider's total (except for a single connection).
	if g.lateInflight.Add(1) > int32(max(1, g.maxConns/4)) {
		g.lateInflight.Add(-1)
		return false
	}
	if !req.attemptState.CompareAndSwap(attemptPending, attemptLate) {
		g.lateInflight.Add(-1)
		return false
	}
	l.deadline = req.lateDeadline
	l.pending = &lateReply{group: g, req: req, cancel: cancel, started: started, timer: time.NewTimer(time.Until(req.lateDeadline))}
	return true
}

func (l *lateReplies) responseCh() <-chan Response {
	if l == nil || l.pending == nil {
		return nil
	}
	return l.pending.req.RespCh
}

func (l *lateReplies) timeoutCh() <-chan time.Time {
	if l == nil || l.pending == nil {
		return nil
	}
	return l.pending.timer.C
}

func (l *lateReplies) ownsReply() bool {
	return l != nil && l.pending != nil && l.owner.Load() == l.pending.req
}

func (l *lateReplies) cancelPending() {
	if l == nil || l.pending == nil {
		return
	}
	p := l.pending
	l.pending = nil
	p.timer.Stop()
	p.cancel()
	// The reader still owns the wire. Keep the provider slot charged until
	// the reply drains or the connection fails the accepted request back.
	go func() {
		<-p.req.RespCh
		p.group.lateInflight.Add(-1)
	}()
}

func (l *lateReplies) expire() {
	p := l.pending
	if p.req.attemptState.CompareAndSwap(attemptLate, attemptAbandoned) {
		l.noteTimeout(p)
		l.cancelPending()
	}
}

func (l *lateReplies) noteTimeout(p *lateReply) {
	if l.timedOut == nil {
		l.timedOut = make(map[*providerGroup]bool)
	}
	l.timedOut[p.group] = true
	p.group.noteEscalationFruitless(time.Now())
	*l.lastErr = &AttemptTimeoutError{Provider: p.group.name, Timeout: p.req.lateDeadline.Sub(p.started), Phase: PhaseResponse}
}

// collect applies negative replies here, because their provider can differ
// from whichever provider the dispatcher is currently waiting on.
func (l *lateReplies) collect(c *Client, resp Response, ok bool) bool {
	p := l.pending
	l.pending = nil
	p.timer.Stop()
	p.cancel()
	p.group.lateInflight.Add(-1)
	if !ok {
		return false
	}
	if resp.Err != nil {
		if l.owner.Load() == p.req {
			return true
		}
		if expiredAwaitingResponse(resp, true) {
			l.noteTimeout(p)
		} else if !errors.Is(resp.Err, errReplySuperseded) {
			*l.lastErr = resp.Err
		}
		return false
	}
	p.group.resetEscalationBreaker()
	switch resp.StatusCode {
	case 430, 423:
		l.miss.add(p.group)
		*l.lastMiss = resp
		*l.hasMiss = true
	case 502:
		_ = c.RemoveProvider(p.group.name)
		if p.group.p.ReconnectDelay > 0 {
			c.scheduleReconnect(p.group)
		}
		*l.lastErr = fmt.Errorf("%s: %w", p.group.name, ErrServiceUnavailable)
	default:
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return true
		}
		*l.lastErr = fmt.Errorf("%s: %w", p.group.name, &Error{Code: resp.StatusCode, Message: resp.Status})
	}
	return false
}

func (l *lateReplies) wait(ctx context.Context, c *Client) (resp Response, ok, stopped bool) {
	for l.responseCh() != nil {
		select {
		case resp, ok = <-l.responseCh():
			if l.collect(c, resp, ok) {
				if c.stopErr(ctx) != nil {
					return Response{}, false, true
				}
				return resp, true, false
			}
		case <-l.timeoutCh():
			l.expire()
		case <-ctx.Done():
			return Response{}, false, true
		case <-c.ctx.Done():
			return Response{}, false, true
		}
	}
	return Response{}, false, false
}
