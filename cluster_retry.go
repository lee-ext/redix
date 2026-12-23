package redix

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// exec follows redirects while selecting the initial node for a query.
func (c *_ClusterConn) exec(ctx context.Context, q _Command) (Value, error) {
	return c.doQueryAtSlot(ctx, q.slot(), c.unbound(), &q)
}

func (c *_ClusterConn) doQueryAtSlot(ctx context.Context, slot int, followRedirects bool, q *_Command) (Value, error) {
	if ctx == nil {
		ctx = baseCtx()
	}
	if !followRedirects {
		if err := ctx.Err(); err != nil {
			return Value{}, err
		}
		return c.doWithCtx(ctx, slot, q)
	}
	retry := _RetryConn{c: c, maxAttempts: 4, tryAgainDelay: 25 * time.Millisecond}
	return retry.doWithCtx(ctx, slot, q)
}

type _RetryConn struct {
	c *_ClusterConn

	maxAttempts   int
	tryAgainDelay time.Duration
}

func (rc *_RetryConn) doWithCtx(ctx context.Context, slot int, q *_Command) (Value, error) {
	var askAddr string
	var lastErr error
	netRetries := 0
	for attempt := 1; rc.maxAttempts <= 0 || attempt <= rc.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return Value{}, err
		}
		var reply Value
		var err error
		source := askAddr
		if source == "" {
			reply, err = rc.c.doWithCtx(ctx, slot, q)
		} else {
			var askErr error
			reply, err, askErr = rc.c.doAsk(ctx, source, q)
			if askErr != nil {
				return Value{}, askErr
			}
		}

		// Once a bulk reply starts, even a Redis error from the writer is local.
		if err == nil || (q.stream != nil && q.stream.present) {
			return reply, err
		}
		redirect := parseRedir(err)
		failoverErr := isClusterFailoverErr(err)
		if redirect == nil && !isTryAgain(err) && !failoverErr {
			if askAddr == "" && netRetries < rc.c.cluster.maxRetries &&
				ctx.Err() == nil && isRetryableNetErr(err) {
				netRetries++
				lastErr = err
				rc.c.unbindBroken()
				// Network retries have their own budget independent of redirect attempts.
				attempt--
				continue
			}
			return reply, err
		}
		if redirect != nil {
			if source == "" {
				rc.c.mu.Lock()
				source = rc.c.boundAddr
				rc.c.mu.Unlock()
			}
			redirect.Addr = redirectAddress(redirect.Addr, source)
			if askAddr != "" && redirect.Type == "MOVED" {
				rc.c.cluster.requestRefresh(redirect)
			}
		}
		lastErr = err
		if attempt == rc.maxAttempts {
			break
		}
		if redirect == nil {
			if failoverErr {
				askAddr = ""
				rc.c.cluster.requestRefresh(nil)
				rc.c.unbindBroken()
			}
			delay := rc.tryAgainDelay
			if failoverErr && attempt > 1 {
				delay = rc.tryAgainDelay << min(attempt-1, 4)
			}
			if log := rc.c.cluster.log.debugLogger(ctx); log != nil {
				reason := "TRYAGAIN"
				if failoverErr {
					reason = "FAILOVER"
				}
				log.DebugContext(ctx, "redix: cluster retry", "reason", reason,
					"attempt", attempt+1, "delay", delay)
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return Value{}, ctx.Err()
			case <-timer.C:
			}
			continue
		}

		if log := rc.c.cluster.log.debugLogger(ctx); log != nil {
			log.DebugContext(ctx, "redix: cluster redirect", "type", redirect.Type,
				"slot", redirect.NewSlot, "addr", redirect.Addr)
		}
		if redirect.Type == "ASK" {
			if q.info.Set|q.info.Clear != 0 {
				// WATCH and other session changes cannot outlive a temporary socket.
				return Value{}, err
			}
			askAddr = redirect.Addr
			continue
		}
		askAddr = ""
		if err := rc.c.move(ctx, redirect); err != nil {
			return Value{}, err
		}
	}
	return Value{}, fmt.Errorf("redix: cluster too many attempts: %w", lastErr)
}

func (c *_ClusterConn) doAsk(ctx context.Context, addr string, q *_Command) (reply Value, cmdErr, askErr error) {
	if ctx != nil && ctx.Err() != nil {
		return Value{}, nil, ctx.Err()
	}
	c.mu.Lock()
	conn, source, err := c.conn, c.boundAddr, c.err
	c.mu.Unlock()
	if err != nil {
		return Value{}, nil, err
	}

	// Reuse the binding for a same-node ASK so a full pool cannot block us.
	borrowed := conn == nil || addr != source
	if borrowed {
		conn, err = c.cluster.getConnForAddr(ctx, addr)
		if err != nil {
			return Value{}, nil, err
		}
	}
	defer func() {
		err := askErr
		if err == nil {
			err = cmdErr
		}
		// An incomplete exchange may leave the one-shot ASKING state set.
		incomplete := err != nil && !isServerError(err)
		switch {
		case borrowed && incomplete:
			c.cluster.log.reportErr(conn.discard())
		case incomplete:
			conn.abort(err)
		case borrowed:
			conn.CloseQuiet()
		}
	}()

	if _, askErr = conn.do(ctx, "ASKING"); askErr != nil {
		return Value{}, nil, askErr
	}
	reply, cmdErr = conn.exec(ctx, *q)
	return reply, cmdErr, nil
}

func (c *_ClusterConn) unbindBroken() {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.boundAddr = ""
	c.mu.Unlock()
	if conn != nil {
		c.cluster.reportClusterRetryCloseErr(conn.discard())
	}
}

func (c *_ClusterConn) move(ctx context.Context, redirect *_RedirError) error {
	cluster := c.cluster
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	readOnly, source := c.readOnly, c.boundAddr
	closeErr := c.closeLocked()
	c.boundAddr = ""
	c.mu.Unlock()

	if closeErr != nil {
		cluster.reportClusterRetryCloseErr(closeErr)
	}
	if readOnly {
		if st := cluster.state.Load(); st != nil {
			readOnly = !slices.Contains(st.mapping[redirect.NewSlot], source)
		}
	}

	addr := redirect.Addr
	var conn *_ActiveConn
	var err error
	if readOnly {
		conn, addr, err = cluster.getConnForSlot(ctx, redirect.NewSlot, true)
	} else {
		conn, err = cluster.getNodeConn(ctx, addr, false)
	}
	if err != nil {
		return err
	}

	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		conn.CloseQuiet()
		return err
	}
	c.conn, c.boundAddr, c.readOnly = conn, addr, readOnly
	c.mu.Unlock()
	return nil
}
