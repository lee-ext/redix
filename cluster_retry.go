package redix

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// doQueryWithCtx follows redirects while selecting the initial node for a query.
func (c *clusterConn) doQueryWithCtx(ctx context.Context, cmd string, args ...any) (Value, error) {
	return c.doQueryAtSlot(ctx, cmdSlot(cmd, args), c.unbound(), cmd, args...)
}

func (c *clusterConn) doQueryAtSlot(ctx context.Context, slot int, followRedirects bool, cmd string, args ...any) (Value, error) {
	if ctx == nil {
		ctx = baseCtx()
	}
	if !followRedirects {
		if err := ctx.Err(); err != nil {
			return Value{}, err
		}
		return c.doCtx(ctx, slot, cmd, args...)
	}
	retry := retryConn{c: c, maxAttempts: 4, tryAgainDelay: 25 * time.Millisecond}
	return retry.doWithCtx(ctx, slot, cmd, args...)
}

type retryConn struct {
	c *clusterConn

	maxAttempts   int
	tryAgainDelay time.Duration
}

func (rc *retryConn) doWithCtx(ctx context.Context, slot int, cmd string, args ...any) (Value, error) {
	var askAddr string
	var lastErr error
	for attempt := 1; rc.maxAttempts <= 0 || attempt <= rc.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return Value{}, err
		}
		var reply Value
		var err error
		source := askAddr
		if source == "" {
			reply, err = rc.c.doCtx(ctx, slot, cmd, args...)
		} else {
			var askErr error
			reply, err, askErr = rc.c.doAsk(ctx, source, cmd, args...)
			if askErr != nil {
				return Value{}, askErr
			}
		}

		redirect := parseRedir(err)
		if redirect == nil && !isTryAgain(err) {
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
				rc.c.cluster.needsRefresh(redirect)
			}
		}
		lastErr = err
		if attempt == rc.maxAttempts {
			break
		}
		if redirect == nil {
			timer := time.NewTimer(rc.tryAgainDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return Value{}, ctx.Err()
			case <-timer.C:
			}
			continue
		}

		if redirect.Type == "ASK" {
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

func (c *clusterConn) doAsk(ctx context.Context, addr, cmd string, args ...any) (reply Value, cmdErr, askErr error) {
	if ctx != nil && ctx.Err() != nil {
		return Value{}, nil, ctx.Err()
	}
	c.mu.Lock()
	conn, source, err := c.rc, c.boundAddr, c.err
	c.mu.Unlock()
	if err != nil {
		return Value{}, nil, err
	}

	// Reuse the binding for a same-node ASK so a full pool cannot block us.
	borrowed := conn == nil || addr != source
	if borrowed {
		conn, err = c.cluster.getConnForAddr(ctx, addr, c.forceDial)
		if err != nil {
			return Value{}, nil, err
		}
	}
	defer func() {
		err := askErr
		if err == nil {
			err = cmdErr
		}
		var serverErr Error
		// An incomplete exchange may leave the one-shot ASKING state set.
		incomplete := err != nil && !errors.As(err, &serverErr)
		switch {
		case borrowed && incomplete:
			reportErr(discardConn(conn))
		case incomplete:
			abortConn(conn, err)
		case borrowed:
			closeConn(conn)
		}
	}()

	if _, askErr = doConn(conn, ctx, "ASKING"); askErr != nil {
		return Value{}, nil, askErr
	}
	reply, cmdErr = doConn(conn, ctx, cmd, args...)
	return reply, cmdErr, nil
}

func (c *clusterConn) move(ctx context.Context, redirect *redirError) error {
	cluster := c.cluster
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	readOnly, source := c.readOnly, c.boundAddr
	closeErr := c.closeLocked()
	c.rc, c.boundAddr = nil, ""
	c.mu.Unlock()

	if closeErr != nil {
		go cluster.reportBackgroundError(RetryCloseConn, closeErr)
	}
	if readOnly {
		cluster.mu.RLock()
		readOnly = !slices.Contains(cluster.mapping[redirect.NewSlot], source)
		cluster.mu.RUnlock()
	}

	addr := redirect.Addr
	var conn connWithCtx
	var err error
	if readOnly {
		conn, addr, err = cluster.getConnForSlot(ctx, redirect.NewSlot, c.forceDial, true)
	} else {
		conn, err = cluster.getConnForAddr(ctx, addr, c.forceDial)
	}
	if err != nil {
		return err
	}

	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		reportErr(conn.Close())
		return err
	}
	c.rc, c.boundAddr, c.readOnly = conn, addr, readOnly
	c.mu.Unlock()
	return nil
}
