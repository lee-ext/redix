package redix

import "context"

// HookInfo describes an executed Redis command or batch.
type HookInfo struct {
	Addr string // Target server address, when known.
	Cmd  string // Command name, or "PIPELINE" / "TX" for batched execution.
	Key  string // Primary key when available.
	Args []any  // Command arguments, when present.
}

// HookFunc executes a Redis command or batch and returns its error.
type HookFunc func(ctx context.Context, info HookInfo) error

// Hook wraps command execution for tracing, metrics, or slow-query logging.
type Hook func(next HookFunc) HookFunc

// WithHook appends one or more execution hooks to a Pool or Cluster.
// Hooks run in registration order (first registered is outermost).
// Nil hooks are ignored. When no hooks are configured, execution has zero overhead.
func WithHook(hooks ...Hook) Option {
	return Option{func(o *_Options) {
		for _, h := range hooks {
			if h != nil {
				o.hooks = append(o.hooks, h)
			}
		}
	}}
}

func chainHooks(hooks []Hook) Hook {
	switch len(hooks) {
	case 0:
		return nil
	case 1:
		return hooks[0]
	default:
		return func(next HookFunc) HookFunc {
			for i := len(hooks) - 1; i >= 0; i-- {
				next = hooks[i](next)
			}
			return next
		}
	}
}

func commandKey(q _Command) string {
	if q.flags&_CmdKey != 0 {
		return q.key
	}
	if q.info.route == _RouteNoKey {
		return ""
	}
	if len(q.words) > 0 {
		if q.info.route == _RouteBitOp {
			if len(q.words) > 1 {
				return q.words[1]
			}
			return ""
		}
		return q.words[0]
	}
	if len(q.args) > 0 {
		if s, ok := q.args[0].(string); ok {
			return s
		}
	}
	return ""
}

func (ac *_ActiveConn) execWithHook(ctx context.Context, q _Command) (Value, error) {
	var reply Value
	info := HookInfo{Addr: ac.p.addr, Cmd: q.cmd, Key: commandKey(q), Args: q.args}
	err := ac.p.hook(func(ctx context.Context, _ HookInfo) error {
		var err error
		reply, err = ac.pc.c.doCommand(ctx, q)
		return err
	})(ctx, info)
	return reply, err
}

func connHook(conn Conn) (Hook, string) {
	switch c := conn.(type) {
	case *_ActiveConn:
		if c.p != nil {
			return c.p.hook, c.p.addr
		}
	case *_ClusterConn:
		c.mu.Lock()
		rc := c.rc
		c.mu.Unlock()
		if rc != nil && rc.p != nil {
			return rc.p.hook, rc.p.addr
		}
	}
	return nil, ""
}
