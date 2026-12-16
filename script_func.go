package redix

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// FuncFlag configures execution flags for a Redis Function registered via
// Script.RegisterFunc.
type FuncFlag string

const (
	FuncNoWrites           FuncFlag = "no-writes"             // Read-only; required for FCALL_RO and replica execution.
	FuncAllowOOM           FuncFlag = "allow-oom"             // Allow execution when Redis exceeds maxmemory.
	FuncAllowStale         FuncFlag = "allow-stale"           // Allow execution on stale replicas.
	FuncNoCluster          FuncFlag = "no-cluster"            // Disallow execution in cluster mode.
	FuncAllowCrossSlotKeys FuncFlag = "allow-cross-slot-keys" // Allow accessing keys in different hash slots.
)

var (
	_ErrNilFunc            = errors.New("redix: nil function")
	_ErrNilLib             = errors.New("redix: nil function library")
	_ErrNoFuncSource       = errors.New("redix: function has no attached library source")
	_ErrDeleteSharedLibFun = errors.New("redix: delete multi-function library via LuaLib.Delete")
)

// LuaLib holds a Redis Functions library (Lua 5.1) for FUNCTION LOAD / DELETE.
// Construct from Lua library source (for example via //go:embed) with Script.Lib.
// Concurrent use is safe.
type LuaLib struct {
	name string
	src  string
	err  error
}

// Lib creates a Redis Functions library from pure Lua source.
// The "#!lua name=<name>" metadata header is prepended automatically; pass pure
// Lua without a "#!" header. A single leading newline in src is trimmed.
func (ScriptAPI) Lib(name, src string) *LuaLib {
	src = trimLeadingNewline(src)
	var err error
	switch {
	case !isValidRedisIdent(name):
		err = fmt.Errorf("redix: invalid library name %q", name)
	case strings.TrimSpace(src) == "":
		err = errors.New("redix: empty function library source")
	case strings.HasPrefix(strings.TrimLeft(src, " \t\r\n"), "#!"):
		err = errors.New("redix: Script.Lib source must not include a #! metadata header")
	}
	if err == nil {
		src = "#!lua name=" + name + "\n" + src
	}
	return &LuaLib{name: name, src: src, err: err}
}

// RegisterFunc creates a standalone single-function Redis Functions library
// whose library name matches name (avoiding accidental same-library overwrites).
// callback must be a Lua function expression such as:
//
//	function(keys, args)
//	    return redis.call('INCRBY', keys[1], tonumber(args[1]) * 2)
//	end
func (ScriptAPI) RegisterFunc(name, callback string, flags ...FuncFlag) *LuaFunc {
	cb := strings.TrimSpace(callback)
	var err error
	switch {
	case !isValidRedisIdent(name):
		err = fmt.Errorf("redix: invalid function name %q", name)
	case cb == "":
		err = fmt.Errorf("redix: empty callback for function %q", name)
	}
	var b strings.Builder
	if err == nil {
		b.WriteString("#!lua name=")
		b.WriteString(name)
		if len(flags) == 0 {
			b.WriteString("\nredis.register_function(")
			b.WriteString(strconv.Quote(name))
			b.WriteString(", ")
			b.WriteString(cb)
			b.WriteString(")\n")
		} else {
			b.WriteString("\nredis.register_function{function_name=")
			b.WriteString(strconv.Quote(name))
			b.WriteString(", callback=")
			b.WriteString(cb)
			b.WriteString(", flags={")
			for i, flag := range flags {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(strconv.Quote(string(flag)))
			}
			b.WriteString("}}\n")
		}
	}
	lib := &LuaLib{name: name, src: b.String(), err: err}
	return &LuaFunc{name: name, lib: lib, standalone: true, err: err}
}

// Func returns a callable handle for a Redis Function already loaded on the server.
func (ScriptAPI) Func(name string) *LuaFunc {
	var err error
	if !isValidRedisIdent(name) {
		err = fmt.Errorf("redix: invalid function name %q", name)
	}
	return &LuaFunc{name: name, err: err}
}

// Name returns the library name parsed from the metadata header.
func (l *LuaLib) Name() string {
	if l == nil {
		return ""
	}
	return l.name
}

// Source returns the Lua library source sent to FUNCTION LOAD.
func (l *LuaLib) Source() string {
	if l == nil {
		return ""
	}
	return l.src
}

// Func returns a callable handle for a named function belonging to this library.
// Calls created from this handle can use Fallback() to auto-load the library.
func (l *LuaLib) Func(name string) *LuaFunc {
	if l == nil {
		return &LuaFunc{err: _ErrNilLib}
	}
	err := l.err
	if err == nil && !isValidRedisIdent(name) {
		err = fmt.Errorf("redix: invalid function name %q", name)
	}
	return &LuaFunc{name: name, lib: l, err: err}
}

// Load prepares FUNCTION LOAD for this library. Chain Replace() to overwrite
// an existing library with the same name. On a Cluster, Exec loads the library
// onto every master node.
func (l *LuaLib) Load() CmdFunctionLoad {
	if l == nil {
		return CmdFunctionLoad{err: _ErrNilLib}
	}
	return CmdFunctionLoad{lib: l, err: l.err}
}

// Delete prepares FUNCTION DELETE for this library.
// On a Cluster, Exec deletes the library from every master node.
func (l *LuaLib) Delete() CmdFunctionDelete {
	if l == nil {
		return CmdFunctionDelete{err: _ErrNilLib}
	}
	err := l.err
	if err == nil && l.name == "" {
		err = errors.New("redix: library name not found in metadata header")
	}
	return CmdFunctionDelete{name: l.name, err: err}
}

// CmdFunctionLoad prepares FUNCTION LOAD [REPLACE] <code>.
type CmdFunctionLoad struct {
	lib     *LuaLib
	replace bool
	err     error
}

// Replace enables the REPLACE modifier to overwrite an existing library.
func (c CmdFunctionLoad) Replace() CmdFunctionLoad {
	c.replace = true
	return c
}

func (c CmdFunctionLoad) command() _Command {
	if c.replace {
		return rawCommand("FUNCTION", "LOAD", "REPLACE", c.lib.src)
	}
	return rawCommand("FUNCTION", "LOAD", c.lib.src)
}

// Exec executes FUNCTION LOAD and returns the loaded library name.
func (c CmdFunctionLoad) Exec(ex Executor) OneRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes FUNCTION LOAD with cancellation.
// When ex is a *Cluster, the library is loaded onto every known master node.
func (c CmdFunctionLoad) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	if c.err != nil {
		return OneRes{_CmdReply{newBaseRes(Value{}, c.err)}}
	}
	if c.lib == nil {
		return OneRes{_CmdReply{newBaseRes(Value{}, _ErrNilLib)}}
	}
	return OneRes{_CmdReply{execOnExecutorOrMasters(ctx, ex, c.command())}}
}

// CmdFunctionDelete prepares FUNCTION DELETE <name>.
type CmdFunctionDelete struct {
	name string
	err  error
}

// Exec executes FUNCTION DELETE.
func (c CmdFunctionDelete) Exec(ex Executor) BaseRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes FUNCTION DELETE with cancellation.
// When ex is a *Cluster, the library is deleted from every known master node.
func (c CmdFunctionDelete) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	if c.err != nil {
		return newBaseRes(Value{}, c.err)
	}
	if c.name == "" {
		return newBaseRes(Value{}, _ErrNilLib)
	}
	return execOnExecutorOrMasters(ctx, ex, rawCommand("FUNCTION", "DELETE", c.name))
}

func execOnExecutorOrMasters(ctx context.Context, ex Executor, q _Command) BaseRes {
	if ex == nil {
		return newBaseRes(Value{}, _ErrNoConn)
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	cluster, ok := ex.(*Cluster)
	if !ok {
		return q.exec(ctx, ex)
	}
	cluster.mu.RLock()
	err := cluster.err
	masters := slices.Collect(maps.Keys(cluster.masters))
	cluster.mu.RUnlock()
	if err != nil {
		return newBaseRes(Value{}, err)
	}
	if len(masters) == 0 {
		return q.exec(ctx, ex)
	}
	var last Value
	for _, addr := range masters {
		conn, err := cluster.getConnForAddr(ctx, addr)
		if err != nil {
			return newBaseRes(Value{}, err)
		}
		reply, err := conn.exec(ctx, q)
		conn.CloseQuiet()
		if err != nil {
			return newBaseRes(Value{}, err)
		}
		last = reply
	}
	return newBaseRes(last, nil)
}

// LuaFunc is a callable handle for a Redis Function (FCALL / FCALL_RO).
// Concurrent use is safe.
type LuaFunc struct {
	name       string
	lib        *LuaLib
	standalone bool
	err        error
}

// Name returns the function name.
func (f *LuaFunc) Name() string {
	if f == nil {
		return ""
	}
	return f.name
}

// Source returns the attached library Lua source, or empty string if created via Script.Func.
func (f *LuaFunc) Source() string {
	if f == nil || f.lib == nil {
		return ""
	}
	return f.lib.src
}

// Load prepares FUNCTION LOAD for the attached library.
func (f *LuaFunc) Load() CmdFunctionLoad {
	if f == nil {
		return CmdFunctionLoad{err: _ErrNilFunc}
	}
	if f.err != nil {
		return CmdFunctionLoad{err: f.err}
	}
	if f.lib == nil {
		return CmdFunctionLoad{err: _ErrNoFuncSource}
	}
	return f.lib.Load()
}

// Delete prepares FUNCTION DELETE for a standalone function created with
// Script.RegisterFunc. For functions derived from a multi-function Script.Lib,
// call lib.Delete() explicitly to avoid deleting sibling functions by mistake.
func (f *LuaFunc) Delete() CmdFunctionDelete {
	if f == nil {
		return CmdFunctionDelete{err: _ErrNilFunc}
	}
	if f.err != nil {
		return CmdFunctionDelete{err: f.err}
	}
	if f.lib == nil {
		return CmdFunctionDelete{err: _ErrNoFuncSource}
	}
	if !f.standalone {
		return CmdFunctionDelete{err: _ErrDeleteSharedLibFun}
	}
	return f.lib.Delete()
}

// CmdFCall prepares FCALL or FCALL_RO and optionally retains its library for Fallback.
type CmdFCall struct {
	_EvalCmd
	lib *LuaLib
	err error
}

// Call prepares FCALL with the given keys. Chain Args(...) to pass args values.
func (f *LuaFunc) Call(keys ...string) CmdFCall {
	return f.call("FCALL", keys)
}

// CallRO prepares read-only FCALL_RO with the given keys. Chain Args(...) to pass args values.
func (f *LuaFunc) CallRO(keys ...string) CmdFCall {
	return f.call("FCALL_RO", keys)
}

func (f *LuaFunc) call(cmd string, keys []string) CmdFCall {
	if f == nil {
		return CmdFCall{err: _ErrNilFunc}
	}
	if f.err != nil {
		return CmdFCall{err: f.err}
	}
	return CmdFCall{
		_EvalCmd: newEvalCmd(cmd, f.name, keys),
		lib:      f.lib,
	}
}

// Args appends args values to the FCALL / FCALL_RO invocation.
func (c CmdFCall) Args(args ...any) CmdFCall {
	if c.err != nil {
		return c
	}
	c._EvalCmd = c.appendArgs(args)
	return c
}

// Exec sends the prepared FCALL / FCALL_RO command and reads its reply.
func (c CmdFCall) Exec(ex Executor) BaseRes {
	return c.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes the FCALL / FCALL_RO command with cancellation.
func (c CmdFCall) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	if c.err != nil {
		return newBaseRes(Value{}, c.err)
	}
	return c._EvalCmd.ExecWithCtx(ctx, ex)
}

// Send queues the prepared FCALL / FCALL_RO command without reading its reply.
func (c CmdFCall) Send(conn Conn) error {
	if c.err != nil {
		return c.err
	}
	return c._EvalCmd.Send(conn)
}

// Fallback retries FCALL / FCALL_RO once after running FUNCTION LOAD REPLACE
// if the server reports that the function is not found.
func (c CmdFCall) Fallback() FuncFallback {
	return FuncFallback{call: c}
}

// FuncFallback executes FCALL / FCALL_RO with automatic FUNCTION LOAD REPLACE on miss.
// Concurrent use is safe.
type FuncFallback struct{ call CmdFCall }

// Exec runs FCALL / FCALL_RO with an automatic load-and-retry on miss.
func (f FuncFallback) Exec(ex Executor) BaseRes {
	return f.ExecWithCtx(baseCtx(), ex)
}

// ExecWithCtx executes FCALL / FCALL_RO with automatic load-and-retry on miss.
func (f FuncFallback) ExecWithCtx(ctx context.Context, ex Executor) BaseRes {
	if f.call.err != nil {
		return newBaseRes(Value{}, f.call.err)
	}
	if f.call.cmd == "" {
		return newBaseRes(Value{}, _ErrNilFunc)
	}
	if f.call.lib == nil {
		return newBaseRes(Value{}, _ErrNoFuncSource)
	}
	if ex == nil {
		return newBaseRes(Value{}, _ErrNoConn)
	}
	if ctx == nil {
		ctx = baseCtx()
	}
	if err := ctx.Err(); err != nil {
		return newBaseRes(Value{}, err)
	}

	res := f.call.ExecWithCtx(ctx, ex)
	if !isFunctionNotFound(res.Err()) {
		return res
	}
	if err := f.call.lib.Load().Replace().ExecWithCtx(ctx, ex).Err(); err != nil {
		return newBaseRes(Value{}, err)
	}
	return f.call.ExecWithCtx(ctx, ex)
}

func isFunctionNotFound(err error) bool {
	if !isServerError(err) {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), "function not found")
}

func isValidRedisIdent(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}
