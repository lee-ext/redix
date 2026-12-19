//go:build redix_whitebox

package redix

import (
	"context"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lee-ext/redix/test/check"
	"github.com/lee-ext/redix/test/fixture"
)

func TestHotCommandsReuse(t *testing.T) {
	// Echo each decoded command so direct and batched requests have the same oracle.
	server := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		return cmd + "|" + strings.Join(args, "|")
	})
	defer server.Close()
	pool, err := DialPool(server.Addr, WithProtocol(RESP2))
	check.Require.NoError(t, err)
	cluster := &Cluster{pools: map[string]*Pool{server.Addr: pool}}
	defer cluster.Close()

	keys := []string{"a{x}", "b{x}"}
	cluster.mapping[Slot(keys[0])] = []string{server.Addr}
	value := []byte("A\x00B\r\n")
	get := Cmd.Get(keys[0])
	set := Cmd.Set(keys[0], value).NX().PX(10_000)
	update := Cmd.Set(keys[1], _DurationArg{2500 * time.Millisecond}).NX().XX().EX(1).KeepTTL().Get()
	exists := Cmd.Exists(keys...)
	watch := Tx.Watch(keys...)
	mutable := set
	batch := Pipe.Batch(&mutable, get, update, exists, Cmd.MGet(keys...))
	mutable = Cmd.Set("other", "changed")
	// Keys are captured at construction. The byte payload is borrowed until sent.
	keys[0], value[0] = "changed", 'Z'
	want := []string{
		"SET|a{x}|Z\x00B\r\n|NX|PX|10000",
		"GET|a{x}",
		"SET|b{x}|2.5|XX|GET|KEEPTTL",
		"EXISTS|a{x}|b{x}",
		"MGET|a{x}|b{x}",
	}
	for _, ex := range []Executor{pool, cluster} {
		// WATCH also accepts string keys, but requires a borrowed connection.
		blocked := watch.Exec(ex)
		_, _, err := blocked.Get[string]()
		check.Require.ErrorIs(t, err, _ErrNeedsConn)
		for i, exec := range []func(Executor) OneRes{set.Exec, get.Exec, update.Exec, exists.Exec} {
			res := exec(ex)
			got, _, err := res.Get[string]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, want[i], got)
		}
	}
	conn, err := cluster.GetConnWithCtx(t.Context())
	check.Require.NoError(t, err)
	defer conn.Close()
	check.Require.NoError(t, conn.Bind("a{x}"))
	for range 2 {
		recv, err := batch.SendWithCtx(t.Context(), conn)
		check.Require.NoError(t, err)
		for _, expected := range want {
			got, _, err := recv.Receive().Get[string]()
			check.Require.NoError(t, err)
			check.Require.Equal(t, expected, got)
		}
		check.Require.Zero(t, recv.Remaining())
	}
}

func TestHotCommandsSlot(t *testing.T) {
	const key = "{items}:1"
	for _, tc := range []struct {
		cmd  PipeCmd
		want int
	}{
		{Cmd.Get(""), Slot("")},
		{Cmd.Set(key, nil).XX().PXAT(123), Slot(key)},
		{Cmd.MGet(key, "{items}:2"), Slot(key)},
		{Cmd.MGet(), -1},
		{Cmd.HMGet(key, "a", "b"), Slot(key)},
		{Tx.Watch(key), Slot(key)},
		{Cmd.BitOp("NOT", key, "{items}:2"), Slot(key)},
		{Cmd.BitOp("AND", key), -1},
		{Cmd.LMPop("RIGHT", key), Slot(key)},
		{Cmd.LMPop("LEFT"), -1},
		{Cmd.TSNRange([]string{key}, "-", "+"), Slot(key)},
		{Cmd.TSNRevRange(nil, "-", "+"), -1},
		{Cmd.TSQueryIndex("type=item"), -1},
		{Cmd.TSQueryLabels("LABELS", "FILTER", "type=item"), -1},
		{Cmd.FTInfo("idx"), -1},
		{Script.Lua("return KEYS[1]").Eval(key), Slot(key)},
		{Script.Lua("return KEYS[1]").EvalSHA(key), Slot(key)},
		{Script.Lua("return 1").Load(), -1},
		{Script.Func("myfn").Call(key), Slot(key)},
		{Script.Func("myfn").CallRO(key), Slot(key)},
		{Cmd.MSetEx(key, 1), Slot(key)},
	} {
		q := tc.cmd.rawCmd()
		check.Require.Equal(t, tc.want, q.slot(), q.cmd)
	}
}

func TestHotCommandsMutableClient(t *testing.T) {
	sub := []byte("GETNAME")
	cmd := Cmd.Raw("cLiEnT", sub)
	pool := hotPool(t, "+OK\r\n")
	for _, name := range []string{"GETNAME", "SETNAME", "GETNAME"} {
		copy(sub, name)
		result := cmd.Exec(pool)
		if name == "SETNAME" {
			check.Require.ErrorIs(t, result.Err(), _ErrNeedsConn)
		} else {
			check.Require.NoError(t, result.Err())
		}
	}
}

type _SendRecorder struct {
	Conn
	cmd  string
	args []any
}

func (c *_SendRecorder) Send(cmd string, args ...any) error {
	c.cmd, c.args = cmd, args
	return nil
}

func TestHotCommandsWrappedSend(t *testing.T) {
	var recorder _SendRecorder
	for _, tc := range []struct {
		cmd  PipeCmd
		name string
		args []any
	}{
		{Cmd.Get(""), "GET", []any{""}},
		{Cmd.Set("", nil).NX().Get().PX(500), "SET", []any{"", nil, "NX", "GET", "PX", int64(500)}},
		{Cmd.MGet("a", "b"), "MGET", []any{"a", "b"}},
		{Cmd.HTTL("k", "f"), "HTTL", []any{"k", "FIELDS", 1, "f"}},
		{Cmd.LMPop("LEFT", "a", "b").Count(3), "LMPOP", []any{2, "a", "b", "LEFT", "COUNT", int64(3)}},
	} {
		check.Require.NoError(t, tc.cmd.rawCmd().Send(&recorder))
		check.Require.Equal(t, tc.name, recorder.cmd)
		check.Require.Equal(t, tc.args, recorder.args)
	}
}

func TestExpiryOverflow(t *testing.T) {
	const (
		minSeconds = math.MinInt64 / 1000
		maxSeconds = math.MaxInt64 / 1000
	)
	var wire strings.Builder
	pool := newDialPool("", WithProtocol(RESP2), dialTestConn("", &wire))
	defer pool.Close()

	set := Cmd.Set("k", "v").EX(maxSeconds + 1).NX()
	getex := Cmd.GetEx("k").EXAT(maxSeconds + 1)
	mset := Cmd.MSetEx("k", "v").EXAT(minSeconds - 1)
	hget := Cmd.HGetEx("h", "f").EX(math.MinInt64)
	hset := Cmd.HSetEx("h", "f", "v").EXAT(math.MaxInt64)

	res := set.Exec(pool)
	_, _, err := res.Get[string]()
	check.Require.ErrorIs(t, err, strconv.ErrRange)
	_, _, err = getex.Exec(pool).Get[string]()
	check.Require.ErrorIs(t, err, strconv.ErrRange)
	fields := hget.ExecWithCtx(t.Context(), pool)
	_, _, err = fields.MGet[string]()
	check.Require.ErrorIs(t, err, strconv.ErrRange)
	check.Require.Zero(t, pool.ActiveCount())

	conn, err := pool.GetConn()
	check.Require.NoError(t, err)
	defer conn.Close()
	check.Require.ErrorIs(t, hset.rawCmd().Send(conn), strconv.ErrRange)
	recv, err := Pipe.Batch(Cmd.Ping(), mset).Send(conn)
	check.Require.Nil(t, recv)
	check.Require.ErrorIs(t, err, strconv.ErrRange)
	check.Require.ErrorContains(t, err, "pipe command 2 (MSETEX)")
	check.Require.NoError(t, conn.Flush())
	check.Require.Zero(t, wire.Len())

	// A later expiration replaces the invalid option on the new builder.
	var recorder _SendRecorder
	check.Require.NoError(t, set.EX(maxSeconds).rawCmd().Send(&recorder))
	check.Require.Equal(t, []any{"k", "v", "NX", "EX", int64(maxSeconds)}, recorder.args)
	check.Require.NoError(t, mset.EXAT(minSeconds).rawCmd().Send(&recorder))
	check.Require.Equal(t, []any{1, "k", "v", "EXAT", int64(minSeconds)}, recorder.args)
	check.Require.NoError(t, getex.Persist().rawCmd().Send(&recorder))
	check.Require.NoError(t, hget.Persist().rawCmd().Send(&recorder))
	check.Require.NoError(t, hset.KeepTTL().rawCmd().Send(&recorder))
	check.Require.ErrorIs(t, set.rawCmd().Send(&recorder), strconv.ErrRange)
}

// _HotReply supplies one short reply per read so benchmarks exercise the real
// encoder, connection pool and RESP parser without network latency.
type _HotReply string

func (r _HotReply) Read(p []byte) (int, error) {
	if len(p) < len(r) {
		return 0, io.ErrShortBuffer
	}
	return copy(p, r), nil
}

func hotPool(t testing.TB, reply string) *Pool {
	t.Helper()
	p, err := DialPool("", WithProtocol(RESP2), WithDialFunc(func(context.Context, string, string) (net.Conn, error) {
		return &_TestConn{Reader: _HotReply(reply), Writer: io.Discard}, nil
	}))
	check.Require.NoError(t, err)
	t.Cleanup(func() { check.Require.NoError(t, p.Close()) })
	return p
}

func hotKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(i)
	}
	return keys
}

func TestHotCommandsNoRequestAllocs(t *testing.T) {
	getPool, setPool := hotPool(t, "$-1\r\n"), hotPool(t, "+OK\r\n")
	key := strings.Repeat("k", 12)
	set := Cmd.Set(key, strings.Repeat("v", 64)).NX().PX(10000)
	// Both replies are cached scalars. A new allocation here belongs to
	// construction or execution and cannot be attributed to the reply.
	allocs := testing.AllocsPerRun(200, func() {
		getResult := Cmd.Get(key).Exec(getPool)
		if _, _, err := getResult.Take[string](); err != nil {
			t.Fatal(err)
		}
		setResult := set.Exec(setPool)
		if _, _, err := setResult.Take[string](); err != nil {
			t.Fatal(err)
		}
	})
	check.Require.Zero(t, allocs)
}

func TestHotCommandsKeyAllocs(t *testing.T) {
	// EXISTS has a fixed-size reply, so any growth comes from the request.
	pool := hotPool(t, ":1\r\n")
	keys := hotKeys(64)
	allocs := func(keys []string) float64 {
		return testing.AllocsPerRun(200, func() {
			res := Cmd.Exists(keys...).Exec(pool)
			if _, _, err := res.Get[int64](); err != nil {
				t.Fatal(err)
			}
		})
	}
	if one, many := allocs(keys[:1]), allocs(keys); many > one+1 {
		t.Fatalf("EXISTS allocations grew from %.0f to %.0f for %d keys", one, many, len(keys))
	}
}

func BenchmarkPipeBuild(b *testing.B) {
	key, value := strings.Repeat("k", 12), strings.Repeat("v", 64)
	b.Run("Get4", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			Pipe.Batch(Cmd.Get(key), Cmd.Get(key), Cmd.Get(key), Cmd.Get(key))
		}
	})
	b.Run("Set4", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			Pipe.Batch(Cmd.Set(key, value), Cmd.Set(key, value), Cmd.Set(key, value), Cmd.Set(key, value))
		}
	})
}

func BenchmarkHotCommands(b *testing.B) {
	key, value := strings.Repeat("k", 12), strings.Repeat("v", 64)
	payload := []byte(value)
	const miss = "$-1\r\n"
	const status = "+OK\r\n"
	hit := "$64\r\n" + value + "\r\n"
	one := func(name, reply string, exec func(Executor) OneRes) {
		b.Run(name, func(b *testing.B) {
			pool := hotPool(b, reply)
			b.ReportAllocs()
			for b.Loop() {
				res := exec(pool)
				if _, _, err := res.Take[string](); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	get := func(ex Executor) OneRes { return Cmd.Get(key).Exec(ex) }
	one("GetMiss", miss, get)
	one("GetTake", hit, get)
	one("GetPrebuilt", hit, Cmd.Get(key).Exec)
	one("Set", status, func(ex Executor) OneRes { return Cmd.Set(key, value).Exec(ex) })
	one("SetBytes", status, func(ex Executor) OneRes { return Cmd.Set(key, payload).Exec(ex) })
	one("SetNXPX", status, func(ex Executor) OneRes { return Cmd.Set(key, value).NX().PX(10_000).Exec(ex) })
	one("SetPrebuilt", status, Cmd.Set(key, value).Exec)
	b.Run("GetCopy", func(b *testing.B) {
		pool := hotPool(b, hit)
		b.ReportAllocs()
		for b.Loop() {
			res := Cmd.Get(key).Exec(pool)
			if _, _, err := res.Get[string](); err != nil {
				b.Fatal(err)
			}
		}
	})
	keys := hotKeys(32)
	multi := func(name string, exec func(Executor) MGetRes) {
		b.Run(name, func(b *testing.B) {
			pool := hotPool(b, "*32\r\n"+strings.Repeat("$2\r\n42\r\n", 32))
			b.ReportAllocs()
			for b.Loop() {
				res := exec(pool)
				if _, _, err := res.MGet[int64](); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	multi("MGet32", func(ex Executor) MGetRes { return Cmd.MGet(keys...).Exec(ex) })
	multi("MGet32Prebuilt", Cmd.MGet(keys...).Exec)
}
