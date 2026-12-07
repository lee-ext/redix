package test

import (
	"strconv"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/stretchr/testify/require"
)

func TestCmdExamples(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetConnWithCtx(t.Context())
			require.NoError(t, err)
			defer conn.Close()

			prefix := integrationKey("cmd-examples")
			var keys []string
			keyFor := func(name string) string {
				key := prefix + ":" + name
				keys = append(keys, key)
				return key
			}
			t.Cleanup(func() {
				cleanup := getConn(pool)
				defer cleanup.Close()
				delRes := redix.Cmd.Del(keys...).Exec(cleanup)
				_, _, err := delRes.Get[int64]()
				require.NoError(t, err)
				existsRes := redix.Cmd.Exists(keys...).Exec(cleanup)
				remaining, present, err := existsRes.Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.Zero(t, remaining)
			})

			t.Run("cache a value", func(t *testing.T) {
				key := keyFor("profile:name")
				setRes := redix.Cmd.Set(key, "Ada").NX().PX(60_000).Exec(conn)
				status, written, err := setRes.Get[string]()
				require.NoError(t, err)
				require.True(t, written)
				require.Equal(t, "OK", status)

				setRes2 := redix.Cmd.Set(key, "Grace").NX().Exec(conn)
				_, written, err = setRes2.Get[string]()
				require.NoError(t, err)
				require.False(t, written)

				mGetRes := redix.Cmd.MGet(key, keyFor("missing")).Exec(conn)
				names, present, err := mGetRes.MGet[string]()
				require.NoError(t, err)
				require.Equal(t, []string{"Ada", ""}, names)
				require.Equal(t, []bool{true, false}, present)
			})

			t.Run("cache multiple values atomically", func(t *testing.T) {
				info := redix.Cmd.Raw("COMMAND", "INFO", "MSETEX").Exec(conn)
				_, supported, err := info.MGet[redix.Value]()
				require.NoError(t, err)
				require.Len(t, supported, 1)
				if !supported[0] {
					t.Skip("MSETEX requires Valkey 9.1+ or Redis 8.4+")
				}

				first, second, missing := keyFor("first"), keyFor("second"), keyFor("absent")
				result := redix.Cmd.MSetEx(first, "Ada", second, "Grace").NX().PX(60_000).ExecWithCtx(t.Context(), conn)
				written, present, err := result.Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.EqualValues(t, 1, written)
				for _, key := range []string{first, second} {
					ttlResult := redix.Cmd.PTTL(key).Exec(conn)
					ttl, _, err := ttlResult.Get[int64]()
					require.NoError(t, err)
					require.Positive(t, ttl)
				}

				conflict := redix.Cmd.MSetEx(first, "changed", missing, "new").NX().Exec(conn)
				written, _, err = conflict.Get[int64]()
				require.NoError(t, err)
				require.Zero(t, written)

				invalid := redix.Cmd.MSetEx(missing, "new", "NX").Exec(conn)
				_, _, err = invalid.Get[int64]()
				require.Error(t, err)

				values := redix.Cmd.MGet(first, second, missing).Exec(conn)
				got, found, err := values.MGet[string]()
				require.NoError(t, err)
				require.Equal(t, []string{"Ada", "Grace", ""}, got)
				require.Equal(t, []bool{true, true, false}, found)
			})

			t.Run("update hash counters", func(t *testing.T) {
				key := keyFor("metrics")
				hSetRes := redix.Cmd.HSet(key, "visits", 2, "likes", 0).Exec(conn)
				added, _, err := hSetRes.Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 2, added)

				hIncrByRes := redix.Cmd.HIncrBy(key, "visits", 3).Exec(conn)
				visits, present, err := hIncrByRes.Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.EqualValues(t, 5, visits)

				hGetAllRes := redix.Cmd.HGetAll(key).Exec(conn)
				counters, err := hGetAllRes.GetMap[string, int64]()
				require.NoError(t, err)
				require.Equal(t, map[string]int64{"visits": 5, "likes": 0}, counters)

				hstrlenRes := redix.Cmd.Raw("HSTRLEN", key, "visits").Exec(conn)
				size, present, err := hstrlenRes.Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.EqualValues(t, 1, size)
			})

			t.Run("consume a queue", func(t *testing.T) {
				key := keyFor("jobs")
				rPushRes := redix.Cmd.RPush(key, "email", "index", "archive").Exec(conn)
				length, _, err := rPushRes.Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 3, length)

				lPopRes := redix.Cmd.LPop(key).Exec(conn)
				job, present, err := lPopRes.Get[string]()
				require.NoError(t, err)
				require.True(t, present)
				require.Equal(t, "email", job)

				lPopRes2 := redix.Cmd.LPop(key, 2).Exec(conn)
				jobs, found, err := lPopRes2.MGet[string]()
				require.NoError(t, err)
				require.Equal(t, []string{"index", "archive"}, jobs)
				require.Equal(t, []bool{true, true}, found)
			})

			t.Run("check set membership", func(t *testing.T) {
				key := keyFor("roles")
				sAddRes := redix.Cmd.SAdd(key, "admin", "editor", "admin").Exec(conn)
				added, _, err := sAddRes.Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 2, added)

				smIsMemberRes := redix.Cmd.SMIsMember(key, "admin", "viewer").Exec(conn)
				members, present, err := smIsMemberRes.MGet[bool]()
				require.NoError(t, err)
				require.Equal(t, []bool{true, false}, members)
				require.Equal(t, []bool{true, true}, present)
			})

			t.Run("read a leaderboard", func(t *testing.T) {
				key := keyFor("leaderboard")
				zAddRes := redix.Cmd.ZAdd(key, 9.5, "Ada", 12.25, "Grace").Exec(conn)
				added, _, err := zAddRes.Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 2, added)

				incremented := redix.Cmd.ZIncrBy(key, 1.5, "Ada").Exec(conn)
				score, present, err := incremented.Get[float64]()
				require.NoError(t, err)
				require.True(t, present)
				require.Equal(t, 11.0, score)

				cmd := redix.Cmd.ZRange(key, 0, 1, "REV").WithScores()
				cmdRes := cmd.Exec(conn)
				rows, err := cmdRes.MGetT2[string, float64]()
				require.NoError(t, err)
				require.Len(t, rows, 2)
				require.Equal(t, "Grace", rows[0].V0.V0)
				require.Equal(t, 12.25, rows[0].V0.V1)
				require.Equal(t, [2]bool{true, true}, rows[0].V1)
				require.Equal(t, "Ada", rows[1].V0.V0)

				cmdRes2 := cmd.Exec(conn)
				byMember, err := cmdRes2.GetMap[string, float64]()
				require.NoError(t, err)
				require.Equal(t, map[string]float64{"Grace": 12.25, "Ada": 11}, byMember)
			})
		})
	}
}
