package test

import (
	"strconv"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

func TestCmdExamples(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetConnWithCtx(t.Context())
			check.Require.NoError(t, err)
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
				check.Require.NoError(t, err)
				existsRes := redix.Cmd.Exists(keys...).Exec(cleanup)
				remaining, present, err := existsRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.Zero(t, remaining)
			})

			t.Run("cache a value", func(t *testing.T) {
				key := keyFor("profile:name")
				setRes := redix.Cmd.Set(key, "Ada").NX().PX(60_000).Exec(conn)
				status, written, err := setRes.Get[string]()
				check.Require.NoError(t, err)
				check.Require.True(t, written)
				check.Require.Equal(t, "OK", status)

				setRes2 := redix.Cmd.Set(key, "Grace").NX().Exec(conn)
				_, written, err = setRes2.Get[string]()
				check.Require.NoError(t, err)
				check.Require.False(t, written)

				getRes := redix.Cmd.Get(key).Exec(conn)
				data, found, err := getRes.Take[[]byte]()
				check.Require.NoError(t, err)
				check.Require.True(t, found)
				check.Require.Equal(t, []byte("Ada"), data)
				_, _, err = getRes.Get[string]()
				check.Require.ErrorIs(t, err, redix.ErrResultRead)

				mGetRes := redix.Cmd.MGet(key, keyFor("missing")).Exec(conn)
				names, present, err := mGetRes.MGet[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []string{"Ada", ""}, names)
				check.Require.Equal(t, []bool{true, false}, present)
			})

			t.Run("cache multiple values atomically", func(t *testing.T) {
				info := redix.Cmd.Raw("COMMAND", "INFO", "MSETEX").Exec(conn)
				_, supported, err := info.MGet[redix.Value]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, 1, len(supported))
				if !supported[0] {
					t.Skip("MSETEX requires Valkey 9.1+ or Redis 8.4+")
				}

				first, second, missing := keyFor("first"), keyFor("second"), keyFor("absent")
				result := redix.Cmd.MSetEx(first, "Ada", second, "Grace").NX().PX(60_000).ExecWithCtx(t.Context(), conn)
				written, present, err := result.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.EqualValues(t, 1, written)
				for _, key := range []string{first, second} {
					ttlResult := redix.Cmd.PTTL(key).Exec(conn)
					ttl, _, err := ttlResult.Get[int64]()
					check.Require.NoError(t, err)
					check.Require.True(t, ttl > 0, "expected a positive value")
				}

				conflict := redix.Cmd.MSetEx(first, "changed", missing, "new").NX().Exec(conn)
				written, _, err = conflict.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.Zero(t, written)

				invalid := redix.Cmd.MSetEx(missing, "new", "NX").Exec(conn)
				_, _, err = invalid.Get[int64]()
				check.Require.Error(t, err)

				values := redix.Cmd.MGet(first, second, missing).Exec(conn)
				got, found, err := values.MGet[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []string{"Ada", "Grace", ""}, got)
				check.Require.Equal(t, []bool{true, true, false}, found)
			})

			t.Run("update hash counters", func(t *testing.T) {
				key := keyFor("metrics")
				hSetRes := redix.Cmd.HSet(key, "visits", 2, "likes", 0).Exec(conn)
				added, _, err := hSetRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 2, added)

				hIncrByRes := redix.Cmd.HIncrBy(key, "visits", 3).Exec(conn)
				visits, present, err := hIncrByRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.EqualValues(t, 5, visits)

				hGetAllRes := redix.Cmd.HGetAll(key).Exec(conn)
				counters, err := hGetAllRes.GetMap[string, int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, map[string]int64{"visits": 5, "likes": 0}, counters)

				hstrlenRes := redix.Cmd.Raw("HSTRLEN", key, "visits").Exec(conn)
				size, present, err := hstrlenRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.EqualValues(t, 1, size)
			})

			t.Run("consume a queue", func(t *testing.T) {
				key := keyFor("jobs")
				rPushRes := redix.Cmd.RPush(key, "email", "index", "archive").Exec(conn)
				length, _, err := rPushRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 3, length)

				lPopRes := redix.Cmd.LPop(key).Exec(conn)
				job, present, err := lPopRes.Get[string]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.Equal(t, "email", job)

				lPopRes2 := redix.Cmd.LPop(key, 2).Exec(conn)
				jobs, found, err := lPopRes2.MGet[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []string{"index", "archive"}, jobs)
				check.Require.Equal(t, []bool{true, true}, found)
			})

			t.Run("check set membership", func(t *testing.T) {
				key := keyFor("roles")
				sAddRes := redix.Cmd.SAdd(key, "admin", "editor", "admin").Exec(conn)
				added, _, err := sAddRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 2, added)

				smIsMemberRes := redix.Cmd.SMIsMember(key, "admin", "viewer").Exec(conn)
				members, present, err := smIsMemberRes.MGet[bool]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []bool{true, false}, members)
				check.Require.Equal(t, []bool{true, true}, present)
			})

			t.Run("read a leaderboard", func(t *testing.T) {
				key := keyFor("leaderboard")
				zAddRes := redix.Cmd.ZAdd(key, 9.5, "Ada", 12.25, "Grace").NX().Exec(conn)
				added, _, err := zAddRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 2, added)

				incremented := redix.Cmd.ZIncrBy(key, 1.5, "Ada").Exec(conn)
				score, present, err := incremented.Get[float64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.Equal(t, 11.0, score)

				cmd := redix.Cmd.ZRange(key, 0, 1, "REV").WithScores()
				cmdRes := cmd.Exec(conn)
				rows, err := cmdRes.MGetT2[string, float64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, 2, len(rows))
				check.Require.Equal(t, "Grace", rows[0].V0.V0)
				check.Require.Equal(t, 12.25, rows[0].V0.V1)
				check.Require.Equal(t, [2]bool{true, true}, rows[0].V1)
				check.Require.Equal(t, "Ada", rows[1].V0.V0)

				cmdRes2 := cmd.Exec(conn)
				byMember, err := cmdRes2.GetMap[string, float64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, map[string]float64{"Grace": 12.25, "Ada": 11}, byMember)

				scan := redix.Cmd.ZScan(key, 0).Exec(conn)
				page, flags, err := scan.GetT2[uint64, redix.Value]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, [2]bool{true, true}, flags)
				check.Require.Zero(t, page.V0)
				members, err := page.V1.MGetT2Flat[string, float64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, len(byMember), len(members))
				for _, member := range members {
					check.Require.Equal(t, [2]bool{true, true}, member.V1)
					check.Require.Equal(t, byMember[member.V0.V0], member.V0.V1)
				}
				scores, err := page.V1.GetMapFlat[string, float64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, byMember, scores)
			})
		})
	}
}
