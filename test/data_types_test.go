package test

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
)

func TestIsNilErr(t *testing.T) {
	check.Require.True(t, redix.IsNilErr(redix.ErrNil))
	check.Require.True(t, redix.IsNilErr(fmt.Errorf("decode: %w", redix.ErrNil)))
	check.Require.False(t, redix.IsNilErr(nil))
	check.Require.False(t, redix.IsNilErr(strconv.ErrSyntax))
}

// TestDataTypes runs against a local Redis or Valkey instance.
func TestDataTypes(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			testDataTypes(t, protocol)
		})
	}
}

func testDataTypes(t *testing.T, protocol redix.Protocol) {
	pool := integrationPool(t, protocol)

	t.Run("concurrent queries", func(t *testing.T) {
		for i := range 8 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				conn := getConn(pool)
				t.Cleanup(conn.Close)
				echoRes := redix.Cmd.Raw("ECHO", i).Exec(conn)
				value, present, err := echoRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.Equal(t, int64(i), value)
			})
		}
	})
	stats := pool.Stats()
	check.Require.True(t, stats.IdleCount > 0, "expected a positive value")
	check.Require.Equal(t, stats.IdleCount, stats.ActiveCount)

	conn := getConn(pool)
	t.Cleanup(conn.Close)

	prefix := integrationKey("types") + ":"
	keys := make([]any, 0, 7)
	t.Cleanup(func() {
		if len(keys) == 0 {
			return
		}
		delRes := redix.Cmd.Raw("DEL", keys...).Exec(conn)
		check.Require.NoError(t, delRes.Err())
		existsRes := redix.Cmd.Raw("EXISTS", keys...).Exec(conn)
		remaining, present, err := existsRes.Get[int64]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Zero(t, remaining)
	})
	keyFor := func(kind string) string {
		key := prefix + kind
		keys = append(keys, key)
		return key
	}

	t.Run("string", func(t *testing.T) {
		key := keyFor("string")
		conn, err := pool.GetConnWithCtx(t.Context())
		check.Require.NoError(t, err)
		defer conn.Close()
		setRes := redix.Cmd.Set(key, "hello").NX().PX(10_000).Exec(conn)
		status, present, err := setRes.Get[string]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Equal(t, "OK", status)

		setRes2 := redix.Cmd.Set(key, "skip").NX().Exec(conn)
		status, present, err = setRes2.Get[string]()
		check.Require.NoError(t, err)
		check.Require.False(t, present)
		check.Require.Equal(t, 0, len(status))

		mGetRes := redix.Cmd.MGet(key, prefix+"missing").Exec(conn)
		values, found, err := mGetRes.MGet[string]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, []string{"hello", ""}, values)
		check.Require.Equal(t, []bool{true, false}, found)

		getRes := redix.Cmd.Get(key).Exec(conn)
		value, present, err := getRes.Get[string]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Equal(t, "hello", value)

		const want int64 = 1 << 62
		setRes3 := redix.Cmd.Raw("SET", key, want).Exec(conn)
		err = setRes3.Err()
		check.Require.NoError(t, err)

		getRes2 := redix.Cmd.Raw("GET", key).Exec(conn)
		number, present, err := getRes2.Get[int64]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.Equal(t, want, number)
	})

	t.Run("hash", func(t *testing.T) {
		key := keyFor("hash")
		hSetRes := redix.Cmd.HSet(key, "name", "Ada", "role", "admin").Exec(conn)
		added, present, err := hSetRes.Get[int64]()
		check.Require.NoError(t, err)
		check.Require.True(t, present)
		check.Require.EqualValues(t, 2, added)

		cmd := redix.Cmd.HGetAll(key)
		cmdRes := cmd.Exec(conn)
		fields, err := cmdRes.GetMap[string, string]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, map[string]string{"name": "Ada", "role": "admin"}, fields)
		cmdRes2 := cmd.Exec(conn)
		pairs, err := cmdRes2.MGetT2[string, string]()
		check.Require.NoError(t, err)
		check.Require.ElementsMatch(t, []redix.T2[redix.T2[string, string], [2]bool]{
			{V0: redix.T2[string, string]{V0: "name", V1: "Ada"}, V1: [2]bool{true, true}},
			{V0: redix.T2[string, string]{V0: "role", V1: "admin"}, V1: [2]bool{true, true}},
		}, pairs)

		numericKey := keyFor("hash:int64")
		hsetRes := redix.Cmd.Raw("HSET", numericKey, "balance", int64(-42), "visits", int64(0)).Exec(conn)
		err = hsetRes.Err()
		check.Require.NoError(t, err)

		hGetAllRes := redix.Cmd.HGetAll(numericKey).Exec(conn)
		numbers, err := hGetAllRes.GetMap[string, int64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, map[string]int64{"balance": -42, "visits": 0}, numbers)
	})

	t.Run("set", func(t *testing.T) {
		key := keyFor("set")
		saddRes := redix.Cmd.Raw("SADD", key, "12", "-7", "12").Exec(conn)
		check.Require.NoError(t, saddRes.Err())

		smembersRes := redix.Cmd.Raw("SMEMBERS", key).Exec(conn)
		members, present, err := smembersRes.MGet[string]()
		check.Require.NoError(t, err)
		check.Require.ElementsMatch(t, []string{"12", "-7"}, members)
		check.Require.Equal(t, []bool{true, true}, present)

		smembersRes2 := redix.Cmd.Raw("SMEMBERS", key).Exec(conn)
		numbers, present, err := smembersRes2.MGet[int64]()
		check.Require.NoError(t, err)
		check.Require.ElementsMatch(t, []int64{12, -7}, numbers)
		check.Require.Equal(t, []bool{true, true}, present)
	})

	t.Run("zset", func(t *testing.T) {
		key := keyFor("zset")
		zaddRes := redix.Cmd.Raw("ZADD", key, 2.5, "10", 1.25, "20").Exec(conn)
		check.Require.NoError(t, zaddRes.Err())

		zrangeRes := redix.Cmd.Raw("ZRANGE", key, 0, -1).Exec(conn)
		members, present, err := zrangeRes.MGet[string]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, []string{"20", "10"}, members)
		check.Require.Equal(t, []bool{true, true}, present)

		cmd := redix.Cmd.ZRange(key, 0, -1).WithScores()
		cmdRes := cmd.Exec(conn)
		byMember, err := cmdRes.GetMap[string, float64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, map[string]float64{"20": 1.25, "10": 2.5}, byMember)

		cmdRes2 := cmd.Exec(conn)
		scores, err := cmdRes2.MGetT2[int64, float64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, []redix.T2[redix.T2[int64, float64], [2]bool]{
			{V0: redix.T2[int64, float64]{V0: 20, V1: 1.25}, V1: [2]bool{true, true}},
			{V0: redix.T2[int64, float64]{V0: 10, V1: 2.5}, V1: [2]bool{true, true}},
		}, scores)

		zPopMinRes := redix.Cmd.ZPopMin(key).Exec(conn)
		popped, err := zPopMinRes.GetMap[string, float64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, map[string]float64{"20": 1.25}, popped)
	})

	t.Run("list", func(t *testing.T) {
		key := keyFor("list")
		rpushRes := redix.Cmd.Raw("RPUSH", key, "10", "0", "10").Exec(conn)
		check.Require.NoError(t, rpushRes.Err())

		lrangeRes := redix.Cmd.Raw("LRANGE", key, 0, -1).Exec(conn)
		items, present, err := lrangeRes.MGet[string]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, []string{"10", "0", "10"}, items)
		check.Require.Equal(t, []bool{true, true, true}, present)

		lrangeRes2 := redix.Cmd.Raw("LRANGE", key, 0, -1).Exec(conn)
		numbers, present, err := lrangeRes2.MGet[int64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, []int64{10, 0, 10}, numbers)
		check.Require.Equal(t, []bool{true, true, true}, present)
	})

	t.Run("geo", func(t *testing.T) {
		key := keyFor("geo")
		const palermoLng, palermoLat = 13.361389, 38.115556
		const cataniaLng, cataniaLat = 15.087269, 37.502669
		geoaddRes := redix.Cmd.Raw("GEOADD", key,
			palermoLng, palermoLat, "Palermo",
			cataniaLng, cataniaLat, "Catania",
		).Exec(conn)
		check.Require.NoError(t, geoaddRes.Err())

		geoPosRes := redix.Cmd.GeoPos(key, "Palermo", "missing").Exec(conn)
		positions, present, err := geoPosRes.MGet[redix.GeoPos]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, 2, len(positions))
		check.Require.Equal(t, []bool{true, false}, present)
		check.Require.InDelta(t, palermoLng, positions[0].Lng, 0.00001)
		check.Require.InDelta(t, palermoLat, positions[0].Lat, 0.00001)
		check.Require.Zero(t, positions[1])

		search := redix.Cmd.GeoSearch(key, "FROMMEMBER", "Palermo", "BYRADIUS", 200, "km", "ASC").WithDist()
		searchRes := search.Exec(conn)
		distances, err := searchRes.GetMap[string, float64]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, 2, len(distances))
		_, found := distances["Palermo"]
		check.Require.True(t, found, "expected a distance for Palermo in %v", distances)
		check.Require.InDelta(t, 166.2742, distances["Catania"], 0.01)

		searchRes2 := search.WithCoord().Exec(conn)
		results, err := searchRes2.MGetT3[string, float64, redix.GeoPos]()
		check.Require.NoError(t, err)
		check.Require.Equal(t, 2, len(results))
		want := []struct {
			member     string
			distanceKM float64
			lng, lat   float64
		}{
			{"Palermo", 0, palermoLng, palermoLat},
			{"Catania", 166.2742, cataniaLng, cataniaLat},
		}
		for i, result := range results {
			row, present := result.D()
			member, distanceKM, pos := row.D()
			check.Require.Equal(t, [3]bool{true, true, true}, present)
			check.Require.Equal(t, want[i].member, member)
			check.Require.InDelta(t, want[i].distanceKM, distanceKM, 0.01)
			check.Require.InDelta(t, want[i].lng, pos.Lng, 0.00001)
			check.Require.InDelta(t, want[i].lat, pos.Lat, 0.00001)
		}
	})
}
