package test

import (
	"context"
	"maps"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/lee-ext/redix"
	"github.com/lee-ext/redix/test/check"
	"github.com/lee-ext/redix/test/fixture"
)

func mockConn(t *testing.T, addr string) redix.Conn {
	t.Helper()
	pool, err := redix.DialPool(addr, redix.WithProtocol(redix.RESP2), redix.WithReadTimeout(_IntegrationTimeout))
	check.Require.NoError(t, err)
	t.Cleanup(func() { check.Require.NoError(t, pool.Close()) })
	conn, err := pool.GetConn()
	check.Require.NoError(t, err)
	t.Cleanup(conn.CloseQuiet)
	return conn
}

func TestCommandBuilderWire(t *testing.T) {
	requests := make(chan []string, 8)
	server := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		requests <- append([]string{cmd}, args...)
		return "OK"
	})
	t.Cleanup(server.Close)
	conn := mockConn(t, server.Addr)

	checkCmd(t, conn, requests, redix.Cmd.Ping("ready").Exec, "PING", "ready")
	checkCmd(t, conn, requests, redix.Cmd.Info("server", "memory").Exec, "INFO", "server", "memory")
	checkCmd(t, conn, requests, redix.Cmd.DBSize().Exec, "DBSIZE")
	checkCmd(t, conn, requests, redix.Cmd.Del("a", "b").Exec, "DEL", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.Unlink("a", "b").Exec, "UNLINK", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.Exists("a", "b").Exec, "EXISTS", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.Touch("a", "b").Exec, "TOUCH", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.Type("a").Exec, "TYPE", "a")
	checkCmd(t, conn, requests, redix.Cmd.Expire("a", 9).Exec, "EXPIRE", "a", "9")
	checkCmd(t, conn, requests, redix.Cmd.PExpire("a", 90).Exec, "PEXPIRE", "a", "90")
	checkCmd(t, conn, requests, redix.Cmd.ExpireAt("a", 123).Exec, "EXPIREAT", "a", "123")
	checkCmd(t, conn, requests, redix.Cmd.PExpireAt("a", 123000).Exec, "PEXPIREAT", "a", "123000")
	checkCmd(t, conn, requests, redix.Cmd.TTL("a").Exec, "TTL", "a")
	checkCmd(t, conn, requests, redix.Cmd.PTTL("a").Exec, "PTTL", "a")
	checkCmd(t, conn, requests, redix.Cmd.Persist("a").Exec, "PERSIST", "a")
	checkCmd(t, conn, requests, redix.Cmd.Rename("a", "b").Exec, "RENAME", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.RenameNX("a", "b").Exec, "RENAMENX", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.Scan(42).Match("a*").Count(10).Type("hash").Exec, "SCAN", "42", "MATCH", "a*", "COUNT", "10", "TYPE", "hash")

	set := redix.Cmd.Set("a", "value")
	checkCmd(t, conn, requests, set.NX().PX(5000).Exec, "SET", "a", "value", "NX", "PX", "5000")
	checkCmd(t, conn, requests, set.EX(10).PX(5000).Exec, "SET", "a", "value", "PX", "5000")
	checkCmd(t, conn, requests, set.PX(5000).EX(10).Exec, "SET", "a", "value", "EX", "10")
	checkCmd(t, conn, requests, set.NX().XX().EX(1).KeepTTL().Get().Exec, "SET", "a", "value", "XX", "GET", "KEEPTTL")
	checkCmd(t, conn, requests, set.KeepTTL().EXAT(123).Exec, "SET", "a", "value", "EXAT", "123")
	checkCmd(t, conn, requests, set.EXAT(123).PXAT(123000).Exec, "SET", "a", "value", "PXAT", "123000")
	checkCmd(t, conn, requests, set.EX(5).Exec, "SET", "a", "value", "EX", "5")
	checkCmd(t, conn, requests, set.Exec, "SET", "a", "value")
	checkCmd(t, conn, requests, redix.Cmd.Get("a").Exec, "GET", "a")
	checkCmd(t, conn, requests, redix.Cmd.GetDel("a").Exec, "GETDEL", "a")
	getEx := redix.Cmd.GetEx("a")
	checkCmd(t, conn, requests, getEx.Persist().Exec, "GETEX", "a", "PERSIST")
	checkCmd(t, conn, requests, getEx.EX(10).PX(5000).Exec, "GETEX", "a", "PX", "5000")
	checkCmd(t, conn, requests, getEx.EXAT(123).Exec, "GETEX", "a", "EXAT", "123")
	checkCmd(t, conn, requests, getEx.PXAT(123000).Exec, "GETEX", "a", "PXAT", "123000")
	checkCmd(t, conn, requests, getEx.Exec, "GETEX", "a")
	keys := []string{"a", "b"}
	mget := redix.Cmd.MGet(keys...)
	keys[0] = "changed"
	checkCmd(t, conn, requests, mget.Exec, "MGET", "a", "b")
	pairs := []any{"a", "x", "b", "y"}
	mset := redix.Cmd.MSet(pairs...)
	msetnx := redix.Cmd.MSetNX(pairs...)
	msetex := redix.Cmd.MSetEx(pairs...)
	hset := redix.Cmd.HSet("h", pairs...)
	pairs[0] = "changed"
	checkCmd(t, conn, requests, mset.Exec, "MSET", "a", "x", "b", "y")
	checkCmd(t, conn, requests, msetnx.Exec, "MSETNX", "a", "x", "b", "y")
	checkCmd(t, conn, requests, msetex.NX().PX(5000).Exec, "MSETEX", "2", "a", "x", "b", "y", "NX", "PX", "5000")
	checkCmd(t, conn, requests, msetex.NX().XX().EX(1).KeepTTL().Exec, "MSETEX", "2", "a", "x", "b", "y", "XX", "KEEPTTL")
	checkCmd(t, conn, requests, msetex.EX(60).Exec, "MSETEX", "2", "a", "x", "b", "y", "EX", "60")
	checkCmd(t, conn, requests, msetex.PXAT(5000).EXAT(123).Exec, "MSETEX", "2", "a", "x", "b", "y", "EXAT", "123")
	checkCmd(t, conn, requests, msetex.PXAT(123000).Exec, "MSETEX", "2", "a", "x", "b", "y", "PXAT", "123000")
	checkCmd(t, conn, requests, msetex.Exec, "MSETEX", "2", "a", "x", "b", "y")
	checkCmd(t, conn, requests, redix.Cmd.Incr("a").Exec, "INCR", "a")
	checkCmd(t, conn, requests, redix.Cmd.IncrBy("a", 8).Exec, "INCRBY", "a", "8")
	checkCmd(t, conn, requests, redix.Cmd.IncrByFloat("a", 1.5).Exec, "INCRBYFLOAT", "a", "1.5")
	checkCmd(t, conn, requests, redix.Cmd.Decr("a").Exec, "DECR", "a")
	checkCmd(t, conn, requests, redix.Cmd.DecrBy("a", 3).Exec, "DECRBY", "a", "3")
	checkCmd(t, conn, requests, redix.Cmd.Append("a", "x").Exec, "APPEND", "a", "x")
	checkCmd(t, conn, requests, redix.Cmd.StrLen("a").Exec, "STRLEN", "a")
	checkCmd(t, conn, requests, redix.Cmd.GetRange("a", 1, -2).Exec, "GETRANGE", "a", "1", "-2")
	checkCmd(t, conn, requests, redix.Cmd.SetRange("a", 4, "x").Exec, "SETRANGE", "a", "4", "x")

	jsonSet := redix.Cmd.JSONSet("doc", "$", []byte(`{"price":18}`))
	checkCmd(t, conn, requests, jsonSet.NX().Exec, "JSON.SET", "doc", "$", `{"price":18}`, "NX")
	checkCmd(t, conn, requests, jsonSet.NX().XX().Exec, "JSON.SET", "doc", "$", `{"price":18}`, "XX")
	checkCmd(t, conn, requests, jsonSet.Exec, "JSON.SET", "doc", "$", `{"price":18}`)
	checkCmd(t, conn, requests, redix.Cmd.JSONGet("doc", "$.price", "$.name").Exec, "JSON.GET", "doc", "$.price", "$.name")
	checkCmd(t, conn, requests, redix.Cmd.JSONMGet("$.price", "doc1", "doc2").Exec, "JSON.MGET", "doc1", "doc2", "$.price")
	checkCmd(t, conn, requests, redix.Cmd.JSONDel("doc", "$.price").Exec, "JSON.DEL", "doc", "$.price")
	checkCmd(t, conn, requests, redix.Cmd.JSONMerge("doc", "$", map[string]int{"price": 20}).Exec, "JSON.MERGE", "doc", "$", `{"price":20}`)
	checkCmd(t, conn, requests, redix.Cmd.JSONNumIncrBy("doc", "$.price", 2.5).Exec, "JSON.NUMINCRBY", "doc", "$.price", "2.5")
	checkCmd(t, conn, requests, redix.Cmd.JSONArrAppend("doc", "$.tags", "go", 1).Exec, "JSON.ARRAPPEND", "doc", "$.tags", `"go"`, "1")
	checkCmd(t, conn, requests, redix.Cmd.JSONArrIndex("doc", "$.tags", "go", 0, 5).Exec, "JSON.ARRINDEX", "doc", "$.tags", `"go"`, "0", "5")
	checkCmd(t, conn, requests, redix.Cmd.JSONArrTrim("doc", "$.tags", 0, 9).Exec, "JSON.ARRTRIM", "doc", "$.tags", "0", "9")
	checkCmd(t, conn, requests, redix.Cmd.JSONStrAppend("doc", "$.name", " v2").Exec, "JSON.STRAPPEND", "doc", "$.name", `" v2"`)
	checkCmd(t, conn, requests, redix.Cmd.JSONToggle("doc", "$.active").Exec, "JSON.TOGGLE", "doc", "$.active")
	checkCmd(t, conn, requests, redix.Cmd.JSONObjLen("doc", "$").Exec, "JSON.OBJLEN", "doc", "$")
	checkCmd(t, conn, requests, redix.Cmd.BFReserve("filter", 0.01, 1000).Expansion(4).NonScaling().Exec, "BF.RESERVE", "filter", "0.01", "1000", "EXPANSION", "4", "NONSCALING")
	checkCmd(t, conn, requests, redix.Cmd.BFAdd("filter", "a").Exec, "BF.ADD", "filter", "a")
	checkCmd(t, conn, requests, redix.Cmd.BFExists("filter", "a").Exec, "BF.EXISTS", "filter", "a")
	checkCmd(t, conn, requests, redix.Cmd.BFMAdd("filter", "a", "b").Exec, "BF.MADD", "filter", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.BFMExists("filter", "a", "b").Exec, "BF.MEXISTS", "filter", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.BFInsert("filter", "a", "b").Capacity(1000).Error(0.01).NoCreate().Exec, "BF.INSERT", "filter", "CAPACITY", "1000", "ERROR", "0.01", "NOCREATE", "ITEMS", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.BFInfo("filter").Exec, "BF.INFO", "filter")
	checkCmd(t, conn, requests, redix.Cmd.BFInfo("filter", "ITEMS").Exec, "BF.INFO", "filter", "ITEMS")
	checkCmd(t, conn, requests, redix.Cmd.BFCard("filter").Exec, "BF.CARD", "filter")
	checkCmd(t, conn, requests, redix.Cmd.FTCreate("idx", "ON", "JSON", "SCHEMA", "$.price", "AS", "price", "NUMERIC").Exec,
		"FT.CREATE", "idx", "ON", "JSON", "SCHEMA", "$.price", "AS", "price", "NUMERIC")
	checkCmd(t, conn, requests, redix.Cmd.FTAlter("idx", "SCHEMA", "ADD", "$.tag", "AS", "tag", "TAG").Exec,
		"FT.ALTER", "idx", "SCHEMA", "ADD", "$.tag", "AS", "tag", "TAG")
	checkCmd(t, conn, requests, redix.Cmd.FTDropIndex("idx").Exec, "FT.DROPINDEX", "idx")
	checkCmd(t, conn, requests, redix.Cmd.FTDropIndex("idx", "DD").Exec, "FT.DROPINDEX", "idx", "DD")
	checkCmd(t, conn, requests, redix.Cmd.FTSearch("idx", "@price:[10 +inf]", "LIMIT", 0, 10).Exec,
		"FT.SEARCH", "idx", "@price:[10 +inf]", "LIMIT", "0", "10")
	checkCmd(t, conn, requests, redix.Cmd.FTAggregate("idx", "*", "GROUPBY", 1, "@tag", "REDUCE", "COUNT", 0, "AS", "n").Exec,
		"FT.AGGREGATE", "idx", "*", "GROUPBY", "1", "@tag", "REDUCE", "COUNT", "0", "AS", "n")
	checkCmd(t, conn, requests, redix.Cmd.FTInfo("idx").Exec, "FT.INFO", "idx")
	checkCmd(t, conn, requests, redix.Cmd.FTList().Exec, "FT._LIST")
	checkCmd(t, conn, requests, redix.Cmd.FTAliasAdd("live", "idx").Exec, "FT.ALIASADD", "live", "idx")
	checkCmd(t, conn, requests, redix.Cmd.FTAliasUpdate("live", "idx_v2").Exec, "FT.ALIASUPDATE", "live", "idx_v2")
	checkCmd(t, conn, requests, redix.Cmd.FTAliasDel("live").Exec, "FT.ALIASDEL", "live")

	checkCmd(t, conn, requests, hset.Exec, "HSET", "h", "a", "x", "b", "y")
	checkCmd(t, conn, requests, redix.Cmd.HSetNX("h", "a", "x").Exec, "HSETNX", "h", "a", "x")
	checkCmd(t, conn, requests, redix.Cmd.HGet("h", "a").Exec, "HGET", "h", "a")
	checkCmd(t, conn, requests, redix.Cmd.HMGet("h", "a", "b").Exec, "HMGET", "h", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.HGetAll("h").Exec, "HGETALL", "h")
	checkCmd(t, conn, requests, redix.Cmd.HDel("h", "a", "b").Exec, "HDEL", "h", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.HExists("h", "a").Exec, "HEXISTS", "h", "a")
	checkCmd(t, conn, requests, redix.Cmd.HLen("h").Exec, "HLEN", "h")
	checkCmd(t, conn, requests, redix.Cmd.HKeys("h").Exec, "HKEYS", "h")
	checkCmd(t, conn, requests, redix.Cmd.HVals("h").Exec, "HVALS", "h")
	checkCmd(t, conn, requests, redix.Cmd.HIncrBy("h", "a", -4).Exec, "HINCRBY", "h", "a", "-4")
	checkCmd(t, conn, requests, redix.Cmd.HIncrByFloat("h", "a", 0.25).Exec, "HINCRBYFLOAT", "h", "a", "0.25")
	checkCmd(t, conn, requests, redix.Cmd.HScan("h", 7).Count(10).NoValues().Exec, "HSCAN", "h", "7", "COUNT", "10", "NOVALUES")
	expire := redix.Cmd.HExpire("h", 60, "a", "b")
	checkCmd(t, conn, requests, expire.NX().Exec, "HEXPIRE", "h", "60", "NX", "FIELDS", "2", "a", "b")
	checkCmd(t, conn, requests, expire.Exec, "HEXPIRE", "h", "60", "FIELDS", "2", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.HPExpire("h", 4000, "a").XX().Exec, "HPEXPIRE", "h", "4000", "XX", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HExpireAt("h", 123, "a").GT().Exec, "HEXPIREAT", "h", "123", "GT", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HPExpireAt("h", 123000, "a").LT().Exec, "HPEXPIREAT", "h", "123000", "LT", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HTTL("h", "a", "b").Exec, "HTTL", "h", "FIELDS", "2", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.HPTTL("h", "a").Exec, "HPTTL", "h", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HExpireTime("h", "a").Exec, "HEXPIRETIME", "h", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HPExpireTime("h", "a").Exec, "HPEXPIRETIME", "h", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HPersist("h", "a").Exec, "HPERSIST", "h", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HGetEx("h", "a", "b").EX(60).Persist().Exec, "HGETEX", "h", "PERSIST", "FIELDS", "2", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.HGetEx("h", "a").Persist().EX(5).Exec, "HGETEX", "h", "EX", "5", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HGetEx("h", "a").EXAT(123).Exec, "HGETEX", "h", "EXAT", "123", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HGetEx("h", "a").EX(10).PX(2500).Exec, "HGETEX", "h", "PX", "2500", "FIELDS", "1", "a")
	checkCmd(t, conn, requests, redix.Cmd.HSetEx("h", "a", "x", "b", "y").FNX().EX(60).Exec,
		"HSETEX", "h", "FNX", "EX", "60", "FIELDS", "2", "a", "x", "b", "y")
	checkCmd(t, conn, requests, redix.Cmd.HSetEx("h", "a", "x").PX(500).EXAT(123).Exec, "HSETEX", "h", "EXAT", "123", "FIELDS", "1", "a", "x")
	checkCmd(t, conn, requests, redix.Cmd.HSetEx("h", "a", "x").FXX().EX(10).KeepTTL().Exec, "HSETEX", "h", "FXX", "KEEPTTL", "FIELDS", "1", "a", "x")

	checkCmd(t, conn, requests, redix.Cmd.GetBit("bits", 3).Exec, "GETBIT", "bits", "3")
	checkCmd(t, conn, requests, redix.Cmd.SetBit("bits", 3, 1).Exec, "SETBIT", "bits", "3", "1")
	checkCmd(t, conn, requests, redix.Cmd.BitCount("bits").Range(1, -1).Bit().Exec, "BITCOUNT", "bits", "1", "-1", "BIT")
	checkCmd(t, conn, requests, redix.Cmd.BitPos("bits", 0).Range(1, 7).Bit().Exec, "BITPOS", "bits", "0", "1", "7", "BIT")
	checkCmd(t, conn, requests, redix.Cmd.BitPos("bits", 1).Start(2).Exec, "BITPOS", "bits", "1", "2")
	checkCmd(t, conn, requests, redix.Cmd.BitOp("XOR", "out", "a", "b").Exec, "BITOP", "XOR", "out", "a", "b")
	bitfield := redix.Cmd.BitField("bits").Set("u8", 0, 255)
	checkCmd(t, conn, requests, bitfield.Overflow("FAIL").IncrBy("u8", 0, 1).Get("i8", "#1").Exec,
		"BITFIELD", "bits", "SET", "u8", "0", "255", "OVERFLOW", "FAIL", "INCRBY", "u8", "0", "1", "GET", "i8", "#1")
	checkCmd(t, conn, requests, bitfield.Get("u8", 0).Exec, "BITFIELD", "bits", "SET", "u8", "0", "255", "GET", "u8", "0")
	checkCmd(t, conn, requests, redix.Cmd.BitFieldRO("bits").Get("u8", 0).Get("i8", "#1").Exec,
		"BITFIELD_RO", "bits", "GET", "u8", "0", "GET", "i8", "#1")

	checkCmd(t, conn, requests, redix.Cmd.PFAdd("hll", "a", "b").Exec, "PFADD", "hll", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.PFCount("a", "b").Exec, "PFCOUNT", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.PFMerge("out", "a", "b").Exec, "PFMERGE", "out", "a", "b")

	checkCmd(t, conn, requests, redix.Cmd.LPush("l", "a", "b").Exec, "LPUSH", "l", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.RPush("l", "a", "b").Exec, "RPUSH", "l", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.LPop("l").Exec, "LPOP", "l")
	checkCmd(t, conn, requests, redix.Cmd.RPop("l", 2).Exec, "RPOP", "l", "2")
	checkCmd(t, conn, requests, redix.Cmd.BLPop(250*time.Millisecond, "l", "m").Exec, "BLPOP", "l", "m", "0.25")
	checkCmd(t, conn, requests, redix.Cmd.BRPop(0, "l", "m").Exec, "BRPOP", "l", "m", "0")
	lmpop := redix.Cmd.LMPop("LEFT", "l", "m")
	checkCmd(t, conn, requests, lmpop.Count(3).Exec, "LMPOP", "2", "l", "m", "LEFT", "COUNT", "3")
	checkCmd(t, conn, requests, lmpop.Exec, "LMPOP", "2", "l", "m", "LEFT")
	checkCmd(t, conn, requests, redix.Cmd.LRange("l", 0, -1).Exec, "LRANGE", "l", "0", "-1")
	checkCmd(t, conn, requests, redix.Cmd.LLen("l").Exec, "LLEN", "l")
	checkCmd(t, conn, requests, redix.Cmd.LIndex("l", -1).Exec, "LINDEX", "l", "-1")
	checkCmd(t, conn, requests, redix.Cmd.LInsert("l", "BEFORE", "pivot", "value").Exec, "LINSERT", "l", "BEFORE", "pivot", "value")
	lpos := redix.Cmd.LPos("l", "value")
	checkCmd(t, conn, requests, lpos.Rank(-1).Count(0).MaxLen(4).Exec, "LPOS", "l", "value", "RANK", "-1", "COUNT", "0", "MAXLEN", "4")
	checkCmd(t, conn, requests, lpos.Exec, "LPOS", "l", "value")
	checkCmd(t, conn, requests, redix.Cmd.LSet("l", 2, "x").Exec, "LSET", "l", "2", "x")
	checkCmd(t, conn, requests, redix.Cmd.LRem("l", -2, "x").Exec, "LREM", "l", "-2", "x")
	checkCmd(t, conn, requests, redix.Cmd.LTrim("l", 0, 1).Exec, "LTRIM", "l", "0", "1")
	checkCmd(t, conn, requests, redix.Cmd.LMove("l", "m", "RIGHT", "LEFT").Exec, "LMOVE", "l", "m", "RIGHT", "LEFT")
	checkCmd(t, conn, requests, redix.Cmd.BLMove("l", "m", "RIGHT", "LEFT", 125*time.Millisecond).Exec,
		"BLMOVE", "l", "m", "RIGHT", "LEFT", "0.125")

	checkCmd(t, conn, requests, redix.Cmd.SAdd("s", "a", "b").Exec, "SADD", "s", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.SRem("s", "a", "b").Exec, "SREM", "s", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.SIsMember("s", "a").Exec, "SISMEMBER", "s", "a")
	checkCmd(t, conn, requests, redix.Cmd.SMIsMember("s", "a", "b").Exec, "SMISMEMBER", "s", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.SMembers("s").Exec, "SMEMBERS", "s")
	checkCmd(t, conn, requests, redix.Cmd.SCard("s").Exec, "SCARD", "s")
	checkCmd(t, conn, requests, redix.Cmd.SPop("s", 2).Exec, "SPOP", "s", "2")
	checkCmd(t, conn, requests, redix.Cmd.SRandMember("s", -2).Exec, "SRANDMEMBER", "s", "-2")
	checkCmd(t, conn, requests, redix.Cmd.SMove("s", "t", "a").Exec, "SMOVE", "s", "t", "a")
	checkCmd(t, conn, requests, redix.Cmd.SDiff("s", "t").Exec, "SDIFF", "s", "t")
	checkCmd(t, conn, requests, redix.Cmd.SInter("s", "t").Exec, "SINTER", "s", "t")
	checkCmd(t, conn, requests, redix.Cmd.SUnion("s", "t").Exec, "SUNION", "s", "t")
	checkCmd(t, conn, requests, redix.Cmd.SScan("s", 9).Match("a*").Exec, "SSCAN", "s", "9", "MATCH", "a*")

	checkCmd(t, conn, requests, redix.Cmd.ZAdd("z", "NX", 1.5, "a", 2, "b").Exec, "ZADD", "z", "NX", "1.5", "a", "2", "b")
	zadd := redix.Cmd.ZAdd("z", 1.5, "a")
	checkCmd(t, conn, requests, zadd.NX().CH().Exec, "ZADD", "z", "NX", "CH", "1.5", "a")
	checkCmd(t, conn, requests, zadd.XX().GT().Exec, "ZADD", "z", "XX", "GT", "1.5", "a")
	checkCmd(t, conn, requests, zadd.LT().Incr().Exec, "ZADD", "z", "LT", "INCR", "1.5", "a")
	checkCmd(t, conn, requests, zadd.Exec, "ZADD", "z", "1.5", "a")
	checkCmd(t, conn, requests, redix.Cmd.ZRem("z", "a", "b").Exec, "ZREM", "z", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.ZScore("z", "a").Exec, "ZSCORE", "z", "a")
	checkCmd(t, conn, requests, redix.Cmd.ZMScore("z", "a", "b").Exec, "ZMSCORE", "z", "a", "b")
	zrange := redix.Cmd.ZRange("z", "(1", "+inf").ByScore().Limit(0, 4)
	checkCmd(t, conn, requests, zrange.WithScores().Exec, "ZRANGE", "z", "(1", "+inf", "BYSCORE", "LIMIT", "0", "4", "WITHSCORES")
	checkCmd(t, conn, requests, zrange.Rev().Exec, "ZRANGE", "z", "(1", "+inf", "BYSCORE", "REV", "LIMIT", "0", "4")
	checkCmd(t, conn, requests, zrange.Exec, "ZRANGE", "z", "(1", "+inf", "BYSCORE", "LIMIT", "0", "4")
	checkCmd(t, conn, requests, redix.Cmd.ZRank("z", "a").Exec, "ZRANK", "z", "a")
	checkCmd(t, conn, requests, redix.Cmd.ZRevRank("z", "a").Exec, "ZREVRANK", "z", "a")
	checkCmd(t, conn, requests, redix.Cmd.ZCard("z").Exec, "ZCARD", "z")
	checkCmd(t, conn, requests, redix.Cmd.ZCount("z", "-inf", "(4").Exec, "ZCOUNT", "z", "-inf", "(4")
	checkCmd(t, conn, requests, redix.Cmd.ZIncrBy("z", 1.5, "a").Exec, "ZINCRBY", "z", "1.5", "a")
	checkCmd(t, conn, requests, redix.Cmd.ZAdd("z", "INCR", 1.5, "a").Exec, "ZADD", "z", "INCR", "1.5", "a")
	checkCmd(t, conn, requests, redix.Cmd.ZPopMin("z", 2).Exec, "ZPOPMIN", "z", "2")
	checkCmd(t, conn, requests, redix.Cmd.ZPopMax("z").Exec, "ZPOPMAX", "z")
	checkCmd(t, conn, requests, redix.Cmd.ZRemRangeByRank("z", 0, -2).Exec, "ZREMRANGEBYRANK", "z", "0", "-2")
	checkCmd(t, conn, requests, redix.Cmd.ZRemRangeByScore("z", "-inf", 5).Exec, "ZREMRANGEBYSCORE", "z", "-inf", "5")
	checkCmd(t, conn, requests, redix.Cmd.ZScan("z", 7).Count(10).Exec, "ZSCAN", "z", "7", "COUNT", "10")

	checkCmd(t, conn, requests, redix.Cmd.GeoAdd("geo", "CH", 13.5, 38.5, "a").Exec, "GEOADD", "geo", "CH", "13.5", "38.5", "a")
	geoAdd := redix.Cmd.GeoAdd("geo", 13.5, 38.5, "a")
	checkCmd(t, conn, requests, geoAdd.NX().CH().Exec, "GEOADD", "geo", "NX", "CH", "13.5", "38.5", "a")
	checkCmd(t, conn, requests, geoAdd.XX().Exec, "GEOADD", "geo", "XX", "13.5", "38.5", "a")
	checkCmd(t, conn, requests, redix.Cmd.GeoPos("geo", "a", "b").Exec, "GEOPOS", "geo", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.GeoDist("geo", "a", "b", "km").Exec, "GEODIST", "geo", "a", "b", "km")
	checkCmd(t, conn, requests, redix.Cmd.GeoHash("geo", "a", "b").Exec, "GEOHASH", "geo", "a", "b")
	geo := redix.Cmd.GeoSearch("geo").FromMember("a").ByRadius(20, "km")
	checkCmd(t, conn, requests, geo.WithCoord().WithHash().WithDist().Exec, "GEOSEARCH", "geo", "FROMMEMBER", "a", "BYRADIUS", "20", "km", "WITHCOORD", "WITHDIST", "WITHHASH")
	checkCmd(t, conn, requests, geo.Asc().CountAny(5).Exec, "GEOSEARCH", "geo", "FROMMEMBER", "a", "BYRADIUS", "20", "km", "ASC", "COUNT", "5", "ANY")
	checkCmd(t, conn, requests, geo.Exec, "GEOSEARCH", "geo", "FROMMEMBER", "a", "BYRADIUS", "20", "km")
	checkCmd(t, conn, requests, redix.Cmd.GeoSearchStore("out", "geo").FromMember("a").ByRadius(20, "km").StoreDist().Exec,
		"GEOSEARCHSTORE", "out", "geo", "FROMMEMBER", "a", "BYRADIUS", "20", "km", "STOREDIST")

	xadd := redix.Cmd.XAdd("x", "*", "a", "b")
	checkCmd(t, conn, requests, xadd.MaxLen(10).Exec, "XADD", "x", "MAXLEN", "10", "*", "a", "b")
	checkCmd(t, conn, requests, xadd.NoMkStream().MaxLenApprox(100).Limit(5).Exec,
		"XADD", "x", "NOMKSTREAM", "MAXLEN", "~", "100", "LIMIT", "5", "*", "a", "b")
	checkCmd(t, conn, requests, xadd.MinID("1-0").Exec, "XADD", "x", "MINID", "1-0", "*", "a", "b")
	checkCmd(t, conn, requests, xadd.MinIDApprox("2-0").Exec, "XADD", "x", "MINID", "~", "2-0", "*", "a", "b")
	checkCmd(t, conn, requests, xadd.Exec, "XADD", "x", "*", "a", "b")
	checkCmd(t, conn, requests, redix.Cmd.XLen("x").Exec, "XLEN", "x")
	checkCmd(t, conn, requests, redix.Cmd.XRange("x", "-", "+").Count(2).Exec, "XRANGE", "x", "-", "+", "COUNT", "2")
	checkCmd(t, conn, requests, redix.Cmd.XRevRange("x", "+", "-").Count(2).Exec, "XREVRANGE", "x", "+", "-", "COUNT", "2")
	checkCmd(t, conn, requests, redix.Cmd.XAck("x", "g", "1-0", "2-0").Exec, "XACK", "x", "g", "1-0", "2-0")
	checkCmd(t, conn, requests, redix.Cmd.XDel("x", "1-0", "2-0").Exec, "XDEL", "x", "1-0", "2-0")
	checkCmd(t, conn, requests, redix.Cmd.XTrim("x").MaxLenApprox(10).Limit(5).Exec, "XTRIM", "x", "MAXLEN", "~", "10", "LIMIT", "5")
	checkCmd(t, conn, requests, redix.Cmd.XPending("x", "g").Range("-", "+", 2).Consumer("c").Exec, "XPENDING", "x", "g", "-", "+", "2", "c")
	checkCmd(t, conn, requests, redix.Cmd.XPending("x", "g").Range("-", "+", 2).Idle(500).Exec, "XPENDING", "x", "g", "IDLE", "500", "-", "+", "2")
	checkCmd(t, conn, requests, redix.Cmd.XClaim("x", "g", "c", 15, "1-0").JustID().Exec, "XCLAIM", "x", "g", "c", "15", "1-0", "JUSTID")
	checkCmd(t, conn, requests, redix.Cmd.XClaim("x", "g", "c", 15).IDs("1-0", "2-0").Idle(10).RetryCount(3).Force().LastID("2-0").Exec,
		"XCLAIM", "x", "g", "c", "15", "1-0", "2-0", "IDLE", "10", "RETRYCOUNT", "3", "FORCE", "LASTID", "2-0")
	checkCmd(t, conn, requests, redix.Cmd.XAutoClaim("x", "g", "c", 15, "0-0").Count(2).JustID().Exec, "XAUTOCLAIM", "x", "g", "c", "15", "0-0", "COUNT", "2", "JUSTID")
	checkCmd(t, conn, requests, redix.Cmd.XGroupCreate("x", "g", "0").MKStream().EntriesRead(5).Exec, "XGROUP", "CREATE", "x", "g", "0", "MKSTREAM", "ENTRIESREAD", "5")
	checkCmd(t, conn, requests, redix.Cmd.XGroupSetID("x", "g", "$").EntriesRead(1).Exec, "XGROUP", "SETID", "x", "g", "$", "ENTRIESREAD", "1")
	checkCmd(t, conn, requests, redix.Cmd.XGroupDestroy("x", "g").Exec, "XGROUP", "DESTROY", "x", "g")
	checkCmd(t, conn, requests, redix.Cmd.XGroupCreateConsumer("x", "g", "c").Exec, "XGROUP", "CREATECONSUMER", "x", "g", "c")
	checkCmd(t, conn, requests, redix.Cmd.XGroupDelConsumer("x", "g", "c").Exec, "XGROUP", "DELCONSUMER", "x", "g", "c")
	checkCmd(t, conn, requests, redix.Cmd.XInfoStream("x").Full().Count(10).Exec, "XINFO", "STREAM", "x", "FULL", "COUNT", "10")
	checkCmd(t, conn, requests, redix.Cmd.XInfoGroups("x").Exec, "XINFO", "GROUPS", "x")
	checkCmd(t, conn, requests, redix.Cmd.XInfoConsumers("x", "g").Exec, "XINFO", "CONSUMERS", "x", "g")

	checkCmd(t, conn, requests, redix.Tx.Watch("a", "b").Exec, "WATCH", "a", "b")
	checkCmd(t, conn, requests, redix.Tx.Unwatch().Exec, "UNWATCH")
	checkCmd(t, conn, requests, redix.Tx.Multi().Exec, "MULTI")
	checkCmd(t, conn, requests, redix.Tx.Exec().Exec, "EXEC")
	checkCmd(t, conn, requests, redix.Tx.Discard().Exec, "DISCARD")
	checkCmd(t, conn, requests, redix.PubSub.Publish("channel", "message").Exec, "PUBLISH", "channel", "message")
	checkCmd(t, conn, requests, redix.PubSub.SPublish("channel", "message").Exec, "SPUBLISH", "channel", "message")

	script := redix.Script.Lua("return #KEYS")
	checkCmd(t, conn, requests, script.Load().Exec, "SCRIPT", "LOAD", "return #KEYS")
	eval := script.Eval("a", "b").Args("x")
	evalSHA := script.EvalSHA("c", "d").Args("y")
	wantEval := []string{"EVAL", "return #KEYS", "2", "a", "b", "x"}
	wantEvalSHA := []string{"EVALSHA", script.Hash(), "2", "c", "d", "y"}
	checkCmd(t, conn, requests, eval.Exec, wantEval...)
	checkCmd(t, conn, requests, evalSHA.Exec, wantEvalSHA...)
	recv, err := redix.Pipe.Batch(eval, evalSHA).Send(conn)
	check.Require.NoError(t, err)
	check.Require.NoError(t, recv.Receive().Err())
	check.Require.NoError(t, recv.Receive().Err())
	check.Require.Equal(t, wantEval, <-requests)
	check.Require.Equal(t, wantEvalSHA, <-requests)
}

func TestCommandBuilderTimeSeries(t *testing.T) {
	requests := make(chan []string, 8)
	server := fixture.StartMockServer(t, func(cmd string, args ...string) any {
		requests <- append([]string{cmd}, args...)
		return "OK"
	})
	t.Cleanup(server.Close)
	conn := mockConn(t, server.Addr)

	c := redix.Cmd
	checkCmd(t, conn, requests, c.TSCreate("ts", "RETENTION", 9000).Exec, "TS.CREATE", "ts", "RETENTION", "9000")
	checkCmd(t, conn, requests, c.TSAlter("ts", "LABELS", "type", "temp").Exec, "TS.ALTER", "ts", "LABELS", "type", "temp")
	checkCmd(t, conn, requests, c.TSAdd("ts", "*", 18.5, "ON_DUPLICATE", "LAST").Exec, "TS.ADD", "ts", "*", "18.5", "ON_DUPLICATE", "LAST")
	checkCmd(t, conn, requests, c.TSMAdd("ts", 1, 2.5, "other", 3, 4.5).Exec, "TS.MADD", "ts", "1", "2.5", "other", "3", "4.5")
	checkCmd(t, conn, requests, c.TSIncrBy("ts", 0.5, "TIMESTAMP", 2).Exec, "TS.INCRBY", "ts", "0.5", "TIMESTAMP", "2")
	checkCmd(t, conn, requests, c.TSDecrBy("ts", 0.5).Exec, "TS.DECRBY", "ts", "0.5")
	checkCmd(t, conn, requests, c.TSDel("ts", 1, 2).Exec, "TS.DEL", "ts", "1", "2")
	checkCmd(t, conn, requests, c.TSCreateRule("ts", "avg", "AVG", 1000, 50).Exec, "TS.CREATERULE", "ts", "avg", "AGGREGATION", "AVG", "1000", "50")
	checkCmd(t, conn, requests, c.TSDeleteRule("ts", "avg").Exec, "TS.DELETERULE", "ts", "avg")
	checkCmd(t, conn, requests, c.TSGet("ts", "LATEST").Exec, "TS.GET", "ts", "LATEST")
	checkCmd(t, conn, requests, c.TSRange("ts", "-", "+", "COUNT", 5).Exec, "TS.RANGE", "ts", "-", "+", "COUNT", "5")
	checkCmd(t, conn, requests, c.TSRevRange("ts", 1, 2).Exec, "TS.REVRANGE", "ts", "1", "2")
	checkCmd(t, conn, requests, c.TSRead("ts", 1, "BLOCK", 100, 1, "MAX_COUNT", 5).Exec, "TS.READ", "ts", "1", "BLOCK", "100", "1", "MAX_COUNT", "5")
	checkCmd(t, conn, requests, c.TSMGet("WITHLABELS", "FILTER", "type=temp").Exec, "TS.MGET", "WITHLABELS", "FILTER", "type=temp")
	checkCmd(t, conn, requests, c.TSMRange("-", "+", "FILTER", "type=temp").Exec, "TS.MRANGE", "-", "+", "FILTER", "type=temp")
	checkCmd(t, conn, requests, c.TSMRevRange("-", "+", "FILTER", "type=temp").Exec, "TS.MREVRANGE", "-", "+", "FILTER", "type=temp")
	keys := []string{"ts", "other"}
	rangeCmd := c.TSNRange(keys, "-", "+", "COUNT", 5)
	keys[0] = "changed"
	checkCmd(t, conn, requests, rangeCmd.Exec, "TS.NRANGE", "2", "ts", "other", "-", "+", "COUNT", "5")
	checkCmd(t, conn, requests, c.TSNRevRange([]string{"ts"}, "-", "+").Exec, "TS.NREVRANGE", "1", "ts", "-", "+")
	checkCmd(t, conn, requests, c.TSInfo("ts", "DEBUG").Exec, "TS.INFO", "ts", "DEBUG")
	checkCmd(t, conn, requests, c.TSQueryIndex("type=temp").Exec, "TS.QUERYINDEX", "type=temp")
	checkCmd(t, conn, requests, c.TSQueryLabels("VALUES", "type", "FILTER", "type=temp").Exec, "TS.QUERYLABELS", "VALUES", "type", "FILTER", "type=temp")

	cmds := []redix.PipeCmd{c.TSAdd("ts", "*", 18.5), rangeCmd}
	batch, err := redix.Pipe.Batch(cmds...).Send(conn)
	check.Require.NoError(t, err)
	check.Require.NoError(t, batch.Receive().Err())
	check.Require.NoError(t, batch.Receive().Err())
	check.Require.Equal(t, []string{"TS.ADD", "ts", "*", "18.5"}, <-requests)
	check.Require.Equal(t, []string{"TS.NRANGE", "2", "ts", "other", "-", "+", "COUNT", "5"}, <-requests)
}

func TestTimeSeriesGetEmptyResult(t *testing.T) {
	server := fixture.StartMockServer(t, func(_ string, _ ...string) any { return []any{} })
	t.Cleanup(server.Close)
	conn := mockConn(t, server.Addr)

	result := redix.Cmd.TSGet("empty").Exec(conn)
	_, present, err := result.GetT2[int64, float64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, [2]bool{}, present)
	_, present, err = result.GetT2[int64, float64]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, [2]bool{}, present)
}

func TestJSONGetResult(t *testing.T) {
	replies := map[string]any{
		"document": `[{"price":18}]`,
		"empty":    `[]`,
		"null":     `null`,
		"invalid":  `[{"price":18,"price":20}]`,
		"error":    fixture.Error("ERR JSON.GET failed"),
	}
	server := fixture.StartMockServer(t, func(_ string, args ...string) any {
		return replies[args[0]]
	})
	t.Cleanup(server.Close)
	conn := mockConn(t, server.Addr)

	type product struct {
		Price int `json:"price"`
	}
	result := redix.Cmd.JSONGet("document", "$").ExecWithCtx(t.Context(), conn)
	products, present, err := result.GetJSON[[]product]()
	check.Require.NoError(t, err)
	check.Require.True(t, present)
	check.Require.Equal(t, []product{{Price: 18}}, products)
	data, _, err := result.Get[[]byte]()
	check.Require.NoError(t, err)
	check.Require.Equal(t, []byte(replies["document"].(string)), data)

	for _, tc := range []struct {
		key     string
		want    []product
		present bool
		wantErr bool
	}{
		{key: "missing"},
		{key: "empty", want: []product{}, present: true},
		{key: "null", present: true},
		{key: "invalid", wantErr: true},
		{key: "error", wantErr: true},
	} {
		t.Run(tc.key, func(t *testing.T) {
			result := redix.Cmd.JSONGet(tc.key, "$").Exec(conn)
			products, present, err := result.GetJSON[[]product]()
			check.Require.Equal(t, tc.wantErr, err != nil)
			check.Require.Equal(t, tc.present, present)
			check.Require.Equal(t, tc.want, products)
			_, present, err = result.GetJSON[[]product]()
			check.Require.Equal(t, tc.wantErr, err != nil)
			check.Require.Equal(t, tc.present, present)
		})
	}
}

func checkCmd[R any](t *testing.T, conn redix.Conn, requests <-chan []string, exec func(redix.Executor) R, want ...string) {
	t.Helper()
	check.Require.Equal(t, 0, len(requests), "%s wrote before Exec", want[0])
	exec(conn)
	select {
	case got := <-requests:
		check.Require.Equal(t, want, got)
	default:
		t.Fatalf("command %q did not reach the server", want)
	}
}

func TestListCommandBuilders(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetConnWithCtx(t.Context())
			check.Require.NoError(t, err)
			defer conn.CloseQuiet()

			prefix := integrationKey("list-cmd")
			list, dest, missing := prefix+":list", prefix+":dest", prefix+":missing"
			t.Cleanup(func() {
				cleanup := getConn(pool)
				defer cleanup.CloseQuiet()
				delRes := redix.Cmd.Del(list, dest, missing).Exec(cleanup)
				_, _, err := delRes.Get[int64]()
				check.Require.NoError(t, err)
			})

			t.Run("insert and position", func(t *testing.T) {
				lInsertRes := redix.Cmd.LInsert(list, "BEFORE", "pivot", "value").Exec(conn)
				size, present, err := lInsertRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.Zero(t, size)
				rPushRes := redix.Cmd.RPush(list, "pivot", "other", "pivot").Exec(conn)
				_, _, err = rPushRes.Get[int64]()
				check.Require.NoError(t, err)
				lInsertRes2 := redix.Cmd.LInsert(list, "AFTER", "absent", "value").Exec(conn)
				size, _, err = lInsertRes2.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, -1, size)
				lInsertRes3 := redix.Cmd.LInsert(list, "BEFORE", "pivot", "value").Exec(conn)
				size, _, err = lInsertRes3.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 4, size)

				lPosRes := redix.Cmd.LPos(list, "value").Exec(conn)
				pos, present, err := lPosRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.Zero(t, pos)
				lPosRes2 := redix.Cmd.LPos(list, "pivot").Rank(-1).Count(0).Exec(conn)
				positions, found, err := lPosRes2.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{3, 1}, positions)
				check.Require.Equal(t, []bool{true, true}, found)
				lPosRes3 := redix.Cmd.LPos(list, "pivot").MaxLen(1).Exec(conn)
				_, present, err = lPosRes3.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.False(t, present)
			})

			t.Run("blocking pop and move", func(t *testing.T) {
				rPushRes := redix.Cmd.RPush(dest, "10", "20", "30").Exec(conn)
				_, _, err := rPushRes.Get[int64]()
				check.Require.NoError(t, err)
				blPopRes := redix.Cmd.BLPop(0, missing, dest).Exec(conn)
				row, present, err := blPopRes.GetT2[string, int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, redix.T2[string, int64]{V0: dest, V1: 10}, row)
				check.Require.Equal(t, [2]bool{true, true}, present)
				brPopRes := redix.Cmd.BRPop(0, missing, dest).Exec(conn)
				row, present, err = brPopRes.GetT2[string, int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, redix.T2[string, int64]{V0: dest, V1: 30}, row)
				check.Require.Equal(t, [2]bool{true, true}, present)

				blMoveRes := redix.Cmd.BLMove(dest, list, "LEFT", "RIGHT", 0).Exec(conn)
				value, ok, err := blMoveRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, ok)
				check.Require.EqualValues(t, 20, value)
				lIndexRes := redix.Cmd.LIndex(list, -1).Exec(conn)
				tail, ok, err := lIndexRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, ok)
				check.Require.Equal(t, value, tail)

				blPopRes2 := redix.Cmd.BLPop(20*time.Millisecond, dest).Exec(conn)
				_, present, err = blPopRes2.GetT2[string, int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, [2]bool{}, present)
				blMoveRes2 := redix.Cmd.BLMove(dest, list, "LEFT", "RIGHT", 20*time.Millisecond).Exec(conn)
				_, ok, err = blMoveRes2.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.False(t, ok)
			})

			t.Run("multiple elements", func(t *testing.T) {
				rPushRes := redix.Cmd.RPush(dest, "11", "12", "13").Exec(conn)
				_, _, err := rPushRes.Get[int64]()
				check.Require.NoError(t, err)
				pop := redix.Cmd.LMPop("RIGHT", missing, dest)
				popRes := pop.Count(2).Exec(conn)
				row, present, err := popRes.GetKeyValues[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, redix.T2[string, []int64]{V0: dest, V1: []int64{13, 12}}, row)
				check.Require.Equal(t, []bool{true, true}, present)

				popRes2 := pop.Exec(conn)
				row, present, err = popRes2.GetKeyValues[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, redix.T2[string, []int64]{V0: dest, V1: []int64{11}}, row)
				check.Require.Equal(t, []bool{true}, present)

				popRes3 := pop.Exec(conn)
				row, present, err = popRes3.GetKeyValues[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, redix.T2[string, []int64]{}, row)
				check.Require.Nil(t, present)
			})

			t.Run("client cancellation", func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				blocked, err := pool.GetConnWithCtx(ctx)
				check.Require.NoError(t, err)
				defer blocked.CloseQuiet()
				timer := time.AfterFunc(50*time.Millisecond, cancel)
				defer timer.Stop()

				brPopRes := redix.Cmd.BRPop(0, missing).ExecWithCtx(ctx, blocked)
				_, _, err = brPopRes.GetT2[string, int64]()
				check.Require.ErrorIs(t, err, context.Canceled)
			})
		})
	}
}

func TestCommandBuilderReplies(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetConnWithCtx(t.Context())
			check.Require.NoError(t, err)
			defer conn.CloseQuiet()

			prefix := integrationKey("cmd")
			list, hash, geo, stream, counter := prefix+":list", prefix+":hash", prefix+":geo", prefix+":stream", prefix+":counter"
			t.Cleanup(func() {
				cleanup := getConn(pool)
				defer cleanup.CloseQuiet()
				delRes := redix.Cmd.Del(list, hash, geo, stream, counter).Exec(cleanup)
				_, _, err := delRes.Get[int64]()
				check.Require.NoError(t, err)
				existsRes := redix.Cmd.Exists(list, hash, geo, stream, counter).Exec(cleanup)
				remaining, present, err := existsRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.Zero(t, remaining)
			})

			t.Run("scalar, array and null", func(t *testing.T) {
				rPushRes := redix.Cmd.RPush(list, "10", "20", "30").Exec(conn)
				size, present, err := rPushRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.EqualValues(t, 3, size)

				lPopRes := redix.Cmd.LPop(list).Exec(conn)
				item, present, err := lPopRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.EqualValues(t, 10, item)

				rPopRes := redix.Cmd.RPop(list, 2).Exec(conn)
				items, found, err := rPopRes.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{30, 20}, items)
				check.Require.Equal(t, []bool{true, true}, found)

				lPopRes2 := redix.Cmd.LPop(list).Exec(conn)
				_, present, err = lPopRes2.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.False(t, present)
			})

			t.Run("scan cursor and flat pairs", func(t *testing.T) {
				hSetRes := redix.Cmd.HSet(hash, "included", uint32(math.MaxUint32), "other", int64(12)).Exec(conn)
				added, _, err := hSetRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 2, added)

				var cursor uint64
				fields := make(map[string]uint32)
				for {
					hScanRes := redix.Cmd.HScan(hash, cursor).Match("inc*").Count(10).Exec(conn)
					page, present, err := hScanRes.GetT2[uint64, redix.Value]()
					check.Require.NoError(t, err)
					check.Require.Equal(t, [2]bool{true, true}, present)
					items, err := page.V1.GetMap[string, uint32]()
					check.Require.NoError(t, err)
					maps.Copy(fields, items)
					cursor = page.V0
					if cursor == 0 {
						break
					}
				}
				check.Require.Equal(t, map[string]uint32{"included": math.MaxUint32}, fields)
			})

			t.Run("geo with hash, distance and coordinates", func(t *testing.T) {
				geoAddRes := redix.Cmd.GeoAdd(geo, 13.361389, 38.115556, "Palermo").Exec(conn)
				added, _, err := geoAddRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 1, added)
				geoSearchRes := redix.Cmd.GeoSearch(geo).FromMember("Palermo").ByRadius(1, "km").
					WithCoord().WithHash().WithDist().Exec(conn)
				rows, present, err := geoSearchRes.MGetT4[string, float64, int64, redix.GeoPos]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, 1, len(rows))
				check.Require.Equal(t, [4]bool{true, true, true, true}, present[0])
				row := rows[0]
				check.Require.Equal(t, "Palermo", row.V0)
				check.Require.InDelta(t, 0, row.V1, 0.001)
				check.Require.True(t, row.V2 > 0, "expected a positive value")
				check.Require.InDelta(t, 13.361389, row.V3.Lng, 0.00001)
				check.Require.InDelta(t, 38.115556, row.V3.Lat, 0.00001)
			})

			t.Run("stream batches", func(t *testing.T) {
				xAddRes := redix.Cmd.XAdd(stream, "1-0", "name", "Ada").MaxLen(10).ExecWithCtx(t.Context(), conn)
				id, present, err := xAddRes.Get[string]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.Equal(t, "1-0", id)

				xReadRes := redix.Cmd.Raw("XREAD", "STREAMS", stream, "0").Exec(conn)
				batches, err := xReadRes.GetMap[string, redix.Value]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, 1, len(batches))
				entries, err := batches[stream].GetMap[string, redix.Value]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, 1, len(entries))
				fields, err := entries[id].GetMap[string, string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, map[string]string{"name": "Ada"}, fields)

				xReadRes2 := redix.Cmd.Raw("XREAD", "STREAMS", stream, id).Exec(conn)
				_, present, err = xReadRes2.Get[redix.Value]()
				check.Require.NoError(t, err)
				check.Require.False(t, present)
			})

			t.Run("transaction and Lua", func(t *testing.T) {
				multiRes := redix.Tx.Multi().Exec(conn)
				status, _, err := multiRes.Get[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, "OK", status)
				incrByRes := redix.Cmd.IncrBy(counter, 4).Exec(conn)
				queued, _, err := incrByRes.Get[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, "QUEUED", queued)
				getRes := redix.Cmd.Get(counter).Exec(conn)
				queued, _, err = getRes.Get[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, "QUEUED", queued)
				txExecRes := redix.Tx.Exec().Exec(conn)
				values, present, err := txExecRes.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{4, 4}, values)
				check.Require.Equal(t, []bool{true, true}, present)

				script := redix.Script.Lua("return tonumber(redis.call('GET', KEYS[1])) + tonumber(ARGV[1])")
				result := script.Eval(counter).Args(3).Exec(conn)
				value, found, err := result.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.True(t, found)
				check.Require.EqualValues(t, 7, value)
			})
		})
	}
}

func TestHashExpiryBitmapAndHyperLogLogBuilders(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetConnWithCtx(t.Context())
			check.Require.NoError(t, err)
			defer conn.CloseQuiet()

			prefix := integrationKey("special-cmd")
			hash := prefix + ":hash"
			bits, mask, out := prefix+":bits", prefix+":mask", prefix+":out"
			left, right, merged := prefix+":left", prefix+":right", prefix+":merged"
			t.Cleanup(func() {
				cleanup := getConn(pool)
				defer cleanup.CloseQuiet()
				delRes := redix.Cmd.Del(hash, bits, mask, out, left, right, merged).Exec(cleanup)
				_, _, err := delRes.Get[int64]()
				check.Require.NoError(t, err)
			})

			t.Run("hash field expiry", func(t *testing.T) {
				info := redix.Cmd.Raw("COMMAND", "INFO", "HSETEX").Exec(conn)
				_, supported, err := info.MGet[redix.Value]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, 1, len(supported))
				if !supported[0] {
					t.Skip("server does not support HSETEX")
				}

				hSetExRes := redix.Cmd.HSetEx(hash, "value", "old", "stable", "same").FNX().Exec(conn)
				wrote, present, err := hSetExRes.Get[bool]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.True(t, wrote)
				hSetExRes2 := redix.Cmd.HSetEx(hash, "value", "skip", "new", "skip").FNX().Exec(conn)
				wrote, _, err = hSetExRes2.Get[bool]()
				check.Require.NoError(t, err)
				check.Require.False(t, wrote)

				hExpireRes := redix.Cmd.HExpire(hash, 60, "value", "missing").NX().Exec(conn)
				statuses, found, err := hExpireRes.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{1, -2}, statuses)
				check.Require.Equal(t, []bool{true, true}, found)
				hExpireRes2 := redix.Cmd.HExpire(hash, 60, "value").NX().Exec(conn)
				statuses, _, err = hExpireRes2.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{0}, statuses)

				deadline := time.Now().Add(time.Minute).UnixMilli()
				hpExpireAtRes := redix.Cmd.HPExpireAt(hash, deadline, "value").XX().Exec(conn)
				statuses, _, err = hpExpireAtRes.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{1}, statuses)
				hpExpireTimeRes := redix.Cmd.HPExpireTime(hash, "value", "stable", "missing").Exec(conn)
				times, _, err := hpExpireTimeRes.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{deadline, -1, -2}, times)

				hSetExRes3 := redix.Cmd.HSetEx(hash, "value", "updated").FXX().KeepTTL().Exec(conn)
				wrote, _, err = hSetExRes3.Get[bool]()
				check.Require.NoError(t, err)
				check.Require.True(t, wrote)
				hpExpireTimeRes2 := redix.Cmd.HPExpireTime(hash, "value").Exec(conn)
				times, _, err = hpExpireTimeRes2.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{deadline}, times)

				hGetExRes := redix.Cmd.HGetEx(hash, "value", "missing").Persist().Exec(conn)
				fields, found, err := hGetExRes.MGet[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []string{"updated", ""}, fields)
				check.Require.Equal(t, []bool{true, false}, found)
				httlRes := redix.Cmd.HTTL(hash, "value", "missing").Exec(conn)
				ttls, _, err := httlRes.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{-1, -2}, ttls)
			})

			t.Run("bitmap and bitfield", func(t *testing.T) {
				setBitRes := redix.Cmd.SetBit(bits, 3, 1).Exec(conn)
				old, present, err := setBitRes.Get[bool]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.False(t, old)
				getBitRes := redix.Cmd.GetBit(bits, 3).Exec(conn)
				bit, _, err := getBitRes.Get[bool]()
				check.Require.NoError(t, err)
				check.Require.True(t, bit)
				bitPosRes := redix.Cmd.BitPos(bits, 1).Range(0, 7).Bit().Exec(conn)
				first, _, err := bitPosRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 3, first)

				setBitRes2 := redix.Cmd.SetBit(mask, 3, 1).Exec(conn)
				_, _, err = setBitRes2.Get[int64]()
				check.Require.NoError(t, err)
				bitOpRes := redix.Cmd.BitOp("AND", out, bits, mask).Exec(conn)
				size, _, err := bitOpRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 1, size)
				bitCountRes := redix.Cmd.BitCount(out).Range(0, 7).Bit().Exec(conn)
				count, _, err := bitCountRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 1, count)

				bitFieldRes := redix.Cmd.BitField(out).Set("u8", 0, 255).Overflow("FAIL").
					IncrBy("u8", 0, 1).Get("u8", 0).Exec(conn)
				results, found, err := bitFieldRes.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{16, 0, 255}, results)
				check.Require.Equal(t, []bool{true, false, true}, found)
				bitFieldRORes := redix.Cmd.BitFieldRO(out).Get("u8", "#0").Get("i8", 0).Exec(conn)
				results, found, err = bitFieldRORes.MGet[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, []int64{255, -1}, results)
				check.Require.Equal(t, []bool{true, true}, found)
			})

			t.Run("hyperloglog", func(t *testing.T) {
				pfAddRes := redix.Cmd.PFAdd(left, "a", "b").Exec(conn)
				changed, present, err := pfAddRes.Get[bool]()
				check.Require.NoError(t, err)
				check.Require.True(t, present)
				check.Require.True(t, changed)
				pfAddRes2 := redix.Cmd.PFAdd(left, "b").Exec(conn)
				changed, _, err = pfAddRes2.Get[bool]()
				check.Require.NoError(t, err)
				check.Require.False(t, changed)
				pfAddRes3 := redix.Cmd.PFAdd(right, "b", "c").Exec(conn)
				_, _, err = pfAddRes3.Get[bool]()
				check.Require.NoError(t, err)

				pfCountRes := redix.Cmd.PFCount(left, right).Exec(conn)
				union, _, err := pfCountRes.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.EqualValues(t, 3, union)
				pfMergeRes := redix.Cmd.PFMerge(merged, left, right).Exec(conn)
				status, _, err := pfMergeRes.Get[string]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, "OK", status)
				pfCountRes2 := redix.Cmd.PFCount(merged).Exec(conn)
				count, _, err := pfCountRes2.Get[int64]()
				check.Require.NoError(t, err)
				check.Require.Equal(t, union, count)
			})
		})
	}
}
