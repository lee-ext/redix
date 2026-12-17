package redix

import "strings"

const (
	_ConnWatchState = 1 << iota
	_ConnMultiState
	_ConnSubscribeState
	_ConnShardSubscribeState
	_ConnDiscardState
)

// The zero route uses the first argument. Resolve dynamic key counts and
// subcommands from a single source of truth shared by cluster routing,
// pipeline/tx cross-slot checks, and HookInfo.Key extraction.
type _CmdRoute uint8

const (
	_RouteFirst _CmdRoute = iota
	_RouteNoKey
	_RouteAllKeys
	_RouteTwoKeys
	_RouteKeyPairs
	_RouteCountedPairs
	_RouteKeyTriples
	_RouteTailOne
	_RouteScript
	_RouteCounted
	_RouteStoreCounted
	_RouteBitOp
	_RouteXGroup
	_RouteXInfo
	_RouteXRead
)

type _CmdInfo struct {
	route _CmdRoute
	// Set or Clear these states on connection.
	Set, Clear     uint8
	pubSub, client bool
}

// Classify once per builder. Execution, redirects and pool cleanup share
// this metadata. Pub/Sub commands can produce more than one reply per send.
func lookupCmdInfo(cmd string) _CmdInfo {
	switch strings.ToUpper(cmd) {
	case "PING", "ECHO", "INFO", "DBSIZE", "SCAN", "SCRIPT", "FUNCTION", "COMMAND", "CONFIG", "CLUSTER", "PUBSUB",
		"FT.CREATE", "FT.ALTER", "FT.DROPINDEX", "FT.SEARCH", "FT.AGGREGATE", "FT.INFO", "FT._LIST",
		"FT.ALIASADD", "FT.ALIASUPDATE", "FT.ALIASDEL",
		"TS.MGET", "TS.MRANGE", "TS.MREVRANGE", "TS.QUERYINDEX", "TS.QUERYLABELS":
		return _CmdInfo{route: _RouteNoKey}
	case "MGET", "DEL", "UNLINK", "EXISTS", "TOUCH",
		"SDIFF", "SINTER", "SUNION", "SDIFFSTORE", "SINTERSTORE", "SUNIONSTORE",
		"PFCOUNT", "PFMERGE", "RENAME", "RENAMENX":
		return _CmdInfo{route: _RouteAllKeys}
	case "LMOVE", "BLMOVE", "SMOVE", "GEOSEARCHSTORE", "COPY", "TS.CREATERULE", "TS.DELETERULE":
		return _CmdInfo{route: _RouteTwoKeys}
	case "MSET", "MSETNX":
		return _CmdInfo{route: _RouteKeyPairs}
	case "MSETEX":
		return _CmdInfo{route: _RouteCountedPairs}
	case "TS.MADD":
		return _CmdInfo{route: _RouteKeyTriples}
	case "BLPOP", "BRPOP", "JSON.MGET":
		return _CmdInfo{route: _RouteTailOne}
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
		return _CmdInfo{route: _RouteScript}
	case "LMPOP", "ZMPOP", "SINTERCARD", "ZINTERCARD", "ZINTER", "ZUNION", "ZDIFF",
		"TS.NRANGE", "TS.NREVRANGE":
		return _CmdInfo{route: _RouteCounted}
	case "ZINTERSTORE", "ZUNIONSTORE", "ZDIFFSTORE":
		return _CmdInfo{route: _RouteStoreCounted}
	case "BITOP":
		return _CmdInfo{route: _RouteBitOp}
	case "XGROUP":
		return _CmdInfo{route: _RouteXGroup}
	case "XINFO":
		return _CmdInfo{route: _RouteXInfo}
	case "XREAD", "XREADGROUP":
		return _CmdInfo{route: _RouteXRead}
	case "WATCH":
		return _CmdInfo{route: _RouteAllKeys, Set: _ConnWatchState}
	case "UNWATCH":
		return _CmdInfo{route: _RouteNoKey, Clear: _ConnWatchState}
	case "MULTI":
		return _CmdInfo{route: _RouteNoKey, Set: _ConnMultiState}
	case "EXEC", "DISCARD":
		return _CmdInfo{route: _RouteNoKey, Clear: _ConnWatchState | _ConnMultiState}
	case "PSUBSCRIBE", "SUBSCRIBE":
		return _CmdInfo{Set: _ConnSubscribeState, pubSub: true}
	case "SSUBSCRIBE":
		return _CmdInfo{route: _RouteAllKeys, Set: _ConnShardSubscribeState, pubSub: true}
	case "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE":
		return _CmdInfo{pubSub: true}
	case "MONITOR", "SELECT", "AUTH", "HELLO", "QUIT", "RESET", "READONLY", "READWRITE", "ASKING":
		return _CmdInfo{route: _RouteNoKey, Set: _ConnDiscardState}
	case "CLIENT":
		return _CmdInfo{route: _RouteNoKey, client: true}
	}
	return _CmdInfo{}
}

func changesClientState(arg any) bool {
	var sub string
	switch arg := arg.(type) {
	case string:
		sub = arg
	case []byte:
		sub = string(arg)
	default:
		// A custom Argument is only evaluated when encoding the command.
		return true
	}
	switch strings.ToUpper(sub) {
	case "CACHING", "REPLY", "SETNAME", "SETINFO", "TRACKING", "NO-EVICT", "NO-TOUCH":
		return true
	}
	return false
}

// CLIENT subcommands can be mutable []byte values. Inspect them at execution.
func (c *_Command) resolveClient() {
	if c.info.client {
		c.info.client = false
		if len(c.args) > 0 && changesClientState(c.args[0]) {
			c.info.Set = _ConnDiscardState
		}
	}
}
