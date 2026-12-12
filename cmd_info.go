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
// subcommands only on a cluster, where they affect the selected node.
type cmdRoute uint8

const (
	_RouteFirst cmdRoute = iota
	_RouteNoKey
	_RouteScript
	_RouteCounted
	_RouteBitOp
	_RouteXGroup
	_RouteXInfo
)

type cmdInfo struct {
	route cmdRoute
	// Set or Clear these states on connection.
	Set, Clear     uint8
	pubSub, client bool
}

// Classify once per builder. Execution, redirects and pool cleanup share
// this metadata. Pub/Sub commands can produce more than one reply per send.
func lookupCmdInfo(cmd string) cmdInfo {
	switch strings.ToUpper(cmd) {
	case "FT.CREATE", "FT.SEARCH", "FT.INFO",
		"TS.MGET", "TS.MRANGE", "TS.MREVRANGE", "TS.QUERYINDEX", "TS.QUERYLABELS":
		return cmdInfo{route: _RouteNoKey}
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
		return cmdInfo{route: _RouteScript}
	case "LMPOP", "MSETEX", "TS.NRANGE", "TS.NREVRANGE":
		return cmdInfo{route: _RouteCounted}
	case "BITOP":
		return cmdInfo{route: _RouteBitOp}
	case "XGROUP":
		return cmdInfo{route: _RouteXGroup}
	case "XINFO":
		return cmdInfo{route: _RouteXInfo}
	case "WATCH":
		return cmdInfo{Set: _ConnWatchState}
	case "UNWATCH":
		return cmdInfo{Clear: _ConnWatchState}
	case "MULTI":
		return cmdInfo{Set: _ConnMultiState}
	case "EXEC", "DISCARD":
		return cmdInfo{Clear: _ConnWatchState | _ConnMultiState}
	case "PSUBSCRIBE", "SUBSCRIBE":
		return cmdInfo{Set: _ConnSubscribeState, pubSub: true}
	case "SSUBSCRIBE":
		return cmdInfo{Set: _ConnShardSubscribeState, pubSub: true}
	case "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE":
		return cmdInfo{pubSub: true}
	case "MONITOR", "SELECT", "AUTH", "HELLO", "QUIT", "RESET", "READONLY", "READWRITE", "ASKING":
		return cmdInfo{Set: _ConnDiscardState}
	case "CLIENT":
		return cmdInfo{client: true}
	}
	return cmdInfo{}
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
func (c *command) resolveClient() {
	if c.info.client {
		c.info = cmdInfo{}
		if len(c.args) > 0 && changesClientState(c.args[0]) {
			c.info.Set = _ConnDiscardState
		}
	}
}
