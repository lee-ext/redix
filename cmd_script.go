package redix

// CmdEvalRaw prepares EVAL.
type CmdEvalRaw struct{ CmdRaw }

// EvalRaw prepares a Lua source command using the supplied key count.
func (_CmdAPI) EvalRaw(script string, keyCount int, keysAndArgs ...any) CmdEvalRaw {
	return CmdEvalRaw{newRaw("EVAL", concatArgs([]any{script, keyCount}, keysAndArgs)...)}
}

// CmdEvalSHA prepares EVALSHA.
type CmdEvalSHA struct{ CmdRaw }

func (_CmdAPI) EvalSHA(sha string, keyCount int, keysAndArgs ...any) CmdEvalSHA {
	return CmdEvalSHA{newRaw("EVALSHA", concatArgs([]any{sha, keyCount}, keysAndArgs)...)}
}
