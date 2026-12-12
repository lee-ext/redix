package redix

// CmdEval prepares EVAL.
type CmdEval struct{ CmdRaw }

// EvalRaw prepares a Lua source command using the supplied key count.
func (_CmdAPI) EvalRaw(script string, keyCount int, keysAndArgs ...any) CmdEval {
	return CmdEval{newRaw("EVAL", cmdArgs([]any{script, keyCount}, keysAndArgs)...)}
}

// CmdEvalSHA prepares EVALSHA.
type CmdEvalSHA struct{ CmdRaw }

func (_CmdAPI) EvalSHA(sha string, keyCount int, keysAndArgs ...any) CmdEvalSHA {
	return CmdEvalSHA{newRaw("EVALSHA", cmdArgs([]any{sha, keyCount}, keysAndArgs)...)}
}
