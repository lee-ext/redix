package redix

// CmdWatch prepares WATCH.
type CmdWatch struct{ _StrCmd[OneRes] }

func (_CmdAPI) Watch(keys ...string) CmdWatch {
	return CmdWatch{newStrCmd[OneRes]("WATCH", keys)}
}

// CmdUnwatch prepares UNWATCH.
type CmdUnwatch struct{ _AnyCmd[OneRes] }

func (_CmdAPI) Unwatch() CmdUnwatch {
	return CmdUnwatch{newAnyCmd[OneRes]("UNWATCH")}
}

// CmdMulti prepares MULTI.
type CmdMulti struct{ _AnyCmd[OneRes] }

func (_CmdAPI) Multi() CmdMulti {
	return CmdMulti{newAnyCmd[OneRes]("MULTI")}
}

// CmdTxExec prepares EXEC.
type CmdTxExec struct{ _AnyCmd[MGetRes] }

// TxExec builds the Redis EXEC command. Call Cmd.TxExec().Exec(conn) on the
// same connection that issued MULTI to execute the queued commands.
func (_CmdAPI) TxExec() CmdTxExec {
	return CmdTxExec{newAnyCmd[MGetRes]("EXEC")}
}

// CmdDiscard prepares DISCARD.
type CmdDiscard struct{ _AnyCmd[OneRes] }

func (_CmdAPI) Discard() CmdDiscard {
	return CmdDiscard{newAnyCmd[OneRes]("DISCARD")}
}
