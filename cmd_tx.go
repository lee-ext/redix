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

// CmdExecTransaction prepares EXEC.
type CmdExecTransaction struct{ _AnyCmd[MGetRes] }

func (_CmdAPI) ExecTransaction() CmdExecTransaction {
	return CmdExecTransaction{newAnyCmd[MGetRes]("EXEC")}
}

// CmdDiscard prepares DISCARD.
type CmdDiscard struct{ _AnyCmd[OneRes] }

func (_CmdAPI) Discard() CmdDiscard {
	return CmdDiscard{newAnyCmd[OneRes]("DISCARD")}
}
