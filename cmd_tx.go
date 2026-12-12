package redix

// CmdWatch prepares WATCH.
type CmdWatch struct{ cmdStrings[OneRes] }

func (_CmdAPI) Watch(keys ...string) CmdWatch {
	return CmdWatch{newStringsCmd[OneRes]("WATCH", keys)}
}

// CmdUnwatch prepares UNWATCH.
type CmdUnwatch struct{ cmdSpec[OneRes] }

func (_CmdAPI) Unwatch() CmdUnwatch {
	return CmdUnwatch{newCmd[OneRes]("UNWATCH")}
}

// CmdMulti prepares MULTI.
type CmdMulti struct{ cmdSpec[OneRes] }

func (_CmdAPI) Multi() CmdMulti {
	return CmdMulti{newCmd[OneRes]("MULTI")}
}

// CmdExecTransaction prepares EXEC.
type CmdExecTransaction struct{ cmdSpec[MGetRes] }

func (_CmdAPI) ExecTransaction() CmdExecTransaction {
	return CmdExecTransaction{newCmd[MGetRes]("EXEC")}
}

// CmdDiscard prepares DISCARD.
type CmdDiscard struct{ cmdSpec[OneRes] }

func (_CmdAPI) Discard() CmdDiscard {
	return CmdDiscard{newCmd[OneRes]("DISCARD")}
}
