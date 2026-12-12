package redix

// Connection and keyspace.

// CmdPing prepares PING.
type CmdPing struct{ cmdStrings[OneRes] }

func (_CmdAPI) Ping(msg ...string) CmdPing {
	return CmdPing{newStringsCmd[OneRes]("PING", msg)}
}

// CmdEcho prepares ECHO.
type CmdEcho struct{ cmdSpec[OneRes] }

func (_CmdAPI) Echo(msg any) CmdEcho {
	return CmdEcho{newCmd[OneRes]("ECHO", msg)}
}

// CmdSelect prepares SELECT.
type CmdSelect struct{ cmdSpec[OneRes] }

func (_CmdAPI) Select(database int) CmdSelect {
	return CmdSelect{newCmd[OneRes]("SELECT", database)}
}

// CmdInfo prepares INFO.
type CmdInfo struct{ cmdStrings[OneRes] }

func (_CmdAPI) Info(sections ...string) CmdInfo {
	return CmdInfo{newStringsCmd[OneRes]("INFO", sections)}
}

// CmdDBSize prepares DBSIZE.
type CmdDBSize struct{ cmdSpec[OneRes] }

func (_CmdAPI) DBSize() CmdDBSize {
	return CmdDBSize{newCmd[OneRes]("DBSIZE")}
}

// CmdDel prepares DEL.
type CmdDel struct{ cmdStrings[OneRes] }

func (_CmdAPI) Del(keys ...string) CmdDel {
	return CmdDel{newStringsCmd[OneRes]("DEL", keys)}
}

// CmdUnlink prepares UNLINK.
type CmdUnlink struct{ cmdStrings[OneRes] }

func (_CmdAPI) Unlink(keys ...string) CmdUnlink {
	return CmdUnlink{newStringsCmd[OneRes]("UNLINK", keys)}
}

// CmdExists prepares EXISTS.
type CmdExists struct{ cmdStrings[OneRes] }

func (_CmdAPI) Exists(keys ...string) CmdExists {
	return CmdExists{newStringsCmd[OneRes]("EXISTS", keys)}
}

// CmdTouch prepares TOUCH.
type CmdTouch struct{ cmdStrings[OneRes] }

func (_CmdAPI) Touch(keys ...string) CmdTouch {
	return CmdTouch{newStringsCmd[OneRes]("TOUCH", keys)}
}

// CmdType prepares TYPE.
type CmdType struct{ cmdKey[OneRes] }

func (_CmdAPI) Type(key string) CmdType {
	return CmdType{newKeyCmd[OneRes]("TYPE", key)}
}

// CmdExpire prepares EXPIRE.
type CmdExpire struct{ cmdSpec[OneRes] }

func (_CmdAPI) Expire(key string, seconds int64) CmdExpire {
	return CmdExpire{newCmd[OneRes]("EXPIRE", key, seconds)}
}

// CmdPExpire prepares PEXPIRE.
type CmdPExpire struct{ cmdSpec[OneRes] }

func (_CmdAPI) PExpire(key string, milliseconds int64) CmdPExpire {
	return CmdPExpire{newCmd[OneRes]("PEXPIRE", key, milliseconds)}
}

// CmdExpireAt prepares EXPIREAT.
type CmdExpireAt struct{ cmdSpec[OneRes] }

func (_CmdAPI) ExpireAt(key string, unixSeconds int64) CmdExpireAt {
	return CmdExpireAt{newCmd[OneRes]("EXPIREAT", key, unixSeconds)}
}

// CmdPExpireAt prepares PEXPIREAT.
type CmdPExpireAt struct{ cmdSpec[OneRes] }

func (_CmdAPI) PExpireAt(key string, unixMilliseconds int64) CmdPExpireAt {
	return CmdPExpireAt{newCmd[OneRes]("PEXPIREAT", key, unixMilliseconds)}
}

// CmdTTL prepares TTL.
type CmdTTL struct{ cmdKey[OneRes] }

func (_CmdAPI) TTL(key string) CmdTTL {
	return CmdTTL{newKeyCmd[OneRes]("TTL", key)}
}

// CmdPTTL prepares PTTL.
type CmdPTTL struct{ cmdKey[OneRes] }

func (_CmdAPI) PTTL(key string) CmdPTTL {
	return CmdPTTL{newKeyCmd[OneRes]("PTTL", key)}
}

// CmdPersist prepares PERSIST.
type CmdPersist struct{ cmdKey[OneRes] }

func (_CmdAPI) Persist(key string) CmdPersist {
	return CmdPersist{newKeyCmd[OneRes]("PERSIST", key)}
}

// CmdRename prepares RENAME.
type CmdRename struct{ cmdStrings[OneRes] }

func (_CmdAPI) Rename(key, newKey string) CmdRename {
	return CmdRename{newKeyStringsCmd[OneRes]("RENAME", key, newKey)}
}

// CmdRenameNX prepares RENAMENX.
type CmdRenameNX struct{ cmdStrings[OneRes] }

func (_CmdAPI) RenameNX(key, newKey string) CmdRenameNX {
	return CmdRenameNX{newKeyStringsCmd[OneRes]("RENAMENX", key, newKey)}
}

// CmdScan prepares SCAN.
type CmdScan struct{ cmdSpec[ScanRes] }

func (_CmdAPI) Scan(cursor uint64, options ...any) CmdScan {
	return CmdScan{newCmd[ScanRes]("SCAN", cmdArgs([]any{cursor}, options)...)}
}
