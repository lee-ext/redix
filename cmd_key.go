package redix

// Connection and keyspace.

// CmdPing prepares PING.
type CmdPing struct{ _StrCmd[OneRes] }

func (_CmdAPI) Ping(msg ...string) CmdPing {
	return CmdPing{newStrCmd[OneRes]("PING", msg)}
}

// CmdEcho prepares ECHO.
type CmdEcho struct{ _AnyCmd[OneRes] }

func (_CmdAPI) Echo(msg any) CmdEcho {
	return CmdEcho{newAnyCmd[OneRes]("ECHO", msg)}
}

// CmdSelect prepares SELECT.
type CmdSelect struct{ _AnyCmd[OneRes] }

func (_CmdAPI) Select(database int) CmdSelect {
	return CmdSelect{newAnyCmd[OneRes]("SELECT", database)}
}

// CmdInfo prepares INFO.
type CmdInfo struct{ _StrCmd[OneRes] }

func (_CmdAPI) Info(sections ...string) CmdInfo {
	return CmdInfo{newStrCmd[OneRes]("INFO", sections)}
}

// CmdDBSize prepares DBSIZE.
type CmdDBSize struct{ _AnyCmd[OneRes] }

func (_CmdAPI) DBSize() CmdDBSize {
	return CmdDBSize{newAnyCmd[OneRes]("DBSIZE")}
}

// CmdDel prepares DEL.
type CmdDel struct{ _StrCmd[OneRes] }

func (_CmdAPI) Del(keys ...string) CmdDel {
	return CmdDel{newStrCmd[OneRes]("DEL", keys)}
}

// CmdUnlink prepares UNLINK.
type CmdUnlink struct{ _StrCmd[OneRes] }

func (_CmdAPI) Unlink(keys ...string) CmdUnlink {
	return CmdUnlink{newStrCmd[OneRes]("UNLINK", keys)}
}

// CmdExists prepares EXISTS.
type CmdExists struct{ _StrCmd[OneRes] }

func (_CmdAPI) Exists(keys ...string) CmdExists {
	return CmdExists{newStrCmd[OneRes]("EXISTS", keys)}
}

// CmdTouch prepares TOUCH.
type CmdTouch struct{ _StrCmd[OneRes] }

func (_CmdAPI) Touch(keys ...string) CmdTouch {
	return CmdTouch{newStrCmd[OneRes]("TOUCH", keys)}
}

// CmdType prepares TYPE.
type CmdType struct{ _KeyCmd[OneRes] }

func (_CmdAPI) Type(key string) CmdType {
	return CmdType{newKeyCmd[OneRes]("TYPE", key)}
}

// CmdExpire prepares EXPIRE.
type CmdExpire struct{ _AnyCmd[OneRes] }

func (_CmdAPI) Expire(key string, seconds int64) CmdExpire {
	return CmdExpire{newAnyCmd[OneRes]("EXPIRE", key, seconds)}
}

// CmdPExpire prepares PEXPIRE.
type CmdPExpire struct{ _AnyCmd[OneRes] }

func (_CmdAPI) PExpire(key string, milliseconds int64) CmdPExpire {
	return CmdPExpire{newAnyCmd[OneRes]("PEXPIRE", key, milliseconds)}
}

// CmdExpireAt prepares EXPIREAT.
type CmdExpireAt struct{ _AnyCmd[OneRes] }

func (_CmdAPI) ExpireAt(key string, unixSeconds int64) CmdExpireAt {
	return CmdExpireAt{newAnyCmd[OneRes]("EXPIREAT", key, unixSeconds)}
}

// CmdPExpireAt prepares PEXPIREAT.
type CmdPExpireAt struct{ _AnyCmd[OneRes] }

func (_CmdAPI) PExpireAt(key string, unixMilliseconds int64) CmdPExpireAt {
	return CmdPExpireAt{newAnyCmd[OneRes]("PEXPIREAT", key, unixMilliseconds)}
}

// CmdTTL prepares TTL.
type CmdTTL struct{ _KeyCmd[OneRes] }

func (_CmdAPI) TTL(key string) CmdTTL {
	return CmdTTL{newKeyCmd[OneRes]("TTL", key)}
}

// CmdPTTL prepares PTTL.
type CmdPTTL struct{ _KeyCmd[OneRes] }

func (_CmdAPI) PTTL(key string) CmdPTTL {
	return CmdPTTL{newKeyCmd[OneRes]("PTTL", key)}
}

// CmdPersist prepares PERSIST.
type CmdPersist struct{ _KeyCmd[OneRes] }

func (_CmdAPI) Persist(key string) CmdPersist {
	return CmdPersist{newKeyCmd[OneRes]("PERSIST", key)}
}

// CmdRename prepares RENAME.
type CmdRename struct{ _StrCmd[OneRes] }

func (_CmdAPI) Rename(key, newKey string) CmdRename {
	return CmdRename{newKeyStrCmd[OneRes]("RENAME", key, newKey)}
}

// CmdRenameNX prepares RENAMENX.
type CmdRenameNX struct{ _StrCmd[OneRes] }

func (_CmdAPI) RenameNX(key, newKey string) CmdRenameNX {
	return CmdRenameNX{newKeyStrCmd[OneRes]("RENAMENX", key, newKey)}
}

// CmdScan prepares SCAN.
type CmdScan struct{ _AnyCmd[ScanRes] }

func (_CmdAPI) Scan(cursor uint64, options ...any) CmdScan {
	return CmdScan{newAnyCmd[ScanRes]("SCAN", concatArgs([]any{cursor}, options)...)}
}
