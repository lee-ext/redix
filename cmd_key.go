package redix

import "context"

// Connection and keyspace.

// CmdPing prepares PING.
type CmdPing struct{ _StrCmd[OneRes] }

func (CmdAPI) Ping(msg ...string) CmdPing {
	return CmdPing{newStrCmd[OneRes]("PING", msg)}
}

// CmdInfo prepares INFO.
type CmdInfo struct{ _StrCmd[OneRes] }

func (CmdAPI) Info(sections ...string) CmdInfo {
	return CmdInfo{newStrCmd[OneRes]("INFO", sections)}
}

// CmdDBSize prepares DBSIZE.
type CmdDBSize struct{ _AnyCmd[OneRes] }

func (CmdAPI) DBSize() CmdDBSize {
	return CmdDBSize{newAnyCmd[OneRes]("DBSIZE")}
}

// CmdDel prepares DEL.
type CmdDel struct{ _StrCmd[OneRes] }

func (CmdAPI) Del(keys ...string) CmdDel {
	return CmdDel{newStrCmd[OneRes]("DEL", keys)}
}

// CmdUnlink prepares UNLINK.
type CmdUnlink struct{ _StrCmd[OneRes] }

func (CmdAPI) Unlink(keys ...string) CmdUnlink {
	return CmdUnlink{newStrCmd[OneRes]("UNLINK", keys)}
}

// CmdExists prepares EXISTS.
type CmdExists struct{ _StrCmd[OneRes] }

func (CmdAPI) Exists(keys ...string) CmdExists {
	return CmdExists{newStrCmd[OneRes]("EXISTS", keys)}
}

// CmdTouch prepares TOUCH.
type CmdTouch struct{ _StrCmd[OneRes] }

func (CmdAPI) Touch(keys ...string) CmdTouch {
	return CmdTouch{newStrCmd[OneRes]("TOUCH", keys)}
}

// CmdType prepares TYPE.
type CmdType struct{ _KeyCmd[OneRes] }

func (CmdAPI) Type(key string) CmdType {
	return CmdType{newKeyCmd[OneRes]("TYPE", key)}
}

// CmdExpire prepares EXPIRE.
type CmdExpire struct{ _AnyCmd[OneRes] }

func (CmdAPI) Expire(key string, seconds int64) CmdExpire {
	return CmdExpire{newAnyCmd[OneRes]("EXPIRE", key, seconds)}
}

// CmdPExpire prepares PEXPIRE.
type CmdPExpire struct{ _AnyCmd[OneRes] }

func (CmdAPI) PExpire(key string, milliseconds int64) CmdPExpire {
	return CmdPExpire{newAnyCmd[OneRes]("PEXPIRE", key, milliseconds)}
}

// CmdExpireAt prepares EXPIREAT.
type CmdExpireAt struct{ _AnyCmd[OneRes] }

func (CmdAPI) ExpireAt(key string, unixSeconds int64) CmdExpireAt {
	return CmdExpireAt{newAnyCmd[OneRes]("EXPIREAT", key, unixSeconds)}
}

// CmdPExpireAt prepares PEXPIREAT.
type CmdPExpireAt struct{ _AnyCmd[OneRes] }

func (CmdAPI) PExpireAt(key string, unixMilliseconds int64) CmdPExpireAt {
	return CmdPExpireAt{newAnyCmd[OneRes]("PEXPIREAT", key, unixMilliseconds)}
}

// CmdTTL prepares TTL.
type CmdTTL struct{ _KeyCmd[OneRes] }

func (CmdAPI) TTL(key string) CmdTTL {
	return CmdTTL{newKeyCmd[OneRes]("TTL", key)}
}

// CmdPTTL prepares PTTL.
type CmdPTTL struct{ _KeyCmd[OneRes] }

func (CmdAPI) PTTL(key string) CmdPTTL {
	return CmdPTTL{newKeyCmd[OneRes]("PTTL", key)}
}

// CmdPersist prepares PERSIST.
type CmdPersist struct{ _KeyCmd[OneRes] }

func (CmdAPI) Persist(key string) CmdPersist {
	return CmdPersist{newKeyCmd[OneRes]("PERSIST", key)}
}

// CmdRename prepares RENAME.
type CmdRename struct{ _StrCmd[OneRes] }

func (CmdAPI) Rename(key, newKey string) CmdRename {
	return CmdRename{newKeyStrCmd[OneRes]("RENAME", key, newKey)}
}

// CmdRenameNX prepares RENAMENX.
type CmdRenameNX struct{ _StrCmd[OneRes] }

func (CmdAPI) RenameNX(key, newKey string) CmdRenameNX {
	return CmdRenameNX{newKeyStrCmd[OneRes]("RENAMENX", key, newKey)}
}

type _ScanOpts struct {
	match    string
	count    int64
	hasMatch bool
	hasCount bool
}

func (o _ScanOpts) appendTo(args []any) []any {
	if o.hasMatch {
		args = append(args, "MATCH", o.match)
	}
	if o.hasCount {
		args = append(args, "COUNT", o.count)
	}
	return args
}

// CmdScan prepares SCAN.
type CmdScan struct {
	cursor  uint64
	opts    _ScanOpts
	keyType string
}

func (CmdAPI) Scan(cursor uint64) CmdScan {
	return CmdScan{cursor: cursor}
}

func (c CmdScan) Match(pattern string) CmdScan {
	c.opts.match, c.opts.hasMatch = pattern, true
	return c
}

func (c CmdScan) Count(count int64) CmdScan {
	c.opts.count, c.opts.hasCount = count, true
	return c
}

func (c CmdScan) Type(keyType string) CmdScan {
	c.keyType = keyType
	return c
}

func (c CmdScan) rawCmd() _Command {
	args := make([]any, 1, 7)
	args[0] = c.cursor
	args = c.opts.appendTo(args)
	if c.keyType != "" {
		args = append(args, "TYPE", c.keyType)
	}
	return rawCommand("SCAN", args...)
}

func (c CmdScan) Exec(ex Executor) ScanRes {
	return ScanRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdScan) ExecWithCtx(ctx context.Context, ex Executor) ScanRes {
	return ScanRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}
