package redix

// Sets.

// CmdSAdd prepares SADD.
type CmdSAdd struct{ _AnyCmd[OneRes] }

func (_CmdAPI) SAdd(key string, members ...any) CmdSAdd {
	return CmdSAdd{newAnyCmd[OneRes]("SADD", concatArgs([]any{key}, members)...)}
}

// CmdSRem prepares SREM.
type CmdSRem struct{ _AnyCmd[OneRes] }

func (_CmdAPI) SRem(key string, members ...any) CmdSRem {
	return CmdSRem{newAnyCmd[OneRes]("SREM", concatArgs([]any{key}, members)...)}
}

// CmdSIsMember prepares SISMEMBER.
type CmdSIsMember struct{ _AnyCmd[OneRes] }

func (_CmdAPI) SIsMember(key string, member any) CmdSIsMember {
	return CmdSIsMember{newAnyCmd[OneRes]("SISMEMBER", key, member)}
}

// CmdSMIsMember prepares SMISMEMBER.
type CmdSMIsMember struct{ _AnyCmd[MGetRes] }

func (_CmdAPI) SMIsMember(key string, members ...any) CmdSMIsMember {
	return CmdSMIsMember{newAnyCmd[MGetRes]("SMISMEMBER", concatArgs([]any{key}, members)...)}
}

// CmdSMembers prepares SMEMBERS.
type CmdSMembers struct{ _KeyCmd[MGetRes] }

func (_CmdAPI) SMembers(key string) CmdSMembers {
	return CmdSMembers{newKeyCmd[MGetRes]("SMEMBERS", key)}
}

// CmdSCard prepares SCARD.
type CmdSCard struct{ _KeyCmd[OneRes] }

func (_CmdAPI) SCard(key string) CmdSCard {
	return CmdSCard{newKeyCmd[OneRes]("SCARD", key)}
}

// CmdSPop prepares SPOP.
type CmdSPop struct{ _AnyCmd[MGetRes] }

func (_CmdAPI) SPop(key string, count ...int64) CmdSPop {
	return CmdSPop{newAnyCmd[MGetRes]("SPOP", concatArgs([]any{key}, count)...)}
}

// CmdSRandMember prepares SRANDMEMBER.
type CmdSRandMember struct{ _AnyCmd[MGetRes] }

func (_CmdAPI) SRandMember(key string, count ...int64) CmdSRandMember {
	return CmdSRandMember{newAnyCmd[MGetRes]("SRANDMEMBER", concatArgs([]any{key}, count)...)}
}

// CmdSMove prepares SMOVE.
type CmdSMove struct{ _AnyCmd[OneRes] }

func (_CmdAPI) SMove(source, destination string, member any) CmdSMove {
	return CmdSMove{newAnyCmd[OneRes]("SMOVE", source, destination, member)}
}

// CmdSDiff prepares SDIFF.
type CmdSDiff struct{ _StrCmd[MGetRes] }

func (_CmdAPI) SDiff(keys ...string) CmdSDiff {
	return CmdSDiff{newStrCmd[MGetRes]("SDIFF", keys)}
}

// CmdSInter prepares SINTER.
type CmdSInter struct{ _StrCmd[MGetRes] }

func (_CmdAPI) SInter(keys ...string) CmdSInter {
	return CmdSInter{newStrCmd[MGetRes]("SINTER", keys)}
}

// CmdSUnion prepares SUNION.
type CmdSUnion struct{ _StrCmd[MGetRes] }

func (_CmdAPI) SUnion(keys ...string) CmdSUnion {
	return CmdSUnion{newStrCmd[MGetRes]("SUNION", keys)}
}

// CmdSScan prepares SSCAN.
type CmdSScan struct{ _AnyCmd[ScanRes] }

func (_CmdAPI) SScan(key string, cursor uint64, options ...any) CmdSScan {
	return CmdSScan{newAnyCmd[ScanRes]("SSCAN", concatArgs([]any{key, cursor}, options)...)}
}
