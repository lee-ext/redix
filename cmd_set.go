package redix

// Sets.

// CmdSAdd prepares SADD.
type CmdSAdd struct{ cmdSpec[OneRes] }

func (_CmdAPI) SAdd(key string, members ...any) CmdSAdd {
	return CmdSAdd{newCmd[OneRes]("SADD", cmdArgs([]any{key}, members)...)}
}

// CmdSRem prepares SREM.
type CmdSRem struct{ cmdSpec[OneRes] }

func (_CmdAPI) SRem(key string, members ...any) CmdSRem {
	return CmdSRem{newCmd[OneRes]("SREM", cmdArgs([]any{key}, members)...)}
}

// CmdSIsMember prepares SISMEMBER.
type CmdSIsMember struct{ cmdSpec[OneRes] }

func (_CmdAPI) SIsMember(key string, member any) CmdSIsMember {
	return CmdSIsMember{newCmd[OneRes]("SISMEMBER", key, member)}
}

// CmdSMIsMember prepares SMISMEMBER.
type CmdSMIsMember struct{ cmdSpec[MGetRes] }

func (_CmdAPI) SMIsMember(key string, members ...any) CmdSMIsMember {
	return CmdSMIsMember{newCmd[MGetRes]("SMISMEMBER", cmdArgs([]any{key}, members)...)}
}

// CmdSMembers prepares SMEMBERS.
type CmdSMembers struct{ cmdKey[MGetRes] }

func (_CmdAPI) SMembers(key string) CmdSMembers {
	return CmdSMembers{newKeyCmd[MGetRes]("SMEMBERS", key)}
}

// CmdSCard prepares SCARD.
type CmdSCard struct{ cmdKey[OneRes] }

func (_CmdAPI) SCard(key string) CmdSCard {
	return CmdSCard{newKeyCmd[OneRes]("SCARD", key)}
}

// CmdSPop prepares SPOP.
type CmdSPop struct{ cmdSpec[MGetRes] }

func (_CmdAPI) SPop(key string, count ...int64) CmdSPop {
	return CmdSPop{newCmd[MGetRes]("SPOP", cmdArgs([]any{key}, count)...)}
}

// CmdSRandMember prepares SRANDMEMBER.
type CmdSRandMember struct{ cmdSpec[MGetRes] }

func (_CmdAPI) SRandMember(key string, count ...int64) CmdSRandMember {
	return CmdSRandMember{newCmd[MGetRes]("SRANDMEMBER", cmdArgs([]any{key}, count)...)}
}

// CmdSMove prepares SMOVE.
type CmdSMove struct{ cmdSpec[OneRes] }

func (_CmdAPI) SMove(source, destination string, member any) CmdSMove {
	return CmdSMove{newCmd[OneRes]("SMOVE", source, destination, member)}
}

// CmdSDiff prepares SDIFF.
type CmdSDiff struct{ cmdStrings[MGetRes] }

func (_CmdAPI) SDiff(keys ...string) CmdSDiff {
	return CmdSDiff{newStringsCmd[MGetRes]("SDIFF", keys)}
}

// CmdSInter prepares SINTER.
type CmdSInter struct{ cmdStrings[MGetRes] }

func (_CmdAPI) SInter(keys ...string) CmdSInter {
	return CmdSInter{newStringsCmd[MGetRes]("SINTER", keys)}
}

// CmdSUnion prepares SUNION.
type CmdSUnion struct{ cmdStrings[MGetRes] }

func (_CmdAPI) SUnion(keys ...string) CmdSUnion {
	return CmdSUnion{newStringsCmd[MGetRes]("SUNION", keys)}
}

// CmdSScan prepares SSCAN.
type CmdSScan struct{ cmdSpec[ScanRes] }

func (_CmdAPI) SScan(key string, cursor uint64, options ...any) CmdSScan {
	return CmdSScan{newCmd[ScanRes]("SSCAN", cmdArgs([]any{key, cursor}, options)...)}
}
