package redix

// CmdPublish prepares PUBLISH.
type CmdPublish struct{ _AnyCmd[OneRes] }

func (CmdAPI) Publish(channel string, msg any) CmdPublish {
	return CmdPublish{newAnyCmd[OneRes]("PUBLISH", channel, msg)}
}

// CmdSPublish prepares SPUBLISH.
type CmdSPublish struct{ _AnyCmd[OneRes] }

func (CmdAPI) SPublish(channel string, msg any) CmdSPublish {
	return CmdSPublish{newAnyCmd[OneRes]("SPUBLISH", channel, msg)}
}
