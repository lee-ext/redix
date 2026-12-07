package redix

// CmdPublish prepares PUBLISH.
type CmdPublish struct{ cmdSpec[OneRes] }

func (_CmdAPI) Publish(channel string, msg any) CmdPublish {
	return CmdPublish{newCmd[OneRes]("PUBLISH", channel, msg)}
}

// CmdSPublish prepares SPUBLISH.
type CmdSPublish struct{ cmdSpec[OneRes] }

func (_CmdAPI) SPublish(channel string, msg any) CmdSPublish {
	return CmdSPublish{newCmd[OneRes]("SPUBLISH", channel, msg)}
}
