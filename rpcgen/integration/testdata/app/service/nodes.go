package service

import s "github.com/seagull-rpc/seagull-rpc/rpc"

const chatProfile = "ch" + "at"

var (
	_ = s.NewNode[ChatNode](chatProfile)
	_ = s.NewNode[AuthNode]("auth")
)
