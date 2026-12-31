package service

import s "github.com/v-grabko1999/seagull-rpc/rpc"

const chatProfile = "ch" + "at"

var (
	_ = s.NewNode[ChatNode](chatProfile)
	_ = s.NewNode[AuthNode]("auth")
)
