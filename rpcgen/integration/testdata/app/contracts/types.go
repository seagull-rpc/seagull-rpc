package contracts

import "github.com/v-grabko1999/seagull-rpc/rpc"

type Request struct{ rpc.Public }
type Response struct{ Room, Local int }
