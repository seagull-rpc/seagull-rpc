package contracts

import "github.com/seagull-rpc/seagull-rpc/rpc"

type Request struct{ rpc.Public }
type Response struct{ Room, Local int }
