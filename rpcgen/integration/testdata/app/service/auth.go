package service

import (
	"sync/atomic"

	"fixture/contracts"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

var LocalChecks atomic.Int64

// Auth is a public root only in this fixture. Every Chat implementation
// also holds its own ordinary Auth dependency, even with a live Auth node.
type Auth struct {
	AuthNode
	checks atomic.Int64
}

func NewAuth() *Auth { return &Auth{} }

func (a *Auth) Check(rpc.Request) { a.checks.Add(1); LocalChecks.Add(1) }

func (a *Auth) Status(_ rpc.Request, _ *contracts.Request, out *contracts.Response) error {
	out.Local = int(a.checks.Load())
	return nil
}
