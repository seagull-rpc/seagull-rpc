package service

import (
	"context"

	"fixture/contracts"
	"fixture/local"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type Room interface {
	Increment(context.Context) (int, error)
}

type Middle struct {
	r    Room
	auth *Auth
}

func NewMiddle(r Room, auth *Auth) *Middle { return &Middle{r: r, auth: auth} }
func (m *Middle) Run(r rpc.Request) (int, error) {
	m.auth.Check(r)
	return m.r.Increment(r)
}

type ChatNode struct{}
type AuthNode struct{}

type Chat struct {
	m *Middle
	s *local.State
	ChatNode
}

func NewChat(m *Middle, s *local.State) *Chat { return &Chat{m: m, s: s} }
func (c *Chat) Query(r rpc.Request, _ *contracts.Request, out *contracts.Response) error {
	v, e := c.m.Run(r)
	out.Room = v
	out.Local = c.s.Increment()
	return e
}

type Audit struct {
	m *Middle
	s *local.State
	ChatNode
}

func NewAudit(m *Middle, s *local.State) *Audit { return &Audit{m: m, s: s} }
func (c *Audit) Query(r rpc.Request, _ *contracts.Request, out *contracts.Response) error {
	v, e := c.m.Run(r)
	out.Room = v
	out.Local = c.s.Increment()
	return e
}
