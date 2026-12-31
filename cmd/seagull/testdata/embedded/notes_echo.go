package service

import (
	"fmt"
	"os"

	"example.org/project/contracts"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func (s *Notes) Echo(_ rpc.Request, q *contracts.NotesEchoRequest, out *contracts.NotesEchoResponse) error {
	out.Value = fmt.Sprintf("%d|%s", os.Getpid(), s.format.Format(q.Value))
	return nil
}
