package server

import (
	"context"
	"io"

	"github.com/v-grabko1999/seagull-rpc/protocol"
)

// FileStorage creates a temporary destination in the authorized session context.
type FileStorage interface {
	Begin(context.Context, protocol.UploadMeta) (PendingFile, error)
}

// FileLookup enables lookup by content ID after destination authorization. Without this
// interface, the store receives a full upload through Begin.
type FileLookup interface {
	Exists(context.Context, string, string) (bool, error)
}

// PendingFile receives a file incrementally. Write must stop when the Begin context is
// canceled. Commit publishes the entire file atomically. A failed commit must leave no
// partial result visible. Abort removes temporary data and is idempotent.
type PendingFile interface {
	io.Writer
	Commit(context.Context) (protocol.StoredFile, error)
	Abort(context.Context) error
}
