package rpc_test

import (
	"fmt"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Bind infers the request and response types from the handler. A registry
// exposes only the methods that the application registers.
func ExampleBind() {
	type Query struct{ Title string }
	type Result struct{ Size int }

	methods := rpc.NewRegistry()
	rpc.Bind(methods, "Notes.Size", func(_ rpc.Request, q *Query, result *Result) error {
		result.Size = len(q.Title)
		return nil
	})
	methods.RequireRoles("Notes.Size", "reader", "editor")
	fmt.Println(methods.MethodNames())
	// Output: [Notes.Size]
}
