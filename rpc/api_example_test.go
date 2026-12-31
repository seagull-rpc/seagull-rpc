package rpc_test

import (
	"errors"
	"fmt"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func ExamplePermission() {
	perm := rpc.AllowOnly("Notes")
	perm.Deny("Notes.Delete")

	fmt.Println(perm.Allows("Notes.Read"))
	fmt.Println(perm.Allows("Notes.Delete"))
	fmt.Println(perm.Allows("Admin.List"))

	// Output:
	// true
	// false
	// false
}

func ExampleInvalid() {
	err := rpc.Invalid("Title", "required")

	var invalid *rpc.Error
	if errors.As(err, &invalid) && invalid.Code == rpc.InvalidArgument {
		fmt.Printf("%s: %s\n", invalid.Field, invalid.Msg)
	}

	// Output: Title: required
}
