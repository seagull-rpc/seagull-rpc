package channel_test

import (
	"fmt"

	"github.com/v-grabko1999/seagull-rpc/channel"
)

func ExampleStats_HasPath() {
	stats := channel.Stats{
		ID:       "session",
		PathID:   "new-route",
		Draining: []string{"old-route"},
	}

	// An existing call can still receive its reply on the draining route.
	fmt.Println(stats.HasPath("old-route"))
	fmt.Println(stats.HasPath("new-route"))
	fmt.Println(stats.HasPath("unknown-route"))
	// Output:
	// true
	// true
	// false
}
