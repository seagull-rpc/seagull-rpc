package seagull_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/v-grabko1999/seagull-rpc"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

func ExampleServiceTelemetry() {
	runtime, err := dev.Local(context.Background())
	if err != nil {
		panic(err)
	}
	defer runtime.Close()

	ctx := runtime.Context()
	metrics := seagull.ServiceTelemetry(ctx, "Catalog")
	logger := seagull.ServiceLogger(ctx, "Catalog")

	// In a service method, use the incoming request as the parent.
	ctx, span := metrics.Start(ctx, "Catalog.Index")
	defer span.End()
	titles := []string{"Install", "Configure", "Run"}
	start := time.Now()
	index := strings.Join(titles, "\n")
	metrics.Record(ctx, telemetry.Measurement{
		Name: "index", Duration: time.Since(start), OutputBytes: int64(len(index)),
	})
	metrics.Counter("articles").Add(ctx, int64(len(titles)))
	logger.InfoContext(ctx, "Index updated", "articles", len(titles))

	for _, m := range runtime.Metrics() {
		if m.Stage == "index" {
			fmt.Println(m.Flow, m.Stage, m.Count, m.OutputBytes)
		}
	}
	// Output: Catalog index 1 21
}
