package seagull

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Telemetry is injected into a factory parameter by rpcgen. Keep it in a named
// field on the service and pass the current rpc.Request to each operation.
type Telemetry interface{ telemetry.Telemetry }

// Logger is injected independently from Telemetry. A *slog.Logger can also be
// passed directly to a handwritten constructor.
type Logger interface{ telemetry.Logger }

// ServiceTelemetry resolves a service-scoped instrument when building an
// application or worker. With no provider it is safe to call and does no work.
func ServiceTelemetry(ctx context.Context, service string) Telemetry {
	return telemetry.FromContext(ctx).Telemetry(service)
}

// ServiceLogger resolves a contextual logger for a named service.
func ServiceLogger(ctx context.Context, service string) Logger {
	return telemetry.FromContext(ctx).Logger(service)
}
