package dev

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const scopeName = "seagull-rpc"

type exporters struct {
	logs                          *sdklog.LoggerProvider
	metrics                       *sdkmetric.MeterProvider
	logger                        otellog.Logger
	counter, input, output, items metric.Int64Counter
	elapsed                       metric.Int64Histogram
}

func (e *exporters) shutdown(ctx context.Context) error {
	return errors.Join(e.logs.Shutdown(ctx), e.metrics.Shutdown(ctx))
}

// Export sends traces, logs and metrics to an OTLP/HTTP base URL. It does not
// start a viewer or retain a second copy of telemetry. A URL ending in
// /v1/traces also selects the sibling /v1/logs and /v1/metrics endpoints.
func Export(ctx context.Context, endpoint string, opts ...Option) (*Runtime, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("OTLP requires an HTTP or HTTPS base URL")
	}
	base := strings.TrimSuffix(strings.TrimRight(u.String(), "/"), "/v1/traces")
	const timeout = 3 * time.Second
	traces, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(base+"/v1/traces"), otlptracehttp.WithTimeout(timeout))
	if err != nil {
		return nil, err
	}
	processor := sdktrace.NewBatchSpanProcessor(traces, sdktrace.WithBatchTimeout(250*time.Millisecond), sdktrace.WithMaxExportBatchSize(128))
	rt, err := start(ctx, nil, append(opts, Process(processor))...)
	if err != nil {
		return nil, errors.Join(err, processor.Shutdown(ctx))
	}
	remote, err := newExporters(ctx, base)
	if err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	rt.remote = remote
	rt.totals.Export = remote.measure
	rt.watch()
	return rt, nil
}

func newExporters(ctx context.Context, base string) (*exporters, error) {
	logSink, err := otlploghttp.New(ctx, otlploghttp.WithEndpointURL(base+"/v1/logs"), otlploghttp.WithTimeout(3*time.Second))
	if err != nil {
		return nil, err
	}
	metricSink, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(base+"/v1/metrics"), otlpmetrichttp.WithTimeout(3*time.Second),
		otlpmetrichttp.WithTemporalitySelector(func(sdkmetric.InstrumentKind) metricdata.Temporality { return metricdata.DeltaTemporality }))
	if err != nil {
		return nil, errors.Join(err, logSink.Shutdown(ctx))
	}
	e := &exporters{
		logs:    sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewBatchProcessor(logSink, sdklog.WithExportInterval(250*time.Millisecond)))),
		metrics: sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricSink, sdkmetric.WithInterval(5*time.Second))), sdkmetric.WithCardinalityLimit(maxSeries)),
	}
	e.logger = e.logs.Logger(scopeName)
	m := e.metrics.Meter(scopeName)
	for _, d := range []struct {
		target     *metric.Int64Counter
		name, unit string
	}{
		{&e.counter, "seagull.counter", "1"},
		{&e.input, "seagull.stage.input", "By"},
		{&e.output, "seagull.stage.output", "By"},
		{&e.items, "seagull.stage.items", "1"},
	} {
		*d.target, err = m.Int64Counter(d.name, metric.WithUnit(d.unit))
		if err != nil {
			return nil, errors.Join(err, e.shutdown(ctx))
		}
	}
	e.elapsed, err = m.Int64Histogram("seagull.stage.duration", metric.WithUnit("ns"), metric.WithExplicitBucketBoundaries(durationBuckets()...))
	if err != nil {
		return nil, errors.Join(err, e.shutdown(ctx))
	}
	return e, nil
}

func durationBuckets() []float64 {
	bounds := make([]float64, 39)
	for n := range bounds {
		bounds[n] = float64((uint64(1) << n) - 1)
	}
	return bounds
}

func (e *exporters) measure(side, transport, flow, name string, d time.Duration, input, output, items int) {
	ctx := context.Background()
	a := metric.WithAttributes(attribute.String("seagull.side", side), attribute.String("network.transport", transport),
		attribute.String("seagull.flow", flow), attribute.String("seagull.stage", name))
	e.elapsed.Record(ctx, int64(d), a)
	if input > 0 {
		e.input.Add(ctx, int64(input), a)
	}
	if output > 0 {
		e.output.Add(ctx, int64(output), a)
	}
	if items > 0 {
		e.items.Add(ctx, int64(items), a)
	}
}

func (e *exporters) emit(ctx context.Context, r logEntry) {
	var rec otellog.Record
	rec.SetTimestamp(r.Time)
	rec.SetSeverityText(r.Level)
	switch r.Level {
	case "ERROR":
		rec.SetSeverity(otellog.SeverityError)
	case "WARN":
		rec.SetSeverity(otellog.SeverityWarn)
	case "DEBUG":
		rec.SetSeverity(otellog.SeverityDebug)
	default:
		rec.SetSeverity(otellog.SeverityInfo)
	}
	rec.SetBody(attribute.StringValue(r.Message))
	rec.AddAttributes(attribute.String("seagull.service", r.Service), attribute.String("seagull.side", r.Side), attribute.String("rpc.method", r.Method),
		attribute.String("seagull.session.id", r.SessionID), attribute.String("seagull.user.id", r.UserID), attribute.String("seagull.role", r.Role),
		attribute.String("seagull.node", r.Node), attribute.String("network.transport", r.Transport), attribute.String("seagull.error.id", r.ErrorID))
	for k, v := range r.Attributes {
		rec.AddAttributes(attribute.String("app."+k, v))
	}
	e.logger.Emit(ctx, rec)
}
