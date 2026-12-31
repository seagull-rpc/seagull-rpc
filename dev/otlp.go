package dev

import (
	"bytes"
	"encoding/hex"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	logs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	otlp "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func protoAttrs(attrs []*common.KeyValue, put func(string, string, int64)) {
	for _, a := range attrs {
		value := a.GetValue()
		put(a.GetKey(), value.GetStringValue(), value.GetIntValue())
	}
}
func idHex(b []byte, size int) string {
	if len(b) != size || bytes.Equal(b, make([]byte, size)) {
		return ""
	}
	return hex.EncodeToString(b)
}
func parseSpan(s *otlp.Span) (string, span, bool) {
	tid, sid := idHex(s.GetTraceId(), 16), idHex(s.GetSpanId(), 8)
	begin, end := s.GetStartTimeUnixNano(), s.GetEndTimeUnixNano()
	if tid == "" || sid == "" || begin == 0 || end < begin || end-begin > uint64(24*time.Hour) || label(s.GetName()) == "" {
		return "", span{}, false
	}
	kind := strings.ToLower(strings.TrimPrefix(s.GetKind().String(), "SPAN_KIND_"))
	v := span{ID: sid, Parent: idHex(s.ParentSpanId, 8), Kind: kind, Method: s.Name,
		StartUS: int64(begin / 1000), DurationNS: int64(end - begin), Error: s.GetStatus().GetCode() == otlp.Status_STATUS_CODE_ERROR}
	protoAttrs(s.Attributes, v.attr)
	for _, event := range s.Events {
		if len(v.Steps) >= 128 {
			break
		}
		step, ok := newStep(event.GetName(), time.Duration(event.GetTimeUnixNano()-begin))
		if !ok {
			continue
		}
		protoAttrs(event.GetAttributes(), step.attr)
		if step.DurationNS >= 0 && step.DurationNS <= int64(24*time.Hour) {
			v.Steps = append(v.Steps, step)
		}
	}
	for _, l := range s.Links {
		tr, sp := idHex(l.GetTraceId(), 16), idHex(l.GetSpanId(), 8)
		if tr != "" && sp != "" && len(v.Links) < 8 {
			v.Links = append(v.Links, link{tr, sp})
		}
	}
	return tid, v, true
}

// Receive OTLP/HTTP protobuf from local Seagull SDKs. The receiver never
// forwards spans to another exporter. Unknown instrumentation is discarded.
func (rt *Runtime) receive(w http.ResponseWriter, r *http.Request) {
	content, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if content != "application/x-protobuf" || r.Header.Get("Content-Encoding") != "" {
		http.Error(w, "OTLP/HTTP protobuf", http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil {
		http.Error(w, "OTLP", http.StatusRequestEntityTooLarge)
		return
	}
	var request proto.Message
	switch r.URL.Path {
	case "/v1/traces":
		request = &collector.ExportTraceServiceRequest{}
	case "/v1/logs":
		request = &logs.ExportLogsServiceRequest{}
	case "/v1/metrics":
		request = &metrics.ExportMetricsServiceRequest{}
	default:
		http.NotFound(w, r)
		return
	}
	opts := proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 32}
	if err := opts.Unmarshal(body, request); err != nil {
		http.Error(w, "OTLP", http.StatusBadRequest)
		return
	}
	var response proto.Message
	switch batch := request.(type) {
	case *collector.ExportTraceServiceRequest:
		response = rt.receiveTraces(batch)
	case *logs.ExportLogsServiceRequest:
		response = rt.receiveLogs(batch)
	case *metrics.ExportMetricsServiceRequest:
		response = rt.receiveMetrics(batch)
	}
	data, _ := proto.Marshal(response)
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(data)
}

func knownScope(name string) bool { return name == scopeName || name == "seagull-rpc-ts" }

func (rt *Runtime) receiveTraces(batch *collector.ExportTraceServiceRequest) proto.Message {
	var rejected int64
	for _, resource := range batch.ResourceSpans {
		for _, group := range resource.GetScopeSpans() {
			scope := group.GetScope().GetName()
			if !knownScope(scope) {
				continue
			}
			for _, s := range group.GetSpans() {
				id, sp, ok := parseSpan(s)
				if !ok {
					rejected++
					continue
				}
				rt.store.add(id, sp)
			}
		}
	}
	response := &collector.ExportTraceServiceResponse{}
	if rejected != 0 {
		response.PartialSuccess = &collector.ExportTracePartialSuccess{RejectedSpans: rejected, ErrorMessage: "invalid Seagull span"}
	}
	return response
}

// Receiver exposes only OTLP ingestion for a separately secured internal
// diagnostics network. It never serves the viewer, trace list or metrics.
func (rt *Runtime) Receiver() http.Handler {
	mux := http.NewServeMux()
	if rt.store != nil {
		rt.ingestionRoutes(mux)
	}
	return mux
}

func (rt *Runtime) ingestionRoutes(mux *http.ServeMux) {
	for _, path := range []string{"/v1/traces", "/v1/logs", "/v1/metrics"} {
		mux.HandleFunc("POST "+path, rt.receive)
	}
}

func (rt *Runtime) receiveLogs(batch *logs.ExportLogsServiceRequest) proto.Message {
	var rejected int64
	for _, res := range batch.ResourceLogs {
		for _, scope := range res.GetScopeLogs() {
			if !knownScope(scope.GetScope().GetName()) {
				continue
			}
			for _, record := range scope.GetLogRecords() {
				at := record.GetTimeUnixNano()
				text := record.GetBody().GetStringValue()
				if at == 0 || at > 1<<63-1 || text == "" {
					rejected++
					continue
				}
				var s span
				protoAttrs(record.GetAttributes(), func(k, v string, n int64) {
					if k == "rpc.method" {
						s.Method = label(v)
						return
					}
					s.attr(k, v, n)
				})
				level := record.GetSeverityText()
				switch level {
				case "DEBUG", "WARN", "INFO", "ERROR":
				default:
					level = "INFO"
				}
				rt.logs.add(logEntry{
					Time: time.Unix(0, int64(at)).UTC(), Level: level, Message: safeText(text, 512),
					Service: s.Service, Method: s.Method, Side: s.Side, Node: s.Node, Role: s.Role, SessionID: s.SessionID, UserID: s.UserID,
					TraceID: idHex(record.GetTraceId(), 16), SpanID: idHex(record.GetSpanId(), 8), ErrorID: s.ErrorID, Transport: s.Transport,
					Attributes: s.Attributes,
				})
			}
		}
	}
	response := &logs.ExportLogsServiceResponse{}
	if rejected != 0 {
		response.PartialSuccess = &logs.ExportLogsPartialSuccess{RejectedLogRecords: rejected, ErrorMessage: "invalid Seagull log"}
	}
	return response
}
