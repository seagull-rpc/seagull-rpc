package dev

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	otlp "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func validProtoSpan() *otlp.Span {
	return &otlp.Span{TraceId: bytes.Repeat([]byte{1}, 16), SpanId: bytes.Repeat([]byte{2}, 8), Name: "Chat.Send", Kind: otlp.Span_SPAN_KIND_CLIENT, StartTimeUnixNano: 1_000_000, EndTimeUnixNano: 2_000_000}
}
func stringAttr(k, v string) *common.KeyValue {
	return &common.KeyValue{Key: k, Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: v}}}
}
func intAttr(k string, v int64) *common.KeyValue {
	return &common.KeyValue{Key: k, Value: &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: v}}}
}
func exportBody(t *testing.T, groups ...*otlp.ScopeSpans) []byte {
	t.Helper()
	b, err := proto.Marshal(&collector.ExportTraceServiceRequest{ResourceSpans: []*otlp.ResourceSpans{{ScopeSpans: groups}}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func group(scope string, spans ...*otlp.Span) *otlp.ScopeSpans {
	return &otlp.ScopeSpans{Scope: &common.InstrumentationScope{Name: scope}, Spans: spans}
}

func TestParseSpanBoundariesAndSteps(t *testing.T) {
	for name, change := range map[string]func(*otlp.Span){
		"zero trace": func(s *otlp.Span) { s.TraceId = make([]byte, 16) }, "short span": func(s *otlp.Span) { s.SpanId = []byte{1} },
		"bad name": func(s *otlp.Span) { s.Name = "bad name" }, "zero start": func(s *otlp.Span) { s.StartTimeUnixNano = 0 },
		"backwards": func(s *otlp.Span) { s.EndTimeUnixNano = s.StartTimeUnixNano - 1 }, "too long": func(s *otlp.Span) { s.EndTimeUnixNano = s.StartTimeUnixNano + uint64(24*time.Hour) + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			s := validProtoSpan()
			change(s)
			if _, _, ok := parseSpan(s); ok {
				t.Fatal("invalid span accepted")
			}
		})
	}
	s := validProtoSpan()
	s.Attributes = []*common.KeyValue{stringAttr("seagull.side", "server"), stringAttr("network.transport", "ws"), stringAttr("ignored", "PRIVATE")}
	s.Events = []*otlp.Span_Event{{Name: "seagull.event.wait", TimeUnixNano: s.StartTimeUnixNano - 50, Attributes: []*common.KeyValue{intAttr("seagull.duration_ns", 80), intAttr("seagull.input_bytes", 12), stringAttr("seagull.flow", "request"), stringAttr("ignored", "PRIVATE")}}, {Name: "unrelated", TimeUnixNano: s.StartTimeUnixNano}}
	for i := 0; i < 140; i++ {
		s.Events = append(s.Events, &otlp.Span_Event{Name: "seagull.write", TimeUnixNano: s.StartTimeUnixNano + uint64(i)})
	}
	for i := 0; i < 10; i++ {
		s.Links = append(s.Links, &otlp.Span_Link{TraceId: bytes.Repeat([]byte{byte(i + 3)}, 16), SpanId: bytes.Repeat([]byte{1}, 8)})
	}
	_, got, ok := parseSpan(s)
	if !ok || got.Side != "server" || got.Transport != "ws" || len(got.Steps) != 128 || len(got.Links) != 8 {
		t.Fatalf("projection %+v", got)
	}
	first := got.Steps[0]
	if first.Stage != "event.wait" || first.OffsetNS != -50 || first.DurationNS != 80 || first.InputBytes != 12 || first.Flow != "request" {
		t.Fatalf("step %+v", first)
	}
	raw, _ := json.Marshal(got)
	if bytes.Contains(raw, []byte("PRIVATE")) {
		t.Fatal("unlisted attribute retained")
	}
}

func TestReceiverFiltersAndReportsMalformedSpans(t *testing.T) {
	rt := &Runtime{store: newHistory(10, 100, 1000)}
	good := validProtoSpan()
	bad := validProtoSpan()
	bad.SpanId = nil
	ignored := validProtoSpan()
	ignored.TraceId = bytes.Repeat([]byte{9}, 16)
	body := exportBody(t, group("seagull-rpc", good, bad), group("foreign-instrumentation", ignored))
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-protobuf")
	w := httptest.NewRecorder()
	rt.Receiver().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatal(w.Code)
	}
	var response collector.ExportTraceServiceResponse
	if err := proto.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.GetPartialSuccess().GetRejectedSpans() != 1 || len(rt.store.index().Traces) != 1 {
		t.Fatalf("partial=%+v traces=%+v", response.GetPartialSuccess(), rt.store.index())
	}
	for _, tc := range []struct {
		name, media, encoding string
		body                  []byte
		status                int
	}{
		{"wrong type", "application/json", "", nil, http.StatusUnsupportedMediaType},
		{"compressed", "application/x-protobuf", "gzip", nil, http.StatusUnsupportedMediaType},
		{"invalid protobuf", "application/x-protobuf", "", []byte{0xff}, http.StatusBadRequest},
		{"oversized", "application/x-protobuf", "", make([]byte, (4<<20)+1), http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(tc.body))
			r.Header.Set("Content-Type", tc.media)
			if tc.encoding != "" {
				r.Header.Set("Content-Encoding", tc.encoding)
			}
			w := httptest.NewRecorder()
			rt.Receiver().ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("status %d", w.Code)
			}
		})
	}
	w = httptest.NewRecorder()
	rt.Receiver().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/traces", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("receiver exposed viewer %d", w.Code)
	}
}

func TestViewerHostOriginAndReadOnlyRoutes(t *testing.T) {
	rt := &Runtime{store: newHistory(3, 10, 10), address: "127.0.0.1:6060", rate: 0.5}
	rt.store.add("trace", span{ID: "span", Method: "Notes.Echo"})
	handler := rt.routes()
	for _, tc := range []struct {
		host, origin string
		status       int
	}{
		{"127.0.0.1:6060", "", http.StatusOK}, {"localhost:6060", "http://localhost:6060", http.StatusOK},
		{"example.invalid:6060", "", http.StatusForbidden}, {"localhost:6060", "https://localhost:6060", http.StatusForbidden},
	} {
		t.Run(fmt.Sprintf("%s/%s", tc.host, tc.origin), func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://"+tc.host+"/api/traces", nil)
			r.Host = tc.host
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("status %d", w.Code)
			}
			if tc.status == http.StatusOK && (w.Header().Get("Cache-Control") != "no-store" || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json")) {
				t.Fatalf("headers %+v", w.Header())
			}
		})
	}
	for path, status := range map[string]int{"/api/traces/trace": http.StatusOK, "/api/traces/missing": http.StatusNotFound, "/api/stages": http.StatusOK} {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:6060"+path, nil)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s status %d", path, w.Code)
		}
	}
}
