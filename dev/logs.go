package dev

import (
	"context"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

const (
	maxLogs  = 2048
	maxAttrs = 16
)

// Only explicit, scalar diagnostic fields enter a projection. Do not call
// String or Error on arbitrary application objects.
var privateField = regexp.MustCompile(`(?i)pass(word|wd)?|secret|token|cookie|auth|key|cred|body|payload|header|email|ticket|private|arg(ument)?s?|bearer|session|raw|query|principal|values`)
var privateValue = regexp.MustCompile(`(?i)\b(bearer|basic)\s+\S+|(password|secret|token|authorization|cookie|private.?key)\s*[:=]|-----BEGIN [A-Z ]*PRIVATE KEY-----`)
var correlation = regexp.MustCompile(`^[a-f0-9]{32}$`)

func safeText(v string, limit int) string {
	if !utf8.ValidString(v) || privateValue.MatchString(v) {
		return "[redacted]"
	}
	if len(v) > limit {
		v = v[:limit]
		for !utf8.ValidString(v) {
			v = v[:len(v)-1]
		}
	}
	return strings.Clone(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, v))
}

func attributes(attrs []slog.Attr) map[string]string {
	var out map[string]string
	for _, a := range attrs {
		if len(out) >= maxAttrs {
			break
		}
		switch a.Value.Kind() {
		case slog.KindString, slog.KindInt64, slog.KindUint64, slog.KindFloat64, slog.KindBool, slog.KindDuration, slog.KindTime:
			storeField(&out, a.Key, a.Value.String())
		}
	}
	return out
}

func storeField(out *map[string]string, k, v string) {
	if len(*out) >= maxAttrs || label(k) == "" || privateField.MatchString(k) {
		return
	}
	if *out == nil {
		*out = make(map[string]string)
	}
	(*out)[k] = safeText(v, 256)
}

type logEntry struct {
	Time                                                    time.Time
	Level, Message, Service, Side, Method, Transport        string
	SessionID, UserID, Role, Node, TraceID, SpanID, ErrorID string
	Attributes                                              map[string]string
}

type logHistory struct {
	mu   sync.Mutex
	ring []logEntry
	at   int
	seen map[string]struct{}
}

func (h *logHistory) add(r logEntry) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r.ErrorID != "" {
		if _, exists := h.seen[r.ErrorID]; exists {
			return
		}
		if h.seen == nil {
			h.seen = make(map[string]struct{})
		}
		h.seen[r.ErrorID] = struct{}{}
	}
	if len(h.ring) < maxLogs {
		h.ring = append(h.ring, r)
		return
	}
	delete(h.seen, h.ring[h.at].ErrorID)
	h.ring[h.at] = r
	h.at = (h.at + 1) % maxLogs
}

func (h *logHistory) recent() []logEntry {
	h.mu.Lock()
	defer h.mu.Unlock()
	rows := make([]logEntry, 0, len(h.ring))
	for i := len(h.ring) - 1; i >= 0; i-- {
		rows = append(rows, h.ring[(h.at+i)%len(h.ring)])
	}
	return rows
}

type logHandler struct {
	rt             *Runtime
	service, group string
	attrs          []slog.Attr
}

func (h logHandler) Enabled(context.Context, slog.Level) bool { return h.rt.ctx.Err() == nil }
func (h logHandler) WithAttrs(as []slog.Attr) slog.Handler {
	h.attrs = slices.Clone(h.attrs)
	for _, a := range as {
		a.Key = h.group + a.Key
		h.attrs = append(h.attrs, a)
	}
	return h
}
func (h logHandler) WithGroup(name string) slog.Handler {
	if name != "" {
		h.group += name + "."
	}
	return h
}

func (h logHandler) Handle(ctx context.Context, r slog.Record) error {
	id := observe.IdentityOf(ctx)
	entry := logEntry{
		Time: r.Time.UTC(), Level: r.Level.String(), Message: safeText(r.Message, 512),
		Service: h.service, Side: side(ctx), Method: label(id.Method), Transport: label(id.Transport),
		SessionID: inspect.SessionRef(id.Session), UserID: label(id.User), Role: label(id.Role),
		Node: label(id.Node), ErrorID: id.ErrorID,
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		entry.TraceID = sc.TraceID().String()
		entry.SpanID = sc.SpanID().String()
	}
	as := slices.Clone(h.attrs)
	r.Attrs(func(a slog.Attr) bool { a.Key = h.group + a.Key; as = append(as, a); return len(as) < maxAttrs })
	entry.Attributes = attributes(as)
	if h.rt.remote != nil {
		h.rt.remote.emit(ctx, entry)
	} else {
		h.rt.logs.add(entry)
	}
	return nil
}
