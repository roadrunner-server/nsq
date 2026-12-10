package nsqjobs

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nsqio/go-nsq"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type fakeQueue struct {
	items chan jobs.Job
}

func (q *fakeQueue) Insert(item jobs.Job) { q.items <- item }
func (*fakeQueue) Remove(string) []jobs.Job {
	return nil
}
func (q *fakeQueue) ExtractMin() jobs.Job { return <-q.items }
func (q *fakeQueue) Len() uint64          { return uint64(len(q.items)) }

type traceTestCfg struct {
	addr      string
	configKey string
}

func (c *traceTestCfg) UnmarshalKey(name string, out any) error {
	if name != pluginName && name != c.configKey {
		return nil
	}
	*out.(*config) = config{Addr: c.addr}
	return nil
}

func (c *traceTestCfg) Has(name string) bool {
	return name == pluginName || (c.configKey != "" && name == c.configKey)
}

type fakeNSQD struct {
	addr      string
	ln        net.Listener
	published chan []byte
	wg        sync.WaitGroup
}

func newFakeNSQD(t *testing.T) *fakeNSQD {
	t.Helper()

	lc := net.ListenConfig{}
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	f := &fakeNSQD{
		addr:      ln.Addr().String(),
		ln:        ln,
		published: make(chan []byte, 8),
	}

	f.wg.Go(f.acceptLoop)
	t.Cleanup(func() {
		_ = f.ln.Close()
		f.wg.Wait()
	})

	return f
}

func (f *fakeNSQD) acceptLoop() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.wg.Go(func() {
			f.serveConn(conn)
		})
	}
}

func (f *fakeNSQD) serveConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	var magic [4]byte
	if _, err := io.ReadFull(conn, magic[:]); err != nil {
		return
	}

	r := bufio.NewReader(conn)
	okFrame := []byte{0, 0, 0, 6, 0, 0, 0, 0, 'O', 'K'}

	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimSuffix(line, "\n")

		switch {
		case line == "IDENTIFY":
			if _, err := readNSQFrame(r); err != nil {
				return
			}
			if _, err := conn.Write(okFrame); err != nil {
				return
			}
		case line == "NOP":
			continue
		case strings.HasPrefix(line, "PUB "):
			body, err := readNSQFrame(r)
			if err != nil {
				return
			}
			f.published <- body
			if _, err := conn.Write(okFrame); err != nil {
				return
			}
		default:
			return
		}
	}
}

func readNSQFrame(r io.Reader) ([]byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return body, nil
}

func newTraceTestDriver(t *testing.T, tp *sdktrace.TracerProvider) (*Driver, *fakeNSQD, *fakeQueue) {
	t.Helper()

	srv := newFakeNSQD(t)
	q := &fakeQueue{items: make(chan jobs.Job, 4)}
	pipe := &testPipeline{name: "mail", driver: pluginName, priority: 10}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	drv, err := FromPipeline(t.Context(), tp, pipe, log, &traceTestCfg{addr: srv.addr}, q)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = drv.Stop(context.Background())
	})

	return drv, srv, q
}

func TestTracePropagationPushAndConsumeActiveOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	tests := []struct {
		name             string
		inputHeaders     map[string][]string
		extraWantHeaders map[string][]string
		hasParentTrace   bool
		skipCallerSpan   bool
	}{
		{
			name: "lowercase traceparent, tracestate, and baggage",
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
				"x-custom":    {"keep"},
			},
			extraWantHeaders: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
			hasParentTrace: true,
		},
		{
			name: "canonical Traceparent",
			inputHeaders: map[string][]string{
				"Traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
			},
			hasParentTrace: true,
		},
		{
			name:         "nil headers on Push",
			inputHeaders: nil,
		},
		{
			name:           "Push without caller span uses driver tracer",
			inputHeaders:   nil,
			skipCallerSpan: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, srv, q := newTraceTestDriver(t, tp)

			pushCtx := t.Context()
			if tc.hasParentTrace {
				pushCtx = drv.prop.Extract(pushCtx, headerCarrier(tc.inputHeaders))
			}
			if !tc.skipCallerSpan {
				ctx, sp := tp.Tracer("jobs").Start(pushCtx, "push")
				sp.End()
				pushCtx = ctx
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(pushCtx, msgJob))

			var rawBody []byte
			select {
			case rawBody = <-srv.published:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for published NSQ frame")
			}

			var wireItem Item
			require.NoError(t, json.Unmarshal(rawBody, &wireItem))

			var pushSpan, nsqPushSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				switch s.Name {
				case "push":
					pushSpan = s
				case "nsq_push":
					nsqPushSpan = s
				}
			}
			require.Equal(t, "nsq_push", nsqPushSpan.Name)
			if !tc.skipCallerSpan {
				require.Equal(t, pushSpan.SpanContext.TraceID(), nsqPushSpan.SpanContext.TraceID())
				require.Equal(t, pushSpan.SpanContext.SpanID(), nsqPushSpan.Parent.SpanID())
			} else {
				require.False(t, nsqPushSpan.Parent.IsValid())
			}
			if tc.hasParentTrace {
				require.Equal(t, incomingTraceID, nsqPushSpan.SpanContext.TraceID().String())
			}

			expectedWire := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", nsqPushSpan.SpanContext.TraceID().String(), nsqPushSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", nsqPushSpan.SpanContext.TraceID().String(), nsqPushSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedWire, tc.extraWantHeaders)
			require.Equal(t, expectedWire, wireItem.Hdrs)

			require.NoError(t, (&Listener{driver: drv}).HandleMessage(nsq.NewMessage(nsq.MessageID{}, rawBody)))

			var item jobs.Job
			select {
			case item = <-q.items:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for listener item")
			}

			var nsqListenerSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				if s.Name == "nsq_listener" {
					nsqListenerSpan = s
				}
			}
			require.Equal(t, "nsq_listener", nsqListenerSpan.Name)
			require.Equal(t, nsqPushSpan.SpanContext.TraceID(), nsqListenerSpan.SpanContext.TraceID())
			require.Equal(t, nsqPushSpan.SpanContext.SpanID(), nsqListenerSpan.Parent.SpanID())

			expectedConsumed := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", nsqListenerSpan.SpanContext.TraceID().String(), nsqListenerSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", nsqListenerSpan.SpanContext.TraceID().String(), nsqListenerSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedConsumed, tc.extraWantHeaders)
			require.Equal(t, expectedConsumed, item.Headers())

			ctxJSON, err := item.Context()
			require.NoError(t, err)

			var parsed struct {
				Headers map[string][]string `json:"headers"`
			}
			require.NoError(t, json.Unmarshal(ctxJSON, &parsed))
			require.Equal(t, expectedConsumed, parsed.Headers)
		})
	}
}

func TestTracePropagationNonRecordingOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	neverExp := tracetest.NewInMemoryExporter()
	neverTP := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.NeverSample()),
		sdktrace.WithSyncer(neverExp),
	)
	t.Cleanup(func() { _ = neverTP.Shutdown(context.Background()) })

	tests := []struct {
		name           string
		tracer         *sdktrace.TracerProvider
		useFromConfig  bool
		inputHeaders   map[string][]string
		hasParentTrace bool
		wantHeaders    map[string][]string
	}{
		{
			name:   "nil tracer via FromPipeline falls back to noop and preserves lowercase traceparent",
			tracer: nil,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:          "nil tracer via FromConfig falls back to noop and preserves lowercase traceparent",
			tracer:        nil,
			useFromConfig: true,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:         "nil tracer adds no trace headers to nil headers",
			tracer:       nil,
			inputHeaders: nil,
			wantHeaders:  map[string][]string{},
		},
		{
			name:   "never-sampled SDK tracer preserves lowercase traceparent without injecting unrecorded span",
			tracer: neverTP,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				drv *Driver
				srv *fakeNSQD
				q   *fakeQueue
			)
			if tc.useFromConfig {
				srv = newFakeNSQD(t)
				q = &fakeQueue{items: make(chan jobs.Job, 4)}
				pipe := &testPipeline{name: "mail", driver: pluginName, priority: 10}
				log := slog.New(slog.NewTextHandler(io.Discard, nil))
				var err error
				drv, err = FromConfig(t.Context(), tc.tracer, "mail", log, &traceTestCfg{addr: srv.addr, configKey: "mail"}, pipe, q)
				require.NoError(t, err)
				t.Cleanup(func() {
					_ = drv.Stop(context.Background())
				})
			} else {
				drv, srv, q = newTraceTestDriver(t, tc.tracer)
			}

			parentCtx := t.Context()
			if tc.hasParentTrace {
				parentCtx = drv.prop.Extract(parentCtx, headerCarrier(tc.inputHeaders))
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(parentCtx, msgJob))

			var rawBody []byte
			select {
			case rawBody = <-srv.published:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for published NSQ frame")
			}

			var wireItem Item
			require.NoError(t, json.Unmarshal(rawBody, &wireItem))
			require.Equal(t, tc.wantHeaders, wireItem.Hdrs)

			require.NoError(t, (&Listener{driver: drv}).HandleMessage(nsq.NewMessage(nsq.MessageID{}, rawBody)))

			var item jobs.Job
			select {
			case item = <-q.items:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for listener item")
			}

			require.Equal(t, tc.wantHeaders, item.Headers())
		})
	}

	require.Empty(t, neverExp.GetSpans())
}

func TestTracePropagationDirectMessageActiveOTEL(t *testing.T) {
	const (
		traceID             = "120f8a404939b97f421a85987290fcd2"
		staleProducerSpanID = "54c68ba15d8bc32d"
		externalSpanID      = "ad7acdb5412c20d6"
	)

	tests := []struct {
		name             string
		headers          map[string][]string
		wantParentSpanID string
		extraWant        map[string][]string
	}{
		{
			name: "external lowercase traceparent with tracestate and baggage",
			headers: map[string][]string{
				"traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
			},
			wantParentSpanID: externalSpanID,
			extraWant: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
			},
		},
		{
			name: "canonical Traceparent",
			headers: map[string][]string{
				"Traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
			},
			wantParentSpanID: externalSpanID,
		},
		{
			name: "rolling upgrade message with stale lowercase and newer canonical Traceparent",
			headers: map[string][]string{
				"traceparent": {"00-" + traceID + "-" + staleProducerSpanID + "-01"},
				"Traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
			},
			wantParentSpanID: externalSpanID,
		},
		{
			name:    "nil message headers start root span without panicking",
			headers: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, _, q := newTraceTestDriver(t, tp)

			payload, err := json.Marshal(&Item{
				Job:     "mail.login",
				Ident:   "job-1",
				Payload: []byte(`{"ok":true}`),
				Hdrs:    maps.Clone(tc.headers),
				Options: &Options{Priority: 1, Pipeline: "mail"},
			})
			require.NoError(t, err)

			require.NoError(t, (&Listener{driver: drv}).HandleMessage(nsq.NewMessage(nsq.MessageID{}, payload)))

			var item jobs.Job
			select {
			case item = <-q.items:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for listener item")
			}

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			sp := spans[0]
			require.Equal(t, "nsq_listener", sp.Name)

			if tc.wantParentSpanID != "" {
				require.Equal(t, traceID, sp.SpanContext.TraceID().String())
				require.Equal(t, tc.wantParentSpanID, sp.Parent.SpanID().String())
			} else {
				require.False(t, sp.Parent.IsValid())
			}

			expected := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expected, tc.extraWant)
			require.Equal(t, expected, item.Headers())
		})
	}
}
