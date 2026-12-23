package nxcore

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/jaracil/ei"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/nayarsystems/nxgo/nxotel"
)

// connTo returns a connection whose requests are answered by reply.
func connTo(t *testing.T, reply func(req JsonRpcReq) JsonRpcRes) *NexusConn {
	t.Helper()
	client, server := net.Pipe()
	go func() {
		dec, enc := json.NewDecoder(server), json.NewEncoder(server)
		for {
			var req JsonRpcReq
			if dec.Decode(&req) != nil {
				return
			}
			res := reply(req)
			res.Jsonrpc, res.Id = "2.0", req.Id
			if enc.Encode(res) != nil {
				return
			}
		}
	}()
	nc := NewNexusConn(client)
	t.Cleanup(func() { nc.Close(); _ = server.Close() })
	return nc
}

func recordSpans(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(tp); otel.SetTextMapPropagator(prop) })
	return exp
}

// The task must carry the span of its own push, also when the caller has no
// trace: otherwise the push and the task end up in different traces.
func TestTaskPushSendsItsOwnSpan(t *testing.T) {
	exp := recordSpans(t)
	var sent string
	nc := connTo(t, func(req JsonRpcReq) JsonRpcRes {
		sent = ei.N(req.Params).M("params").M("@metadata").M("traceparent").StringZ()
		return JsonRpcRes{Result: "ok"}
	})

	params := ei.M{"a": 1}
	if _, err := nc.TaskPushCtx(context.Background(), "test.fib", params, time.Second); err != nil {
		t.Fatal(err)
	}
	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].Name != "test.fib" {
		t.Fatalf("spans: %v", spans)
	}
	sc := spans[0].SpanContext
	if want := "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"; sent != want {
		t.Errorf("traceparent: got %q, want %q", sent, want)
	}
	if _, ok := params["@metadata"]; ok {
		t.Error("the caller's params were modified")
	}
}

func TestTaskPullHasNoSpan(t *testing.T) {
	exp := recordSpans(t)
	nc := connTo(t, func(JsonRpcReq) JsonRpcRes {
		return JsonRpcRes{Error: &JsonRpcErr{Cod: ErrTimeout, Mess: "Timeout"}}
	})
	if _, err := nc.TaskPull("test", time.Second); err == nil {
		t.Fatal("want the timeout")
	}
	if spans := exp.GetSpans(); len(spans) != 0 {
		t.Errorf("waiting created %d spans", len(spans))
	}
}

// nxotel cannot import this package, so it repeats the codes as numbers.
func TestErrorTypeOfEveryCode(t *testing.T) {
	want := map[int]string{
		ErrParse: "invalid_input", ErrInvalidRequest: "invalid_input", ErrInvalidParams: "invalid_input",
		ErrNotSupported: "invalid_input", ErrMethodNotFound: "not_found", ErrInvalidTask: "not_found",
		ErrInvalidPipe: "not_found", ErrInvalidUser: "unauthorized", ErrPermissionDenied: "unauthorized",
		ErrTimeout: "timeout", ErrCancel: "cancelled", ErrTtlExpired: "expired", ErrUserExists: "conflict",
		ErrLockNotOwned: "conflict", ErrConnClosed: "connection", ErrInternal: "internal",
	}
	for code := range ErrStr {
		if got := nxotel.ErrorType(NewJsonRpcErr(code, "", nil)); got != want[code] {
			t.Errorf("%d: got %q, want %q", code, got, want[code])
		}
	}
}
