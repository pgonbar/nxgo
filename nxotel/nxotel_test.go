package nxotel

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type fakeRPCError struct{ code int }

func (e fakeRPCError) Error() string { return fmt.Sprintf("rpc error [%d]", e.code) }
func (e fakeRPCError) Code() int     { return e.code }

type fakeNetError struct{ timeout bool }

func (fakeNetError) Error() string   { return "network down" }
func (e fakeNetError) Timeout() bool { return e.timeout }
func (fakeNetError) Temporary() bool { return false }

func TestErrorType(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, ""},
		{"rpc code", fakeRPCError{-32000}, "timeout"},
		{"wrapped rpc code", fmt.Errorf("push: %w", fakeRPCError{-32602}), "invalid_input"},
		{"service code", fakeRPCError{42}, "rejected"},
		{"negative service code", fakeRPCError{-20001}, "rejected"},
		{"unknown reserved code", fakeRPCError{-32501}, "internal"},
		{"deadline", context.DeadlineExceeded, "timeout"},
		{"canceled", context.Canceled, "cancelled"},
		{"net error", fmt.Errorf("dial: %w", fakeNetError{}), "connection"},
		{"net timeout", fakeNetError{timeout: true}, "timeout"},
		{"plain error", errors.New("something else"), "internal"},
	}
	for _, tc := range cases {
		if got := ErrorType(tc.err); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

// telemetry installs in-memory providers for the duration of the test.
func telemetry(t *testing.T) (*tracetest.InMemoryExporter, *sdkmetric.ManualReader) {
	t.Helper()
	spans := tracetest.NewInMemoryExporter()
	reader := sdkmetric.NewManualReader()
	tp, mp := otel.GetTracerProvider(), otel.GetMeterProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetTracerProvider(tp); otel.SetMeterProvider(mp) })
	return spans, reader
}

func points(t *testing.T, r *sdkmetric.ManualReader, name string) []metricdata.HistogramDataPoint[float64] {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := r.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var out []metricdata.HistogramDataPoint[float64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				t.Errorf("unexpected metric %q", m.Name)
				continue
			}
			if m.Unit != "s" {
				t.Errorf("unit: got %q, want s", m.Unit)
			}
			out = append(out, m.Data.(metricdata.Histogram[float64]).DataPoints...)
		}
	}
	return out
}

func strs(kvs []attribute.KeyValue) map[string]string {
	m := map[string]string{}
	for _, kv := range kvs {
		m[string(kv.Key)] = kv.Value.AsString()
	}
	return m
}

func TestCall(t *testing.T) {
	cases := []struct {
		name       string
		run        func(o *Otel)
		spanName   string
		spanAttrs  map[string]string
		metricAttr map[string]string
		status     codes.Code
	}{
		{
			"success",
			func(o *Otel) { _, c := o.Start(context.Background(), "test.fib"); c.End(nil) },
			"test.fib",
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.fib"},
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.fib"},
			codes.Unset,
		},
		{
			"with an attribute of its own",
			func(o *Otel) {
				_, c := o.Start(context.Background(), "test.fib")
				c.SetAttributes(attribute.String("outcome", "incomplete"))
				c.End(nil)
			},
			"test.fib",
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.fib", "outcome": "incomplete"},
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.fib", "outcome": "incomplete"},
			codes.Unset,
		},
		{
			"failure",
			func(o *Otel) { _, c := o.Start(context.Background(), "test.fib"); c.End(fakeRPCError{-32603}) },
			"test.fib",
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.fib", "error.type": "internal", "rpc.status_code": "-32603"},
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.fib", "error.type": "internal", "rpc.status_code": "-32603"},
			codes.Error,
		},
		{
			"failure with a finer class",
			func(o *Otel) {
				_, c := o.Start(context.Background(), "test.fib")
				c.EndWithType(fakeRPCError{7}, "conflict")
			},
			"test.fib",
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.fib", "error.type": "conflict", "rpc.status_code": "7"},
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.fib", "error.type": "conflict", "rpc.status_code": "7"},
			codes.Unset, // rejected: see TestRejectionStatus
		},
		{
			"unknown method on the server",
			func(o *Otel) {
				_, c := o.StartUnknown(context.Background(), "test.x1")
				c.End(fakeRPCError{-32601})
			},
			"jsonrpc",
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "_OTHER", "rpc.method_original": "test.x1", "error.type": "not_found", "rpc.status_code": "-32601"},
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "_OTHER", "error.type": "not_found", "rpc.status_code": "-32601"},
			codes.Unset, // rejected: see TestRejectionStatus
		},
		{
			// The client only learns it at the end, with the span already named.
			"unknown method on the client",
			func(o *Otel) { _, c := o.Start(context.Background(), "test.x1"); c.End(fakeRPCError{-32601}) },
			"test.x1",
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "test.x1", "error.type": "not_found", "rpc.status_code": "-32601"},
			map[string]string{"rpc.system.name": "jsonrpc", "rpc.method": "_OTHER", "error.type": "not_found", "rpc.status_code": "-32601"},
			codes.Error,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exp, reader := telemetry(t)
			side := Server
			if tc.name == "unknown method on the client" {
				side = Client
			}
			tc.run(New("test", side))

			spans := exp.GetSpans()
			if len(spans) != 1 {
				t.Fatalf("got %d spans, want 1", len(spans))
			}
			s := spans[0]
			if s.Name != tc.spanName || s.Status.Code != tc.status || len(s.Events) != 0 {
				t.Errorf("span: name=%q status=%v events=%d", s.Name, s.Status.Code, len(s.Events))
			}
			if got := strs(s.Attributes); !reflect.DeepEqual(got, tc.spanAttrs) {
				t.Errorf("span attributes:\n got %v\nwant %v", got, tc.spanAttrs)
			}

			ps := points(t, reader, "rpc."+string(side)+".call.duration")
			if len(ps) != 1 {
				t.Fatalf("got %d series, want 1", len(ps))
			}
			if got := strs(ps[0].Attributes.ToSlice()); !reflect.DeepEqual(got, tc.metricAttr) {
				t.Errorf("metric attributes:\n got %v\nwant %v", got, tc.metricAttr)
			}
			if !reflect.DeepEqual(ps[0].Bounds, durationBuckets) {
				t.Errorf("buckets: %v", ps[0].Bounds)
			}
			if took := s.EndTime.Sub(s.StartTime).Seconds(); took != ps[0].Sum {
				t.Errorf("the span lasts %v and the metric says %v", took, ps[0].Sum)
			}
		})
	}
}

// A server that says no has done its work: its span is not a failure. For the
// client it is one, because it did not get what it asked for.
func TestRejectionStatus(t *testing.T) {
	for _, tc := range []struct {
		side Side
		code int
		want codes.Code
	}{
		{Server, 1, codes.Unset},
		{Server, -32602, codes.Unset},
		{Server, -32603, codes.Error},
		{Server, -32000, codes.Error},
		{Client, 1, codes.Error},
		{Client, -32602, codes.Error},
	} {
		spans, _ := telemetry(t)
		_, c := New("test", tc.side).Start(context.Background(), "test.fib")
		c.End(fakeRPCError{tc.code})
		sp := spans.GetSpans()[0]
		if sp.Status.Code != tc.want {
			t.Errorf("%s %d: status %v, want %v", tc.side, tc.code, sp.Status.Code, tc.want)
		}
		if strs(sp.Attributes)["error.type"] == "" {
			t.Errorf("%s %d: no error.type", tc.side, tc.code)
		}
	}
}
