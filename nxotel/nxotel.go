// Package nxotel provides the OpenTelemetry instrumentation of Nexus RPC
// calls. The client and the server side both use it, so that names,
// attributes and error classes are the same across the whole Nexus ecosystem.
//
// It follows the stable RPC semantic conventions:
// https://opentelemetry.io/docs/specs/semconv/rpc/
package nxotel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

// Side indicates which side of the RPC the instrumentation belongs to.
type Side string

const (
	// Server side (inbound task processing).
	Server Side = "server"
	// Client side (outbound JSON-RPC calls).
	Client Side = "client"
)

const (
	// rpcSystem is rpc.system.name: Nexus speaks JSON-RPC 2.0.
	rpcSystem = "jsonrpc"
	// otherMethod stands for any method that does not exist. Such names come
	// from outside, so using them as they are would create endless series.
	otherMethod = "_OTHER"
	// codeMethodNotFound is the JSON-RPC code of an unknown method.
	codeMethodNotFound = -32601
)

// durationBuckets are the histogram boundaries, in seconds. OpenTelemetry
// recommends 0.1ms to 60s for RPC in general; Nexus tasks go through a queue
// and may run for minutes, so there is less detail below 5ms and more above
// 10s.
var durationBuckets = []float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30, 60, 120, 300, 600,
}

// DurationBuckets returns the histogram boundaries of the calls, in seconds, for
// other durations that are compared with them.
func DurationBuckets() []float64 { return slices.Clone(durationBuckets) }

// RPCError is satisfied by the JsonRpcErr types which expose Code() int.
type RPCError interface {
	Code() int
}

// Otel instruments one side of the RPC calls.
type Otel struct {
	scope string
	side  Side

	// The histogram is created on first use so that the application has
	// already called otel.SetMeterProvider.
	duration     metric.Float64Histogram
	durationOnce sync.Once
}

// New creates an Otel for the given instrumentation scope and side.
func New(scope string, side Side) *Otel {
	return &Otel{scope: scope, side: side}
}

// Call is one RPC in progress. Its span and its metric share duration, method
// and error, so they never disagree.
type Call struct {
	otel   *Otel
	ctx    context.Context
	span   trace.Span
	start  time.Time
	method string
	attrs  []attribute.KeyValue // added with SetAttributes
}

// Start begins a call to method, the full Nexus method ("test.fibonacci.fib").
// The returned context carries its span. [Call.End] must be called once.
func (o *Otel) Start(ctx context.Context, method string) (context.Context, *Call) {
	return o.start(ctx, method, method, semconv.RPCMethod(method))
}

// StartUnknown begins a call to a method that this server does not have. The
// requested name is kept in the span only.
func (o *Otel) StartUnknown(ctx context.Context, requested string) (context.Context, *Call) {
	return o.start(ctx, rpcSystem, otherMethod,
		semconv.RPCMethod(otherMethod), semconv.RPCMethodOriginal(requested))
}

func (o *Otel) start(ctx context.Context, spanName, method string, attrs ...attribute.KeyValue) (context.Context, *Call) {
	kind := trace.SpanKindClient
	if o.side == Server {
		kind = trace.SpanKindServer
	}
	start := time.Now()
	ctx, span := otel.Tracer(o.scope).Start(ctx, spanName,
		trace.WithSpanKind(kind),
		trace.WithTimestamp(start),
		trace.WithAttributes(semconv.RPCSystemNameKey.String(rpcSystem)),
		trace.WithAttributes(attrs...),
	)
	return ctx, &Call{otel: o, ctx: ctx, span: span, start: start, method: method}
}

// SetAttributes adds attrs to the span and to the metric of the call. Each one
// must have a few fixed values, since it is a metric attribute. Call it before
// [Call.End], from the same goroutine.
func (c *Call) SetAttributes(attrs ...attribute.KeyValue) {
	c.span.SetAttributes(attrs...)
	c.attrs = append(c.attrs, attrs...)
}

// End finishes the call and returns its duration. A non-nil err marks it as
// failed, with the class given by [ErrorType].
func (c *Call) End(err error) time.Duration {
	return c.EndWithType(err, ErrorType(err))
}

// EndWithType is [Call.End] for callers that know a better error.type. It must
// be one of a few fixed values, since it is a metric attribute.
//
// The span of a server that rejects a request (see [IsRejection]) has the
// error.type but not the status Error, as OpenTelemetry does with the 4xx of
// HTTP: the server worked.
//
// The error is not recorded as a span event: OpenTelemetry deprecated that in
// favor of logs.
func (c *Call) EndWithType(err error, errorType string) time.Duration {
	took := time.Since(c.start)
	if err != nil {
		if c.otel.side == Client || !IsRejection(errorType) {
			c.span.SetStatus(codes.Error, err.Error())
		}
		c.span.SetAttributes(errorAttrs(err, errorType)...)
	}
	c.span.End(trace.WithTimestamp(c.start.Add(took)))
	c.otel.record(c.ctx, took, c.method, err, errorType, c.attrs...)
	return took
}

// Record measures a call without creating a span for it.
func (o *Otel) Record(ctx context.Context, start time.Time, method string, err error) {
	o.record(ctx, time.Since(start), method, err, ErrorType(err))
}

func (o *Otel) record(ctx context.Context, took time.Duration, method string, err error, errorType string, extra ...attribute.KeyValue) {
	if code, ok := StatusCode(err); ok && code == codeMethodNotFound {
		method = otherMethod
	}
	attrs := []attribute.KeyValue{
		semconv.RPCSystemNameKey.String(rpcSystem),
		semconv.RPCMethod(method),
	}
	if err != nil {
		attrs = append(attrs, errorAttrs(err, errorType)...)
	}
	attrs = append(attrs, extra...)
	o.histogram().Record(ctx, took.Seconds(), metric.WithAttributes(attrs...))
}

func (o *Otel) histogram() metric.Float64Histogram {
	o.durationOnce.Do(func() {
		name := "rpc." + string(o.side) + ".call.duration"
		direction := "outgoing"
		if o.side == Server {
			direction = "incoming"
		}
		h, err := otel.GetMeterProvider().Meter(o.scope).Float64Histogram(name,
			metric.WithDescription("Measures the duration of an "+direction+" Remote Procedure Call (RPC)."),
			metric.WithUnit("s"),
			metric.WithExplicitBucketBoundaries(durationBuckets...),
		)
		if err != nil {
			otel.Handle(fmt.Errorf("nxotel: failed to create %s: %w", name, err))
			h, _ = noop.NewMeterProvider().Meter("").Float64Histogram("")
		}
		o.duration = h
	})
	return o.duration
}

func errorAttrs(err error, errorType string) []attribute.KeyValue {
	attrs := []attribute.KeyValue{semconv.ErrorTypeKey.String(errorType)}
	if code, ok := StatusCode(err); ok {
		attrs = append(attrs, semconv.RPCStatusCode(strconv.Itoa(code)))
	}
	return attrs
}

// StatusCode returns the JSON-RPC code of err, if it has one.
func StatusCode(err error) (int, bool) {
	var rpcErr RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr.Code(), true
	}
	return 0, false
}

// ErrorType returns the error.type of err: one of ten classes that are the
// same in logs, spans and metrics, or "" when err is nil. OpenTelemetry
// suggests the status code here; we send that apart, in rpc.status_code,
// because a class can also be compared with systems that do not use Nexus.
func ErrorType(err error) string {
	if err == nil {
		return ""
	}
	if code, ok := StatusCode(err); ok {
		return errorTypeFromCode(code)
	}
	var netErr net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.As(err, &netErr):
		if netErr.Timeout() {
			return "timeout"
		}
		return "connection"
	}
	return "internal"
}

// IsRejection tells whether errorType means that the service worked and said no
// (bad input, no permission, does not exist…), and not that something failed.
// Servers report rejections as warnings, so that errors are worth an alert.
func IsRejection(errorType string) bool {
	switch errorType {
	case "invalid_input", "not_found", "unauthorized", "conflict", "expired", "cancelled", "rejected":
		return true
	}
	return false
}

// errorTypeFromCode classifies the codes declared in nxcore. A code that a
// service defines for itself, out of the range that JSON-RPC reserves, is a
// deliberate answer: "rejected". rpc.status_code tells them apart.
func errorTypeFromCode(code int) string {
	switch code {
	case -32700, -32600, -32602, -32099: // parse, invalid request, invalid params, not supported
		return "invalid_input"
	case codeMethodNotFound, -32002, -32003: // method, task, pipe
		return "not_found"
	case -32004, -32010: // invalid user, permission denied
		return "unauthorized"
	case -32000:
		return "timeout"
	case -32001:
		return "cancelled"
	case -32011:
		return "expired"
	case -32005, -32006: // user exists, lock not owned
		return "conflict"
	case -32007:
		return "connection"
	}
	if code < -32768 || code > -32000 {
		return "rejected"
	}
	return "internal"
}
