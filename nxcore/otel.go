package nxcore

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/jaracil/ei"
	"github.com/nayarsystems/nxgo/nxotel"
)

var rpcOtel = nxotel.New("github.com/nayarsystems/nxgo", nxotel.Client)

// injectTraceparent injects the W3C traceparent from ctx into
// params["@metadata"]["traceparent"]
//
// Returns the (possibly cloned+enriched) params value. If ctx has no active
// span, or if params is not a map type, the original value is returned unchanged.
// Map params are normalized through ei so named map types (ei.M and friends)
// are handled too: a raw type switch on map[string]interface{} would silently
// skip them.
func injectTraceparent(ctx context.Context, params interface{}) interface{} {
	if !trace.SpanFromContext(ctx).SpanContext().IsValid() {
		return params
	}

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	tp := carrier["traceparent"]
	if tp == "" {
		return params
	}

	// Build a copy of the params map so we never mutate the caller's value.
	var pm map[string]interface{}
	if params == nil {
		pm = map[string]interface{}{}
	} else {
		var err error
		if pm, err = ei.N(params).MapStr(); err != nil {
			return params // non-map params: skip silently
		}
	}

	cloned := make(map[string]interface{}, len(pm)+1)
	for k, v := range pm {
		cloned[k] = v
	}

	md, _ := cloned["@metadata"].(map[string]interface{})
	if md == nil {
		md = map[string]interface{}{}
	} else {
		mdCloned := make(map[string]interface{}, len(md)+1)
		for k, v := range md {
			mdCloned[k] = v
		}
		md = mdCloned
	}
	md["traceparent"] = tp
	cloned["@metadata"] = md

	return cloned
}
