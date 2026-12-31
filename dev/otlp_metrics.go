package dev

import (
	"math"
	"slices"

	metrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	otlp "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
)

var stageBounds = durationBuckets()

func dimensions(attrs []*common.KeyValue) (Stage, countKey) {
	var s Stage
	var k countKey
	protoAttrs(attrs, func(key, value string, _ int64) {
		switch key {
		case "seagull.service":
			k.Service = label(value)
		case "seagull.counter":
			k.Name = label(value)
		case "seagull.side":
			s.Side = label(value)
		case "network.transport":
			s.Transport = label(value)
		case "seagull.stage":
			s.Stage = label(value)
		case "seagull.flow":
			s.Flow = label(value)
		}
	})
	return s, k
}

// Only known delta instruments can be accumulated. A cumulative exporter
// would count the same calls again on every flush.
func (rt *Runtime) receiveMetrics(batch *metrics.ExportMetricsServiceRequest) proto.Message {
	var rejected int64
	for _, res := range batch.ResourceMetrics {
		for _, scope := range res.GetScopeMetrics() {
			if !knownScope(scope.GetScope().GetName()) {
				continue
			}
			for _, m := range scope.GetMetrics() {
				switch m.GetName() {
				case "seagull.stage.duration":
					h := m.GetHistogram()
					if h.GetAggregationTemporality() != otlp.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA {
						rejected += int64(len(h.GetDataPoints()))
						continue
					}
					for _, p := range h.GetDataPoints() {
						if !rt.mergeStage(p) {
							rejected++
						}
					}
				case "seagull.counter", "seagull.stage.input", "seagull.stage.output", "seagull.stage.items":
					sum := m.GetSum()
					if sum.GetAggregationTemporality() != otlp.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA || !sum.GetIsMonotonic() {
						rejected += int64(len(sum.GetDataPoints()))
						continue
					}
					for _, p := range sum.GetDataPoints() {
						s, k := dimensions(p.GetAttributes())
						n := p.GetAsInt()
						if n <= 0 {
							rejected++
							continue
						}
						if m.Name == "seagull.counter" {
							if k.Name == "" {
								rejected++
								continue
							}
							rt.counters.add(k, n)
							continue
						}
						if s.Stage == "" || s.Side == "" || s.Flow == "" {
							rejected++
							continue
						}
						switch m.Name {
						case "seagull.stage.input":
							s.InputBytes = uint64(n)
						case "seagull.stage.output":
							s.OutputBytes = uint64(n)
						case "seagull.stage.items":
							s.Items = uint64(n)
						}
						rt.totals.Merge(s, nil)
					}
				}
			}
		}
	}
	response := &metrics.ExportMetricsServiceResponse{}
	if rejected != 0 {
		response.PartialSuccess = &metrics.ExportMetricsPartialSuccess{RejectedDataPoints: rejected, ErrorMessage: "invalid Seagull metric"}
	}
	return response
}

func (rt *Runtime) mergeStage(p *otlp.HistogramDataPoint) bool {
	s, _ := dimensions(p.GetAttributes())
	bins := p.GetBucketCounts()
	if s.Stage == "" || s.Side == "" || s.Flow == "" || p.GetCount() == 0 || p.GetCount() > math.MaxInt64 || !slices.Equal(p.GetExplicitBounds(), stageBounds) || len(bins) != len(stageBounds)+1 {
		return false
	}
	remaining := p.GetCount()
	for _, n := range bins {
		if n > remaining {
			return false
		}
		remaining -= n
	}
	sum, maximum := p.GetSum(), p.GetMax()
	if remaining != 0 || !(sum >= 0 && sum < math.MaxInt64 && maximum >= 0 && maximum <= sum) {
		return false
	}
	s.Count, s.TotalNS, s.MaxNS = p.GetCount(), uint64(sum), uint64(maximum)
	rt.totals.Merge(s, bins)
	return true
}
