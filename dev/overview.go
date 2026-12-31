package dev

import (
	"cmp"
	"slices"
)

type overview struct {
	Sessions, Users, Nodes, Capacity, Busy int
	Sample                                 float64
	Traces, Failures, Callbacks            int
	Evicted                                uint64
	P95NS                                  int64
	Routes                                 map[string]int
	Recent                                 []summary
	Attention                              []logEntry
	Methods                                []methodStats
}
type methodStats struct {
	Name            string
	Calls, Failures int
	TotalNS, MaxNS  int64
}

// overview summarizes the same bounded window shown in the request list.
// In particular, P95NS is the nearest-rank percentile of sampled roots, not
// an extrapolation to all RPC traffic or a sum of nested durations.
func (rt *Runtime) overview() overview {
	ix := rt.store.index()
	v := overview{Sample: rt.rate, Traces: len(ix.Traces), Evicted: ix.Evicted, Routes: make(map[string]int), Attention: []logEntry{}, Methods: []methodStats{}}
	users := make(map[string]struct{})
	for _, s := range rt.inventory.Sessions() {
		if s.State != "active" {
			continue
		}
		v.Sessions++
		if s.Side != "gateway.node" && s.UserID != "" {
			users[s.UserID] = struct{}{}
		}
		v.Routes[s.Transport]++
	}
	v.Users = len(users)
	nodes := rt.inventory.Nodes()
	v.Nodes = len(nodes)
	for _, n := range nodes {
		v.Capacity += n.Capacity
		v.Busy += n.Busy
	}
	slices.SortStableFunc(ix.Traces, func(a, b summary) int { return cmp.Compare(b.StartUS, a.StartUS) })
	v.Recent = ix.Traces[:min(60, len(ix.Traces))]
	methods := make(map[string]methodStats)
	durations := make([]int64, 0, v.Traces)
	for _, q := range ix.Traces {
		v.Callbacks += q.Callbacks
		durations = append(durations, q.DurationNS)
		row := methods[q.Method]
		row.Name = q.Method
		row.Calls++
		row.TotalNS += q.DurationNS
		row.MaxNS = max(row.MaxNS, q.DurationNS)
		if q.Errors > 0 {
			v.Failures++
			row.Failures++
		}
		methods[q.Method] = row
	}
	if len(durations) > 0 {
		slices.Sort(durations)
		v.P95NS = durations[(len(durations)*95-1)/100]
	}
	for _, row := range methods {
		v.Methods = append(v.Methods, row)
	}
	slices.SortFunc(v.Methods, func(a, b methodStats) int {
		return cmp.Or(cmp.Compare(b.TotalNS, a.TotalNS), cmp.Compare(a.Name, b.Name))
	})
	v.Methods = v.Methods[:min(6, len(v.Methods))]
	for _, e := range rt.logs.recent() {
		if e.Level == "WARN" || e.Level == "ERROR" {
			v.Attention = append(v.Attention, e)
			if len(v.Attention) == 5 {
				break
			}
		}
	}
	return v
}
