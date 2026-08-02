/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, daeuniverse Organization <dae@v2raya.org>
 */

package control

import (
	"net/netip"
	"sort"
	"strings"
	"time"

	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/outbound/dialer"
)

// ActiveFlow is a value-only view of one process-owned flow.
type ActiveFlow struct {
	ID          uint64    `json:"id,string"`
	Protocol    string    `json:"protocol"`
	Source      string    `json:"source"`
	Destination string    `json:"destination"`
	Domain      string    `json:"domain"`
	Target      string    `json:"target"`
	Outbound    string    `json:"outbound"`
	Node        string    `json:"node"`
	Mark        uint32    `json:"mark"`
	StartedAt   time.Time `json:"startedAt"`
	AgeSeconds  int64     `json:"ageSeconds"`
}

// ActiveFlowCounts contains unfiltered process-wide active flow totals.
type ActiveFlowCounts struct {
	TCP   int `json:"tcp"`
	UDP   int `json:"udp"`
	Total int `json:"total"`
}

// ActiveFlowQuery controls filtering and pagination of an active flow snapshot.
type ActiveFlowQuery struct {
	Protocol string
	Query    string
	Offset   int
	Limit    int
}

// ActiveFlowPage is a point-in-time, value-only active flow snapshot.
type ActiveFlowPage struct {
	GeneratedAt time.Time        `json:"generatedAt"`
	Counts      ActiveFlowCounts `json:"counts"`
	Matched     int              `json:"matched"`
	Offset      int              `json:"offset"`
	Limit       int              `json:"limit"`
	Truncated   bool             `json:"truncated"`
	Items       []ActiveFlow     `json:"items"`
}

type activeFlowSnapshotValue struct {
	id          uint64
	protocol    string
	source      netip.AddrPort
	destination netip.AddrPort
	domain      string
	target      string
	outbound    string
	node        string
	mark        uint32
	startedAt   time.Time
}

func activeFlowOutboundName(group *outbound.DialerGroup) string {
	if group == nil {
		return ""
	}
	return group.Name
}

func activeFlowNodeName(selected *dialer.Dialer) string {
	if selected == nil || selected.Property() == nil {
		return ""
	}
	return selected.Property().Name
}

func activeFlowTruncate(value string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(value)
	if len(runes) <= maxRunes {
		return value
	}
	return string(runes[:maxRunes])
}

func activeFlowMatches(item ActiveFlow, protocol, query string) bool {
	if protocol != "" && item.Protocol != protocol {
		return false
	}
	if query == "" {
		return true
	}
	for _, value := range [...]string{
		item.Domain,
		item.Source,
		item.Destination,
		item.Target,
		item.Outbound,
		item.Node,
	} {
		if strings.Contains(strings.ToLower(value), query) {
			return true
		}
	}
	return false
}

// SnapshotActiveFlows returns a value-only snapshot of the manager's active
// TCP and UDP flows. Internal flow pointers never escape this method.
func (m *SessionManager) SnapshotActiveFlows(query ActiveFlowQuery) ActiveFlowPage {
	generatedAt := time.Now().UTC()
	protocol := strings.ToLower(strings.TrimSpace(query.Protocol))
	if protocol != "" && protocol != "tcp" && protocol != "udp" {
		protocol = "invalid"
	}
	filterQuery := strings.ToLower(activeFlowTruncate(query.Query, 128))
	offset := max(query.Offset, 0)
	limit := min(max(query.Limit, 0), 500)
	counts := ActiveFlowCounts{}
	values := make([]activeFlowSnapshotValue, 0)
	if m != nil {
		m.mu.RLock()
		counts.TCP = len(m.flows)
		counts.UDP = len(m.udpFlows)
		counts.Total = counts.TCP + counts.UDP
		values = make([]activeFlowSnapshotValue, 0, counts.Total)
		for _, flow := range m.flows {
			if flow == nil {
				continue
			}
			values = append(values, activeFlowSnapshotValue{
				id:          flow.id,
				protocol:    "tcp",
				source:      flow.source,
				destination: flow.destination,
				domain:      flow.binding.Egress.SniffedDomain,
				target:      flow.binding.Egress.Target,
				outbound:    activeFlowOutboundName(flow.binding.Egress.Outbound),
				node:        activeFlowNodeName(flow.binding.Egress.Dialer),
				mark:        flow.binding.Route.Mark,
				startedAt:   flow.startedAt,
			})
		}
		for _, flow := range m.udpFlows {
			if flow == nil {
				continue
			}
			values = append(values, activeFlowSnapshotValue{
				id:          flow.id,
				protocol:    "udp",
				source:      flow.source,
				destination: flow.destination,
				domain:      flow.binding.Egress.SniffedDomain,
				target:      flow.binding.Egress.Target,
				outbound:    activeFlowOutboundName(flow.binding.Egress.Outbound),
				node:        activeFlowNodeName(flow.binding.Egress.Dialer),
				mark:        flow.binding.Route.Mark,
				startedAt:   flow.startedAt,
			})
		}
		m.mu.RUnlock()
	}

	items := make([]ActiveFlow, 0, len(values))
	for _, value := range values {
		ageSeconds := int64(generatedAt.Sub(value.startedAt) / time.Second)
		if ageSeconds < 0 {
			ageSeconds = 0
		}
		item := ActiveFlow{
			ID:          value.id,
			Protocol:    value.protocol,
			Source:      value.source.String(),
			Destination: value.destination.String(),
			Domain:      activeFlowTruncate(strings.TrimSuffix(value.domain, "."), 253),
			Target:      value.target,
			Outbound:    value.outbound,
			Node:        value.node,
			Mark:        value.mark,
			StartedAt:   value.startedAt,
			AgeSeconds:  ageSeconds,
		}
		if activeFlowMatches(item, protocol, filterQuery) {
			items = append(items, item)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].StartedAt.Equal(items[j].StartedAt) {
			return items[i].ID > items[j].ID
		}
		return items[i].StartedAt.After(items[j].StartedAt)
	})

	matched := len(items)
	start := offset
	if start > matched {
		start = matched
	}
	end := start + limit
	if end > matched {
		end = matched
	}
	pageItems := make([]ActiveFlow, end-start)
	copy(pageItems, items[start:end])
	return ActiveFlowPage{
		GeneratedAt: generatedAt,
		Counts:      counts,
		Matched:     matched,
		Offset:      offset,
		Limit:       limit,
		Truncated:   end < matched,
		Items:       pageItems,
	}
}
