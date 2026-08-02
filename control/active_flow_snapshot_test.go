/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, daeuniverse Organization <dae@v2raya.org>
 */

package control

import (
	"context"
	"encoding/json"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/daeuniverse/dae/component/outbound"
	"github.com/daeuniverse/dae/component/routing"
)

func TestSessionManagerActiveFlowMetadata(t *testing.T) {
	manager := NewSessionManager(context.Background())
	defer func() { _ = manager.Close() }()

	tcpSource := netip.MustParseAddrPort("192.0.2.10:41000")
	tcpDestination := netip.MustParseAddrPort("198.51.100.20:443")
	tcpIngress, tcpPeer := net.Pipe()
	defer tcpPeer.Close()

	tcpBefore := time.Now().UTC()
	tcpFlow, err := manager.adoptTCP(
		tcpIngress,
		nil,
		TcpFlowBinding{},
		nil,
		tcpSource,
		tcpDestination,
		nil,
	)
	if err != nil {
		t.Fatalf("adoptTCP() error = %v", err)
	}
	tcpAfter := time.Now().UTC()
	if tcpFlow.id == 0 {
		t.Fatal("TCP flow id = 0, want process-local non-zero id")
	}
	if tcpFlow.source != tcpSource || tcpFlow.destination != tcpDestination {
		t.Fatalf("TCP endpoints = (%v, %v), want (%v, %v)", tcpFlow.source, tcpFlow.destination, tcpSource, tcpDestination)
	}
	if tcpFlow.startedAt.Location() != time.UTC || tcpFlow.startedAt.Before(tcpBefore) || tcpFlow.startedAt.After(tcpAfter) {
		t.Fatalf("TCP startedAt = %v, want UTC within [%v, %v]", tcpFlow.startedAt, tcpBefore, tcpAfter)
	}

	udpSource := netip.MustParseAddrPort("192.0.2.11:42000")
	udpDestination := netip.MustParseAddrPort("203.0.113.53:53")
	endpoint := &UdpEndpoint{poolKey: UdpEndpointKey{Src: udpSource, Dst: udpDestination}}
	udpBefore := time.Now().UTC()
	udpFlow, err := manager.adoptUDP(endpoint, UdpFlowBinding{}, nil)
	if err != nil {
		t.Fatalf("adoptUDP() error = %v", err)
	}
	udpAfter := time.Now().UTC()
	if udpFlow.id <= tcpFlow.id {
		t.Fatalf("UDP flow id = %d, want greater than prior TCP id %d", udpFlow.id, tcpFlow.id)
	}
	if udpFlow.source != udpSource || udpFlow.destination != udpDestination {
		t.Fatalf("UDP endpoints = (%v, %v), want (%v, %v)", udpFlow.source, udpFlow.destination, udpSource, udpDestination)
	}
	if udpFlow.startedAt.Location() != time.UTC || udpFlow.startedAt.Before(udpBefore) || udpFlow.startedAt.After(udpAfter) {
		t.Fatalf("UDP startedAt = %v, want UTC within [%v, %v]", udpFlow.startedAt, udpBefore, udpAfter)
	}

	endpoint.poolKey.Src = netip.MustParseAddrPort("192.0.2.99:49999")
	endpoint.poolKey.Dst = netip.MustParseAddrPort("203.0.113.99:9999")
	if udpFlow.source != udpSource || udpFlow.destination != udpDestination {
		t.Fatalf("UDP metadata followed mutable endpoint key: (%v, %v)", udpFlow.source, udpFlow.destination)
	}
}

func TestSessionManagerSnapshotActiveFlows(t *testing.T) {
	manager := NewSessionManager(context.Background())
	defer func() { _ = manager.Close() }()

	dialer, _ := newTestEndpointErrorDialer("node-a", "node.invalid:443", context.Canceled)
	defer dialer.Close()
	outbound := newTestFixedOutboundGroup(dialer)
	defer outbound.Close()
	outbound.Name = "proxy-home"

	tcpSource := netip.MustParseAddrPort("192.0.2.20:43000")
	tcpDestination := netip.MustParseAddrPort("198.51.100.30:443")
	tcpIngress, tcpPeer := net.Pipe()
	defer tcpPeer.Close()
	tcpFlow, err := manager.adoptTCP(
		tcpIngress,
		nil,
		TcpFlowBinding{
			Route: TcpRouteBinding{Mark: 0x2a},
			Egress: TcpEgressBinding{
				Dialer:        dialer,
				Outbound:      outbound,
				Target:        "example.com:443",
				SniffedDomain: "Example.COM.",
			},
		},
		nil,
		tcpSource,
		tcpDestination,
		nil,
	)
	if err != nil {
		t.Fatalf("adopt TCP flow: %v", err)
	}
	tcpFlow.startedAt = time.Unix(100, 0).UTC()

	udpSource := netip.MustParseAddrPort("[2001:db8::10]:44000")
	udpDestination := netip.MustParseAddrPort("[2001:db8::53]:53")
	udpEndpoint := &UdpEndpoint{poolKey: UdpEndpointKey{Src: udpSource, Dst: udpDestination}}
	udpFlow, err := manager.adoptUDP(udpEndpoint, UdpFlowBinding{
		Route:  UdpRouteBinding{Mark: 7},
		Egress: UdpEgressBinding{Target: "[2001:db8::53]:53"},
	}, nil)
	if err != nil {
		t.Fatalf("adopt UDP flow: %v", err)
	}
	udpFlow.startedAt = time.Unix(200, 0).UTC()

	page := manager.SnapshotActiveFlows(ActiveFlowQuery{Limit: 10})
	if page.GeneratedAt.Location() != time.UTC {
		t.Fatalf("GeneratedAt location = %v, want UTC", page.GeneratedAt.Location())
	}
	if page.Counts != (ActiveFlowCounts{TCP: 1, UDP: 1, Total: 2}) {
		t.Fatalf("counts = %+v, want TCP=1 UDP=1 Total=2", page.Counts)
	}
	if page.Matched != 2 || page.Offset != 0 || page.Limit != 10 || page.Truncated {
		t.Fatalf("page metadata = matched:%d offset:%d limit:%d truncated:%v", page.Matched, page.Offset, page.Limit, page.Truncated)
	}
	if len(page.Items) != 2 {
		t.Fatalf("items length = %d, want 2", len(page.Items))
	}
	if got := page.Items[0]; got.ID != udpFlow.id || got.Protocol != "udp" || got.Source != udpSource.String() || got.Destination != udpDestination.String() || got.Domain != "" || got.Target != "[2001:db8::53]:53" || got.Outbound != "" || got.Node != "" || got.Mark != 7 || !got.StartedAt.Equal(udpFlow.startedAt) {
		t.Fatalf("newest UDP item = %+v", got)
	}
	if got := page.Items[1]; got.ID != tcpFlow.id || got.Protocol != "tcp" || got.Source != tcpSource.String() || got.Destination != tcpDestination.String() || got.Domain != "Example.COM" || got.Target != "example.com:443" || got.Outbound != "proxy-home" || got.Node != "node-a" || got.Mark != 0x2a || !got.StartedAt.Equal(tcpFlow.startedAt) {
		t.Fatalf("older TCP item = %+v", got)
	}

	for _, query := range []string{
		"EXAMPLE.com",
		"192.0.2.20",
		"198.51.100.30:443",
		"example.COM:443",
		"PROXY-home",
		"NODE-A",
	} {
		filtered := manager.SnapshotActiveFlows(ActiveFlowQuery{Protocol: "tcp", Query: query, Limit: 10})
		if filtered.Counts != page.Counts || filtered.Matched != 1 || len(filtered.Items) != 1 || filtered.Items[0].ID != tcpFlow.id {
			t.Fatalf("TCP filter %q = counts:%+v matched:%d items:%+v", query, filtered.Counts, filtered.Matched, filtered.Items)
		}
	}
	udpFiltered := manager.SnapshotActiveFlows(ActiveFlowQuery{Protocol: "udp", Query: "2001:DB8::53", Limit: 10})
	if udpFiltered.Matched != 1 || len(udpFiltered.Items) != 1 || udpFiltered.Items[0].ID != udpFlow.id {
		t.Fatalf("UDP filter = matched:%d items:%+v", udpFiltered.Matched, udpFiltered.Items)
	}

	firstPage := manager.SnapshotActiveFlows(ActiveFlowQuery{Limit: 1})
	if firstPage.Matched != 2 || len(firstPage.Items) != 1 || firstPage.Items[0].ID != udpFlow.id || !firstPage.Truncated {
		t.Fatalf("first page = %+v", firstPage)
	}
	secondPage := manager.SnapshotActiveFlows(ActiveFlowQuery{Offset: 1, Limit: 1})
	if len(secondPage.Items) != 1 || secondPage.Items[0].ID != tcpFlow.id || secondPage.Truncated {
		t.Fatalf("second page = %+v", secondPage)
	}

	clamped := manager.SnapshotActiveFlows(ActiveFlowQuery{Offset: -5, Limit: 999})
	if clamped.Offset != 0 || clamped.Limit != 500 || len(clamped.Items) != 2 {
		t.Fatalf("clamped page = offset:%d limit:%d items:%d", clamped.Offset, clamped.Limit, len(clamped.Items))
	}
	summary := manager.SnapshotActiveFlows(ActiveFlowQuery{Offset: -1, Limit: -1})
	if summary.Offset != 0 || summary.Limit != 0 || summary.Matched != 2 || summary.Items == nil || len(summary.Items) != 0 {
		t.Fatalf("summary page = %+v", summary)
	}

	tcpFlow.finish()
	afterRelease := manager.SnapshotActiveFlows(ActiveFlowQuery{Limit: 10})
	if afterRelease.Counts != (ActiveFlowCounts{TCP: 0, UDP: 1, Total: 1}) || afterRelease.Matched != 1 || len(afterRelease.Items) != 1 || afterRelease.Items[0].ID != udpFlow.id {
		t.Fatalf("snapshot after TCP release = %+v", afterRelease)
	}
}

func TestSessionManagerSnapshotActiveFlowsBoundsAndJSON(t *testing.T) {
	manager := NewSessionManager(context.Background())
	defer func() { _ = manager.Close() }()

	ingress, peer := net.Pipe()
	defer peer.Close()
	longDomain := strings.Repeat("a", 260) + "."
	searchPrefix := strings.Repeat("界", 128)
	flow, err := manager.adoptTCP(
		ingress,
		nil,
		TcpFlowBinding{Egress: TcpEgressBinding{
			SniffedDomain: longDomain,
			Target:        searchPrefix,
		}},
		nil,
		netip.MustParseAddrPort("192.0.2.40:45000"),
		netip.MustParseAddrPort("198.51.100.40:443"),
		nil,
	)
	if err != nil {
		t.Fatalf("adopt TCP flow: %v", err)
	}
	flow.startedAt = time.Now().Add(-3 * time.Second).UTC()

	page := manager.SnapshotActiveFlows(ActiveFlowQuery{
		Query: searchPrefix + "not-considered-past-128",
		Limit: 1,
	})
	if page.Matched != 1 || len(page.Items) != 1 {
		t.Fatalf("128-rune bounded query = matched:%d items:%+v", page.Matched, page.Items)
	}
	item := page.Items[0]
	if item.Domain != strings.Repeat("a", 253) {
		t.Fatalf("domain length = %d, value = %q", len([]rune(item.Domain)), item.Domain)
	}
	if item.AgeSeconds < 2 || item.AgeSeconds > 4 {
		t.Fatalf("ageSeconds = %d, want approximately 3", item.AgeSeconds)
	}

	encoded, err := json.Marshal(page)
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	jsonText := string(encoded)
	for _, fragment := range []string{
		`"generatedAt":`,
		`"counts":`,
		`"items":`,
		`"id":"` + strconv.FormatUint(flow.id, 10) + `"`,
		`"ageSeconds":`,
	} {
		if !strings.Contains(jsonText, fragment) {
			t.Fatalf("snapshot JSON %s does not contain %s", jsonText, fragment)
		}
	}

	summary := manager.SnapshotActiveFlows(ActiveFlowQuery{Limit: 0})
	encoded, err = json.Marshal(summary)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	if !strings.Contains(string(encoded), `"items":[]`) {
		t.Fatalf("summary JSON items are not an empty array: %s", encoded)
	}
}

func TestSessionManagerSnapshotActiveFlowsConcurrent(t *testing.T) {
	manager := NewSessionManager(context.Background())
	defer func() { _ = manager.Close() }()

	const flowCount = 512
	flows := make([]*FlowRuntime, 0, flowCount)
	peers := make([]net.Conn, 0, flowCount)
	oldOutbound := &outbound.DialerGroup{Name: "old-group"}
	newOutbound := &outbound.DialerGroup{Name: "new-group"}
	for i := 0; i < flowCount; i++ {
		ingress, peer := net.Pipe()
		peers = append(peers, peer)
		flow, err := manager.adoptTCP(
			ingress,
			nil,
			TcpFlowBinding{Egress: TcpEgressBinding{Outbound: oldOutbound}},
			nil,
			netip.AddrPortFrom(netip.MustParseAddr("192.0.2.60"), uint16(10000+i)),
			netip.MustParseAddrPort("198.51.100.60:443"),
			nil,
		)
		if err != nil {
			t.Fatalf("adopt seed TCP flow %d: %v", i, err)
		}
		flows = append(flows, flow)
	}
	defer func() {
		for _, peer := range peers {
			_ = peer.Close()
		}
	}()

	start := make(chan struct{})
	stopSnapshots := make(chan struct{})
	var snapshots sync.WaitGroup
	snapshots.Add(1)
	go func() {
		defer snapshots.Done()
		for {
			select {
			case <-stopSnapshots:
				return
			default:
				page := manager.SnapshotActiveFlows(ActiveFlowQuery{Limit: 500})
				if page.Counts.TCP < 0 || page.Counts.UDP < 0 || page.Counts.Total < 0 || page.Matched < 0 {
					t.Errorf("negative concurrent snapshot metadata: %+v", page)
					return
				}
			}
		}
	}()

	var writers sync.WaitGroup
	writers.Add(len(flows))
	for i, flow := range flows {
		go func(i int, flow *FlowRuntime) {
			defer writers.Done()
			<-start
			if err := flow.migrate(manager, nil, nil, newOutbound, routing.PolicyEpoch(i+1)); err != nil {
				t.Errorf("migrate flow %d: %v", i, err)
			}
			flow.finish()
		}(i, flow)
	}
	close(start)
	writers.Wait()
	close(stopSnapshots)
	snapshots.Wait()

	page := manager.SnapshotActiveFlows(ActiveFlowQuery{Limit: 500})
	if page.Counts != (ActiveFlowCounts{}) || page.Matched != 0 || page.Items == nil {
		t.Fatalf("final concurrent snapshot = %+v", page)
	}
}
