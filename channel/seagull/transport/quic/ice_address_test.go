package quic

import (
	"net"
	"testing"
)

func BenchmarkSelectedICEAddress(b *testing.B) {
	a := &net.UDPAddr{IP: net.ParseIP("192.0.2.10"), Port: 27100}
	other := &net.UDPAddr{IP: a.IP.To4(), Port: a.Port}
	b.ReportAllocs()
	for b.Loop() {
		if !sameNetworkAddress(a, other) {
			b.Fatal("address mismatch")
		}
	}
}

func TestSelectedICEUDPAddress(t *testing.T) {
	a := &net.UDPAddr{IP: net.ParseIP("192.0.2.10"), Port: 27100}
	b := &net.UDPAddr{IP: a.IP.To4(), Port: a.Port}
	if testing.AllocsPerRun(100, func() {
		if !sameNetworkAddress(a, b) {
			t.Fatal("IPv4 mapping mismatch")
		}
	}) != 0 {
		t.Error("UDP comparison allocated")
	}
	ip6 := net.ParseIP("fe80::1")
	src := &net.UDPAddr{IP: ip6, Port: 27100, Zone: "eth0"}
	for _, test := range []struct {
		name  string
		other net.Addr
		want  bool
	}{
		{"equal", &net.UDPAddr{IP: net.ParseIP("fe80::1"), Port: 27100, Zone: "eth0"}, true},
		{"zone", &net.UDPAddr{IP: ip6, Port: 27100, Zone: "eth1"}, false},
		{"port", &net.UDPAddr{IP: ip6, Port: 27101, Zone: "eth0"}, false},
		{"ip", &net.UDPAddr{IP: net.ParseIP("fe80::2"), Port: 27100, Zone: "eth0"}, false},
		{"network", &net.TCPAddr{IP: ip6, Port: 27100, Zone: "eth0"}, false},
		{"nil", nil, false},
		{"typed nil", (*net.UDPAddr)(nil), false},
	} {
		if sameNetworkAddress(src, test.other) != test.want || sameNetworkAddress(test.other, src) != test.want {
			t.Errorf("comparison %s", test.name)
		}
	}
}

func TestSelectedICEAddressChanges(t *testing.T) {
	selected := newSelectedICEConnStub()
	c := newSelectedICEPacketConn(selected)
	old := selected.remote
	if _, err := c.WriteTo([]byte{1}, old); err != nil {
		t.Fatal(err)
	}
	selected.remote = &net.UDPAddr{IP: net.ParseIP("203.0.113.9"), Port: 42000}
	if _, err := c.WriteTo([]byte{2}, old); err == nil {
		t.Fatal("old selected peer still accepted")
	}
	if _, err := c.WriteTo([]byte{3}, selected.remote); err != nil {
		t.Fatal(err)
	}
	if len(selected.writes) != 2 {
		t.Fatalf("wrote %d packets", len(selected.writes))
	}
}
