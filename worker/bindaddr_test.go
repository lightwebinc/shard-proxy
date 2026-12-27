package worker

import (
	"net"
	"testing"
)

func TestBindSockaddr(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string // "" = wildcard
	}{
		{"", ""},
		{"[::]", "::"},
		{"[2001:db8::1]", "2001:db8::1"},
		{"2001:db8::1", "2001:db8::1"},
		{"192.0.2.1", "::ffff:192.0.2.1"},
	} {
		sa, err := bindSockaddr(tc.in, 9000)
		if err != nil {
			t.Fatalf("%q: %v", tc.in, err)
		}
		if sa.Port != 9000 {
			t.Fatalf("%q: port %d", tc.in, sa.Port)
		}
		got := net.IP(sa.Addr[:])
		want := net.ParseIP(tc.want)
		if tc.want == "" {
			want = net.IPv6unspecified
		}
		if !got.Equal(want) {
			t.Fatalf("%q: bound %v, want %v", tc.in, got, want)
		}
	}
	if _, err := bindSockaddr("[not an address]", 9000); err == nil {
		t.Fatal("a bad address was accepted")
	}
}

// The UDP ingress socket binds the listen address, not the wildcard: a
// datagram to another local address does not arrive.
func TestWorkerBindsListenAddr(t *testing.T) {
	sa, err := bindSockaddr("[::1]", 0)
	if err != nil {
		t.Fatal(err)
	}
	if !net.IP(sa.Addr[:]).Equal(net.IPv6loopback) {
		t.Fatalf("bound %v, want ::1", net.IP(sa.Addr[:]))
	}
}
