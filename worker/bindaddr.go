package worker

import (
	"fmt"
	"net"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// bindSockaddr turns the -listen address (as the TCP lanes take it: "",
// "[::]", "[2001:db8::1]", "192.0.2.1", "[fe80::1%eth0]") and a port into
// the address the UDP ingress socket binds. Empty and "[::]" are the
// wildcard. An IPv4 address binds as its IPv4-mapped form, which the
// dual-stack socket accepts.
func bindSockaddr(listenAddr string, listenPort int) (*unix.SockaddrInet6, error) {
	sa := &unix.SockaddrInet6{Port: listenPort}
	ua, err := net.ResolveUDPAddr("udp", net.JoinHostPort(strings.Trim(listenAddr, "[]"), strconv.Itoa(listenPort)))
	if err != nil {
		return nil, fmt.Errorf("listen address %q: %w", listenAddr, err)
	}
	if ua.IP == nil {
		return sa, nil
	}
	copy(sa.Addr[:], ua.IP.To16())
	if ua.Zone != "" {
		ifc, err := net.InterfaceByName(ua.Zone)
		if err != nil {
			return nil, fmt.Errorf("listen address %q: zone: %w", listenAddr, err)
		}
		sa.ZoneId = uint32(ifc.Index)
	}
	return sa, nil
}
