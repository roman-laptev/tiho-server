package turn

import (
	"net"
	"net/netip"

	pionturn "github.com/pion/turn/v5"
)

// cgnatPrefix — 100.64.0.0/10 (carrier-grade NAT, RFC 6598): за ним тоже
// могут стоять внутренние сети, поэтому relay туда запрещён.
var cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

// thisNetPrefix — 0.0.0.0/8 («this network», RFC 1122): непубличный диапазон.
var thisNetPrefix = netip.MustParsePrefix("0.0.0.0/8")

// AllowAllPeers — PermissionHandler без фильтра: разрешает любые peer-адреса.
// Включается опцией turn.allow_private_peers (только для локальных тестов).
func AllowAllPeers(net.Addr, net.IP) bool { return true }

// AllowPublicPeers — PermissionHandler, разрешающий relay только к публичным
// peer-адресам. Внутренние сети (RFC1918, ULA), loopback, link-local, CGNAT,
// multicast и 0.0.0.0/8 запрещены — защита от использования TURN как прокси
// во внутреннюю сеть (SSRF).
func AllowPublicPeers(_ net.Addr, peerIP net.IP) bool {
	addr, ok := netip.AddrFromSlice(peerIP)
	if !ok {
		return false
	}
	addr = addr.Unmap()
	switch {
	case addr.IsLoopback(),
		addr.IsPrivate(),
		addr.IsLinkLocalUnicast(),
		addr.IsLinkLocalMulticast(),
		addr.IsMulticast(),
		addr.IsUnspecified():
		return false
	}
	if addr.Is4() && (cgnatPrefix.Contains(addr) || thisNetPrefix.Contains(addr)) {
		return false
	}
	return true
}

// permissionHandler выбирает PermissionHandler по конфигу.
func permissionHandler(allowPrivate bool) pionturn.PermissionHandler {
	if allowPrivate {
		return AllowAllPeers
	}
	return AllowPublicPeers
}
