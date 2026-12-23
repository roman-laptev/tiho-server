// Package turn — встроенный TURN-сервер для голосовых звонков 1:1.
// Тонкая обвязка над github.com/pion/turn/v5: UDP-листенер, конфиг из
// messenger/internal/config, аутентификация по существующему Bearer-токену
// (USERNAME=clientID, PASSWORD=secret из users.json) и фильтр peer-адресов.
//
// TURN также отвечает как STUN (Binding) — отдельный STUN-сервер не нужен.
// Медиа через TURN идёт зашифрованным (DTLS-SRTP): сервер видит только
// адреса, порты и объём трафика (инвариант 1 из docs/calls/02-invariants.md).
package turn

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	pionturn "github.com/pion/turn/v5"

	"messenger/internal/auth"
	"messenger/internal/config"
)

// Server — запущенный TURN-сервер.
type Server struct {
	srv     *pionturn.Server
	conn    net.PacketConn
	addr    string
	pub     string
	iceURLs []string
}

// Start поднимает TURN-сервер (UDP) по конфигу. Ошибка не фатальна для
// сервера: звонки остаются в деградации (только P2P, без relay-фолбэка).
func Start(cfg config.TurnConfig, users *auth.Users) (*Server, error) {
	if users == nil {
		return nil, errors.New("turn: users is nil")
	}
	if cfg.Realm == "" {
		return nil, errors.New("turn: realm is empty")
	}
	minPort, maxPort, err := ParsePortRange(cfg.RelayPortRange)
	if err != nil {
		return nil, err
	}
	publicIP, err := ResolvePublicIP(cfg.PublicIP, cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	// Адрес для bind relay-сокетов: host из listen_addr (или 0.0.0.0).
	relayBind := "0.0.0.0"
	if host, _, err := net.SplitHostPort(cfg.ListenAddr); err == nil && host != "" {
		relayBind = host
	}

	conn, err := net.ListenPacket("udp4", cfg.ListenAddr)
	if err != nil {
		return nil, fmt.Errorf("turn: listen %s: %w", cfg.ListenAddr, err)
	}

	srv, err := pionturn.NewServer(pionturn.ServerConfig{
		Realm:       cfg.Realm,
		AuthHandler: NewAuthHandler(users, cfg.Realm),
		// LoggerFactory не задаём: pion/turn создаст дефолтный (уровень Error).
		PacketConnConfigs: []pionturn.PacketConnConfig{{
			PacketConn: conn,
			RelayAddressGenerator: &pionturn.RelayAddressGeneratorPortRange{
				RelayAddress: publicIP,
				MinPort:      minPort,
				MaxPort:      maxPort,
				Address:      relayBind,
			},
			PermissionHandler: permissionHandler(cfg.AllowPrivatePeers),
		}},
	})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("turn: new server: %w", err)
	}

	return &Server{
		srv:     srv,
		conn:    conn,
		addr:    conn.LocalAddr().String(),
		pub:     publicIP.String(),
		iceURLs: buildICEURLs(cfg.URLs, publicIP, conn.LocalAddr().String()),
	}, nil
}

// Addr — фактический адрес прослушивания (host:port).
func (s *Server) Addr() string { return s.addr }

// PublicIP — IP, который TURN анонсирует клиентам как relay-адрес.
func (s *Server) PublicIP() string { return s.pub }

// ICEURLs — URL ICE-серверов для ice_servers в auth_ok: STUN и TURN (UDP)
// на анонсируемом адресе. Возвращается копия: вызывающий может менять срез.
func (s *Server) ICEURLs() []string {
	out := make([]string, len(s.iceURLs))
	copy(out, s.iceURLs)
	return out
}

// buildICEURLs собирает URL ICE-серверов: явные urls из конфига (пустые
// отбрасываются), иначе — авто из public_ip и порта листенера:
// "stun:<host>:<port>" и "turn:<host>:<port>?transport=udp".
// TURN отвечает и как STUN, поэтому один адрес закрывает оба.
func buildICEURLs(explicit []string, publicIP net.IP, listenAddr string) []string {
	var out []string
	for _, u := range explicit {
		if s := strings.TrimSpace(u); s != "" {
			out = append(out, s)
		}
	}
	if len(out) > 0 {
		return out
	}
	_, port, err := net.SplitHostPort(listenAddr)
	if err != nil || port == "" {
		return nil
	}
	hostPort := net.JoinHostPort(publicIP.String(), port)
	return []string{
		"stun:" + hostPort,
		"turn:" + hostPort + "?transport=udp",
	}
}

// Close останавливает TURN-сервер и закрывает UDP-сокет.
func (s *Server) Close() error {
	if s == nil || s.srv == nil {
		return nil
	}
	err := s.srv.Close()
	if s.conn != nil {
		// pion/turn закрывает переданный PacketConn сам; повторное закрытие
		// безопасно (вернёт ошибку уже закрытого сокета — игнорируем).
		_ = s.conn.Close()
	}
	return err
}

// ParsePortRange разбирает диапазон relay-портов вида "49152-65535".
func ParsePortRange(s string) (uint16, uint16, error) {
	parts := strings.Split(strings.TrimSpace(s), "-")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("turn: relay_port_range %q: ожидается MIN-MAX", s)
	}
	minPort, err := strconv.ParseUint(strings.TrimSpace(parts[0]), 10, 16)
	if err != nil || minPort == 0 {
		return 0, 0, fmt.Errorf("turn: relay_port_range %q: неверный минимальный порт", s)
	}
	maxPort, err := strconv.ParseUint(strings.TrimSpace(parts[1]), 10, 16)
	if err != nil || maxPort == 0 {
		return 0, 0, fmt.Errorf("turn: relay_port_range %q: неверный максимальный порт", s)
	}
	if minPort > maxPort {
		return 0, 0, fmt.Errorf("turn: relay_port_range %q: min > max", s)
	}
	return uint16(minPort), uint16(maxPort), nil
}

// ResolvePublicIP определяет IP, который TURN анонсирует клиентам
// (relay-адрес). Порядок: явный public_ip → host из listen_addr (если он
// не wildcard) → первый локальный non-loopback IPv4 интерфейса.
func ResolvePublicIP(publicIP, listenAddr string) (net.IP, error) {
	if s := strings.TrimSpace(publicIP); s != "" {
		ip := net.ParseIP(s)
		if ip == nil {
			return nil, fmt.Errorf("turn: public_ip %q: невалидный IP", s)
		}
		return ip, nil
	}
	if host, _, err := net.SplitHostPort(listenAddr); err == nil && host != "" {
		if ip := net.ParseIP(host); ip != nil && !ip.IsUnspecified() {
			return ip, nil
		}
	}
	return firstLocalIPv4()
}

// firstLocalIPv4 — первый non-loopback IPv4 локального интерфейса.
func firstLocalIPv4() (net.IP, error) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, fmt.Errorf("turn: interface addrs: %w", err)
	}
	for _, a := range addrs {
		ipnet, ok := a.(*net.IPNet)
		if !ok {
			continue
		}
		ip := ipnet.IP.To4()
		if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
			continue
		}
		return ip, nil
	}
	return nil, errors.New("turn: public_ip не задан и локальный IPv4 не найден")
}
