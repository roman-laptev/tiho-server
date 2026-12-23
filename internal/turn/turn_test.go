package turn

import (
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"testing"

	pionturn "github.com/pion/turn/v5"

	"messenger/internal/auth"
	"messenger/internal/config"
)

// testUsers создаёт временный users.json и загружает пользователей.
func testUsers(t *testing.T) *auth.Users {
	t.Helper()
	path := filepath.Join(t.TempDir(), "users.json")
	const body = `[
  {"client_id": "alice", "secret": "alice-secret"},
  {"client_id": "bob",   "secret": "bob-secret"}
]`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write users: %v", err)
	}
	users, err := auth.LoadUsers(path)
	if err != nil {
		t.Fatalf("load users: %v", err)
	}
	return users
}

func TestAuthHandler(t *testing.T) {
	users := testUsers(t)
	h := NewAuthHandler(users, "tiho.local")

	// Валидный clientID: ключ = MD5(clientID:realm:secret).
	id, key, ok := h(&pionturn.RequestAttributes{Username: "alice", Realm: "tiho.local"})
	if !ok {
		t.Fatal("ожидался ok=true для alice")
	}
	if id != "alice" {
		t.Fatalf("userID = %q, ожидалось alice", id)
	}
	want := pionturn.GenerateAuthKey("alice", "tiho.local", "alice-secret")
	if string(key) != string(want) {
		t.Fatal("ключ не совпал с MD5(alice:tiho.local:alice-secret)")
	}

	// Отказы.
	bad := []struct {
		name string
		ra   *pionturn.RequestAttributes
	}{
		{"пустой username (штатный первый запрос -> 401)", &pionturn.RequestAttributes{}},
		{"неизвестный clientID", &pionturn.RequestAttributes{Username: "nobody"}},
		{"секрет вместо clientID", &pionturn.RequestAttributes{Username: "alice-secret"}},
		{"nil-атрибуты", nil},
	}
	for _, tc := range bad {
		if _, _, ok := h(tc.ra); ok {
			t.Errorf("%s: ожидался отказ", tc.name)
		}
	}
	if _, _, ok := NewAuthHandler(nil, "tiho.local")(&pionturn.RequestAttributes{Username: "alice"}); ok {
		t.Error("nil users: ожидался отказ")
	}
}

func TestPermissionHandler(t *testing.T) {
	client := &net.UDPAddr{IP: net.ParseIP("203.0.113.5"), Port: 5000}
	cases := []struct {
		ip   string
		want bool
	}{
		// Публичные адреса — разрешены.
		{"8.8.8.8", true},
		{"1.1.1.1", true},
		{"203.0.113.5", true},
		{"2606:4700:4700::1111", true},
		// Внутренние и служебные — запрещены.
		{"127.0.0.1", false},
		{"10.0.0.1", false},
		{"172.16.0.1", false},
		{"192.168.1.10", false},
		{"169.254.1.1", false},
		{"224.0.0.1", false},
		{"100.64.0.1", false},
		{"0.1.2.3", false},
		{"0.0.0.0", false},
		{"::1", false},
		{"fe80::1", false},
		{"fd00::1", false},
		{"ff02::1", false},
	}
	for _, tc := range cases {
		ip := net.ParseIP(tc.ip)
		if ip == nil {
			t.Fatalf("невалидный IP в таблице: %s", tc.ip)
		}
		if got := AllowPublicPeers(client, ip); got != tc.want {
			t.Errorf("AllowPublicPeers(%s) = %v, ожидалось %v", tc.ip, got, tc.want)
		}
	}
	// allow_private_peers=true — фильтр выключен.
	if got := permissionHandler(true)(client, net.ParseIP("192.168.1.10")); !got {
		t.Error("AllowPrivatePeers: приватный peer должен быть разрешён")
	}
	if got := permissionHandler(false)(client, net.ParseIP("192.168.1.10")); got {
		t.Error("AllowPrivatePeers=false: приватный peer должен быть запрещён")
	}
}

func TestParsePortRange(t *testing.T) {
	minPort, maxPort, err := ParsePortRange("49152-65535")
	if err != nil || minPort != 49152 || maxPort != 65535 {
		t.Fatalf("ParsePortRange(49152-65535) = %d, %d, %v", minPort, maxPort, err)
	}
	if _, _, err := ParsePortRange(" 50000 - 50010 "); err != nil {
		t.Fatalf("пробелы вокруг дефиса: %v", err)
	}
	for _, s := range []string{"", "49152", "0-10", "10-0", "10-5", "abc-def", "1-70000", "-5", "5-"} {
		if _, _, err := ParsePortRange(s); err == nil {
			t.Errorf("ParsePortRange(%q): ожидалась ошибка", s)
		}
	}
}

func TestResolvePublicIP(t *testing.T) {
	ip, err := ResolvePublicIP("8.8.8.8", ":3478")
	if err != nil || ip.String() != "8.8.8.8" {
		t.Fatalf("ResolvePublicIP(8.8.8.8) = %v, %v", ip, err)
	}
	if _, err := ResolvePublicIP("not-an-ip", ":3478"); err == nil {
		t.Error("невалидный public_ip: ожидалась ошибка")
	}
	// public_ip пуст — берётся host из listen_addr (если он не wildcard).
	ip, err = ResolvePublicIP("", "127.0.0.1:3478")
	if err != nil || ip.String() != "127.0.0.1" {
		t.Fatalf("ResolvePublicIP(\"\", 127.0.0.1:3478) = %v, %v", ip, err)
	}
}

// newTestClient поднимает pion-клиента на локальном UDP-сокете.
func newTestClient(t *testing.T, addr, username, password string) (*pionturn.Client, net.PacketConn) {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	client, err := pionturn.NewClient(&pionturn.ClientConfig{
		STUNServerAddr: addr,
		TURNServerAddr: addr,
		Conn:           conn,
		Username:       username,
		Password:       password,
		Realm:          "tiho.local",
	})
	if err != nil {
		_ = conn.Close()
		t.Fatalf("NewClient: %v", err)
	}
	if err := client.Listen(); err != nil {
		_ = conn.Close()
		t.Fatalf("Listen: %v", err)
	}
	return client, conn
}

func TestStartAllocate(t *testing.T) {
	users := testUsers(t)
	// Случайный блок relay-портов, чтобы не пересечься с параллельными тестами.
	base := 40000 + rand.Intn(15000)
	cfg := config.TurnConfig{
		ListenAddr:     "127.0.0.1:0",
		PublicIP:       "127.0.0.1",
		RelayPortRange: fmt.Sprintf("%d-%d", base, base+199),
		Realm:          "tiho.local",
	}
	srv, err := Start(cfg, users)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Close() }()
	if srv.Addr() == "" || srv.PublicIP() != "127.0.0.1" {
		t.Fatalf("Addr=%q PublicIP=%q", srv.Addr(), srv.PublicIP())
	}

	// Валидный токен: STUN Binding + Allocate.
	client, conn := newTestClient(t, srv.Addr(), "alice", "alice-secret")
	defer func() {
		client.Close() // v5: Close() без возвращаемого значения
		_ = conn.Close()
	}()

	mapped, err := client.SendBindingRequest()
	if err != nil {
		t.Fatalf("STUN Binding: %v", err)
	}
	t.Logf("stun mapped: %s", mapped)

	relay, err := client.Allocate()
	if err != nil {
		t.Fatalf("Allocate с валидным токеном: %v", err)
	}
	_ = relay.Close()

	// Неверный токен — отказ аутентификации.
	bad, badConn := newTestClient(t, srv.Addr(), "alice", "wrong-secret")
	defer func() {
		bad.Close()
		_ = badConn.Close()
	}()
	if _, err := bad.Allocate(); err == nil {
		t.Fatal("Allocate с неверным токеном должен вернуть ошибку")
	}
}

// TestBuildICEURLs — авто-сборка URL из public_ip и порта листенера;
// явные urls из конфига имеют приоритет, пустые строки отбрасываются.
func TestBuildICEURLs(t *testing.T) {
	ip := net.ParseIP("203.0.113.7")
	got := buildICEURLs(nil, ip, "0.0.0.0:3478")
	want := []string{
		"stun:203.0.113.7:3478",
		"turn:203.0.113.7:3478?transport=udp",
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("auto ICEURLs = %v, want %v", got, want)
	}
	got = buildICEURLs(
		[]string{" ", "turn:turn.example.com:3478?transport=udp"}, ip, "0.0.0.0:3478")
	if len(got) != 1 || got[0] != "turn:turn.example.com:3478?transport=udp" {
		t.Fatalf("explicit ICEURLs = %v", got)
	}
}

// TestStartICEURLs — запущенный сервер отдаёт URL с фактическим портом
// листенера (порт :0 заменяется реальным).
func TestStartICEURLs(t *testing.T) {
	users := testUsers(t)
	srv, err := Start(config.TurnConfig{
		ListenAddr:     "127.0.0.1:0",
		PublicIP:       "127.0.0.1",
		RelayPortRange: "49152-65535",
		Realm:          "tiho.local",
	}, users)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = srv.Close() }()

	urls := srv.ICEURLs()
	if len(urls) != 2 {
		t.Fatalf("ICEURLs = %v, want 2 URL", urls)
	}
	_, port, err := net.SplitHostPort(srv.Addr())
	if err != nil {
		t.Fatalf("addr %q: %v", srv.Addr(), err)
	}
	if urls[0] != "stun:127.0.0.1:"+port ||
		urls[1] != "turn:127.0.0.1:"+port+"?transport=udp" {
		t.Fatalf("ICEURLs = %v (port %s)", urls, port)
	}
}

func TestStartBadConfig(t *testing.T) {
	users := testUsers(t)
	cases := []struct {
		name string
		cfg  config.TurnConfig
	}{
		{"пустой realm", config.TurnConfig{
			ListenAddr: "127.0.0.1:0", PublicIP: "127.0.0.1",
			RelayPortRange: "49152-65535", Realm: "",
		}},
		{"кривой relay_port_range", config.TurnConfig{
			ListenAddr: "127.0.0.1:0", PublicIP: "127.0.0.1",
			RelayPortRange: "65535-49152", Realm: "tiho.local",
		}},
		{"кривой public_ip", config.TurnConfig{
			ListenAddr: "127.0.0.1:0", PublicIP: "bad-ip",
			RelayPortRange: "49152-65535", Realm: "tiho.local",
		}},
	}
	for _, tc := range cases {
		if srv, err := Start(tc.cfg, users); err == nil {
			_ = srv.Close()
			t.Errorf("%s: ожидалась ошибка старта", tc.name)
		}
	}
	if srv, err := Start(config.TurnConfig{}, nil); err == nil {
		_ = srv.Close()
		t.Error("nil users: ожидалась ошибка старта")
	}
}
