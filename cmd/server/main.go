package main

import (
	"context"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	"messenger/internal/auth"
	"messenger/internal/buffer"
	"messenger/internal/chats"
	"messenger/internal/config"
	"messenger/internal/conn"
	"messenger/internal/groups"
	"messenger/internal/hub"
	"messenger/internal/keystore"
	"messenger/internal/logger"
	"messenger/internal/media"
	"messenger/internal/profile"
	"messenger/internal/protocol"
	"messenger/internal/ratelimit"
	"messenger/internal/readstore"
	"messenger/internal/seq"
	"messenger/internal/turn"
)

func main() {
	verbose := flag.Bool("v", false, "verbose: log client frames and events")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if *verbose {
		cfg.Verbose = true
	}
	logg := logger.New(cfg.Verbose)

	users, err := auth.LoadUsers(cfg.UsersFile)
	if err != nil {
		log.Fatalf("users: %v", err)
	}
	chatsRepo, err := chats.Load(cfg.ChatsFile)
	if err != nil {
		log.Fatalf("chats: %v", err)
	}

	// Профили (display_name, avatar_version): источник истины — profiles.json.
	profiles, err := profile.Open(cfg.ProfilesFile)
	if err != nil {
		log.Fatalf("profiles: %v", err)
	}
	log.Printf("profiles: %d", profiles.Len())

	// Группы (название, avatar_version): источник истины — groups.json.
	groupsStore, err := groups.Open(cfg.GroupsFile)
	if err != nil {
		log.Fatalf("groups: %v", err)
	}
	log.Printf("groups: %d", groupsStore.Len())

	rdb, err := buffer.NewRedis(cfg.RedisAddr)
	if err != nil {
		log.Printf("redis unavailable: %v (degraded mode)", err)
		rdb = nil
	}

	var msgBuf buffer.MsgBuffer
	var readStore readstore.ReadStore
	var reactionBuf buffer.ReactionBuffer
	if rdb != nil {
		msgBuf = buffer.NewRedisMsgBuffer(rdb, cfg.Buffer)
		readStore = readstore.NewRedisReadStore(rdb)
		reactionBuf = buffer.NewRedisReactionBuffer(rdb, cfg.ReactionBuffer)
	} else {
		msgBuf = buffer.NewNoopMsgBuffer()
		readStore = readstore.NewNoopReadStore()
		reactionBuf = buffer.NewNoopReactionBuffer()
	}

	// Media: local FS или деградация.
	// Redis в медиа-слое не участвует: источник истины — .meta на диске,
	// MemStore — его in-memory зеркало (владелец, чаты, квота).
	var mediaStore media.BlobStore
	var mediaMeta media.MetaStore
	var mediaMem *media.MemStore
	if local, err := media.NewLocalBlobStore(cfg.Media.Root); err != nil {
		log.Printf("media unavailable: %v (degraded mode)", err)
		mediaStore = media.NewNoopBlobStore()
		mediaMeta = media.NewNoopMetaStore()
	} else {
		mediaStore = local
		diskMeta := media.NewDiskMetaStore(cfg.Media.Root)
		mediaMeta = diskMeta
		// Сверка диска при старте (синхронно, до открытия порта):
		// файл без .meta → .meta с пустым владельцем; .meta без файла → удалить.
		orphanFiles, orphanMetas, err := diskMeta.Repair()
		if err != nil {
			log.Printf("media repair: %v", err)
		}
		if orphanFiles > 0 || orphanMetas > 0 {
			log.Printf("media repair: %d orphan files, %d orphan metas", orphanFiles, orphanMetas)
		}
		// MemStore строится из .meta — после этого медиа готово к работе.
		mem, err := media.NewMemStore(diskMeta)
		if err != nil {
			log.Printf("media memstore: %v (degraded mode)", err)
			mediaStore = media.NewNoopBlobStore()
			mediaMeta = media.NewNoopMetaStore()
		} else {
			mediaMem = mem
			blobs, owners, total := mem.Stats()
			log.Printf("media: %d blobs, %d owners, %d MB total", blobs, owners, total/(1024*1024))
		}
	}

	// Фоновая очистка blob'ов по TTL (по mtime файла).
	cleanerCtx, cleanerCancel := context.WithCancel(context.Background())
	defer cleanerCancel()
	if mediaStore.Available() && mediaMem != nil {
		cleaner := media.NewCleaner(mediaStore, cfg.Media.Root,
			cfg.Media.TTLHours, cfg.Media.CleanupIntervalMin, mediaMem)
		go cleaner.Run(cleanerCtx)
	}

	// Аватарки: отдельный каталог без TTL (janitor их не трогает).
	var avatars *media.AvatarStore
	if cfg.Media.AvatarsRoot != "" {
		if av, err := media.NewAvatarStore(cfg.Media.AvatarsRoot); err != nil {
			log.Printf("avatars unavailable: %v (degraded mode)", err)
		} else {
			avatars = av
			// Сверка при старте: avatar_version без файла на диске → обнулить.
			versions := map[string]string{}
			for id, p := range profiles.All() {
				if p.AvatarVersion != "" {
					versions[id] = p.AvatarVersion
				}
			}
			reset := media.ResetDanglingAvatars(cfg.Media.AvatarsRoot, versions,
				func(clientID string) error {
					return profiles.SetAvatarVersion(clientID, "")
				})
			if reset > 0 {
				log.Printf("avatars: %d dangling versions reset", reset)
			}
		}
	}

	seqStore := seq.NewStore()
	if rdb != nil {
		if err := seqStore.InitFrom(context.Background(), chatsRepo, readStore, msgBuf); err != nil {
			log.Printf("seq init: %v", err)
		}
	}

	rl := ratelimit.New(cfg.RateLimit)

	// Хранилище pre-key bundle'ов (E2E). Redis — источник истины (без TTL),
	// память — зеркало. Без Redis bundle'ы живут только в памяти.
	keys := keystore.New(rdb)
	if !keys.Available() {
		log.Printf("keystore: redis unavailable, keys in-memory only")
	}

	// Встроенный TURN-сервер для голосовых звонков 1:1 (UDP, он же STUN).
	// Запускается до hub.New: hub отдаёт клиентам ice_servers в auth_ok.
	// Ошибка старта не фатальна: сервер работает, звонки в деградации
	// (остаётся P2P, без relay-фолбэка).
	var turnSrv *turn.Server
	var iceURLs []string
	if cfg.Turn.IsEnabled() {
		ts, err := turn.Start(cfg.Turn, users)
		if err != nil {
			log.Printf("turn unavailable: %v (calls degraded)", err)
		} else {
			turnSrv = ts
			iceURLs = ts.ICEURLs()
			log.Printf("turn: listening on %s (public %s, relay %s, realm %s)",
				ts.Addr(), ts.PublicIP(), cfg.Turn.RelayPortRange, cfg.Turn.Realm)
			log.Printf("turn: ice servers %v", iceURLs)
		}
	} else {
		log.Printf("turn: disabled by config")
	}

	h := hub.New(hub.Deps{
		Users:          users,
		Chats:          chatsRepo,
		Seq:            seqStore,
		Buffer:         msgBuf,
		ReactionBuffer: reactionBuf,
		ReadStore:      readStore,
		RateLimit:      rl,
		Config:         cfg,
		Logger:         logg,
		Media:          mediaMem,
		Profiles:       profiles,
		Groups:         groupsStore,
		Keys:           keys,
		IceServers:     iceURLs,
	})

	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		ip := remoteIP(r)
		if !rl.AllowPreAuthConn(ip) {
			http.Error(w, "too many connections", http.StatusTooManyRequests)
			return
		}
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		// Глобальный лимит соединений: если превышен — закрываем с кодом 1013
		// (Try Again Later), чтобы клиент ушёл в бэкофф и повторил позже.
		if !rl.AllowTotalConn() {
			_ = ws.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(protocol.CloseTryAgainLater, "server busy"),
				time.Now().Add(time.Second))
			_ = ws.Close()
			logg.Event("", "connection rejected: total limit")
			return
		}
		defer rl.ReleaseTotalConn()

		c := conn.New(ws, h, cfg, ip)
		logg.Event("", "connection opened")
		go c.WriteLoop()
		c.ReadLoop()
	})

	// Media HTTP endpoints.
	mh := &media.Handlers{
		Store:    mediaStore,
		Mem:      mediaMem,
		Meta:     mediaMeta,
		RL:       rl,
		Users:    users,
		Chats:    chatsRepo,
		Cfg:      cfg,
		Avatars:  avatars,
		Profiles: profiles,
		Groups:   groupsStore.Store,
		// После смены аватарки — рассылка кадра profile участникам чатов.
		// Версия уже сохранена в профиль, поэтому колбэк её не использует.
		OnAvatarChanged: func(clientID, _ string) { h.BroadcastProfile(clientID) },
		// После смены аватарки группы — кадр group всем участникам группы.
		OnGroupAvatarChanged: func(chatID, _ string) { h.BroadcastGroup(chatID) },
	}
	http.HandleFunc("/avatar", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			http.NotFound(w, r)
			return
		}
		mh.UploadAvatar(w, r)
	})
	// GET /avatar/{sha256} — скачивание аватарки (доступ по общему чату).
	http.HandleFunc("/avatar/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		mh.DownloadAvatar(w, r)
	})
	http.HandleFunc("/media", mh.Upload)
	http.HandleFunc("/media/", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			mh.Check(w, r)
		case http.MethodGet:
			mh.Download(w, r)
		case http.MethodPost:
			if strings.HasSuffix(r.URL.Path, "/touch") {
				mh.Touch(w, r)
			} else {
				http.NotFound(w, r)
			}
		default:
			http.NotFound(w, r)
		}
	})

	// E2E-ключи: POST /keys — опубликовать свой pre-key bundle (тело — JSON),
	// GET /keys/{user_id} — получить bundle собеседника (404 — нет ключей).
	http.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		clientID, ok := authenticate(r, users)
		if !ok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// Лимит публикаций: 10/мин на пользователя.
		if !rl.Allow(clientID, "keys_put") {
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 64*1024))
		if err != nil || len(body) == 0 {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		if err := keys.Put(r.Context(), clientID, body); err != nil {
			http.Error(w, "store error", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	http.HandleFunc("/keys/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		if _, ok := authenticate(r, users); !ok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		userID := strings.TrimPrefix(r.URL.Path, "/keys/")
		if userID == "" || strings.Contains(userID, "/") {
			http.NotFound(w, r)
			return
		}
		bundle, ok := keys.Get(r.Context(), userID)
		if !ok {
			http.Error(w, "keys not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(bundle)
	})

	srv := &http.Server{Addr: cfg.ListenAddr}
	go func() {
		log.Printf("listening on %s", cfg.ListenAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	log.Println("shutting down...")
	cleanerCancel()
	h.Shutdown()
	if turnSrv != nil {
		_ = turnSrv.Close()
	}
	_ = srv.Shutdown(context.Background())
}

// authenticate — проверка Authorization: Bearer <token> (как в media.Handlers).
func authenticate(r *http.Request, users *auth.Users) (string, bool) {
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if tok == "" {
		return "", false
	}
	return users.Authenticate(tok)
}

func remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
