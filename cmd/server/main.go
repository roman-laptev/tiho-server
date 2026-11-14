package main

import (
	"context"
	"flag"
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
	"messenger/internal/hub"
	"messenger/internal/logger"
	"messenger/internal/media"
	"messenger/internal/protocol"
	"messenger/internal/ratelimit"
	"messenger/internal/readstore"
	"messenger/internal/seq"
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
	var mediaStore media.BlobStore
	var mediaOwners media.OwnerStore
	var mediaAccess media.AccessStore
	var mediaMeta media.MetaStore
	var mediaQuota media.QuotaStore
	if local, err := media.NewLocalBlobStore(cfg.Media.Root); err != nil {
		log.Printf("media unavailable: %v (degraded mode)", err)
		mediaStore = media.NewNoopBlobStore()
		mediaOwners = media.NewNoopOwnerStore()
		mediaAccess = media.NewNoopAccessStore()
		mediaMeta = media.NewNoopMetaStore()
		mediaQuota = media.NewNoopQuotaStore()
	} else {
		mediaStore = local
		// Метаданные на диске — источник истины (переживают потерю Redis).
		mediaMeta = media.NewDiskMetaStore(cfg.Media.Root)
		if rdb != nil {
			mediaOwners = media.NewRedisOwnerStore(rdb, cfg.Media.TTLHours)
			mediaAccess = media.NewRedisAccessStore(rdb, cfg.Media.TTLHours)
			mediaQuota = media.NewRedisQuotaStore(rdb)
		} else {
			mediaOwners = media.NewNoopOwnerStore()
			mediaAccess = media.NewNoopAccessStore()
			mediaQuota = media.NewNoopQuotaStore()
		}
	}

	// Фоновая очистка blob'ов по TTL (по mtime файла).
	cleanerCtx, cleanerCancel := context.WithCancel(context.Background())
	defer cleanerCancel()
	if mediaStore.Available() {
		cleaner := media.NewCleaner(mediaStore, cfg.Media.Root,
			cfg.Media.TTLHours, cfg.Media.CleanupIntervalMin,
			mediaOwners, mediaAccess, mediaMeta, mediaQuota)
		go cleaner.Run(cleanerCtx)
	}

	seqStore := seq.NewStore()
	if rdb != nil {
		if err := seqStore.InitFrom(context.Background(), chatsRepo, readStore, msgBuf); err != nil {
			log.Printf("seq init: %v", err)
		}
	}

	rl := ratelimit.New(cfg.RateLimit)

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
		MediaAccess:    mediaAccess,
		MediaMeta:      mediaMeta,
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
		Store:  mediaStore,
		Owners: mediaOwners,
		Access: mediaAccess,
		Meta:   mediaMeta,
		Quota:  mediaQuota,
		RL:     rl,
		Users:  users,
		Chats:  chatsRepo,
		Cfg:    cfg,
	}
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
	_ = srv.Shutdown(context.Background())
}

func remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
