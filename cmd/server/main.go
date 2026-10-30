package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/gorilla/websocket"

	"messenger/internal/auth"
	"messenger/internal/buffer"
	"messenger/internal/chats"
	"messenger/internal/config"
	"messenger/internal/conn"
	"messenger/internal/hub"
	"messenger/internal/logger"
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
	if rdb != nil {
		msgBuf = buffer.NewRedisMsgBuffer(rdb, cfg.Buffer)
		readStore = readstore.NewRedisReadStore(rdb)
	} else {
		msgBuf = buffer.NewNoopMsgBuffer()
		readStore = readstore.NewNoopReadStore()
	}

	seqStore := seq.NewStore()
	if rdb != nil {
		if err := seqStore.InitFrom(context.Background(), chatsRepo, readStore, msgBuf); err != nil {
			log.Printf("seq init: %v", err)
		}
	}

	rl := ratelimit.New(cfg.RateLimit)

	h := hub.New(hub.Deps{
		Users:     users,
		Chats:     chatsRepo,
		Seq:       seqStore,
		Buffer:    msgBuf,
		ReadStore: readStore,
		RateLimit: rl,
		Config:    cfg,
		Logger:    logg,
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
		c := conn.New(ws, h, cfg)
		logg.Event("", "connection opened")
		go c.WriteLoop()
		c.ReadLoop()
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
