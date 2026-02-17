package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"cloudmux/session"
	"cloudmux/ws"
)

var (
	addr = flag.String("addr", ":8080", "http server address")
)

func main() {
	flag.Parse()

	sess := session.Default()
	if sess == nil {
		log.Fatal("failed to start session")
	}
	log.Printf("PTY session started")

	http.HandleFunc("/", indexHandler)
	http.HandleFunc("/ws", ws.Handler)

	// If you want to catch signal errors for cleanup logic or something, then wrap this in goroutine.
	go func() {
		log.Printf("server listening on %s", *addr)
		if err := http.ListenAndServe(*addr, nil); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen and serve error: %v", err)
		}
	}()

	// This channel will be notified on signal errors.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	// Any cleanup logic or graceful shutdown after signal notify...

	log.Println("shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := sess.Shutdown(ctx); err != nil {
		log.Printf("session shutdown error: %v", err)
	}

	log.Println("server stopped")
}

func indexHandler(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "static/index.html")
}
