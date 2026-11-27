package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ai-workspace-services/task-session-orchestrator/internal/tasksession"
)

func main() {
	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}

	var store tasksession.Store
	var pgCleanup func()
	if dsn := tasksession.BuildPostgresDSNFromEnv(); dsn != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		pgStore, err := tasksession.NewPostgresStore(ctx, dsn)
		cancel()
		if err != nil {
			log.Fatalf("failed to initialize postgres store: %v", err)
		}
		store = pgStore
		pgCleanup = func() { _ = pgStore.Close() }
		log.Printf("task-session-orchestrator: using postgres store")
	} else {
		store = tasksession.NewMemoryStore()
		log.Printf("task-session-orchestrator: using in-memory store")
	}
	if pgCleanup != nil {
		defer pgCleanup()
	}

	verifier := tasksession.NewVerifier(tasksession.VerifierConfig{
		JWKSURL:            os.Getenv("ACCOUNTS_JWKS_URL"),
		JWTAccessSecret:    os.Getenv("JWT_ACCESS_SECRET"),
		TaskSchedulerToken: os.Getenv("TASK_SCHEDULER_TOKEN"),
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           tasksession.NewServer(store, verifier),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("task-session-orchestrator listening on :%s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		log.Fatalf("server error: %v", err)
	case sig := <-sigCh:
		log.Printf("received signal %s, shutting down", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}
}
