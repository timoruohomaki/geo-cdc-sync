// Command sync runs one CDC pass from pygeoapi to MongoDB Atlas and exits.
// Designed for cron / systemd-timer invocation: a non-zero exit signals the
// scheduler that at least one collection failed.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/timoruohomaki/geo-cdc-sync/internal/config"
	"github.com/timoruohomaki/geo-cdc-sync/internal/mongostore"
	"github.com/timoruohomaki/geo-cdc-sync/internal/pygeoapi"
	"github.com/timoruohomaki/geo-cdc-sync/internal/state"
	"github.com/timoruohomaki/geo-cdc-sync/internal/sync"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	cfg, err := config.Load()
	if err != nil {
		slog.Error("config load failed", "err", err)
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.RunTimeout)
	defer cancel()

	store, err := mongostore.Connect(ctx, cfg.MongoURI, cfg.MongoDB)
	if err != nil {
		slog.Error("mongo connect failed", "err", err)
		os.Exit(3)
	}
	defer func() {
		ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel2()
		_ = store.Close(ctx2)
	}()

	if err := store.EnsureIndexes(ctx); err != nil {
		slog.Error("ensure indexes failed", "err", err)
		os.Exit(4)
	}

	runner := &sync.Runner{
		Client: pygeoapi.New(cfg.PygeoapiURL, cfg.PygeoapiPageSize, cfg.HTTPTimeout),
		Store:  store,
		State:  state.New(store.Collection("_sync_state")),
	}

	slog.Info("sync starting",
		"pygeoapi", cfg.PygeoapiURL,
		"mongo_db", cfg.MongoDB,
		"plans", len(sync.DemoPlans))

	t0 := time.Now()
	if err := runner.Run(ctx, sync.DemoPlans); err != nil {
		slog.Error("sync finished with failures",
			"err", err, "elapsed", time.Since(t0).Round(time.Second).String())
		os.Exit(1)
	}
	slog.Info("sync complete", "elapsed", time.Since(t0).Round(time.Second).String())
}
