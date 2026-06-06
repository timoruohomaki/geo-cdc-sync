// Command smoke is a read-only health check: pull one page from each pygeoapi
// collection (no writes) and ping MongoDB. Used during local bring-up; not
// included in the production container.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/timoruohomaki/geo-cdc-sync/internal/config"
	"github.com/timoruohomaki/geo-cdc-sync/internal/mongostore"
	"github.com/timoruohomaki/geo-cdc-sync/internal/pygeoapi"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	cfg, err := config.Load()
	if err != nil {
		fmt.Println("config:", err)
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// Pygeoapi reachability + one-page sanity per collection.
	pc := pygeoapi.New(cfg.PygeoapiURL, 5, cfg.HTTPTimeout)
	for _, coll := range []string{
		"administrative_units", "statistical_units", "transport_networks",
		"streetlights", "service_request_locations",
	} {
		var first pygeoapi.Feature
		seen := 0
		_, err := pc.Stream(ctx, coll, "", func(f pygeoapi.Feature) error {
			if seen == 0 {
				first = f
			}
			seen++
			if seen >= 5 {
				return fmt.Errorf("__stop__") // intentional early stop
			}
			return nil
		})
		// early-stop sentinel is success; any other error is real
		if err != nil && err.Error() != "" &&
			!contains(err.Error(), "__stop__") {
			slog.Error("pygeoapi page failed", "collection", coll, "err", err)
			continue
		}
		slog.Info("pygeoapi ok",
			"collection", coll,
			"sample_id", fmt.Sprintf("%v", first.ID),
			"sample_geom_type", first.Geometry["type"])
	}

	// Mongo reachability (X.509 via tlsCertificateKeyFile, woven from MONGODB_PEM).
	store, err := mongostore.Connect(ctx, cfg.MongoURI, cfg.MongoDB)
	if err != nil {
		slog.Error("mongo connect failed", "err", err)
		os.Exit(3)
	}
	defer store.Close(context.Background())
	slog.Info("mongo ok", "db", cfg.MongoDB)
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && indexOf(s, sub) >= 0
}
func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
