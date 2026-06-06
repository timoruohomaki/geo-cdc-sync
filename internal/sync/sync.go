// Package sync orchestrates the per-collection CDC pass: read watermark, page
// pygeoapi for features since the watermark, upsert each into MongoDB, then
// advance the watermark on success. One Run() call handles all five
// demonstration collections sequentially.
package sync

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/timoruohomaki/geo-cdc-sync/internal/mongostore"
	"github.com/timoruohomaki/geo-cdc-sync/internal/pygeoapi"
	"github.com/timoruohomaki/geo-cdc-sync/internal/state"
)

// Plan describes one pygeoapi collection's mapping into MongoDB:
// which target collection it lands in, and (if shared) what featureType
// discriminator distinguishes it. IDProperty, when set, names a property
// (e.g. "source_id") whose value is used in the composite Mongo _id instead
// of pygeoapi's feature id. PostGIS SERIAL ids are unstable across rebuilds,
// so any collection externally referenced by other documents (e.g. bins are
// referenced by observations via featureId="bigbelly_bin:<source_id>") must
// pin its _id to a stable source identifier.
type Plan struct {
	PygeoapiID  string // collection id on pygeoapi
	MongoColl   string // target Mongo collection
	FeatureType string // discriminator (empty if collection has only one type)
	IDProperty  string // optional; when set, take id from f.Properties[IDProperty]
}

// DemoPlans is the mapping for the Boston four-domain demonstration.
// The four anchor layers land in `features` discriminated by featureType.
// Open311 service requests land in their own `service_requests` collection so
// time-series queries don't trip over the much larger anchor docs.
var DemoPlans = []Plan{
	{PygeoapiID: "administrative_units",      MongoColl: "features",          FeatureType: "administrative_unit"},
	{PygeoapiID: "statistical_units",         MongoColl: "features",          FeatureType: "statistical_unit"},
	{PygeoapiID: "transport_networks",        MongoColl: "features",          FeatureType: "transport_network"},
	{PygeoapiID: "streetlights",              MongoColl: "features",          FeatureType: "streetlight"},
	{PygeoapiID: "bins",                      MongoColl: "features",          FeatureType: "bigbelly_bin", IDProperty: "source_id"},
	{PygeoapiID: "service_request_locations", MongoColl: "service_requests",  FeatureType: "service_request"},
}

type Runner struct {
	Client *pygeoapi.Client
	Store  *mongostore.Store
	State  *state.Tracker
}

// Run executes every plan sequentially. Per-collection failures are returned
// without aborting the rest of the plan list -- batch CDC should be resilient
// to one collection's hiccup.
func (r *Runner) Run(ctx context.Context, plans []Plan) error {
	var failures []error
	for _, p := range plans {
		if err := r.runOne(ctx, p); err != nil {
			slog.Error("collection sync failed",
				"collection", p.PygeoapiID, "err", err)
			failures = append(failures, fmt.Errorf("%s: %w", p.PygeoapiID, err))
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("sync had %d failure(s); first: %w", len(failures), failures[0])
	}
	return nil
}

func (r *Runner) runOne(ctx context.Context, p Plan) error {
	runStart := time.Now().UTC()

	watermark, err := r.State.Watermark(ctx, p.PygeoapiID)
	if err != nil {
		return err
	}

	// Open intervals are "from/.." per OGC API Features 8.0 datetime grammar.
	since := ""
	if !watermark.IsZero() {
		since = watermark.UTC().Format(time.RFC3339) + "/.."
	}

	slog.Info("syncing collection",
		"collection", p.PygeoapiID, "since", since, "mongo", p.MongoColl)

	batch := r.Store.NewBatch(p.MongoColl, 500)
	count, err := r.Client.Stream(ctx, p.PygeoapiID, since, func(f pygeoapi.Feature) error {
		var sourceID any = f.ID
		if p.IDProperty != "" {
			if v, ok := f.Properties[p.IDProperty]; ok && v != nil {
				sourceID = v
			}
		}
		id := fmt.Sprintf("%s:%v", p.FeatureType, sourceID)
		doc := bson.M{
			"_id":         id,
			"featureType": p.FeatureType,
			"geometry":    f.Geometry,
			"properties":  f.Properties,
			"sourceId":    sourceID,
			"syncedAt":    time.Now().UTC(),
		}
		if ua, ok := f.Properties["updated_at"]; ok {
			doc["updated_at"] = ua
		}
		return batch.Add(ctx, id, doc)
	})
	if err != nil {
		return err
	}
	if err := batch.Flush(ctx); err != nil {
		return err
	}

	// Watermark = run start (not max-seen). Any concurrent write during this
	// run will be picked up on the next pass; combined with idempotent upserts
	// that gives at-least-once delivery with no duplicates.
	if err := r.State.Advance(ctx, p.PygeoapiID, runStart, count); err != nil {
		return err
	}
	slog.Info("collection synced",
		"collection", p.PygeoapiID,
		"features", count,
		"elapsed", time.Since(runStart).Round(time.Millisecond).String())
	return nil
}
