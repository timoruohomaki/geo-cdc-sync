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
// discriminator distinguishes it. We trust pygeoapi's feature.id to be
// stable -- the pygeoapi-config.yml in backend01 sets id_field to each
// collection's inspire_local_id column (the INSPIRE Identifier localId,
// backed by the natural source id), so we no longer need a per-plan
// IDProperty override.
type Plan struct {
	PygeoapiID  string // collection id on pygeoapi
	MongoColl   string // target Mongo collection
	FeatureType string // discriminator (empty if collection has only one type)
}

// DemoPlans is the mapping for the Boston four-domain demonstration.
// The four anchor layers land in `features` discriminated by featureType.
// Open311 service requests land in their own `service_requests` collection so
// time-series queries don't trip over the much larger anchor docs.
var DemoPlans = []Plan{
	// Original six demonstration collections.
	{PygeoapiID: "administrative_units",      MongoColl: "features",          FeatureType: "administrative_unit"},
	{PygeoapiID: "statistical_units",         MongoColl: "features",          FeatureType: "statistical_unit"},
	{PygeoapiID: "transport_networks",        MongoColl: "features",          FeatureType: "transport_network"},
	{PygeoapiID: "streetlights",              MongoColl: "features",          FeatureType: "streetlight"},
	{PygeoapiID: "bins",                      MongoColl: "features",          FeatureType: "bigbelly_bin"},
	{PygeoapiID: "service_request_locations", MongoColl: "service_requests",  FeatureType: "service_request"},
	// Boston-misc public services (Phase 4d).
	{PygeoapiID: "public_libraries",          MongoColl: "features",          FeatureType: "public_library"},
	{PygeoapiID: "community_centers",         MongoColl: "features",          FeatureType: "community_center"},
	{PygeoapiID: "community_center_pools",    MongoColl: "features",          FeatureType: "community_center_pool"},
	{PygeoapiID: "hospitals",                 MongoColl: "features",          FeatureType: "hospital"},
	{PygeoapiID: "public_schools",            MongoColl: "features",          FeatureType: "public_school"},
	{PygeoapiID: "park_features",             MongoColl: "features",          FeatureType: "park_feature"},
	{PygeoapiID: "blue_bike_stations",        MongoColl: "features",          FeatureType: "bike_station"},
	{PygeoapiID: "free_wifi_locations",       MongoColl: "features",          FeatureType: "wifi_location"},
	// Boston-misc boundaries (Phase 4d).
	{PygeoapiID: "landmarks_zones",           MongoColl: "features",          FeatureType: "landmark_zone"},
	{PygeoapiID: "public_works_districts",    MongoColl: "features",          FeatureType: "public_works_district"},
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
		id := fmt.Sprintf("%s:%v", p.FeatureType, f.ID)
		doc := bson.M{
			"_id":         id,
			"featureType": p.FeatureType,
			"geometry":    f.Geometry,
			"properties":  f.Properties,
			"sourceId":    f.ID,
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
