// Package state reads and writes the per-collection CDC watermark. The
// watermark is the maximum updated_at seen on the last successful sync; the
// next run requests features with datetime >= watermark, so only deltas move.
// Stored as documents in the _sync_state collection on MongoDB so all CDC
// runners share the same view.
package state

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type Tracker struct {
	coll *mongo.Collection
}

func New(coll *mongo.Collection) *Tracker {
	return &Tracker{coll: coll}
}

type record struct {
	ID           string    `bson:"_id"`
	LastSyncedAt time.Time `bson:"last_synced_at"`
	LastCount    int64     `bson:"last_count"`
}

// Watermark returns the last_synced_at for a pygeoapi collection, or zero time
// if the collection has never been synced (the caller should then fetch from
// the beginning of time, i.e. omit the datetime filter).
func (t *Tracker) Watermark(ctx context.Context, collection string) (time.Time, error) {
	var r record
	err := t.coll.FindOne(ctx, bson.M{"_id": collection}).Decode(&r)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return time.Time{}, nil
		}
		return time.Time{}, fmt.Errorf("read watermark %s: %w", collection, err)
	}
	return r.LastSyncedAt, nil
}

// Advance records the high-water mark for a collection after a successful run.
// `at` is typically the start-of-run timestamp -- we deliberately use start
// rather than max-seen-updated_at, so any feature modified during the run is
// picked up on the next pass (at-least-once, idempotent upserts).
func (t *Tracker) Advance(ctx context.Context, collection string, at time.Time, count int64) error {
	doc := bson.M{
		"_id":            collection,
		"last_synced_at": at,
		"last_count":     count,
	}
	_, err := t.coll.ReplaceOne(
		ctx,
		bson.M{"_id": collection},
		doc,
		options.Replace().SetUpsert(true),
	)
	if err != nil {
		return fmt.Errorf("write watermark %s: %w", collection, err)
	}
	return nil
}
