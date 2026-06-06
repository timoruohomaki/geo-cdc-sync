// Package mongostore wraps the mongo-driver v2 client and provides the bulk
// upsert primitive the CDC sync uses to land features into the target
// collections. The X.509 client certificate is supplied via the URI's
// tlsCertificateKeyFile parameter -- libmongo handles the combined PEM (cert +
// private key in one file) natively, no manual split required.
package mongostore

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type Store struct {
	client *mongo.Client
	db     *mongo.Database
}

// Connect opens a Mongo client, pings to verify the credential, and returns a
// Store bound to dbName. The URI carries all auth + TLS parameters (X.509 via
// tlsCertificateKeyFile=...). Ensures the 2dsphere geometry index exists on
// the writeable collections so spatial queries work after the first sync.
func Connect(ctx context.Context, uri, dbName string) (*Store, error) {
	if uri == "" {
		return nil, fmt.Errorf("MONGODB_URI is not set")
	}
	cli, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("mongo connect: %w", err)
	}
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := cli.Ping(pctx, nil); err != nil {
		_ = cli.Disconnect(context.Background())
		return nil, fmt.Errorf("mongo ping: %w", err)
	}
	return &Store{client: cli, db: cli.Database(dbName)}, nil
}

func (s *Store) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}

func (s *Store) Collection(name string) *mongo.Collection {
	return s.db.Collection(name)
}

// EnsureIndexes is idempotent and cheap; called once at startup so the very
// first sync run lands into an indexed collection.
//
// NOTE: `features` does NOT carry a 2dsphere index. Mongo's 2dsphere is strict
// about GeoJSON RFC 7946 -- counter-clockwise exterior rings, no
// self-intersection, polygons under a hemisphere. PostGIS exports planar
// geometry without enforcing those rules, and many real-world Boston
// neighborhoods fail the check ("Can't extract geo keys"). Per the project's
// storage-architecture doc, analytical geometry runs in PostGIS; Mongo's
// `features` is queried by _id / featureType / properties, not $geoWithin.
// 2dsphere stays on `service_requests` (Open311 points) -- Points are always
// valid -- which is the operational $near / $geoWithin path the Shiny app uses.
// If the index was previously created on `features` it is dropped here so the
// collection accepts geometry inserts again.
func (s *Store) EnsureIndexes(ctx context.Context) error {
	// Drop any pre-existing 2dsphere on `features` (left over from earlier
	// bring-up runs). Ignore "index not found".
	if err := s.Collection("features").Indexes().DropOne(ctx, "geometry_2dsphere"); err != nil {
		if !isIndexNotFound(err) {
			return fmt.Errorf("drop stale geometry index on features: %w", err)
		}
	}
	if _, err := s.Collection("features").Indexes().CreateOne(ctx,
		mongo.IndexModel{Keys: bson.D{{Key: "featureType", Value: 1}}}); err != nil {
		return fmt.Errorf("ensure featureType on features: %w", err)
	}

	if _, err := s.Collection("service_requests").Indexes().CreateOne(ctx,
		mongo.IndexModel{Keys: bson.D{{Key: "geometry", Value: "2dsphere"}}}); err != nil {
		return fmt.Errorf("ensure 2dsphere on service_requests: %w", err)
	}
	if _, err := s.Collection("service_requests").Indexes().CreateOne(ctx,
		mongo.IndexModel{Keys: bson.D{
			{Key: "service_code", Value: 1},
			{Key: "requested_at", Value: -1},
		}}); err != nil {
		return fmt.Errorf("ensure service_code/requested_at on service_requests: %w", err)
	}
	return nil
}

// isIndexNotFound returns true when DropOne complained that the named index
// didn't exist. The driver wraps the server error; sniff by substring rather
// than parsing the typed error tree.
func isIndexNotFound(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return contains(s, "index not found") ||
		contains(s, "ns not found") ||
		contains(s, "IndexNotFound")
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// UpsertOne writes a document by _id, replacing it if present. The caller
// supplies the _id (typically "<featureType>:<pygeoapi-id>") and the full doc.
// Convenience for tests / small writes; per-feature CDC uses Batch.
func (s *Store) UpsertOne(ctx context.Context, collection, id string, doc bson.M) error {
	_, err := s.Collection(collection).ReplaceOne(
		ctx,
		bson.M{"_id": id},
		doc,
		options.Replace().SetUpsert(true),
	)
	if err != nil {
		return fmt.Errorf("upsert %s/%s: %w", collection, id, err)
	}
	return nil
}

// Batch accumulates upserts and flushes them with BulkWrite, which is orders
// of magnitude faster than per-doc ReplaceOne against Atlas (one network
// round-trip per batch vs one per document). The CDC sync uses this for the
// large collections (74k streetlights, 310k Open311 points).
type Batch struct {
	store      *Store
	collection string
	size       int
	ops        []mongo.WriteModel
}

func (s *Store) NewBatch(collection string, size int) *Batch {
	if size <= 0 {
		size = 500
	}
	return &Batch{
		store:      s,
		collection: collection,
		size:       size,
		ops:        make([]mongo.WriteModel, 0, size),
	}
}

func (b *Batch) Add(ctx context.Context, id string, doc bson.M) error {
	b.ops = append(b.ops, mongo.NewReplaceOneModel().
		SetFilter(bson.M{"_id": id}).
		SetReplacement(doc).
		SetUpsert(true))
	if len(b.ops) >= b.size {
		return b.Flush(ctx)
	}
	return nil
}

// Flush sends any pending operations. Idempotent: safe to call at end-of-stream
// even if the last batch happened to land exactly on the size boundary.
func (b *Batch) Flush(ctx context.Context) error {
	if len(b.ops) == 0 {
		return nil
	}
	_, err := b.store.Collection(b.collection).BulkWrite(ctx, b.ops,
		options.BulkWrite().SetOrdered(false))
	b.ops = b.ops[:0]
	if err != nil {
		return fmt.Errorf("bulkwrite %s: %w", b.collection, err)
	}
	return nil
}
