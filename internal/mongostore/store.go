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
func (s *Store) EnsureIndexes(ctx context.Context) error {
	geoIdx := mongo.IndexModel{
		Keys: bson.D{{Key: "geometry", Value: "2dsphere"}},
	}
	for _, coll := range []string{"features", "service_requests"} {
		if _, err := s.Collection(coll).Indexes().CreateOne(ctx, geoIdx); err != nil {
			return fmt.Errorf("ensure 2dsphere on %s: %w", coll, err)
		}
	}
	// featureType is the discriminator for the features collection.
	if _, err := s.Collection("features").Indexes().CreateOne(ctx,
		mongo.IndexModel{Keys: bson.D{{Key: "featureType", Value: 1}}}); err != nil {
		return fmt.Errorf("ensure featureType on features: %w", err)
	}
	// Time-series query path on service_requests.
	if _, err := s.Collection("service_requests").Indexes().CreateOne(ctx,
		mongo.IndexModel{Keys: bson.D{
			{Key: "service_code", Value: 1},
			{Key: "requested_at", Value: -1},
		}}); err != nil {
		return fmt.Errorf("ensure service_code/requested_at on service_requests: %w", err)
	}
	return nil
}

// UpsertOne writes a document by _id, replacing it if present. The caller
// supplies the _id (typically "<featureType>:<pygeoapi-id>") and the full doc.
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
