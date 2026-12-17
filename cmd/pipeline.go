package cmd

import (
	"context"

	"github.com/tmccann21/mongopuff/internal/config"
	"github.com/tmccann21/mongopuff/internal/mongo"
	"github.com/tmccann21/mongopuff/internal/writer"
	tpuf "github.com/turbopuffer/turbopuffer-go/v2"
)

// collectionPipeline bundles one collection's configuration, schema, writer, DLQ writer, and store.
// It has methods for backfilling and running the CDC pipeline.
type collectionPipeline struct {
	coll   config.CollectionConfig
	schema map[string]tpuf.AttributeSchemaConfigParam
	writer *writer.Writer
	dlq    mongo.DLQWriter
	store  pipelineStore
}

// pipelineStore is the part of *mongo.Store that collectionPipeline uses.
// Production code passes a storeAdapter; tests pass a fake.
type pipelineStore interface {
	LoadCollectionState(ctx context.Context, collection string) (mongo.CollectionState, error)
	OpenChangeStream(ctx context.Context, collection string, resumeToken []byte, prePostImages bool) (changeStream, error)
	SaveResumeToken(ctx context.Context, collection string, resumeToken []byte) error
	CollectionScanner(name string) pageScanner
	PingOperationTime(ctx context.Context) (uint64, error)
	SaveBackfillCursor(ctx context.Context, collection string, lastID any) error
}

// pageScanner is the part of *mongo.CollectionScanner that backfill uses.
type pageScanner interface {
	ScanPage(ctx context.Context, afterID any, pageSize int) ([]map[string]any, error)
}

// storeAdapter makes a *mongo.Store satisfy pipelineStore. Go has no
// covariant return types, so the two methods that return concrete types are
// rewrapped to return interfaces; the rest are promoted from the embedded
// store.
type storeAdapter struct {
	*mongo.Store
}

func (a storeAdapter) OpenChangeStream(ctx context.Context, collection string, resumeToken []byte, prePostImages bool) (changeStream, error) {
	stream, err := a.Store.OpenChangeStream(ctx, collection, resumeToken, prePostImages)
	if err != nil {
		// A literal nil: the nil *LiveChangeStream in an interface is not nil.
		return nil, err
	}
	return stream, nil
}

func (a storeAdapter) CollectionScanner(name string) pageScanner {
	return a.Store.CollectionScanner(name)
}
