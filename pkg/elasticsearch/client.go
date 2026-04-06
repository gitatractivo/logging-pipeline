package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esutil"
	"logging-pipeline/pkg/kafka"
)

type Storage struct {
	indexer esutil.BulkIndexer
}

func NewStorage(urls []string) (*Storage, error) {
	cfg := elasticsearch.Config{
		Addresses: urls,
	}
	es, err := elasticsearch.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("error creating the elastic client: %w", err)
	}

	bi, err := esutil.NewBulkIndexer(esutil.BulkIndexerConfig{
		Index:      "logs", // Default index, can be overridden per item
		Client:     es,
		NumWorkers: 2,
		FlushBytes: 5e6,               // 5MB flush size
		FlushInterval: 5 * time.Second, // 5 seconds flush interval
	})
	if err != nil {
		return nil, fmt.Errorf("error creating the bulk indexer: %w", err)
	}

	return &Storage{indexer: bi}, nil
}

func (s *Storage) IndexLog(ctx context.Context, logMsg kafka.LogMessage) error {
	// Daily index pattern logs-2023.10.27
	indexName := fmt.Sprintf("logs-%s", logMsg.Timestamp.Format("2006.01.02"))

	data, err := json.Marshal(logMsg)
	if err != nil {
		return err
	}

	err = s.indexer.Add(
		ctx,
		esutil.BulkIndexerItem{
			Action: "index",
			Index:  indexName,
			Body:   bytes.NewReader(data),
			OnFailure: func(ctx context.Context, item esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
				if err != nil {
					fmt.Printf("ERROR indexing item: %s\n", err)
				} else {
					fmt.Printf("ERROR indexing item: %s: %s\n", res.Error.Type, res.Error.Reason)
				}
			},
		},
	)

	return err
}

func (s *Storage) Close(ctx context.Context) error {
	return s.indexer.Close(ctx)
}
