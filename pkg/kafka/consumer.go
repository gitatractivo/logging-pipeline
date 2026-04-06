package kafka

import (
	"context"
	"encoding/json"
	"log"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  groupID,
		Topic:    topic,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})
	return &Consumer{reader: r}
}

func (c *Consumer) ReadLogs(ctx context.Context, handler func(context.Context, LogMessage) error) error {
	for {
		m, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err() // Context cancelled
			}
			log.Printf("failed to fetch message: %v", err)
			continue
		}

		var logMsg LogMessage
		if err := json.Unmarshal(m.Value, &logMsg); err != nil {
			log.Printf("invalid message format, skipping... : %v", err)
			// Commit the offset even if it's invalid so we don't get stuck
			c.reader.CommitMessages(ctx, m)
			continue
		}

		err = handler(ctx, logMsg)
		if err != nil {
			log.Printf("failed to process message: %v", err)
			// we are doing simple at-least-once. If fails, we might not commit, but let's just log for MVP.
			continue
		}

		if err := c.reader.CommitMessages(ctx, m); err != nil {
			log.Printf("failed to commit messages: %v", err)
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
