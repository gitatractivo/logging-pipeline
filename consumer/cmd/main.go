package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"logging-pipeline/pkg/elasticsearch"
	"logging-pipeline/pkg/kafka"
)

func main() {
	brokersStr := getEnv("KAFKA_BROKERS", "localhost:9092")
	brokers := strings.Split(brokersStr, ",")
	topic := getEnv("KAFKA_TOPIC", "logs")
	groupID := getEnv("KAFKA_GROUP", "log_processor_group")
	esURL := getEnv("ES_URL", "http://localhost:9200")

	// Initialize Elasticsearch storage
	storage, err := elasticsearch.NewStorage([]string{esURL})
	if err != nil {
		log.Fatalf("failed to init ES storage: %v", err)
	}
	defer func() {
		if err := storage.Close(context.Background()); err != nil {
			log.Printf("error closing ES storage: %v", err)
		}
	}()

	// Initialize Kafka consumer
	consumer := kafka.NewConsumer(brokers, topic, groupID)
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("error closing Kafka consumer: %v", err)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down consumer...")
		cancel()
	}()

	log.Printf("Starting consumer for topic %s, group %s", topic, groupID)

	handler := func(ctx context.Context, msg kafka.LogMessage) error {
		log.Printf("Indexing log [%s] from %s (Trace:%s)", msg.Level, msg.Service, msg.TraceID)
		return storage.IndexLog(ctx, msg)
	}

	if err := consumer.ReadLogs(ctx, handler); err != nil && err != context.Canceled {
		log.Fatalf("consumer error: %v", err)
	}
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}
