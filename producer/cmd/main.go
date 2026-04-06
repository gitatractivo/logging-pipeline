package main

import (
	"context"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"logging-pipeline/pkg/kafka"

	"github.com/google/uuid"
)

func main() {
	brokers := []string{getEnv("KAFKA_BROKERS", "localhost:9092")}
	topic := getEnv("KAFKA_TOPIC", "logs")
	rateStr := getEnv("PRODUCER_RATE", "1s")

	rate, err := time.ParseDuration(rateStr)
	if err != nil {
		log.Fatalf("invalid PRODUCER_RATE: %v", err)
	}

	producer := kafka.NewProducer(brokers, topic)
	defer producer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	services := []string{"order-service", "payment-service", "auth-service"}
	levels := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	messages := []string{"User logged in", "Order created", "Connection timeout", "Payment processed"}

	ticker := time.NewTicker(rate)
	defer ticker.Stop()

	log.Printf("Starting producer to brokers %v on topic %s at rate %v", brokers, topic, rate)

	for {
		select {
		case <-sigChan:
			log.Println("Shutting down producer...")
			return
		case <-ticker.C:
			msg := kafka.LogMessage{
				Service:   services[rand.Intn(len(services))],
				Level:     levels[rand.Intn(len(levels))],
				Message:   messages[rand.Intn(len(messages))],
				Timestamp: time.Now().UTC(),
				TraceID:   uuid.New().String(),
			}

			if err := producer.SendLog(ctx, msg); err != nil {
				log.Printf("Error sending log: %v", err)
			} else {
				log.Printf("Sent log [%s] from %s", msg.Level, msg.Service)
			}
		}
	}
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}
