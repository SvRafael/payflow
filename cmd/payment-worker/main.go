package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/SvRafael/payflow/internal/messaging"
	"github.com/segmentio/kafka-go"
)

func main() {
	brokersEnv := os.Getenv("KAFKA_BROKERS")
	if brokersEnv == "" {
		brokersEnv = "localhost:9092"
	}
	brokers := strings.Split(brokersEnv, ",")

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "payments.events"
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  "payflow-payment-worker",
		Topic:    topic,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer reader.Close()

	log.Printf("payment-worker consuming topic=%s brokers=%v", topic, brokers)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				break
			}
			log.Printf("kafka fetch error: %v", err)
			continue
		}

		var evt messaging.PaymentEvent
		if err := json.Unmarshal(msg.Value, &evt); err != nil {
			log.Printf("invalid event payload offset=%d: %v", msg.Offset, err)
			_ = reader.CommitMessages(ctx, msg)
			continue
		}

		log.Printf("event=%s payment_id=%s status=%s amount=%d %s",
			evt.EventType, evt.PaymentID, evt.Status, evt.AmountCents, evt.Currency)

		if err := reader.CommitMessages(ctx, msg); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("kafka commit error: %v", err)
		}
	}

	log.Println("payment-worker stopped gracefully")
}
