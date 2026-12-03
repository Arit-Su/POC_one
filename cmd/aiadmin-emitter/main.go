// aiadmin-emitter is Stage 1a of the pipeline.
//
// WHAT IT DOES (in plain English):
// It invents ONE fake "server was updated" event, wraps it in a CloudEvent
// envelope, and writes it to the Kafka topic `jumpcloud.aiadmin.servers`.
// That's the "raw" topic. From there the mini-flink transformer picks it up.
//
// KEY GO/KAFKA CONCEPTS IN THIS FILE:
//   - kafka.Writer: the object that SENDS messages to a topic.
//   - kafka.Message: one message = a Key (used for ordering) + a Value (bytes).
//   - We marshal our CloudEvent to JSON bytes because Kafka only moves bytes.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"poc/internal/ce"
)

func main() {
	// `flag` lets us pass CLI args like `-type server_update`. Defaults keep it
	// runnable with zero args.
	broker := flag.String("broker", "localhost:9092", "Kafka/Redpanda broker address")
	eventType := flag.String("type", "server_update", "normalized event_type to emit")
	flag.Parse()

	// This is the fake payload. In the real system this comes from the admin DB.
	data := map[string]any{
		"resource": map[string]any{
			"id":   "srv-123",
			"type": "server",
			"name": "prod-web-01",
		},
		"changes": []any{
			map[string]any{"field": "status", "from": "provisioning", "to": "active"},
		},
	}

	// Wrap the payload in a CloudEvent. Type is the canonical CloudEvent type;
	// event_type is our normalized name the router matches on.
	ev, err := ce.New("jumpcloud.ai-admin.server.updated", *eventType, "aiadmin", data)
	if err != nil {
		log.Fatalf("build event: %v", err)
	}

	// kafka.Writer is the simplest way to produce messages.
	w := &kafka.Writer{
		Addr:     kafka.TCP(*broker),   // where to connect
		Topic:    "jumpcloud.aiadmin.servers", // which topic to write to
		Balancer: &kafka.LeastBytes{},  // how to pick a partition (LeastBytes is fine)
	}
	defer w.Close() // Close flushes + releases the connection (defer = run at end).

	body, _ := json.Marshal(ev) // CloudEvent -> JSON bytes

	// WriteMessages sends one-or-more messages. We give it a context with a
	// timeout so it can't hang forever.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = w.WriteMessages(ctx, kafka.Message{
		Key:   []byte(ev.ID), // key = event id (good practice; enables compaction later)
		Value: body,
	})
	if err != nil {
		log.Fatalf("write to kafka: %v", err)
	}

	fmt.Printf("✅ emitted event_type=%q type=%q -> topic jumpcloud.aiadmin.servers (id=%s)\n",
		ev.EventType, ev.Type, ev.ID)
}