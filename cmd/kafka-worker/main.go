// kafka-worker is Stage 4: the "Mini Health Monitoring" processor.
//
// WHAT IT DOES:
// Consumes the TRANSFORMED topics in a consumer group
// (`health-monitoring-kafka-processor`) with auto_offset_reset=latest, and for
// every message calls route() (router.go -> handler.go).
//
// KEY KAFKA CONCEPTS:
//   - Consumer GROUP: many instances can share the load; offsets are tracked per
//     group. Here we run a single instance.
//   - auto_offset_reset=latest: if the group has no committed offset, start from
//     the END (only new messages). We model this with StartOffset: LastOffset.
package main

import (
	"context"
	"log"
	"os"

	"github.com/segmentio/kafka-go"
)

func main() {
	broker := getenv("KAFKA_BROKER", "localhost:9092")

	// One reader for BOTH transformed topics, sharing one consumer group.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		GroupID: "health-monitoring-kafka-processor",
		Topic:   "transformed-aiadmin-servers", // first topic
		// NOTE: kafka-go's ReaderConfig only takes ONE Topic. To consume several
		// topics in one group we start one reader per topic and fan them into the
		// same route() function (see below).
		StartOffset: kafka.LastOffset,
	})
	defer reader.Close()

	// Second transformed topic gets its own reader in the SAME group.
	readerAigw := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		GroupID:     "health-monitoring-kafka-processor",
		Topic:       "transformed-aigw-insights",
		StartOffset: kafka.LastOffset,
	})
	defer readerAigw.Close()

	// Consume both topics concurrently. Each ReadMessage loop feeds route().
	go consume(reader, "transformed-aiadmin-servers")
	log.Printf("kafka-worker (health-monitoring) up; group=health-monitoring-kafka-processor; topics=[transformed-aiadmin-servers, transformed-aigw-insights]")
	consume(readerAigw, "transformed-aigw-insights")
}

// consume loops forever reading one topic and routing each message.
func consume(r *kafka.Reader, name string) {
	for {
		m, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Printf("[%s] read error: %v", name, err)
			return
		}
		// route() returns nothing; unknown events are acked by virtue of us
		// having read them (offset advances). No explicit retry.
		route(m.Value)
	}
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}