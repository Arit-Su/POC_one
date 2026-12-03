// aigw-emitter is Stage 1b of the pipeline.
//
// WHAT IT DOES:
// Emits ONE fake "session activity" CloudEvent (type
// jumpcloud.aigw.session.activity) to the raw topic `raw-aigw-insights`.
//
// In Level 1 the health-monitoring router only knows the rule `server_update`,
// so this aigw event will be DROPPED by the router (unknown event_type). That is
// intentional: it lets you SEE the "unknown event -> ack, no retry" behaviour
// early. In Level 2/3 we add a real aigw rule + the field-name bug.
//
// NOTE the deliberate field names `server_object_id` and `activity_kind` and the
// nested `initiated_by.id` / `resource.id`. Level 3 reproduces the production
// bug where the YAML reads different names (backendobjectid / activitykind).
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
	broker := flag.String("broker", "localhost:9092", "Kafka/Redpanda broker address")
	eventType := flag.String("type", "aigw_session_activity", "normalized event_type to emit")
	flag.Parse()

	// Fake session-activity payload. Note the field names — they matter in Level 3.
	data := map[string]any{
		"server_object_id": "srv-123",
		"activity_kind":    "login",
		"initiated_by": map[string]any{
			"id":   "user-42",
			"type": "admin",
		},
		"resource": map[string]any{
			"id":   "srv-123",
			"type": "server",
			"name": "prod-web-01",
		},
	}

	ev, err := ce.New("jumpcloud.aigw.session.activity", *eventType, "aigw", data)
	if err != nil {
		log.Fatalf("build event: %v", err)
	}

	w := &kafka.Writer{
		Addr:     kafka.TCP(*broker),
		Topic:    "raw-aigw-insights",
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	body, _ := json.Marshal(ev)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(ev.ID), Value: body}); err != nil {
		log.Fatalf("write to kafka: %v", err)
	}

	fmt.Printf("✅ emitted event_type=%q type=%q -> topic raw-aigw-insights (id=%s)\n",
		ev.EventType, ev.Type, ev.ID)
}