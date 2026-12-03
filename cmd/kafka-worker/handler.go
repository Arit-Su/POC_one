// handler.go enriches an event with "source" metadata, evaluates a rule, and
// (if the rule matches) publishes a violation to `health.rules.violations`.
//
// THE 3 STEPS (mirrors production handler.go):
//   1. ENRICH  : use getNestedKeyValue (dot-path helper) + the registry to fill
//                source_id / source_type / source_name / source_url.
//   2. EVALUATE: decide whether this event violates a rule. Level 1 hardcodes a
//                trivial "always true for server_update" condition.
//   3. PUBLISH : write a Violation JSON message to the violations topic.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"

	"poc/internal/ce"
)

// Violation is the message the alerts service consumes.
type Violation struct {
	EventType  string `json:"event_type"`
	SourceID   string `json:"source_id"`
	SourceType string `json:"source_type"`
	SourceName string `json:"source_name"`
	SourceURL  string `json:"source_url"`
	Severity   string `json:"severity"`
	Message    string `json:"message"`
}

// handle is the per-event pipeline: enrich -> evaluate -> publish.
func handle(ev ce.Event, cfg EventConfig) {
	// STEP 1: ENRICH --------------------------------------------------------
	// getNestedKeyValue reads a dot-path out of the event data and returns it
	// as a string. This is the same helper that has the "<nil>" bug in Level 3.
	sourceID := getNestedKeyValue(ev.Data, cfg.SourceIDKey)

	// Source type: prefer a forced constant, else read from the data.
	sourceType := cfg.SourceTypeValue
	if sourceType == "" {
		sourceType = getNestedKeyValue(ev.Data, cfg.SourceTypeKey)
	}

	// Source name: prefer a forced constant, else read from the data.
	// (Level 3 will flip this so the constant OVERRIDES instead of falling back.)
	sourceName := getNestedKeyValue(ev.Data, cfg.SourceNameKey)
	if cfg.SourceNameValue != "" {
		sourceName = cfg.SourceNameValue
	}

	sourceURL := cfg.SourceURLConfig

	// STEP 2: EVALUATE ------------------------------------------------------
	// Level 1: a hardcoded rule. "server_update always matches."
	// Level 2/3 will replace this with real condition/expr evaluation.
	if !evalRule(ev, cfg) {
		log.Printf("handler: rule not matched for %s (id=%s), no violation", ev.EventType, ev.ID)
		return
	}

	// STEP 3: PUBLISH -------------------------------------------------------
	v := Violation{
		EventType:  ev.EventType,
		SourceID:   sourceID,
		SourceType: sourceType,
		SourceName: sourceName,
		SourceURL:  sourceURL,
		Severity:   "warning",
		Message:    fmt.Sprintf("Server %s was updated", sourceName),
	}
	if err := publish(v); err != nil {
		log.Printf("handler: publish failed: %v", err)
		return
	}
	log.Printf("handler: ✅ violation published for %s source=%s/%s url=%s",
		v.EventType, v.SourceType, v.SourceName, v.SourceURL)
}

// evalRule is the rule engine. Level 1 = hardcoded "match server_update".
func evalRule(ev ce.Event, cfg EventConfig) bool {
	// A trivial always-true condition for the happy path.
	return ev.EventType == "server_update"
}

// getNestedKeyValue is the dot-path helper. It walks "resource.id" style paths
// through the JSON data and returns the value as a string.
//
// IMPORTANT (Level 3 foreshadowing): the real production version stringifies a
// JSON null as the literal "<nil>" because it does `fmt.Sprint(value)` on a nil
// interface. We keep the same shape here so Level 3 can reproduce that bug.
func getNestedKeyValue(data json.RawMessage, path string) string {
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		return ""
	}
	var cur any = root
	for _, key := range strings.Split(path, ".") {
		asMap, ok := cur.(map[string]any)
		if !ok {
			return fmt.Sprint(nil) // -> "<nil>" (matches prod behaviour)
		}
		cur, ok = asMap[key]
		if !ok {
			return fmt.Sprint(nil) // -> "<nil>"
		}
	}
	return fmt.Sprint(cur) // stringify whatever we found
}

// publish writes a Violation to the health.rules.violations topic.
func publish(v Violation) error {
	w := &kafka.Writer{
		Addr:     kafka.TCP(getenv("KAFKA_BROKER", "localhost:9092")),
		Topic:    "health.rules.violations",
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	body, _ := json.Marshal(v)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return w.WriteMessages(ctx, kafka.Message{
		Key:   []byte(v.SourceID),
		Value: body,
	})
}