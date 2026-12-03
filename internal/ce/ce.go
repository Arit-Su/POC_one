// Package ce is our tiny, shared "CloudEvents" helper.
//
// WHAT IS A CLOUDEVENT?
// A CloudEvent is just a standard JSON envelope that wraps your real payload
// ("data") with metadata like "who sent this" (source) and "what kind of thing
// happened" (type). Because every service in this POC agrees on the same
// envelope shape, the transformer / worker / alerts services can all read the
// same fields without guessing.
//
// We use "structured mode": the whole envelope (metadata + data) is a single
// JSON object that we send as the Kafka message value. (Real systems sometimes
// use "binary mode" where metadata rides in HTTP/Kafka headers and only `data`
// is the body. Structured mode is easier to read in Redpanda Console, so we use
// it here.)
package ce

import (
	"encoding/json"
	"fmt"
	"time"
)

// Event mirrors the CloudEvents JSON envelope. The json tags are the exact
// field names that appear in the JSON string.
type Event struct {
	SpecVersion     string          `json:"specversion"`     // always "1.0"
	ID              string          `json:"id"`              // unique id for this event
	Type            string          `json:"type"`            // CloudEvent type, e.g. jumpcloud.ai-admin.server.updated
	Source          string          `json:"source"`          // who emitted it, e.g. "aiadmin"
	Time            string          `json:"time"`            // RFC3339 timestamp
	DataContentType string          `json:"datacontenttype"` // usually "application/json"
	EventType       string          `json:"event_type"`      // POC extension attribute: our normalized event name (e.g. "server_update")
	Data            json.RawMessage `json:"data"`            // the actual payload, kept as raw JSON
}

// New builds a CloudEvent, filling in id + time for you so emitters stay tiny.
//   - cloudEventType: the canonical CloudEvent type string
//   - eventType:      our normalized event name used for routing/matching
//   - source:         the emitter name
//   - data:           any Go value that can be JSON-marshalled (map, struct, ...)
func New(cloudEventType, eventType, source string, data any) (Event, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return Event{}, fmt.Errorf("marshal data: %w", err)
	}
	return Event{
		SpecVersion:     "1.0",
		ID:              fmt.Sprintf("%s-%d", source, time.Now().UnixNano()),
		Type:            cloudEventType,
		Source:          source,
		Time:            time.Now().UTC().Format(time.RFC3339),
		DataContentType: "application/json",
		EventType:       eventType,
		Data:            raw,
	}, nil
}