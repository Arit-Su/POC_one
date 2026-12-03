// router.go is the "traffic cop" of the health-monitoring worker.
//
// WHAT IT DOES:
// For every message read from the transformed topics, it looks up the event's
// `event_type` in the registry:
//   - KNOWN   -> hand off to the handler (which enriches + may emit a violation)
//   - UNKNOWN -> log at Debug level and return nil.
//
// WHY return nil for unknown events?
// In kafka-go, returning nil from the read loop means "this message is
// considered processed" -> the consumer COMMITS the offset and moves on. It does
// NOT retry. That is exactly the production behaviour: unknown events are
// acked-and-dropped, never retried forever.
package main

import (
	"encoding/json"
	"log"

	"poc/internal/ce"
)

// route is called by main for each consumed message.
func route(value []byte) {
	// 1) Parse the CloudEvent envelope.
	var ev ce.Event
	if err := json.Unmarshal(value, &ev); err != nil {
		// Bad JSON: log and drop (ack). We never want a poison message to
		// block the partition forever.
		log.Printf("router: bad json, dropping: %v", err)
		return
	}

	// 2) Is this event_type configured?
	cfg, known := registry[ev.EventType]
	if !known {
		// UNKNOWN EVENT -> Debug log + drop (return nil == ack, no retry).
		// (We use log.Printf here; a real app would use a leveled logger at
		// Debug so this stays quiet in production.)
		log.Printf("[DEBUG] router: unknown event_type=%q (id=%s) -> ack & drop, no retry",
			ev.EventType, ev.ID)
		return
	}

	// 3) Known -> enrich + evaluate + maybe emit a violation.
	handle(ev, cfg)
}