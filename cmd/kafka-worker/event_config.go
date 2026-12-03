// event_config.go is the "registry" — the single source of truth that says,
// for each event_type we care about, WHERE to find the source fields.
//
// WHY A REGISTRY?
// Instead of hardcoding field names all over the handler, we keep them in one
// table. Adding a new event type = add one row here. This mirrors the real
// system's event_config.go.
//
// The *Key fields are dot-paths into the event `data` (e.g. "resource.id").
// The *Value fields are constants we force (e.g. SourceTypeValue "server").
package main

// EventConfig describes how to extract source metadata for one event_type.
type EventConfig struct {
	SourceIDKey     string // dot-path to the source's id            (e.g. "resource.id")
	SourceTypeKey   string // dot-path to the source's type           (e.g. "resource.type")
	SourceTypeValue string // constant type to force (overrides Key)  (e.g. "server")
	SourceNameKey   string // dot-path to the source's name           (e.g. "resource.name")
	SourceNameValue string // constant name to force (overrides Key)
	SourceURLConfig string // deep-link path appended after console root
}

// registry maps event_type -> EventConfig.
// Level 1: only `server_update` is configured (the happy path).
// Level 2/3 will add `aigw_session_activity` and the override/"<nil>" traps.
var registry = map[string]EventConfig{
	"server_update": {
		SourceIDKey:     "resource.id",
		SourceTypeKey:   "resource.type",
		SourceTypeValue: "server", // force type = "server"
		SourceNameKey:   "resource.name",
		SourceNameValue: "", // empty -> fall back to SourceNameKey
		SourceURLConfig: "/agent-control/servers",
	},
}