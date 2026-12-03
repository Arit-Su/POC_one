// go.mod is the "table of contents" for a Go project. It declares:
//   1. The module name ("poc") -> every internal import starts with "poc/..."
//   2. The Go language version we target
//   3. The third-party libraries (dependencies) our code imports
//
// After creating this file, run `go mod tidy` once. That command reads the
// `import` lines in every .go file, downloads the missing libraries, and fills
// in the exact versions + checksums (go.sum) for you.
module poc

go 1.26

require (
	github.com/lib/pq v1.10.9 // Postgres driver for database/sql
	github.com/segmentio/kafka-go v0.4.47 // Pure-Go Kafka client (no CGO, works with Redpanda)
	gopkg.in/yaml.v3 v3.0.1 // YAML parser (used by mini-flink + Vue schema later)
)

require (
	github.com/klauspost/compress v1.15.9 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
)
