// mini-flink is Stage 2: the "transformer".
//
// WHAT IS FLINK (in one sentence)?
// In production, Apache Flink is a stream processor that reads events, reshapes
// them, and writes them onward. Here we build a *mini* version in Go that does
// the same job driven by a YAML file instead of a Flink job graph.
//
// WHAT THIS PROGRAM DOES:
//   1. Load mapping rules from rules/*.yaml
//   2. For each rule, start a goroutine that consumes its `source_topic`
//   3. For every message: parse the CloudEvent, apply the rule's field `map`,
//      and write the result to `target_topic`
//
// KEY GO CONCEPTS:
//   - goroutine (`go func()`): a lightweight thread; we run one consumer per rule.
//   - sync.WaitGroup: waits for all goroutines to finish (here: forever).
//   - encoding/json + gopkg.in/yaml.v3: parse JSON events and YAML rules.
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"gopkg.in/yaml.v3"

	"poc/internal/ce"
)

// Rule is one YAML mapping rule (matches the structure in rules/*.yaml).
type Rule struct {
	EventType   string            `yaml:"event_type"`
	SourceTopic string            `yaml:"source_topic"`
	TargetTopic string            `yaml:"target_topic"`
	Map         map[string]string `yaml:"map"` // src dot-path -> dst dot-path
}

// Config is the top-level YAML document: a list of rules.
type Config struct {
	Rules []Rule `yaml:"rules"`
}

func main() {
	broker := getenv("KAFKA_BROKER", "localhost:9092")
	rulesDir := getenv("RULES_DIR", "rules")

	cfg, err := loadConfig(rulesDir)
	if err != nil {
		log.Fatalf("load rules: %v", err)
	}
	if len(cfg.Rules) == 0 {
		log.Fatalf("no rules found in %s", rulesDir)
	}

	var wg sync.WaitGroup
	for _, r := range cfg.Rules {
		wg.Add(1)
		// `go` launches a goroutine. We pass r as an arg to avoid the classic
		// loop-variable capture bug.
		go func(r Rule) {
			defer wg.Done()
			runRule(broker, r)
		}(r)
	}
	log.Printf("mini-flink started with %d rule(s)", len(cfg.Rules))
	wg.Wait() // block forever (consumers loop until killed)
}

// loadConfig reads every *.yaml file in dir and merges their rules.
func loadConfig(dir string) (Config, error) {
	var cfg Config
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return cfg, err
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return cfg, err
		}
		var c Config
		if err := yaml.Unmarshal(b, &c); err != nil {
			return cfg, err
		}
		cfg.Rules = append(cfg.Rules, c.Rules...)
	}
	return cfg, nil
}

// runRule consumes one source topic and writes transformed events to the target.
func runRule(broker string, r Rule) {
	log.Printf("[%s] %s -> %s", r.EventType, r.SourceTopic, r.TargetTopic)

	// A reader with a GroupID is a *consumer group*: Redpanda remembers offsets.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		GroupID:     "mini-flink-transformer",
		Topic:       r.SourceTopic,
		StartOffset: kafka.LastOffset, // only new messages (like auto_offset_reset: latest)
	})
	defer reader.Close()

	// A writer that targets the transformed topic.
	writer := &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    r.TargetTopic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("[%s] read error: %v", r.EventType, err)
			return
		}

		// 1) Parse the incoming CloudEvent.
		var ev ce.Event
		if err := json.Unmarshal(m.Value, &ev); err != nil {
			log.Printf("[%s] bad json, skipping: %v", r.EventType, err)
			continue // skip poison message, keep the pipeline alive
		}

		// 2) Only handle events whose event_type matches this rule.
		if ev.EventType != r.EventType {
			continue
		}

		// 3) Apply the field mapping to produce new data.
		newData := applyMap(ev.Data, r.Map)

		// 4) Re-wrap and write to the transformed topic.
		out := ev
		out.Data = newData
		body, _ := json.Marshal(out)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = writer.WriteMessages(ctx, kafka.Message{Key: m.Key, Value: body})
		cancel()
		if err != nil {
			log.Printf("[%s] write error: %v", r.EventType, err)
			continue
		}
		log.Printf("[%s] transformed %s -> %s", r.EventType, m.Key, r.TargetTopic)
	}
}

// applyMap copies fields from src dot-paths to dst dot-paths inside the JSON
// data. It is a mini "reshape" engine — the whole point of a transformer.
func applyMap(data json.RawMessage, m map[string]string) json.RawMessage {
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		return data // not a JSON object; pass through untouched
	}
	out := map[string]any{}
	for src, dst := range m {
		if v, ok := getNested(root, src); ok {
			setNested(out, dst, v)
		}
	}
	b, _ := json.Marshal(out)
	return b
}

// getNested walks a dot-path like "resource.id" through nested maps.
func getNested(m map[string]any, path string) (any, bool) {
	var cur any = m
	for _, key := range splitDot(path) {
		asMap, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		cur, ok = asMap[key]
		if !ok {
			return nil, false
		}
	}
	return cur, true
}

// setNested writes a value at a dot-path, creating intermediate maps as needed.
func setNested(m map[string]any, path string, value any) {
	keys := splitDot(path)
	cur := m
	for i, key := range keys {
		if i == len(keys)-1 {
			cur[key] = value
			return
		}
		next, ok := cur[key].(map[string]any)
		if !ok {
			next = map[string]any{}
			cur[key] = next
		}
		cur = next
	}
}

func splitDot(p string) []string {
	var out []string
	start := 0
	for i := 0; i < len(p); i++ {
		if p[i] == '.' {
			out = append(out, p[start:i])
			start = i + 1
		}
	}
	out = append(out, p[start:])
	return out
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}