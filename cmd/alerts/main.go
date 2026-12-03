// alerts is Stage 5: the "Mini Alerts & Notifications Service".
//
// WHAT IT DOES:
//   1. Consumes `health.rules.violations`
//   2. Lowercases source_type and maps it through sourceTypeMap
//      (unknown values -> "UNSPECIFIED"). Level 1 stores this as TEXT;
//      Level 2 swaps the column to a real Postgres ENUM.
//   3. Inserts the alert into Postgres (table `alerts`)
//   4. Renders a Slack message with Go's text/template and prints it to stdout
//      (we print instead of calling Slack so you can SEE it with zero setup)
//   5. Serves GET /alerts (JSON) so the Vue UI can display rows
//
// KEY GO CONCEPTS:
//   - database/sql + lib/pq: the standard way to talk to Postgres from Go.
//   - text/template: fill a template with data -> the Slack message text.
//   - net/http: a tiny read-only JSON API for the frontend.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"text/template"
	"time"

	"github.com/segmentio/kafka-go"
	_ "github.com/lib/pq" // anonymous import: registers the "postgres" driver
)

// Violation matches the message shape from kafka-worker's handler.go.
type Violation struct {
	EventType  string `json:"event_type"`
	SourceID   string `json:"source_id"`
	SourceType string `json:"source_type"`
	SourceName string `json:"source_name"`
	SourceURL  string `json:"source_url"`
	Severity   string `json:"severity"`
	Message    string `json:"message"`
}

// sourceTypeMap converts a lowercase source_type into the label we store.
// Unknown values fall through to "UNSPECIFIED".
var sourceTypeMap = map[string]string{
	"server": "SERVER",
	// Level 2/3 will add "agent", "mcp", etc. and show the UNSPECIFIED trap.
}

// slackTemplate is the message we "send to Slack" (printed to stdout).
const slackTemplate = `🚨 *{{.severity}}* — {{.message}}
Source : {{.source_type}} / {{.source_name}} ({{.source_id}})
Link   : https://console.local/#{{.source_url}}`

func main() {
	ctx := context.Background()

	// 1) Connect to Postgres + ensure the table exists.
	db, err := sql.Open("postgres", getenv("DATABASE_URL",
		"postgres://postgres:postgres@localhost:5432/poc?sslmode=disable"))
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("ping db (is Postgres up?): %v", err)
	}
	ensureSchema(ctx, db)

	// 2) Render template once (templates are safe to reuse).
	tmpl := template.Must(template.New("slack").Parse(slackTemplate))

	// 3) Start the tiny read-only HTTP API for the Vue UI (background).
	go serveAPI(db)

	// 4) Consume violations forever.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{getenv("KAFKA_BROKER", "localhost:9092")},
		GroupID:     "alerts-service",
		Topic:       "health.rules.violations",
		StartOffset: kafka.LastOffset,
	})
	defer reader.Close()
	log.Printf("alerts service up; consuming health.rules.violations; API on :8090")

	for {
		m, err := reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("read error: %v", err)
			return
		}
		var v Violation
		if err := json.Unmarshal(m.Value, &v); err != nil {
			log.Printf("bad json, dropping: %v", err)
			continue
		}
		process(db, tmpl, v)
	}
}

// process = map type -> insert -> render Slack to stdout.
func process(db *sql.DB, tmpl *template.Template, v Violation) {
	// Lowercase + map source_type (default UNSPECIFIED).
	label := "UNSPECIFIED"
	if mapped, ok := sourceTypeMap[strings.ToLower(v.SourceType)]; ok {
		label = mapped
	}

	// Insert into Postgres.
	_, err := db.ExecContext(context.Background(),
		`INSERT INTO alerts (event_type, source_id, source_type, source_name, source_url, severity, message)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		v.EventType, v.SourceID, label, v.SourceName, v.SourceURL, v.Severity, v.Message)
	if err != nil {
		log.Printf("insert failed: %v", err)
	}

	// Render Slack message to stdout.
	_ = tmpl.Execute(os.Stdout, v)
	fmt.Println("\n" + strings.Repeat("-", 60))
}

// ensureSchema creates the alerts table if it does not exist.
// Level 1 uses TEXT for source_type. Level 2 migrates it to a real ENUM.
func ensureSchema(ctx context.Context, db *sql.DB) {
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS alerts (
			id          SERIAL PRIMARY KEY,
			event_type  TEXT,
			source_id   TEXT,
			source_type TEXT,
			source_name TEXT,
			source_url  TEXT,
			severity    TEXT,
			message     TEXT,
			created_at  TIMESTAMPTZ DEFAULT now()
		)`)
	if err != nil {
		log.Fatalf("create table: %v", err)
	}
}

// serveAPI exposes GET /alerts so the Vue tab can list rows.
func serveAPI(db *sql.DB) {
	mux := http.NewServeMux()
	mux.HandleFunc("/alerts", func(w http.ResponseWriter, r *http.Request) {
		// CORS so the Vite dev server (localhost:5173) can call us.
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Content-Type", "application/json")

		rows, err := db.QueryContext(r.Context(),
			`SELECT id, event_type, source_id, source_type, source_name, source_url, severity, message, created_at
			 FROM alerts ORDER BY id DESC LIMIT 50`)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		defer rows.Close()

		type Alert struct {
			ID         int       `json:"id"`
			EventType  string    `json:"event_type"`
			SourceID   string    `json:"source_id"`
			SourceType string    `json:"source_type"`
			SourceName string    `json:"source_name"`
			SourceURL  string    `json:"source_url"`
			Severity   string    `json:"severity"`
			Message    string    `json:"message"`
			CreatedAt  time.Time `json:"created_at"`
		}
		var out []Alert
		for rows.Next() {
			var a Alert
			if err := rows.Scan(&a.ID, &a.EventType, &a.SourceID, &a.SourceType,
				&a.SourceName, &a.SourceURL, &a.Severity, &a.Message, &a.CreatedAt); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			out = append(out, a)
		}
		_ = json.NewEncoder(w).Encode(out)
	})
	log.Printf("alerts API listening on http://localhost:8090/alerts")
	if err := http.ListenAndServe(":8090", mux); err != nil {
		log.Printf("api stopped: %v", err)
	}
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}