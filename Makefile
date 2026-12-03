# Makefile — convenience shortcuts for the Level 1 POC.
#
# If you don't have `make` on Windows, just run the raw commands shown in the
# "Run & Visualize" checklist (they are the same commands, spelled out).
#
# Common targets:
#   make up                -> start Redpanda + Console + Postgres
#   make down              -> stop them
#   make tidy              -> download Go deps (run once)
#   make flink             -> terminal 1: mini-flink transformer
#   make worker            -> terminal 2: kafka-worker (health monitoring)
#   make alerts            -> terminal 3: alerts service (Slack stdout + API)
#   make ui                -> terminal 4: Vue dev server
#   make emit-server-update-> trigger ONE happy-path event
#   make emit-aigw         -> trigger an aigw event (dropped by router in L1)

.PHONY: up down tidy flink worker alerts ui emit-server-update emit-aigw

up:
	docker compose up -d

down:
	docker compose down

tidy:
	go mod tidy

flink:
	go run ./cmd/mini-flink

worker:
	go run ./cmd/kafka-worker

alerts:
	go run ./cmd/alerts

ui:
	cd vue-frontend && npm install && npm run dev

emit-server-update:
	go run ./cmd/aiadmin-emitter -type server_update

emit-aigw:
	go run ./cmd/aigw-emitter