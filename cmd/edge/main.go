package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Onni345/matchplane/internal/events"
)

func main() {
	var (
		addr          = flag.String("addr", ":8080", "HTTP listen address")
		brokers       = flag.String("kafka", envOr("KAFKA_BROKERS", "localhost:9092"), "Comma-separated Kafka brokers")
		clickhouseURL = flag.String("clickhouse", envOr("CLICKHOUSE_URL", ""), "Optional ClickHouse HTTP base URL for ETA queries")
	)
	flag.Parse()

	producer, err := kgo.NewClient(kgo.SeedBrokers(splitCSV(*brokers)...))
	if err != nil {
		log.Fatalf("kafka producer: %v", err)
	}
	defer producer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /v1/join", func(w http.ResponseWriter, r *http.Request) {
		var p events.JoinPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := p.Validate(); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		idemKey := r.Header.Get("Idempotency-Key")
		if idemKey == "" {
			idemKey = "join:" + p.TicketID
		}
		env, err := events.NewEnvelope(uuid.NewString(), events.EventJoinRequested, idemKey, uuid.NewString(), time.Now().UnixMilli(), p)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		raw, _ := json.Marshal(env)
		if err := producer.ProduceSync(r.Context(), &kgo.Record{
			Topic: "mm.commands.v1",
			Key:   []byte(p.PartyID),
			Value: raw,
		}).FirstErr(); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"ticket_id": p.TicketID, "idempotency_key": idemKey})
	})
	mux.HandleFunc("POST /v1/cancel", func(w http.ResponseWriter, r *http.Request) {
		var p events.CancelPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := p.Validate(); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		idemKey := r.Header.Get("Idempotency-Key")
		if idemKey == "" {
			idemKey = "cancel:" + p.TicketID
		}
		env, err := events.NewEnvelope(uuid.NewString(), events.EventCancelRequest, idemKey, uuid.NewString(), time.Now().UnixMilli(), p)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		raw, _ := json.Marshal(env)
		if err := producer.ProduceSync(r.Context(), &kgo.Record{
			Topic: "mm.commands.v1",
			Key:   []byte(p.PartyID),
			Value: raw,
		}).FirstErr(); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"ticket_id": p.TicketID, "idempotency_key": idemKey})
	})
	mux.HandleFunc("GET /v1/eta", func(w http.ResponseWriter, r *http.Request) {
		shard := r.URL.Query().Get("shard")
		if *clickhouseURL == "" {
			writeJSON(w, http.StatusOK, map[string]any{"shard": shard, "eta_ms": nil, "source": "unavailable"})
			return
		}
		q := fmt.Sprintf("SELECT round(quantileTDigest(0.5)(wait_ms)) FROM matchplane.match_events WHERE pool_shard_id = '%s' AND event_type = 'MatchCommitted' FORMAT JSONEachRow", strings.ReplaceAll(shard, "'", ""))
		reqURL := strings.TrimRight(*clickhouseURL, "/") + "/?query=" + url.QueryEscape(q)
		resp, err := http.Get(reqURL)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		writeJSON(w, http.StatusOK, map[string]any{"shard": shard, "raw": strings.TrimSpace(string(body)), "source": "clickhouse"})
	})

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		log.Printf("edge listening on %s", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
