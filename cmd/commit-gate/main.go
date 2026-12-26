package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Onni345/matchplane/internal/commitgate"
	"github.com/Onni345/matchplane/internal/events"
)

type metrics struct {
	commits     atomic.Int64
	aborts      atomic.Int64
	staleEpochs atomic.Int64
	joins       atomic.Int64
	cancels     atomic.Int64
	requeues    atomic.Int64
	mu          sync.Mutex
	abortBy     map[string]int64
}

func newMetrics() *metrics {
	return &metrics{abortBy: make(map[string]int64)}
}

func (m *metrics) recordAbort(reason string) {
	m.aborts.Add(1)
	if reason == string(commitgate.AbortStaleLeaseEpoch) {
		m.staleEpochs.Add(1)
	}
	m.mu.Lock()
	m.abortBy[reason]++
	m.mu.Unlock()
}

func (m *metrics) snapshot() map[string]any {
	m.mu.Lock()
	byReason := make(map[string]int64, len(m.abortBy))
	for k, v := range m.abortBy {
		byReason[k] = v
	}
	m.mu.Unlock()
	return map[string]any{
		"commits":       m.commits.Load(),
		"aborts":        m.aborts.Load(),
		"stale_epochs":  m.staleEpochs.Load(),
		"joins":         m.joins.Load(),
		"cancels":       m.cancels.Load(),
		"requeues":      m.requeues.Load(),
		"abort_reasons": byReason,
	}
}

func main() {
	var (
		addr     = flag.String("addr", ":8081", "HTTP listen address")
		dbURL    = flag.String("db", envOr("DATABASE_URL", "postgres://matchplane:matchplane@localhost:5432/matchplane?sslmode=disable"), "Postgres DSN")
		brokers  = flag.String("kafka", envOr("KAFKA_BROKERS", ""), "Optional comma-separated Kafka brokers for async proposals/outcomes")
		readyTTL = flag.Duration("ready-ttl", 15*time.Second, "Ready-check deadline duration")
	)
	flag.Parse()

	db, err := sql.Open("pgx", *dbURL)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("ping db: %v", err)
	}

	gate := commitgate.New(db).WithReadyCheckTTL(*readyTTL)
	m := newMetrics()

	var producer *kgo.Client
	if *brokers != "" {
		producer, err = kgo.NewClient(
			kgo.SeedBrokers(splitBrokers(*brokers)...),
		)
		if err != nil {
			log.Fatalf("kafka producer: %v", err)
		}
		defer producer.Close()
		go consumeProposals(ctx, *brokers, gate, producer, m)
	}

	// Background ready-check expiration sweeper.
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				results, err := gate.ExpireReadyChecks(ctx, 50)
				if err != nil {
					log.Printf("expire ready checks: %v", err)
					continue
				}
				for _, r := range results {
					m.requeues.Add(int64(len(r.Requeued)))
					publishRequeues(ctx, producer, r.Requeued)
				}
			}
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /v1/metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, m.snapshot())
	})
	mux.HandleFunc("POST /v1/shards/epoch", func(w http.ResponseWriter, r *http.Request) {
		var in commitgate.ShardEpochInput
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		advanced, err := gate.RegisterShardEpoch(r.Context(), in)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"advanced": advanced})
	})
	mux.HandleFunc("POST /v1/tickets/join", func(w http.ResponseWriter, r *http.Request) {
		var in commitgate.JoinInput
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		res, err := gate.JoinTicket(r.Context(), in)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if !res.Duplicate {
			m.joins.Add(1)
		}
		writeJSON(w, http.StatusOK, res)
	})
	mux.HandleFunc("POST /v1/tickets/cancel", func(w http.ResponseWriter, r *http.Request) {
		var in commitgate.CancelInput
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		res, err := gate.CancelTicket(r.Context(), in)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if res.Cancelled {
			m.cancels.Add(1)
		}
		writeJSON(w, http.StatusOK, res)
	})
	mux.HandleFunc("POST /v1/proposals/commit", func(w http.ResponseWriter, r *http.Request) {
		var p events.MatchProposedPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		res, err := gate.CommitProposal(r.Context(), p, "match-"+uuid.NewString())
		if err != nil && res.Reason != commitgate.AbortInvalidPayload {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if res.Committed {
			if !res.Duplicate {
				m.commits.Add(1)
				publishOutcome(r.Context(), producer, p, res)
			}
			writeJSON(w, http.StatusOK, res)
			return
		}
		m.recordAbort(string(res.Reason))
		publishAbort(r.Context(), producer, p, res.Reason)
		writeJSON(w, http.StatusConflict, res)
	})
	mux.HandleFunc("POST /v1/matches/ready", func(w http.ResponseWriter, r *http.Request) {
		var in commitgate.ReadyCheckInput
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		res, err := gate.RespondReadyCheck(r.Context(), in)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if len(res.Requeued) > 0 {
			m.requeues.Add(int64(len(res.Requeued)))
			publishRequeues(r.Context(), producer, res.Requeued)
		}
		writeJSON(w, http.StatusOK, res)
	})

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		log.Printf("commit-gate listening on %s", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func consumeProposals(ctx context.Context, brokers string, gate *commitgate.Gate, producer *kgo.Client, m *metrics) {
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(splitBrokers(brokers)...),
		kgo.ConsumerGroup("commit-gate-v1"),
		kgo.ConsumeTopics("mm.proposals.v1"),
	)
	if err != nil {
		log.Printf("kafka consumer init: %v", err)
		return
	}
	defer consumer.Close()

	for {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				log.Printf("kafka fetch error: topic=%s err=%v", fe.Topic, fe.Err)
			}
			time.Sleep(500 * time.Millisecond)
			continue
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			var env events.Envelope
			if err := json.Unmarshal(rec.Value, &env); err != nil {
				log.Printf("decode proposal envelope: %v", err)
				return
			}
			var p events.MatchProposedPayload
			if err := env.DecodePayload(&p); err != nil {
				log.Printf("decode proposal payload: %v", err)
				return
			}
			res, err := gate.CommitProposal(ctx, p, "match-"+uuid.NewString())
			if err != nil {
				log.Printf("commit proposal %s: %v", p.ProposalID, err)
				return
			}
			if res.Committed {
				if !res.Duplicate {
					m.commits.Add(1)
					publishOutcome(ctx, producer, p, res)
				}
				return
			}
			m.recordAbort(string(res.Reason))
			publishAbort(ctx, producer, p, res.Reason)
		})
	}
}

func publishOutcome(ctx context.Context, producer *kgo.Client, p events.MatchProposedPayload, res commitgate.CommitResult) {
	if producer == nil {
		return
	}
	env, err := events.NewEnvelope(uuid.NewString(), events.EventMatchCommitted, res.MatchID, p.ProposalID, time.Now().UnixMilli(), events.MatchCommittedPayload{
		MatchID:         res.MatchID,
		ProposalID:      p.ProposalID,
		PoolID:          p.PoolID,
		PoolShardID:     p.PoolShardID,
		LeaseEpoch:      p.LeaseEpoch,
		ConfigEpoch:     p.ConfigEpoch,
		ReadyDeadlineMs: res.ReadyDeadlineAt.UnixMilli(),
		Members:         p.Members,
	})
	if err != nil {
		return
	}
	raw, _ := json.Marshal(env)
	producer.Produce(ctx, &kgo.Record{Topic: "mm.outcomes.v1", Key: []byte(res.MatchID), Value: raw}, nil)
	producer.Produce(ctx, &kgo.Record{Topic: "mm.audit.v1", Key: []byte(res.MatchID), Value: raw}, nil)
}

func publishAbort(ctx context.Context, producer *kgo.Client, p events.MatchProposedPayload, reason commitgate.AbortReason) {
	if producer == nil {
		return
	}
	env, err := events.NewEnvelope(uuid.NewString(), events.EventMatchAborted, p.ProposalID+":abort", p.ProposalID, time.Now().UnixMilli(), events.MatchAbortedPayload{
		ProposalID:  p.ProposalID,
		PoolShardID: p.PoolShardID,
		LeaseEpoch:  p.LeaseEpoch,
		ConfigEpoch: p.ConfigEpoch,
		Reason:      string(reason),
	})
	if err != nil {
		return
	}
	raw, _ := json.Marshal(env)
	producer.Produce(ctx, &kgo.Record{Topic: "mm.audit.v1", Key: []byte(p.ProposalID), Value: raw}, nil)
}

func publishRequeues(ctx context.Context, producer *kgo.Client, requeued []commitgate.RequeueTicket) {
	if producer == nil || len(requeued) == 0 {
		return
	}
	for _, rq := range requeued {
		raw, err := json.Marshal(rq)
		if err != nil {
			continue
		}
		producer.Produce(ctx, &kgo.Record{Topic: "mm.requeue.v1", Key: []byte(rq.PoolShardID), Value: raw}, nil)
	}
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

func splitBrokers(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
