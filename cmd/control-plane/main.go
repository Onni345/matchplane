package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/hashicorp/raft"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Onni345/matchplane/internal/controlplane"
)

func main() {
	var (
		id        = flag.String("id", "node-1", "Raft node ID")
		raftAddr  = flag.String("raft-addr", "127.0.0.1:7001", "Raft TCP bind address")
		httpAddr  = flag.String("http-addr", "127.0.0.1:8091", "HTTP API listen address")
		dataDir   = flag.String("data-dir", "./data/raft-node-1", "Raft BoltDB/snapshot directory")
		bootstrap = flag.Bool("bootstrap", false, "Bootstrap cluster if no existing state")
		peersStr  = flag.String("peers", "", "Comma-separated id=addr peer list for initial bootstrap")
		gateURL   = flag.String("commit-gate-url", "", "Optional commit-gate base URL for shard epoch relay")
		brokers   = flag.String("kafka", "", "Optional comma-separated Kafka brokers for compacted control topics")
	)
	flag.Parse()

	var peers []raft.Server
	if *peersStr != "" {
		for _, pair := range strings.Split(*peersStr, ",") {
			parts := strings.SplitN(strings.TrimSpace(pair), "=", 2)
			if len(parts) != 2 {
				log.Fatalf("invalid peer spec %q (expected id=addr)", pair)
			}
			peers = append(peers, raft.Server{
				ID:      raft.ServerID(parts[0]),
				Address: raft.ServerAddress(parts[1]),
			})
		}
	}

	node, err := controlplane.OpenNode(controlplane.NodeConfig{
		ID:        *id,
		RaftAddr:  *raftAddr,
		DataDir:   *dataDir,
		Bootstrap: *bootstrap,
		Peers:     peers,
		LogOutput: os.Stderr,
	})
	if err != nil {
		log.Fatalf("open raft node: %v", err)
	}
	defer node.Shutdown()

	var producer *kgo.Client
	if *brokers != "" {
		producer, err = kgo.NewClient(kgo.SeedBrokers(splitBrokers(*brokers)...))
		if err != nil {
			log.Fatalf("kafka producer: %v", err)
		}
		defer producer.Close()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	relay := func(lease controlplane.ShardLease) {
		syncCommitGate(ctx, *gateURL, lease)
		publishLease(ctx, producer, lease)
	}

	go node.StartLeaseExpiryLoop(ctx, 500*time.Millisecond, func(expired []controlplane.ShardLease) {
		for _, l := range expired {
			relay(l)
		}
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"id":        *id,
			"is_leader": node.IsLeader(),
			"leader":    node.LeaderAddr(),
		})
	})
	mux.HandleFunc("GET /v1/state", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, node.State())
	})
	mux.HandleFunc("GET /v1/leader", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"id":        *id,
			"is_leader": node.IsLeader(),
			"leader":    node.LeaderAddr(),
		})
	})
	mux.HandleFunc("POST /v1/cluster/join", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID   string `json:"id"`
			Addr string `json:"addr"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := node.Join(req.ID, req.Addr); err != nil {
			writeErr(w, node, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"joined": req.ID})
	})
	mux.HandleFunc("POST /v1/leases/acquire", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			PoolShardID string `json:"pool_shard_id"`
			PoolID      string `json:"pool_id"`
			OwnerID     string `json:"owner_id"`
			TTLMs       int64  `json:"ttl_ms"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if req.TTLMs <= 0 {
			req.TTLMs = 5000
		}
		lease, err := node.AcquireLease(req.PoolShardID, req.PoolID, req.OwnerID, time.Duration(req.TTLMs)*time.Millisecond)
		if err != nil {
			writeErr(w, node, err)
			return
		}
		relay(lease)
		writeJSON(w, http.StatusOK, lease)
	})
	mux.HandleFunc("POST /v1/leases/renew", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			PoolShardID   string `json:"pool_shard_id"`
			OwnerID       string `json:"owner_id"`
			ExpectedEpoch int64  `json:"expected_epoch"`
			TTLMs         int64  `json:"ttl_ms"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if req.TTLMs <= 0 {
			req.TTLMs = 5000
		}
		lease, err := node.RenewLease(req.PoolShardID, req.OwnerID, req.ExpectedEpoch, time.Duration(req.TTLMs)*time.Millisecond)
		if err != nil {
			writeErr(w, node, err)
			return
		}
		publishLease(ctx, producer, lease)
		writeJSON(w, http.StatusOK, lease)
	})
	mux.HandleFunc("POST /v1/config", func(w http.ResponseWriter, r *http.Request) {
		var cfg controlplane.PoolConfig
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		applied, err := node.ProposeConfig(cfg)
		if err != nil {
			writeErr(w, node, err)
			return
		}
		publishConfig(ctx, producer, applied)
		// Push updated config_epoch on active pool shards to commit gate.
		for _, l := range node.State().Leases {
			if l.PoolID == applied.PoolID && l.Status == controlplane.ShardActive {
				syncCommitGate(ctx, *gateURL, l)
			}
		}
		writeJSON(w, http.StatusOK, applied)
	})
	mux.HandleFunc("POST /v1/shards/split", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			PoolShardID  string `json:"pool_shard_id"`
			LeftShardID  string `json:"left_shard_id"`
			RightShardID string `json:"right_shard_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		parent, created, err := node.SplitShard(req.PoolShardID, req.LeftShardID, req.RightShardID)
		if err != nil {
			writeErr(w, node, err)
			return
		}
		relay(parent)
		for _, c := range created {
			relay(c)
		}
		writeJSON(w, http.StatusOK, map[string]any{"parent": parent, "created": created})
	})

	srv := &http.Server{Addr: *httpAddr, Handler: mux}
	go func() {
		log.Printf("control-plane %s listening http=%s raft=%s", *id, *httpAddr, *raftAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func syncCommitGate(ctx context.Context, gateURL string, lease controlplane.ShardLease) {
	if gateURL == "" {
		return
	}
	body, _ := json.Marshal(map[string]any{
		"PoolShardID": lease.PoolShardID,
		"LeaseEpoch":  lease.LeaseEpoch,
		"ConfigEpoch": lease.ConfigEpoch,
		"OwnerID":     lease.OwnerID,
		"Status":      lease.Status,
	})
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, strings.TrimRight(gateURL, "/")+"/v1/shards/epoch", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("sync commit-gate epoch %s: %v", lease.PoolShardID, err)
		return
	}
	_ = resp.Body.Close()
}

func publishLease(ctx context.Context, producer *kgo.Client, lease controlplane.ShardLease) {
	if producer == nil {
		return
	}
	raw, _ := json.Marshal(lease)
	producer.Produce(ctx, &kgo.Record{Topic: "mm.control.leases.v1", Key: []byte(lease.PoolShardID), Value: raw}, nil)
}

func publishConfig(ctx context.Context, producer *kgo.Client, cfg controlplane.PoolConfig) {
	if producer == nil {
		return
	}
	raw, _ := json.Marshal(cfg)
	producer.Produce(ctx, &kgo.Record{Topic: "mm.control.config.v1", Key: []byte(cfg.PoolID), Value: raw}, nil)
}

func writeErr(w http.ResponseWriter, node *controlplane.Node, err error) {
	status := http.StatusConflict
	if errors.Is(err, controlplane.ErrNotLeader) {
		status = http.StatusTemporaryRedirect
		writeJSON(w, status, map[string]string{"error": err.Error(), "leader": node.LeaderAddr()})
		return
	}
	if errors.Is(err, controlplane.ErrInvalidCommand) {
		status = http.StatusBadRequest
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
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
