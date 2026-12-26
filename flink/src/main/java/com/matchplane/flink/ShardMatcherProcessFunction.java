package com.matchplane.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Stage 2 (keyed by pool_shard_id): maintains active candidate tickets, applies
 * compacted Raft lease/config updates from broadcast state, expands MMR spread
 * on timer ticks, and emits fenced MatchProposed events to mm.proposals.v1.
 */
public class ShardMatcherProcessFunction extends KeyedBroadcastProcessFunction<String, String, String, String> {
    public static final MapStateDescriptor<String, String> CONTROL_STATE_DESC =
            new MapStateDescriptor<>("control-state", String.class, String.class);

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private transient MapState<String, String> candidates;

    @Override
    public void open(Configuration parameters) {
        candidates = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("active-candidates", String.class, String.class));
    }

    @Override
    public void processBroadcastElement(String rawControl, Context ctx, Collector<String> out) throws Exception {
        JsonNode node = MAPPER.readTree(rawControl);
        if (node.has("pool_shard_id")) {
            ctx.getBroadcastState(CONTROL_STATE_DESC).put("lease:" + node.get("pool_shard_id").asText(), rawControl);
        } else if (node.has("pool_id")) {
            ctx.getBroadcastState(CONTROL_STATE_DESC).put("config:" + node.get("pool_id").asText(), rawControl);
        }
    }

    @Override
    public void processElement(String rawEvent, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        JsonNode env = MAPPER.readTree(rawEvent);
        String eventType = env.path("event_type").asText("");
        JsonNode payload = env.path("payload");
        String ticketId = payload.path("ticket_id").asText("");
        if (ticketId.isEmpty()) {
            return;
        }

        if ("TicketCancelled".equals(eventType)) {
            candidates.remove(ticketId);
            return;
        }
        if ("TicketActivated".equals(eventType)) {
            ObjectNode stored = payload.deepCopy();
            stored.put("enqueued_at_ms", env.path("event_time_ms").asLong(System.currentTimeMillis()));
            stored.put("version", 1);
            candidates.put(ticketId, MAPPER.writeValueAsString(stored));

            long nextTick = ctx.timerService().currentProcessingTime() + 250L;
            ctx.timerService().registerProcessingTimeTimer(nextTick);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        String shardId = ctx.getCurrentKey();
        ReadOnlyBroadcastState<String, String> control = ctx.getBroadcastState(CONTROL_STATE_DESC);
        String leaseJson = control.get("lease:" + shardId);
        if (leaseJson == null) {
            return;
        }

        JsonNode lease = MAPPER.readTree(leaseJson);
        if (!"ACTIVE".equals(lease.path("status").asText())) {
            return;
        }
        long leaseEpoch = lease.path("lease_epoch").asLong(-1);
        long configEpoch = lease.path("config_epoch").asLong(1);
        String poolId = lease.path("pool_id").asText("ranked-1v1");

        int teamSize = 1;
        int baseSpread = 120;
        int slopePerSec = 30;
        String cfgJson = control.get("config:" + poolId);
        if (cfgJson != null) {
            JsonNode cfg = MAPPER.readTree(cfgJson);
            teamSize = cfg.path("team_size").asInt(1);
            baseSpread = cfg.path("base_mmr_spread").asInt(120);
            slopePerSec = cfg.path("spread_slope_per_sec").asInt(30);
        }

        List<JsonNode> pool = new ArrayList<>();
        for (Map.Entry<String, String> entry : candidates.entries()) {
            pool.add(MAPPER.readTree(entry.getValue()));
        }
        pool.sort(Comparator.comparingLong(n -> n.path("enqueued_at_ms").asLong(0)));

        long nowMs = ctx.timerService().currentProcessingTime();
        List<String> matchedIds = new ArrayList<>();

        for (int i = 0; i < pool.size(); i++) {
            JsonNode a = pool.get(i);
            String aId = a.path("ticket_id").asText();
            if (matchedIds.contains(aId)) {
                continue;
            }
            long waitedSec = Math.max(0L, (nowMs - a.path("enqueued_at_ms").asLong(nowMs)) / 1000L);
            int maxSpread = baseSpread + (int) (slopePerSec * waitedSec);

            for (int j = i + 1; j < pool.size(); j++) {
                JsonNode b = pool.get(j);
                String bId = b.path("ticket_id").asText();
                if (matchedIds.contains(bId)) {
                    continue;
                }
                int diff = Math.abs(a.path("mmr").asInt() - b.path("mmr").asInt());
                if (diff > maxSpread || teamSize != 1) {
                    continue;
                }
                ObjectNode proposal = buildProposal(poolId, shardId, leaseEpoch, configEpoch, a, b);
                out.collect(MAPPER.writeValueAsString(proposal));
                matchedIds.add(aId);
                matchedIds.add(bId);
                break;
            }
        }

        for (String id : matchedIds) {
            candidates.remove(id);
        }
        if (candidates.iterator().hasNext()) {
            ctx.timerService().registerProcessingTimeTimer(nowMs + 500L);
        }
    }

    private ObjectNode buildProposal(String poolId, String shardId, long leaseEpoch, long configEpoch, JsonNode a, JsonNode b) {
        String proposalId = "flink-" + UUID.randomUUID();
        ObjectNode payload = MAPPER.createObjectNode();
        payload.put("proposal_id", proposalId);
        payload.put("pool_id", poolId);
        payload.put("pool_shard_id", shardId);
        payload.put("lease_epoch", leaseEpoch);
        payload.put("config_epoch", configEpoch);

        ArrayNode members = payload.putArray("members");
        appendMembers(members, a, 0);
        appendMembers(members, b, 1);

        ObjectNode env = MAPPER.createObjectNode();
        env.put("schema_version", 1);
        env.put("event_id", UUID.randomUUID().toString());
        env.put("event_type", "MatchProposed");
        env.put("idempotency_key", proposalId);
        env.put("trace_id", proposalId);
        env.put("event_time_ms", System.currentTimeMillis());
        env.set("payload", payload);
        return env;
    }

    private void appendMembers(ArrayNode members, JsonNode ticket, int team) {
        String ticketId = ticket.path("ticket_id").asText();
        long version = ticket.path("version").asLong(1);
        for (JsonNode p : ticket.path("player_ids")) {
            ObjectNode m = members.addObject();
            m.put("ticket_id", ticketId);
            m.put("ticket_version", version);
            m.put("player_id", p.asText());
            m.put("team", team);
        }
    }
}
