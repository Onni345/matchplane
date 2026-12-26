package com.matchplane.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Stage 1 (keyed by party_id): deduplicates commands via idempotency_key and
 * records cancel tombstones so delayed joins after a cancel never enter a pool.
 */
public class LifecycleProcessFunction extends KeyedProcessFunction<String, String, String> {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private transient MapState<String, Boolean> seenKeys;
    private transient MapState<String, Boolean> cancelTombstones;

    @Override
    public void open(Configuration parameters) {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(Duration.ofMinutes(10))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        MapStateDescriptor<String, Boolean> seenDesc = new MapStateDescriptor<>("seen-keys", String.class, Boolean.class);
        seenDesc.enableTimeToLive(ttl);
        seenKeys = getRuntimeContext().getMapState(seenDesc);

        MapStateDescriptor<String, Boolean> tombDesc = new MapStateDescriptor<>("cancel-tombstones", String.class, Boolean.class);
        tombDesc.enableTimeToLive(ttl);
        cancelTombstones = getRuntimeContext().getMapState(tombDesc);
    }

    @Override
    public void processElement(String raw, Context ctx, Collector<String> out) throws Exception {
        JsonNode env = MAPPER.readTree(raw);
        String eventType = env.path("event_type").asText("");
        String idemKey = env.path("idempotency_key").asText("");
        JsonNode payload = env.path("payload");

        if (idemKey.isEmpty() || seenKeys.contains(idemKey)) {
            return;
        }
        seenKeys.put(idemKey, Boolean.TRUE);

        String ticketId = payload.path("ticket_id").asText("");
        if (ticketId.isEmpty()) {
            return;
        }

        if ("CancelRequested".equals(eventType)) {
            cancelTombstones.put(ticketId, Boolean.TRUE);
            ObjectNode outEnv = env.deepCopy();
            outEnv.put("event_type", "TicketCancelled");
            out.collect(MAPPER.writeValueAsString(outEnv));
            return;
        }

        if ("JoinRequested".equals(eventType)) {
            // Drop ghost join if a cancel already arrived for this ticket_id.
            if (cancelTombstones.contains(ticketId)) {
                return;
            }
            ObjectNode outEnv = env.deepCopy();
            outEnv.put("event_type", "TicketActivated");
            out.collect(MAPPER.writeValueAsString(outEnv));
        }
    }
}
