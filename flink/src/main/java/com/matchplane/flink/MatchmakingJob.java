package com.matchplane.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Two-stage streaming matchmaking pipeline:
 *  - Stage 1 (key: party_id): dedup + cancel tombstones -> mm.pool_events.v1
 *  - Stage 2 (key: pool_shard_id + broadcast leases/config): expansion + proposals -> mm.proposals.v1
 */
public class MatchmakingJob {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String brokers = System.getProperty("kafka.brokers", "kafka:29092");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000L);

        KafkaSource<String> commandSource = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics("mm.commands.v1")
                .setGroupId("flink-matchplane-stage1")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        KafkaSource<String> controlSource = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics("mm.control.leases.v1", "mm.control.config.v1")
                .setGroupId("flink-matchplane-control")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        KafkaSink<String> poolSink = KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("mm.pool_events.v1")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();

        KafkaSink<String> proposalSink = KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("mm.proposals.v1")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();

        DataStream<String> poolEvents = env
                .fromSource(commandSource, WatermarkStrategy.noWatermarks(), "kafka-commands")
                .keyBy(MatchmakingJob::partyKey)
                .process(new LifecycleProcessFunction())
                .name("stage1-lifecycle-tombstones");

        poolEvents.sinkTo(poolSink).name("sink-pool-events");

        BroadcastStream<String> controlBroadcast = env
                .fromSource(controlSource, WatermarkStrategy.noWatermarks(), "kafka-control")
                .broadcast(ShardMatcherProcessFunction.CONTROL_STATE_DESC);

        DataStream<String> proposals = poolEvents
                .keyBy(MatchmakingJob::shardKey)
                .connect(controlBroadcast)
                .process(new ShardMatcherProcessFunction())
                .name("stage2-shard-matcher");

        proposals.sinkTo(proposalSink).name("sink-proposals");

        env.execute("matchplane-streaming-engine");
    }

    private static String partyKey(String raw) {
        try {
            JsonNode n = MAPPER.readTree(raw);
            return n.path("payload").path("party_id").asText("unknown");
        } catch (Exception e) {
            return "unknown";
        }
    }

    private static String shardKey(String raw) {
        try {
            JsonNode n = MAPPER.readTree(raw);
            return n.path("payload").path("pool_shard_id").asText("default-0");
        } catch (Exception e) {
            return "default-0";
        }
    }
}
