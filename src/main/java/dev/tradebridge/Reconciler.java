package dev.tradebridge;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.UUID;

@Service
class Reconciler {
    private static final Logger log = LoggerFactory.getLogger(Reconciler.class);

    private final JdbcTemplate jdbc;
    private final JsonMapper json;

    Reconciler(JdbcTemplate jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    record Snapshot(String execution, String settlement) {}

    @KafkaListener(topics = TradeBridge.TOPIC)
    @Transactional
    public void process(List<ConsumerRecord<String, String>> records) {
        for (ConsumerRecord<String, String> record : records) {
            UUID eventId;
            try {
                eventId = UUID.fromString(record.value() == null ? "" : record.value());
            } catch (IllegalArgumentException invalid) {
                log.warn("Ignoring invalid event ID at partition {}, offset {}", record.partition(), record.offset());
                continue;
            }
            List<String> rows = jdbc.query("""
                    SELECT payload::text FROM inbound_event
                    WHERE event_id = ? AND book || '/' || trade_id = ? AND decided_at IS NULL
                    FOR UPDATE
                    """, (row, i) -> row.getString(1), eventId, record.key());
            if (rows.isEmpty()) {
                continue;
            }
            apply(rows.get(0), eventId);
        }
    }

    private void apply(String payload, UUID eventId) {
        TradeEvent event = json.readValue(payload, TradeEvent.class);
        jdbc.update("""
                INSERT INTO reconciliation (book, trade_id) VALUES (?, ?) ON CONFLICT DO NOTHING
                """, event.book(), event.tradeId());
        Snapshot snapshot = jdbc.queryForObject("""
                SELECT execution::text, settlement::text FROM reconciliation
                WHERE book = ? AND trade_id = ? FOR UPDATE
                """, (row, i) -> new Snapshot(row.getString(1), row.getString(2)), event.book(), event.tradeId());
        TradeEvent execution = decode(snapshot.execution());
        TradeEvent settlement = decode(snapshot.settlement());
        boolean fromExecution = event.source() == TradeEvent.Source.EXECUTION;
        Matching.Decision decision = Matching.decide(fromExecution ? execution : settlement, event);

        if (decision == Matching.Decision.APPLIED) {
            Matching.Result result = Matching.compare(fromExecution ? event : execution,
                    fromExecution ? settlement : event);
            String column = fromExecution ? "execution" : "settlement";
            jdbc.update("""
                    UPDATE reconciliation
                    SET %s = CAST(? AS jsonb), status = ?, differences = CAST(? AS text[]),
                        updated_at = clock_timestamp()
                    WHERE book = ? AND trade_id = ?
                    """.formatted(column), payload, result.status().name(),
                    "{" + String.join(",", result.differences()) + "}", event.book(), event.tradeId());
        }
        jdbc.update("UPDATE inbound_event SET decision = ?, decided_at = clock_timestamp() WHERE event_id = ?",
                decision.name(), eventId);
    }

    private TradeEvent decode(String payload) {
        return payload == null ? null : json.readValue(payload, TradeEvent.class);
    }
}
