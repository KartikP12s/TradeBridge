package dev.tradebridge;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Component
class Outbox {
    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;

    Outbox(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    record Pending(UUID id, String key) {}

    @Scheduled(fixedDelayString = "${tradebridge.outbox.delay-ms:40}")
    @Transactional(rollbackFor = Exception.class)
    public void relay() throws Exception {
        List<Pending> pending = jdbc.query("""
                SELECT event_id, book, trade_id FROM inbound_event
                WHERE published_at IS NULL
                ORDER BY accepted_at, event_id
                LIMIT 800 FOR UPDATE SKIP LOCKED
                """, (row, i) -> new Pending(row.getObject("event_id", UUID.class),
                row.getString("book") + "/" + row.getString("trade_id")));
        if (pending.isEmpty()) {
            return;
        }
        CompletableFuture<?>[] sends = pending.stream()
                .map(event -> kafka.send(TradeBridge.TOPIC, event.key(), event.id().toString()))
                .toArray(CompletableFuture<?>[]::new);
        CompletableFuture.allOf(sends).get(25, TimeUnit.SECONDS);
        jdbc.batchUpdate("UPDATE inbound_event SET published_at = clock_timestamp() WHERE event_id = ?",
                pending, pending.size(), (statement, event) -> statement.setObject(1, event.id()));
    }
}
