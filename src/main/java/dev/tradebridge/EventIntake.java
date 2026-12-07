package dev.tradebridge;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.util.Comparator;
import java.util.List;

@Service
class EventIntake {
    private final JdbcTemplate jdbc;
    private final JsonMapper json;

    EventIntake(JdbcTemplate jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    record Receipt(int accepted, int duplicates) {}

    @Transactional
    public Receipt accept(List<TradeEvent> events) {
        // A consistent lock order prevents deadlocks between overlapping intake requests.
        List<TradeEvent> ordered = events.stream().sorted(Comparator.comparing(TradeEvent::eventId)).toList();
        int accepted = 0;
        for (TradeEvent event : ordered) {
            String payload = json.writeValueAsString(event);
            int inserted = jdbc.update("""
                    INSERT INTO inbound_event (event_id, book, trade_id, payload)
                    VALUES (?, ?, ?, CAST(? AS jsonb))
                    ON CONFLICT (event_id) DO NOTHING
                    """, event.eventId(), event.book(), event.tradeId(), payload);
            if (inserted == 1) {
                accepted++;
            } else if (!Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT payload = CAST(? AS jsonb) FROM inbound_event WHERE event_id = ?
                    """, Boolean.class, payload, event.eventId()))) {
                throw new EventIdConflict();
            }
        }
        return new Receipt(accepted, events.size() - accepted);
    }

    static final class EventIdConflict extends DataIntegrityViolationException {
        EventIdConflict() {
            super("An event ID already exists with a different payload.");
        }
    }
}
