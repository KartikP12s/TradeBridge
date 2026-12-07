package dev.tradebridge;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.json.JsonMapper;

import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
class Trades {
    private static final String BOOK = "[A-Za-z0-9_-]{1,32}";
    private static final String TRADE = "[A-Za-z0-9_-]{1,48}";

    private final EventIntake intake;
    private final JdbcTemplate jdbc;
    private final JsonMapper json;
    private final RowMapper<TradeView> tradeRow;

    Trades(EventIntake intake, JdbcTemplate jdbc, JsonMapper json) {
        this.intake = intake;
        this.jdbc = jdbc;
        this.json = json;
        this.tradeRow = (row, i) -> {
            String execution = row.getString("execution");
            String settlement = row.getString("settlement");
            return new TradeView(row.getString("book"), row.getString("trade_id"),
                    row.getString("status"), Arrays.asList((String[]) row.getArray("differences").getArray()),
                    execution == null ? null : json.readValue(execution, TradeEvent.class),
                    settlement == null ? null : json.readValue(settlement, TradeEvent.class),
                    row.getObject("updated_at", OffsetDateTime.class));
        };
    }

    record EventBatch(@NotNull @Size(min = 1, max = 500) List<@NotNull @Valid TradeEvent> events) {}
    record TradeView(String book, String tradeId, String status, List<String> differences,
                     TradeEvent execution, TradeEvent settlement, OffsetDateTime updatedAt) {}
    record Audit(long cursor, UUID eventId, String source, long revision, String decision,
                 OffsetDateTime acceptedAt, OffsetDateTime publishedAt, OffsetDateTime decidedAt,
                 TradeEvent event) {}
    record Summary(long matched, long breaks, long pending, long acceptedEvents,
                   long awaitingPublication, long decidedEvents) {}

    @PostMapping("/events")
    @ResponseStatus(HttpStatus.ACCEPTED)
    EventIntake.Receipt accept(@RequestBody @Valid TradeEvent event) {
        return intake.accept(List.of(event));
    }

    @PostMapping("/events/batch")
    @ResponseStatus(HttpStatus.ACCEPTED)
    EventIntake.Receipt batch(@RequestBody @Valid EventBatch batch) {
        return intake.accept(batch.events());
    }

    @GetMapping("/books/{book}/trades/{tradeId}")
    TradeView trade(@PathVariable @Pattern(regexp = BOOK) String book,
                    @PathVariable @Pattern(regexp = TRADE) String tradeId) {
        List<TradeView> matches = jdbc.query("SELECT * FROM reconciliation WHERE book = ? AND trade_id = ?",
                tradeRow, book, tradeId);
        if (matches.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Trade has no reconciled events yet.");
        }
        return matches.get(0);
    }

    @GetMapping("/books/{book}/exceptions")
    List<TradeView> exceptions(@PathVariable @Pattern(regexp = BOOK) String book,
                               @RequestParam(defaultValue = "") @Pattern(regexp = "[A-Za-z0-9_-]{0,48}") String after,
                               @RequestParam(defaultValue = "50") @Min(1) @Max(500) int limit) {
        return jdbc.query("""
                SELECT * FROM reconciliation
                WHERE book = ? AND status <> 'MATCHED' AND trade_id > ?
                ORDER BY trade_id LIMIT ?
                """, tradeRow, book, after, limit);
    }

    @GetMapping("/books/{book}/trades/{tradeId}/audit")
    List<Audit> audit(@PathVariable @Pattern(regexp = BOOK) String book,
                      @PathVariable @Pattern(regexp = TRADE) String tradeId,
                      @RequestParam(defaultValue = "0") @Min(0) long after,
                      @RequestParam(defaultValue = "50") @Min(1) @Max(500) int limit) {
        return jdbc.query("""
                SELECT audit_id, event_id, payload->>'source' AS source,
                       (payload->>'revision')::bigint AS revision, decision,
                       accepted_at, published_at, decided_at, payload::text
                FROM inbound_event WHERE book = ? AND trade_id = ? AND audit_id > ?
                ORDER BY audit_id LIMIT ?
                """, (row, i) -> new Audit(row.getLong("audit_id"), row.getObject("event_id", UUID.class),
                row.getString("source"), row.getLong("revision"), row.getString("decision"),
                row.getObject("accepted_at", OffsetDateTime.class), row.getObject("published_at", OffsetDateTime.class),
                row.getObject("decided_at", OffsetDateTime.class),
                json.readValue(row.getString("payload"), TradeEvent.class)), book, tradeId, after, limit);
    }

    @GetMapping("/books/{book}/summary")
    Summary summary(@PathVariable @Pattern(regexp = BOOK) String book) {
        return jdbc.queryForObject("""
                SELECT * FROM (
                    SELECT count(*) FILTER (WHERE status = 'MATCHED') AS matched,
                           count(*) FILTER (WHERE status = 'BREAK') AS breaks,
                           count(*) FILTER (WHERE status = 'PENDING') AS pending
                    FROM reconciliation WHERE book = ?
                ) AS trades CROSS JOIN (
                    SELECT count(*) AS accepted,
                           count(*) FILTER (WHERE published_at IS NULL) AS waiting,
                           count(*) FILTER (WHERE decided_at IS NOT NULL) AS decided
                    FROM inbound_event WHERE book = ?
                ) AS events
                """, (row, i) -> new Summary(row.getLong("matched"), row.getLong("breaks"),
                row.getLong("pending"), row.getLong("accepted"), row.getLong("waiting"),
                row.getLong("decided")), book, book);
    }

    @ExceptionHandler(EventIntake.EventIdConflict.class)
    ProblemDetail conflict(EventIntake.EventIdConflict conflict) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, conflict.getMessage());
    }
}
