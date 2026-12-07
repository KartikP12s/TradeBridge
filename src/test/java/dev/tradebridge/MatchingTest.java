package dev.tradebridge;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static dev.tradebridge.Matching.Decision.*;
import static dev.tradebridge.Matching.Status.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

class MatchingTest {
    @Test
    void usesNumericPriceEqualityAndExactTerms() {
        TradeEvent execution = event(TradeEvent.Source.EXECUTION, 1, 100, "24.250000");
        TradeEvent settlement = event(TradeEvent.Source.SETTLEMENT, 1, 100, "24.25");

        assertEquals(new Matching.Result(MATCHED, List.of()), Matching.compare(execution, settlement));
        assertEquals(new Matching.Result(BREAK, List.of("quantity", "price")),
                Matching.compare(execution, event(TradeEvent.Source.SETTLEMENT, 1, 101, "24.250001")));
    }

    @Test
    void describesEitherMissingSide() {
        assertEquals(new Matching.Result(PENDING, List.of("execution")),
                Matching.compare(null, event(TradeEvent.Source.SETTLEMENT, 1, 100, "24")));
        assertEquals(new Matching.Result(PENDING, List.of("settlement")),
                Matching.compare(event(TradeEvent.Source.EXECUTION, 1, 100, "24"), null));
    }

    @Test
    void classifiesOlderIdenticalConflictingAndNewerRevisions() {
        TradeEvent current = event(TradeEvent.Source.EXECUTION, 2, 100, "24.25");

        assertEquals(STALE, Matching.decide(current, event(TradeEvent.Source.EXECUTION, 1, 101, "24")));
        assertEquals(REPEATED_REVISION,
                Matching.decide(current, event(TradeEvent.Source.EXECUTION, 2, 100, "24.250")));
        assertEquals(REVISION_CONFLICT,
                Matching.decide(current, event(TradeEvent.Source.EXECUTION, 2, 101, "24")));
        assertEquals(APPLIED, Matching.decide(current, event(TradeEvent.Source.EXECUTION, 3, 101, "24")));
        assertEquals(APPLIED, Matching.decide(null, current));
    }

    private static TradeEvent event(TradeEvent.Source source, long revision, long quantity, String price) {
        return new TradeEvent(UUID.randomUUID(), "EQ", "TRADE-1", source, revision, "ACME", "USD",
                TradeEvent.Side.BUY, quantity, new BigDecimal(price), LocalDate.of(2027, 6, 3));
    }
}
