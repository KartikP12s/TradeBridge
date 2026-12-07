package dev.tradebridge;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.UUID;

public record TradeEvent(
        @NotNull UUID eventId,
        @NotNull @Pattern(regexp = "[A-Za-z0-9_-]{1,32}") String book,
        @NotNull @Pattern(regexp = "[A-Za-z0-9_-]{1,48}") String tradeId,
        @NotNull Source source,
        @Positive long revision,
        @NotNull @Pattern(regexp = "[A-Z0-9._-]{1,20}") String instrument,
        @NotNull @Pattern(regexp = "[A-Z]{3}") String currency,
        @NotNull Side side,
        @Positive long quantity,
        @NotNull @Positive @Digits(integer = 12, fraction = 6) BigDecimal price,
        @NotNull LocalDate settlementDate
) {
    enum Source { EXECUTION, SETTLEMENT }
    enum Side { BUY, SELL }

    String partitionKey() {
        return book + "/" + tradeId;
    }
}
