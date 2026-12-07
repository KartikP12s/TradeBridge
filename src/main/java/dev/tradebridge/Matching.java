package dev.tradebridge;

import java.util.ArrayList;
import java.util.List;

final class Matching {
    private Matching() {}

    enum Status { PENDING, MATCHED, BREAK }
    enum Decision { APPLIED, STALE, REPEATED_REVISION, REVISION_CONFLICT }

    record Result(Status status, List<String> differences) {}

    static Decision decide(TradeEvent current, TradeEvent incoming) {
        if (current == null || incoming.revision() > current.revision()) {
            return Decision.APPLIED;
        }
        if (incoming.revision() < current.revision()) {
            return Decision.STALE;
        }
        return differences(current, incoming).isEmpty()
                ? Decision.REPEATED_REVISION : Decision.REVISION_CONFLICT;
    }

    static Result compare(TradeEvent execution, TradeEvent settlement) {
        if (execution == null || settlement == null) {
            return new Result(Status.PENDING, List.of(execution == null ? "execution" : "settlement"));
        }
        List<String> differences = differences(execution, settlement);
        return new Result(differences.isEmpty() ? Status.MATCHED : Status.BREAK, differences);
    }

    private static List<String> differences(TradeEvent left, TradeEvent right) {
        List<String> differences = new ArrayList<>();
        if (!left.instrument().equals(right.instrument())) differences.add("instrument");
        if (!left.currency().equals(right.currency())) differences.add("currency");
        if (left.side() != right.side()) differences.add("side");
        if (left.quantity() != right.quantity()) differences.add("quantity");
        if (left.price().compareTo(right.price()) != 0) differences.add("price");
        if (!left.settlementDate().equals(right.settlementDate())) differences.add("settlementDate");
        return List.copyOf(differences);
    }
}
