package minilake.harness;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Compares what a run's history says happened with what the table holds. */
final class HistoryChecks {

    private HistoryChecks() {}

    /** @return one message per event in the table that no writer sent; empty if there are none */
    static List<String> neverSent(List<JsonNode> history, List<String> tableIds) {
        List<String> missingEvents = new ArrayList<>();
        Set<String> events = new HashSet<>();
        for (JsonNode node : history) {
            JsonNode nodeEvents = node.get("events");
            String op = node.get("op").asText();
            if (op.equals("read")) {
                continue;
            }
            for (JsonNode event : nodeEvents) {
                events.add(event.asText());
            }
        }

        for (String tableId : tableIds) {
            if (!events.contains(tableId)) {
                missingEvents.add(tableId + " was not written into table");
            }
        }
        return missingEvents;
    }
}
