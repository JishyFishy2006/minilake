package minilake.harness;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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
                missingEvents.add(tableId + " is in table but has no writer");
            }
        }
        return missingEvents;
    }

    /** @return one message per confirmed event that is not in the table exactly once; empty if there are none */
    static List<String> confirmedExactlyOnce(List<JsonNode> history, List<String> tableIds) {
        Set<String> confirmedEvents = new HashSet<>();
        for (JsonNode node : history) {
            if (node.get("op").asText().equals("read")) {
                continue;
            }
            String status = node.get("outcome").asText();
            if (status.equals("saved") || status.equals("already saved")) {
                JsonNode nodeEvents = node.get("events");
                for (JsonNode event : nodeEvents) {
                    confirmedEvents.add(event.asText());
                }
            }
        }
        List<String> missingEvents = new ArrayList<>();
        for (String id : confirmedEvents) {
            int count = Collections.frequency(tableIds, id);
            if (count != 1) {
                missingEvents.add(id + " was confirmed but appears " + count + " times");
            }
        }

        return missingEvents;
    }

    /** @return one message per batch that is neither fully in the table once nor fully missing; empty if there are none */
    static List<String> batchesAllOrNothing(List<JsonNode> history, List<String> tableIds) {
        List<String> incompleteBatches = new ArrayList<>();
        for (JsonNode node : history) {
            if (node.get("op").asText().equals("read")) {
                continue;
            }
            int batch = node.get("batch").asInt();
            boolean containsOne = false;
            boolean missesOne = false;
            boolean hasDuplicates = false;
            for (JsonNode event : node.get("events")) {
                int count = Collections.frequency(tableIds, event.asText());

                if (count > 1) {
                    hasDuplicates = true;
                }
                if (count == 0) {
                    missesOne = true;
                }
                if (count == 1) {
                    containsOne = true;
                }
            }
            if (hasDuplicates || (containsOne && missesOne)) {
                String line = node.get("who").asText() + " batch " + batch + " is not all there or all missing";
                incompleteBatches.add(line);
            }
        }

        return incompleteBatches;
    }

    /**
     * @param idsByVersion the sorted ids the table holds at each version
     * @return one message per read that did not get exactly the events of the version it asked for; empty if there are none
     */
    static List<String> readsMatchTheirVersion(List<JsonNode> history, Map<Long, List<String>> idsByVersion) {
        List<String> badReads = new ArrayList<>();
        for (JsonNode node : history) {
            if (!node.get("op").asText().equals("read")) {
                continue;
            }
            long version = node.get("asOf").asLong();
            List<String> ids = new ArrayList<>();
            for (JsonNode event : node.get("ids")) {
                ids.add(event.asText());
            }
            List<String> tableIds = idsByVersion.get(version);
            if (!ids.equals(tableIds)) {
                badReads.add(node.get("who").asText() + " read version " + version + " but got " + ids + " instead of "
                        + tableIds);
            }
        }
        return badReads;
    }

    /**
     * @return one message per batch that has events in the table although no attempt was "saved" or "unknown"; empty if
     *     there are none
     */
    static List<String> failedNeverSaved(List<JsonNode> history, List<String> tableIds) {
        Map<String, Set<String>> batchesToEvents = new HashMap<>();
        Map<String, Boolean> noReasonToBeSaved = new HashMap<>();
        List<String> failedSavedBatches = new ArrayList<>();
        for (JsonNode node : history) {
            if (node.get("op").asText().equals("read")) {
                continue;
            }
            String batchName =
                    node.get("who").asText() + " batch " + node.get("batch").asInt();
            noReasonToBeSaved.putIfAbsent(batchName, true);
            // "already saved" is no excuse: it means an earlier attempt saved the batch, so that attempt's answer
            // counts.
            String outcome = node.get("outcome").asText();
            if (outcome.equals("saved") || outcome.equals("unknown")) {
                noReasonToBeSaved.put(batchName, false);
            }
            for (JsonNode event : node.get("events")) {
                batchesToEvents.computeIfAbsent(batchName, k -> new HashSet<>()).add(event.asText());
            }
        }

        for (Map.Entry<String, Boolean> entry : noReasonToBeSaved.entrySet()) {
            if (entry.getValue()) {
                for (String event : batchesToEvents.get(entry.getKey())) {
                    if (tableIds.contains(event)) {
                        failedSavedBatches.add(entry.getKey() + " failed but is in the table");
                        break;
                    }
                }
            }
        }
        return failedSavedBatches;
    }
}
