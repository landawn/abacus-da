package com.landawn.abacus.da.mongodb;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.bson.Document;
import org.bson.conversions.Bson;

/**
 * Test helpers for the null-group {@code $match} stage that the sync and reactive {@code groupBy} pipelines and both mappers'
 * {@code distinct} pipelines append for a single-value row type whose default value is not {@code null}.
 *
 * <p>The expected stage is written out literally (not built by the production helper) so a test pins the exact pipeline:
 * {@code {$match: {$expr: {$ne: [{$ifNull: ["$<path>", null]}, null]}}}}.</p>
 */
public final class NullGroupKeyStages {

    private NullGroupKeyStages() {
    }

    /**
     * The expected {@code $match} stage dropping only the group whose key at {@code path} is {@code null} or missing.
     *
     * @param path the key path in the {@code $group} output, such as {@code "_id"} or {@code "_id.a.b"}
     * @return the stage
     */
    public static Document nonNullKeyMatch(final String path) {
        return new Document("$match",
                new Document("$expr", new Document("$ne", Arrays.asList(new Document("$ifNull", Arrays.asList("$" + path, null)), null))));
    }

    /**
     * Evaluates every {@code $match} stage of {@code pipeline} against one {@code $group} output row the way the server evaluates
     * the expected stage: aggregation {@code $ne} compares the key as a whole value, so only a {@code null} or missing key fails;
     * an array key, even one holding {@code null} elements, passes. The former query form {@code {<path>: {$ne: null}}} is
     * evaluated with query semantics: it also drops an array key holding a {@code null} element. A {@code $match} stage before
     * the {@code $group} stage (a user filter) is ignored; a {@code $match} of any other shape after it fails the test.
     *
     * @param groupRow the {@code $group} output row
     * @param pipeline the pipeline
     * @return {@code true} if the row passes every {@code $match} stage
     */
    public static boolean passesMatchStages(final Document groupRow, final List<? extends Bson> pipeline) {
        boolean grouped = false;

        for (final Bson stage : pipeline) {
            // A user filter is an Aggregates.match(...) stage (not a Document) placed before $group.
            if (!(stage instanceof final Document document)) {
                continue;
            }

            grouped = grouped || document.containsKey("$group");
            final Document match = document.get("$match", Document.class);

            if (match == null || !grouped) {
                continue;
            }

            final String path = keyPathOf(match);

            if (path != null) {
                if (valueAt(groupRow, path) == null) {
                    return false;
                }
            } else if (queryNeNullPathOf(match) != null) {
                // The former query form {path: {$ne: null}}: query equality to null matches a missing/null field AND an array
                // holding a null element, so $ne drops all of them.
                final Object value = valueAt(groupRow, queryNeNullPathOf(match));

                // Not list.contains(null): an immutable List.of(...) throws NullPointerException for it.
                if (value == null || value instanceof final List<?> list && list.stream().anyMatch(java.util.Objects::isNull)) {
                    return false;
                }
            } else {
                throw new AssertionError("Unexpected $match stage: " + match.toJson());
            }
        }

        return true;
    }

    /**
     * Returns the path of a query-form {@code {<path>: {$ne: null}}} {@code $match} body, or {@code null} for any other shape.
     */
    static String queryNeNullPathOf(final Document match) {
        if (match.size() != 1) {
            return null;
        }

        final Map.Entry<String, Object> entry = match.entrySet().iterator().next();

        return !entry.getKey().startsWith("$") && entry.getValue() instanceof final Document condition && condition.size() == 1 && condition.containsKey("$ne")
                && condition.get("$ne") == null ? entry.getKey() : null;
    }

    /**
     * Runs the stages after {@code $group} the way the server would for the given {@code $group} output rows: drops the rows
     * failing a null-key {@code $match} ({@link #passesMatchStages(Document, List)}) and applies a {@code $project} made of
     * {@code "$path"} references and {@code 0} exclusions.
     *
     * @param pipeline the pipeline
     * @param groupOutputs the rows the {@code $group} stage outputs
     * @return the rows the pipeline returns
     */
    public static List<Document> runAfterGroup(final List<? extends Bson> pipeline, final List<Document> groupOutputs) {
        Document projection = null;

        for (final Bson stage : pipeline) {
            if (stage instanceof final Document document && document.containsKey("$project")) {
                projection = document.get("$project", Document.class);
            }
        }

        final List<Document> result = new ArrayList<>();

        for (final Document row : groupOutputs) {
            if (!passesMatchStages(row, pipeline)) {
                continue;
            }

            if (projection == null) {
                result.add(row);
                continue;
            }

            final Document projected = new Document();

            for (final Map.Entry<String, Object> entry : projection.entrySet()) {
                if (entry.getValue() instanceof final String ref && ref.startsWith("$")) {
                    projected.append(entry.getKey(), valueAt(row, ref.substring(1)));
                } else if (!Integer.valueOf(0).equals(entry.getValue())) {
                    throw new AssertionError("Unsupported $project entry: " + entry);
                }
            }

            result.add(projected);
        }

        return result;
    }

    /**
     * Returns the key path checked by a {@code $match} body of the {@link #nonNullKeyMatch(String)} shape, or {@code null}.
     */
    static String keyPathOf(final Document match) {
        if (match.size() != 1 || !(match.get("$expr") instanceof final Document expr) || expr.size() != 1 || !(expr.get("$ne") instanceof final List<?> ne)
                || ne.size() != 2 || ne.get(1) != null || !(ne.get(0) instanceof final Document ifNullDoc) || ifNullDoc.size() != 1
                || !(ifNullDoc.get("$ifNull") instanceof final List<?> ifNull) || ifNull.size() != 2 || ifNull.get(1) != null
                || !(ifNull.get(0) instanceof final String fieldPath) || !fieldPath.startsWith("$")) {
            return null;
        }

        return fieldPath.substring(1);
    }

    private static Object valueAt(final Document document, final String path) {
        Object current = document;

        for (final String segment : path.split("\\.")) {
            if (!(current instanceof final Map<?, ?> map)) {
                return null;
            }

            current = map.get(segment);
        }

        return current;
    }
}
