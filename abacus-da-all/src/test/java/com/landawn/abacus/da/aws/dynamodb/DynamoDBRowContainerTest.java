package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArraySet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBTypedMappingRegressionTest.Sdk;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;

import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

class DynamoDBRowContainerTest {
    @ParameterizedTest
    @EnumSource(Sdk.class)
    void rawCollectionComponentsKeepTheWholeStringAttribute(final Sdk sdk) {
        for (final String text : List.of("[1,2]", "{\"a\":1}", "a,b")) {
            for (final Class<? extends Object[]> target : List.of(Set[].class, TreeSet[].class, List[].class)) {
                final Object[] row;
                if (sdk == Sdk.V1) {
                    final QueryResult page = new QueryResult().withItems(List.of(Map.of("x", new AttributeValue().withS(text))));
                    row = DynamoDBExecutor.toList(page, target).getFirst();
                } else {
                    final var value = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS(text);
                    final var page = QueryResponse.builder().items(List.of(Map.of("x", value))).build();
                    row = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(page, target).getFirst();
                }
                assertEquals(target == List[].class ? List.of(text) : Set.of(text), row[0]);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void sequencedRowsKeepEncounterOrderAndEachContainersNullAndDuplicatePolicy(final Sdk sdk) {
        final List<String> values = Arrays.asList("third", "first", "third", null);
        final List<String> unique = Arrays.asList("third", "first", null);

        final SequencedMap<?, ?> map = read(sdk, SequencedMap.class);
        assertEquals(List.of("z", "a", "b", "empty"), List.copyOf(map.sequencedKeySet()));
        assertEquals(values, new ArrayList<>(map.sequencedValues()));

        final SequencedCollection<?> collection = read(sdk, SequencedCollection.class);
        final SequencedSet<?> set = read(sdk, SequencedSet.class);
        final ImmutableCollection<?> immutable = read(sdk, ImmutableCollection.class);
        final CopyOnWriteArraySet<?> copyOnWrite = read(sdk, CopyOnWriteArraySet.class);
        assertEquals(values, new ArrayList<>(collection));
        assertEquals(values, new ArrayList<>(immutable));
        assertEquals(unique, new ArrayList<>(set));
        assertEquals(unique, new ArrayList<>(copyOnWrite));
        assertThrows(UnsupportedOperationException.class, immutable::clear);
    }

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void duplicateBidirectionalMapValueNamesTheRejectedAttribute(final Sdk sdk) {
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> read(sdk, ImmutableBiMap.class));
        assertTrue(error.getMessage().contains("Attribute (b, third)"), error.getMessage());
        assertInstanceOf(IllegalArgumentException.class, error.getCause());
    }

    public static class FoldedRow extends TreeMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public FoldedRow() {
            super(String.CASE_INSENSITIVE_ORDER);
        }
    }

    private static FoldedRow seededRow(final int size) {
        final FoldedRow row = new FoldedRow();
        row.put("seed", "original");
        return row;
    }

    @Test
    void existingMapEntriesCannotMaskCollisionsOrBeSilentlyOverwritten() {
        for (final Map<String, String> item : List.of(Map.of("x", "first", "X", "last"), Map.of("SEED", "new"), Map.of("seed", "new"))) {
            final var legacy = DynamoDBExecutor.toItem(item);
            final var modern = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(item);
            assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(legacy, DynamoDBRowContainerTest::seededRow));
            assertThrows(IllegalArgumentException.class,
                    () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(modern, DynamoDBRowContainerTest::seededRow));
        }

        final var input = Map.of("another", "new");
        final Map<String, String> expected = Map.of("seed", "original", "another", "new");
        assertEquals(expected, DynamoDBExecutor.toMap(DynamoDBExecutor.toItem(input), DynamoDBRowContainerTest::seededRow));
        assertEquals(expected, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor
                .toMap(com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(input), DynamoDBRowContainerTest::seededRow));
    }

    @Test
    void mapRowsRejectAComparatorThatWouldMergeTwoAttributesIncludingNulls() {
        final Map<String, Object> columns = new LinkedHashMap<>();
        columns.put("UPC", null);
        columns.put("upc", "second");
        final var legacy = DynamoDBExecutor.toItem(columns);
        final var modern = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(columns);
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toList(new QueryResult().withItems(List.of(legacy)), FoldedRow.class));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.toMap(legacy, size -> new FoldedRow()));
        final QueryResponse response = QueryResponse.builder().items(List.of(modern)).build();
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(response, FoldedRow.class));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(modern, size -> new FoldedRow()));
        assertEquals(columns, DynamoDBExecutor.toMap(legacy));
        assertEquals(columns, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toMap(modern));
    }

    @ParameterizedTest
    @EnumSource(Sdk.class)
    void nativeBeanPropertiesUseTheirDeclaredSequencedTypes(final Sdk sdk) {
        final Map<String, Object> columns = new LinkedHashMap<>();
        columns.put("z", 3);
        columns.put("a", 1);
        final Map<String, Object> values = Map.of("columns", columns, "ordered", List.of(3, 1, 3), "unique", List.of(3, 1, 3), "rows", List.of(columns));

        final Payload mapped = sdk.read(Map.of("child", values), Payload.class);
        assertEquals(List.of("z", "a"), List.copyOf(mapped.child().columns().sequencedKeySet()));
        assertEquals(List.of(3L, 1L), List.copyOf(mapped.child().columns().sequencedValues()));
        assertEquals(List.of(3L, 1L, 3L), List.copyOf(mapped.child().ordered()));
        assertEquals(List.of(3L, 1L), List.copyOf(mapped.child().unique()));
        assertEquals(List.of(3L, 1L), List.copyOf(mapped.child().rows().getFirst().sequencedValues()));
    }

    private static <T> T read(final Sdk sdk, final Class<T> type) {
        if (sdk == Sdk.V1) {
            final Map<String, AttributeValue> item = new LinkedHashMap<>();
            item.put("z", new AttributeValue().withS("third"));
            item.put("a", new AttributeValue().withS("first"));
            item.put("b", new AttributeValue().withS("third"));
            item.put("empty", new AttributeValue().withNULL(true));
            return DynamoDBExecutor.toList(new QueryResult().withItems(List.of(item)), type).getFirst();
        }

        final Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> item = new LinkedHashMap<>();
        item.put("z", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("third"));
        item.put("a", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("first"));
        item.put("b", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS("third"));
        item.put("empty", software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNul(true));
        final QueryResponse response = QueryResponse.builder().items(List.of(item)).build();
        return com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(response, type).getFirst();
    }

    public record Payload(Contents child) {
    }

    public record Contents(SequencedMap<String, Long> columns, SequencedCollection<Long> ordered, SequencedSet<Long> unique,
            List<SequencedMap<String, Long>> rows) {
    }
}
