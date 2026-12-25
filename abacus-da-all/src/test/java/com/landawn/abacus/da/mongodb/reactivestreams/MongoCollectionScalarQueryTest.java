package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.reactivestreams.Subscriber;

import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.da.mongodb.NullGroupKeyStages;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.OptionalInt;
import com.mongodb.client.model.Filters;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

public class MongoCollectionScalarQueryTest extends MongoCollectionExecutorTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Bson ID_FILTER = new Document("id", 1);
    private static final Bson KEY_FILTER = Filters.eq("k", 1);
    private static final Document EMPTY_FILTER = new Document();
    private static final Date UTC_MIDNIGHT = new Date(LocalDate.of(2024, 3, 5).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());

    // queryForBoolean

    @Test
    public void testQueryForBoolean() {
        final String propName = "isActive";
        final Document doc = new Document(propName, true);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        final Mono<Boolean> result = executor.queryForBoolean(propName, ID_FILTER);

        StepVerifier.create(result).expectNext(true).verifyComplete();
    }

    @ParameterizedTest(name = "accepted boolean: {0} -> {1}")
    @MethodSource("strictBooleanAcceptedValues")
    public void testQueryForBooleanConvertsDocumentedValues(final Object storedValue, final boolean expected) {
        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, new Document("v", storedValue));

        StepVerifier.create(executor.queryForBoolean("v", ID_FILTER)).expectNext(expected).verifyComplete();
    }

    @ParameterizedTest(name = "rejected boolean: {0}")
    @MethodSource("strictBooleanRejectedValues")
    public void testQueryForBooleanRejectsUndocumentedValues(final Object storedValue) {
        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, new Document("v", storedValue));

        StepVerifier.create(executor.queryForBoolean("v", ID_FILTER)).expectError(IllegalArgumentException.class).verify();
    }

    static Stream<Arguments> strictBooleanAcceptedValues() {
        return Stream.of(Arguments.of("", false), Arguments.of("  ", false), Arguments.of(" Y ", true), Arguments.of("TRUE", true), Arguments.of("n", false),
                Arguments.of(-1, false), Arguments.of(1, true), Arguments.of(0, false), Arguments.of(true, true), Arguments.of(false, false));
    }

    static Stream<Object> strictBooleanRejectedValues() {
        return Stream.of("yes", 2, 1L, 1.0d, Decimal128.parse("1"), "1.0", "2");
    }

    // queryForChar .. queryForDate

    @Test
    public void testQueryForChar() {
        final String propName = "grade";
        final Document doc = new Document(propName, 'A');

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForChar(propName, ID_FILTER)).expectNext('A').verifyComplete();
    }

    @Test
    public void testQueryForByte() {
        final String propName = "level";
        final Document doc = new Document(propName, (byte) 5);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForByte(propName, ID_FILTER)).expectNext((byte) 5).verifyComplete();
    }

    @Test
    public void testQueryForShort() {
        final String propName = "count";
        final Document doc = new Document(propName, (short) 100);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForShort(propName, ID_FILTER)).expectNext((short) 100).verifyComplete();
    }

    @Test
    public void testQueryForInt() {
        final String propName = "age";
        final Document doc = new Document(propName, 25);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForInt(propName, ID_FILTER)).expectNext(25).verifyComplete();
    }

    @Test
    public void testQueryForLong() {
        final String propName = "timestamp";
        final Document doc = new Document(propName, 1234567890L);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForLong(propName, ID_FILTER)).expectNext(1234567890L).verifyComplete();
    }

    @Test
    public void testQueryForFloat() {
        final String propName = "score";
        final Document doc = new Document(propName, 98.5f);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForFloat(propName, ID_FILTER)).expectNext(98.5f).verifyComplete();
    }

    @Test
    public void testQueryForDouble() {
        final String propName = "price";
        final Document doc = new Document(propName, 19.99);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForDouble(propName, ID_FILTER)).expectNext(19.99).verifyComplete();
    }

    @Test
    public void testQueryForString() {
        final String propName = "name";
        final Document doc = new Document(propName, "John Doe");

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForString(propName, ID_FILTER)).expectNext("John Doe").verifyComplete();
    }

    @Test
    public void testQueryForDate() {
        final String propName = "createdAt";
        final Date date = new Date();
        final Document doc = new Document(propName, date);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForDate(propName, ID_FILTER)).expectNext(date).verifyComplete();
    }

    @Test
    public void testQueryForDateWithRowType() {
        final String propName = "timestamp";
        final Date date = new Date();
        final Document doc = new Document(propName, date);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForDate(propName, ID_FILTER, Date.class)).expectNext(date).verifyComplete();
    }

    // queryForSingleValue

    @Test
    public void testQueryForSingleValue() {
        final String propName = "value";
        final Document doc = new Document(propName, 42);

        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, doc);

        StepVerifier.create(executor.queryForSingleValue(propName, ID_FILTER, Integer.class)).expectNext(42).verifyComplete();
    }

    @Test
    public void testQueryForSingleValueWithEmptyDocument() {
        final Bson filter = new Document("id", 999);
        stubSingleValueFind(filter);
        stubEmits(mockFindPublisher, new Document());

        StepVerifier.create(executor.queryForSingleValue("value", filter, String.class)).verifyComplete();
    }

    @Test
    public void testQueryForSingleValueWithFoundDocumentButNullPropertyCompletesEmpty() {
        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, new Document("otherField", "value"));

        StepVerifier.create(executor.queryForSingleValue("name", ID_FILTER, String.class)).verifyComplete();
    }

    @Test
    public void testQueryForSingleValueMissingFieldWrapperVsPrimitive() {
        stubSingleValueFind(ID_FILTER);
        stubEmits(mockFindPublisher, new Document("_id", new ObjectId()));

        StepVerifier.create(executor.queryForSingleValue("age", ID_FILTER, Integer.class)).verifyComplete();
        StepVerifier.create(executor.queryForSingleValue("age", ID_FILTER, int.class)).expectNext(0).verifyComplete();
    }

    @Test
    public void testQueryForSingleValueHolderValueTypeEmitsEmptyHolderForMissingOrNullField() {
        for (final Document row : List.of(new Document("_id", 1), new Document("_id", 1).append("x", null))) {
            final MongoCollectionExecutor exec = executorReturning(row);
            final MongoCollectionMapper<Document> mapper = new MongoCollectionMapper<>(exec, Document.class);

            assertEquals(Optional.empty(), exec.queryForSingleValue("x", EMPTY_FILTER, Optional.class).block(TIMEOUT));
            assertEquals(com.landawn.abacus.util.u.Optional.empty(),
                    exec.queryForSingleValue("x", EMPTY_FILTER, com.landawn.abacus.util.u.Optional.class).block(TIMEOUT));
            assertEquals(OptionalInt.empty(), exec.queryForSingleValue("x", EMPTY_FILTER, OptionalInt.class).block(TIMEOUT));
            assertEquals(Nullable.empty(), exec.queryForSingleValue("x", EMPTY_FILTER, Nullable.class).block(TIMEOUT));
            assertNull(exec.queryForSingleValue("x", EMPTY_FILTER, Holder.class).block(TIMEOUT).value());

            assertEquals(Optional.empty(), mapper.queryForSingleValue("x", EMPTY_FILTER, Optional.class).block(TIMEOUT));
            assertEquals(Nullable.empty(), mapper.queryForSingleValue("x", EMPTY_FILTER, Nullable.class).block(TIMEOUT));

            assertNull(exec.queryForSingleValue("x", EMPTY_FILTER, Integer.class).block(TIMEOUT));
            assertEquals(0, exec.queryForSingleValue("x", EMPTY_FILTER, int.class).block(TIMEOUT));
        }

        assertNull(executorReturning(List.of()).queryForSingleValue("x", EMPTY_FILTER, Optional.class).block(TIMEOUT));
    }

    @Test
    public void testQueryForSingleValueWithNullValueTypeThrowsIAESynchronously() {
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue("prop", ID_FILTER, null));

        verify(mockCollection, never()).find(any(Bson.class));
    }

    @Test
    public void testBinaryScalarQueriesPreserveReadablePayloads() {
        final byte[] bytes = { 1, 2, 3 };
        final ByteBuffer expected = ByteBuffer.wrap(bytes);
        stubSingleValueFind(EMPTY_FILTER);

        for (final Object value : new Object[] { bytes, new Binary(bytes) }) {
            stubEmits(mockFindPublisher, new Document("value", value));

            StepVerifier.create(executor.queryForSingleValue("value", EMPTY_FILTER, ByteBuffer.class)).expectNext(expected).verifyComplete();
            StepVerifier.create(executor.findFirst(Arrays.asList("value"), EMPTY_FILTER, ByteBuffer.class)).expectNext(expected).verifyComplete();
            StepVerifier.create(executor.list(Arrays.asList("value"), EMPTY_FILTER, ByteBuffer.class)).expectNext(expected).verifyComplete();
        }
    }

    @Test
    public void testScalarQueryNumericOverflowIsDeferredUntilSubscription() {
        stubSingleValueFind(EMPTY_FILTER);
        stubEmits(mockFindPublisher, new Document("value", Long.MAX_VALUE));

        final Mono<Integer> result = executor.queryForInt("value", EMPTY_FILTER);
        StepVerifier.create(result).expectError(ArithmeticException.class).verify();
        StepVerifier.create(executor.queryForSingleValue("value", EMPTY_FILTER, Integer.class)).expectError(ArithmeticException.class).verify();
        StepVerifier.create(executor.findFirst(Arrays.asList("value"), EMPTY_FILTER, Integer.class)).expectError(ArithmeticException.class).verify();
        StepVerifier.create(executor.list(Arrays.asList("value"), EMPTY_FILTER, Integer.class)).expectError(ArithmeticException.class).verify();
    }

    @Test
    public void testQueryForSingleValueParsesBracketedTextIntoTextArrays() {
        stubSingleValueFind(ID_FILTER);

        final Object[][] cases = { { "[a, b]", String[].class, new String[] { "a", "b" } }, { "[]", String[].class, new String[0] },
                { "[x", String[].class, new String[] { "[x" } }, { "[\"a\", \"b, c\"]", Object[].class, new Object[] { "a", "b, c" } },
                { "plain", Object[].class, new Object[] { "plain" } } };
        final List<Executable> checks = new ArrayList<>();

        for (final Object[] c : cases) {
            stubEmits(mockFindPublisher, new Document("id", 1).append("value", c[0]));
            final Object actual = executor.queryForSingleValue("value", ID_FILTER, (Class<?>) c[1]).block();
            checks.add(() -> assertArrayEquals((Object[]) c[2], (Object[]) actual, String.valueOf(c[0])));
            checks.add(() -> assertEquals(c[1], actual.getClass(), String.valueOf(c[0])));
        }

        assertAll(checks);
    }

    @Test
    public void testQueryForSingleValueDottedPathReadsNestedValueAndSignalsClassCastThroughArray() {
        stubSingleValueFind(ID_FILTER);

        stubEmits(mockFindPublisher, new Document("_id", 1).append("address", new Document("city", "Paris")));
        StepVerifier.create(executor.queryForSingleValue("address.city", ID_FILTER, String.class)).expectNext("Paris").verifyComplete();

        stubEmits(mockFindPublisher, new Document("_id", 1).append("address", Arrays.asList(new Document("city", "Paris"))));
        final Mono<String> throughArray = executor.queryForSingleValue("address.city", ID_FILTER, String.class);
        StepVerifier.create(throughArray).expectError(ClassCastException.class).verify();
    }

    @Test
    public void testQueryForSingleValueReadsEmbeddedDocumentAsBean() {
        final MongoCollectionExecutor exec = executorReturning(new Document("_id", new ObjectId()).append("inner", innerDocument()));

        assertAll(() -> assertInner("queryForSingleValue", exec.queryForSingleValue("inner", KEY_FILTER, Inner.class).block(TIMEOUT)),
                () -> assertInner("reference: the same document read as a row", MongoDB.readRow(innerDocument(), Inner.class)));
    }

    @Test
    public void testQueryForSingleValueConvertsTypedContainerElementsOfEmbeddedBean() {
        final Document inner = innerDocument();
        inner.remove("data");

        final Inner single = executorReturning(new Document("_id", 1).append("inner", inner)).queryForSingleValue("inner", KEY_FILTER, Inner.class)
                .block(TIMEOUT);

        assertAll(() -> assertEquals(Long.class, ((List<?>) single.getNums()).get(0).getClass()),
                () -> assertEquals(Long.class, ((List<?>) single.getChild().getVals()).get(0).getClass()),
                () -> assertEquals(LocalDate.of(2024, 3, 5), single.getDay()), () -> assertNull(single.getData()));
    }

    @Test
    public void testQueryForSingleValueReadsDottedEmbeddedDocumentAsBean() {
        final MongoCollectionExecutor exec = executorReturning(new Document("_id", 1).append("outer", new Document("inner", innerDocument())));

        assertInner("dotted path", exec.queryForSingleValue("outer.inner", KEY_FILTER, Inner.class).block(TIMEOUT));
    }

    @Test
    public void testQueryForSingleValueReadsArrayOfEmbeddedDocumentsAsBeanArray() {
        final MongoCollectionExecutor exec = executorReturning(new Document("_id", 1).append("inners", Arrays.asList(innerDocument(), innerDocument())));

        final Inner[] inners = exec.queryForSingleValue("inners", KEY_FILTER, Inner[].class).block(TIMEOUT);

        assertAll(() -> assertEquals(2, inners.length), () -> assertInner("element 0", inners[0]), () -> assertInner("element 1", inners[1]));
    }

    @Test
    public void testQueryForSingleValueEmbeddedBeanIdMapping() {
        final ObjectId embeddedId = new ObjectId();
        final MongoCollectionExecutor exec = executorReturning(
                new Document("_id", 1).append("own", new Document("_id", embeddedId).append("id", "own-id").append("name", "a"))
                        .append("implicit", new Document("_id", embeddedId).append("name", "b")));

        final IdBean own = exec.queryForSingleValue("own", KEY_FILTER, IdBean.class).block(TIMEOUT);
        final IdBean implicit = exec.queryForSingleValue("implicit", KEY_FILTER, IdBean.class).block(TIMEOUT);

        assertAll(() -> assertEquals("own-id", own.getId()), () -> assertEquals("a", own.getName()),
                () -> assertEquals(embeddedId.toHexString(), implicit.getId()), () -> assertEquals("b", implicit.getName()));
    }

    @Test
    public void testQueryForSingleValueNonBeanTargetsKeepConvertBsonValueRules() {
        final Document inner = new Document("a", 1);
        final MongoCollectionExecutor exec = executorReturning(
                new Document("_id", 1).append("inner", inner).append("code", new Document("code", "x")).append("missing", null));

        assertAll(() -> assertSame(inner, exec.queryForSingleValue("inner", KEY_FILTER, Map.class).block(TIMEOUT)),
                () -> assertSame(inner, exec.queryForSingleValue("inner", KEY_FILTER, Document.class).block(TIMEOUT)),
                () -> assertEquals(Map.of("a", 1), exec.queryForSingleValue("inner", KEY_FILTER, EntityMap.class).block(TIMEOUT)),
                () -> assertTrue(exec.queryForSingleValue("inner", KEY_FILTER, EntityMap.class).block(TIMEOUT) instanceof EntityMap),
                () -> assertEquals(new Code("x"), exec.queryForSingleValue("code", KEY_FILTER, Code.class).block(TIMEOUT)),
                () -> assertEquals("{\"a\": 1}", exec.queryForSingleValue("inner", KEY_FILTER, String.class).block(TIMEOUT)),
                () -> assertNull(exec.queryForSingleValue("missing", KEY_FILTER, Inner.class).block(TIMEOUT)),
                () -> assertNull(exec.queryForSingleValue("absent", KEY_FILTER, Inner.class).block(TIMEOUT)));
    }

    // Scalar projection path & scalar/primitive grouping

    @Test
    public void testPreparedDottedPathKeepsValuesAndSkipsMissingOrNullFields() {
        when(mockCollection.find(any(Bson.class))).thenReturn(mockFindPublisher);
        when(mockFindPublisher.projection(any())).thenReturn(mockFindPublisher);
        stubEmits(mockFindPublisher, new Document("address", new Document("city", "Paris")), new Document("address", new Document("city", null)),
                new Document("_id", 3), new Document("address", new Document("city", "Rome")));

        StepVerifier.create(executor.list(List.of("address.city"), new Document(), String.class)).expectNext("Paris", "Rome").verifyComplete();
    }

    @Test
    public void testSingletonAndRepeatedDottedFieldsEmitScalarGroupKeys() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            pipelines.add(invocation.getArgument(0));
            return mockAggregatePublisher;
        });
        doAnswer(invocation -> {
            final List<? extends Bson> pipeline = pipelines.get(pipelines.size() - 1);
            final Document projection = ((Document) pipeline.get(1)).get("$project", Document.class);
            final Document row = projection.containsKey("n.m") ? new Document("n", new Document("m", 7)) : new Document("_id", 7);
            Flux.just(row).subscribe(invocation.<Subscriber<? super Document>> getArgument(0));
            return null;
        }).when(mockAggregatePublisher).subscribe(any());

        StepVerifier.create(executor.groupBy(List.of("n.m"), Integer.class)).expectNext(7).verifyComplete();
        StepVerifier.create(executor.groupBy(Arrays.asList("n.m", "n.m"), Integer.class)).expectNext(7).verifyComplete();

        assertEquals(2, pipelines.size());
        for (final List<? extends Bson> pipeline : pipelines) {
            assertEquals(
                    new Document("$group", new Document("_id", new Document("n", new Document("m", new Document("$ifNull", Arrays.asList("$n.m", null)))))),
                    pipeline.get(0));
            assertEquals(new Document("$project", new Document("_id", "$_id.n.m")), pipeline.get(1));
        }
    }

    @Test
    public void testNullGroupsSkipPrimitivesWithoutChangingWrappersOrRealDefaultValues() {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        final List<Object> keys = Arrays.asList(null, null, null, null, null, null, null, 0, false, 0, false, 0, false);

        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            final Object key = keys.get(pipelines.size());
            pipelines.add(pipeline);

            if (NullGroupKeyStages.passesMatchStages(groupRow(pipeline, key), pipeline)) {
                stubEmits(mockAggregatePublisher, resultRow(pipeline, key));
            } else {
                stubEmits(mockAggregatePublisher);
            }

            return mockAggregatePublisher;
        });

        StepVerifier.create(executor.groupBy("age", int.class)).verifyComplete();
        StepVerifier.create(executor.groupBy("active", boolean.class)).verifyComplete();
        StepVerifier.create(executor.groupBy(List.of("n"), int.class)).verifyComplete();
        StepVerifier.create(executor.groupBy(Arrays.asList("n", "n"), boolean.class)).verifyComplete();
        StepVerifier.create(executor.groupBy(List.of("n.m"), int.class)).verifyComplete();
        StepVerifier.create(executor.groupBy(Arrays.asList("n.m", "n.m"), boolean.class)).verifyComplete();
        StepVerifier.create(executor.groupBy("age", Integer.class)).verifyComplete();
        StepVerifier.create(executor.groupBy("age", int.class)).expectNext(0).verifyComplete();
        StepVerifier.create(executor.groupBy("active", boolean.class)).expectNext(false).verifyComplete();
        StepVerifier.create(executor.groupBy(List.of("n"), int.class)).expectNext(0).verifyComplete();
        StepVerifier.create(executor.groupBy(Arrays.asList("n", "n"), boolean.class)).expectNext(false).verifyComplete();
        StepVerifier.create(executor.groupBy(List.of("n.m"), int.class)).expectNext(0).verifyComplete();
        StepVerifier.create(executor.groupBy(Arrays.asList("n.m", "n.m"), boolean.class)).expectNext(false).verifyComplete();

        final Document ageGroup = new Document("$group", new Document("_id", "$age"));
        final Document activeGroup = new Document("$group", new Document("_id", "$active"));
        final Document collectionGroup = new Document("$group", new Document("_id", new Document("n", ifNull("$n"))));
        final Document collectionProjection = new Document("$project", new Document("_id", 0).append("n", "$_id.n"));
        final Document dottedGroup = new Document("$group", new Document("_id", new Document("n", new Document("m", ifNull("$n.m")))));
        final Document dottedProjection = new Document("$project", new Document("_id", "$_id.n.m"));
        final Document idMatch = NullGroupKeyStages.nonNullKeyMatch("_id");
        final Document collectionMatch = NullGroupKeyStages.nonNullKeyMatch("_id.n");
        final Document dottedMatch = NullGroupKeyStages.nonNullKeyMatch("_id.n.m");

        assertEquals(13, pipelines.size());
        assertEquals(List.of(ageGroup, idMatch), pipelines.get(0));
        assertEquals(List.of(activeGroup, idMatch), pipelines.get(1));
        assertEquals(List.of(collectionGroup, collectionMatch, collectionProjection), pipelines.get(2));
        assertEquals(List.of(collectionGroup, collectionMatch, collectionProjection), pipelines.get(3));
        assertEquals(List.of(dottedGroup, dottedMatch, dottedProjection), pipelines.get(4));
        assertEquals(List.of(dottedGroup, dottedMatch, dottedProjection), pipelines.get(5));
        assertEquals(List.of(ageGroup), pipelines.get(6));
        assertEquals(List.of(ageGroup, idMatch), pipelines.get(7));
        assertEquals(List.of(activeGroup, idMatch), pipelines.get(8));
        assertEquals(List.of(collectionGroup, collectionMatch, collectionProjection), pipelines.get(9));
        assertEquals(List.of(collectionGroup, collectionMatch, collectionProjection), pipelines.get(10));
        assertEquals(List.of(dottedGroup, dottedMatch, dottedProjection), pipelines.get(11));
        assertEquals(List.of(dottedGroup, dottedMatch, dottedProjection), pipelines.get(12));
    }

    // Helpers & fixture types

    private static Document innerDocument() {
        return new Document("nums", Arrays.asList(1, 2)).append("day", UTC_MIDNIGHT)
                .append("data", new Binary(new byte[] { 1, 2 }))
                .append("child", new Document("vals", Arrays.asList(3, 4)));
    }

    private static void assertInner(final String label, final Inner inner) {
        assertAll(label, () -> assertEquals(Arrays.asList(1L, 2L), inner.getNums()),
                () -> assertEquals(Long.class, ((List<?>) inner.getNums()).get(0).getClass()), () -> assertEquals(LocalDate.of(2024, 3, 5), inner.getDay()),
                () -> assertArrayEquals(new byte[] { 1, 2 }, inner.getData()), () -> assertEquals(Arrays.asList(3L, 4L), inner.getChild().getVals()));
    }

    private static Document groupRow(final List<? extends Bson> pipeline, final Object key) {
        final Object id = ((Document) pipeline.get(0)).get("$group", Document.class).get("_id");
        return new Document("_id", id instanceof Document ? keyDocument((Document) id, key) : key);
    }

    private static Document keyDocument(final Document shape, final Object key) {
        final Document result = new Document();

        for (final Map.Entry<String, Object> entry : shape.entrySet()) {
            result.append(entry.getKey(),
                    entry.getValue() instanceof Document && !((Document) entry.getValue()).containsKey("$ifNull")
                            ? keyDocument((Document) entry.getValue(), key)
                            : key);
        }

        return result;
    }

    private static Document ifNull(final String fieldPath) {
        return new Document("$ifNull", Arrays.asList(fieldPath, null));
    }

    private static Document resultRow(final List<? extends Bson> pipeline, final Object key) {
        for (final Bson stage : pipeline) {
            final Document projection = ((Document) stage).get("$project", Document.class);

            if (projection != null) {
                if (projection.size() == 1 && projection.get("_id") instanceof String) {
                    return new Document("_id", key);
                }

                for (final String fieldName : projection.keySet()) {
                    if (!"_id".equals(fieldName)) {
                        return new Document(fieldName, key);
                    }
                }
            }
        }

        return new Document("_id", key);
    }

    public static class Child {
        private List<Long> vals;

        public List<Long> getVals() {
            return vals;
        }

        public void setVals(final List<Long> vals) {
            this.vals = vals;
        }
    }

    public static class Inner {
        private List<Long> nums;
        private LocalDate day;
        private byte[] data;
        private Child child;

        public List<Long> getNums() {
            return nums;
        }

        public void setNums(final List<Long> nums) {
            this.nums = nums;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }

        public Child getChild() {
            return child;
        }

        public void setChild(final Child child) {
            this.child = child;
        }
    }

    public static class IdBean {
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    public static class EntityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }
}
