package com.landawn.abacus.da.aws.dynamodb;

import static com.landawn.abacus.da.aws.dynamodb.DynamoDBTypedMappingRegressionTest.forEachSdk;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedSet;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.ImmutableCollection;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

public class DynamoDBInheritedContainerTest {
    private static final BigDecimal AMOUNT = new BigDecimal("9007199254740993.12345678901234567890");

    @Test
    void nativeAndSerializedAttributesRetainInheritedBoundsInEveryBeanContext() {
        final Map<String, Object> values = Map.of("amounts", List.of(AMOUNT), "labels", Map.of("7", "first"), "totals", Map.of("3", AMOUNT));

        forEachSdk(sdk -> {
            final Values direct = sdk.read(values, Values.class);
            assertValues(direct);

            final Envelope nested = sdk.read(Map.of("child", values, "children", List.of(values)), Envelope.class);
            assertValues(nested.child());
            assertValues(nested.children().getFirst());

            assertValues(sdk.roundTrip(direct, Values.class));
            assertValues(sdk.roundTrip(nested, Envelope.class).child());
        });
    }

    private static void assertValues(final Values result) {
        assertEquals(List.of(AMOUNT), result.amounts());
        assertEquals(Map.of(7L, "first"), result.labels());
        assertEquals(Map.of(3L, AMOUNT), result.totals());
    }

    public static final class Batches extends ArrayList<Iterable<Number>> {
        private static final long serialVersionUID = 1L;
    }

    public record Totals(Iterable<Number> all, List<Iterable<Number>> groups, Map<String, Iterable<Number>> indexed, Optional<Iterable<Number>> wrapped,
            Batches batches) {
    }

    public record TotalsEnvelope(Totals child, List<Totals> children) {
    }

    @Test
    void iterableArgumentsAreConvertedAtEachNativeContainerDepth() {
        final List<Number> values = List.of(AMOUNT, 4);
        final Batches batches = new Batches();
        batches.add(values);
        final Totals expected = new Totals(values, List.of(values), Map.of("a", values), Optional.of(values), batches);
        final Map<String, Object> fields = Map.of("all", values, "groups", List.of(values), "indexed", Map.of("a", values), "wrapped", values, "batches",
                List.of(values));
        forEachSdk(sdk -> {
            assertEquals(expected, sdk.read(fields, Totals.class));
            final TotalsEnvelope envelope = sdk.read(Map.of("child", fields, "children", List.of(fields)), TotalsEnvelope.class);
            assertEquals(expected, envelope.child());
            assertEquals(List.of(expected), envelope.children());
            assertEquals(expected, sdk.roundTrip(expected, Totals.class));
        });
    }

    @Test
    void dottedAttributesShareAnInheritedElementAndReindexAnExistingSetMember() {
        forEachSdk(sdk -> {
            final Group group = sdk.read(Map.of("branches.name", "East", "branches.id", 41, "members.name", "West"), Group.class);
            assertMember(group.branches, "East", 41L);
            assertMember(group.members, "West", 7L);
            assertTrue(group.members.contains(group.members.getFirst()), "the renamed member must still be reachable by its new hash");
        });
    }

    @Test
    void dottedAttributesPopulateSequencedAndImmutableCollections() {
        final Map<String, Object> fields = Map.of("all.name", "East", "all.id", 41, "unique.name", "West", "unique.id", 42, "snapshot.name", "South",
                "snapshot.id", 43);
        forEachSdk(sdk -> {
            final Directory result = sdk.read(fields, Directory.class);
            assertMember(result.all(), "East", 41L);
            assertMember(result.unique(), "West", 42L);
            assertMember(result.snapshot(), "South", 43L);
        });
    }

    private static void assertMember(final Collection<Member> members, final String name, final long id) {
        assertEquals(1, members.size());
        final Member member = members.iterator().next();
        assertEquals(name, member.name);
        assertEquals(id, member.id);
    }

    @Test
    void dottedAttributesReplaceAnEmptyImmutableCollectionOnAWritableBean() {
        forEachSdk(sdk -> {
            final Group group = sdk.read(Map.of("snapshot.name", "South", "snapshot.id", 43), Group.class);
            assertMember(group.snapshot, "South", 43L);
        });
    }

    @Test
    void fixedAndReorderedBinaryTypesReadOnlyTheRemainingBytes() {
        final ByteBuffer source = ByteBuffer.wrap(new byte[] { 0, 11, 22, 0 }, 1, 2).asReadOnlyBuffer();
        final Map<String, Object> values = Map.of("chunks", List.of(source), "buffers", Map.of("1", source));

        forEachSdk(sdk -> {
            final Binary result = sdk.read(values, Binary.class);
            assertBinary(result);
            assertBinary(sdk.read(Map.of("child", values), BinaryEnvelope.class).child());
            assertBinary(sdk.read(Map.of("chunks", source, "buffers", Map.of("1", source)), Binary.class));
            assertEquals(1, source.position());
        });
    }

    private static void assertBinary(final Binary result) {
        assertArrayEquals(new byte[] { 11, 22 }, result.chunks().getFirst());
        assertEquals(ByteBuffer.wrap(new byte[] { 11, 22 }), result.buffers().get(1L));
    }

    @Test
    void distinctKeysThatCoerceToOneLongAreRejected() {
        final Map<String, Object> nativeMap = Map.of("labels", Map.of("01", "first", "1", "second"));
        forEachSdk(sdk -> {
            assertThrows(IllegalArgumentException.class, () -> sdk.read(nativeMap, Values.class));
            assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("child", nativeMap), Envelope.class));
            assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("labels", "{\"01\":\"first\",\"1\":\"second\"}"), Values.class));
        });
    }

    @Test
    void recursiveListTerminatesOnNestedEmptyValuesAndRejectsImpossibleSingletons() {
        forEachSdk(sdk -> {
            final Recursive nativeValues = sdk.read(Map.of("values", List.of(List.of())), Recursive.class);
            assertInstanceOf(Nodes.class, nativeValues.values().getFirst());
            assertInstanceOf(Nodes.class, sdk.read(Map.of("values", "[[]]"), Recursive.class).values().getFirst());

            // Treating the map as a singleton list forever cannot produce an element of this recursive type.
            assertThrows(IllegalArgumentException.class, () -> sdk.read(Map.of("values", Map.of("unexpected", "shape")), Recursive.class));
        });
    }

    @Test
    void singletonConversionCanDescendThroughFiniteRepetitionsOfTheSameCollectionClass() {
        forEachSdk(sdk -> {
            final Repeated result = sdk.read(Map.of("values", Map.of("id", 42, "name", "East")), Repeated.class);
            final Wrapped<Member> first = result.values().getFirst().orElseThrow();
            assertEquals(1, result.values().size());
            assertMember(List.of(first.getFirst().orElseThrow()), "East", 42L);
        });
    }

    @Test
    void repeatedGenericMapClassesStillReachTheirSdkLeafType() {
        final LegacyValues legacy = new LegacyValues(new Reversed<>());
        final AttributeValue binary = new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, 2 }));
        legacy.attributes().computeIfAbsent("group", key -> new Reversed<>()).put("reading", binary);
        assertEquals(legacy, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(legacy), LegacyValues.class));

        final SdkValues sdk = new SdkValues(new Reversed<>(), new Reversed<>());
        final var number = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("1.00");
        sdk.attributes().computeIfAbsent("group", key -> new Reversed<>()).put("reading", number);
        sdk.binaries().computeIfAbsent("group", key -> new Reversed<>()).put("reading", SdkBytes.fromByteArray(new byte[] { 1, 2 }));
        final var item = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(sdk);
        assertEquals(sdk, com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(item, SdkValues.class));
    }

    public static class Groups<T> extends ArrayList<Reversed<T, String>> {
        private static final long serialVersionUID = 1L;
    }

    public static class LegacyReadings extends ArrayList<Reversed<AttributeValue, String>> {
        private static final long serialVersionUID = 1L;
    }

    public record LegacyGroups(Reversed<LegacyReadings, String> values) {
    }

    public record SdkGroups(Reversed<Groups<software.amazon.awssdk.services.dynamodb.model.AttributeValue>, String> values,
            Reversed<Groups<SdkBytes>, String> bytes) {
    }

    private static <T> Reversed<Groups<T>, String> grouped(final T value) {
        final Reversed<Groups<T>, String> result = new Reversed<>();
        final Reversed<T, String> reading = new Reversed<>();
        reading.put("reading", value);
        result.computeIfAbsent("group", key -> new Groups<>()).add(reading);
        return result;
    }

    @Test
    void inheritedListElementsCanIntroduceTheSameMapClassAgain() {
        final LegacyGroups legacy = new LegacyGroups(new Reversed<>());
        final Reversed<AttributeValue, String> reading = new Reversed<>();
        reading.put("reading", new AttributeValue().withB(ByteBuffer.wrap(new byte[] { 1, 2 })));
        legacy.values().computeIfAbsent("group", key -> new LegacyReadings()).add(reading);
        assertEquals(legacy, DynamoDBExecutor.toEntity(DynamoDBExecutor.toItem(legacy), LegacyGroups.class));

        final var number = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN("1.00");
        final SdkGroups sdk = new SdkGroups(grouped(number), grouped(SdkBytes.fromByteArray(new byte[] { 1, 2 })));
        final var item = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toItem(sdk);
        final var result = com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toEntity(item, SdkGroups.class);
        assertEquals("1.00", result.values().get("group").getFirst().get("reading").n());
        assertEquals(sdk, result);
    }

    public static class Expanding<T> extends ArrayList<Expanding<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    void recursiveAndExpandingContainersHaveNoStoredScalarType() {
        assertEquals(Object.class, DynamoDBExecutorBase.storedElementClass(Type.of(Nodes.class)));
        assertEquals(Object.class, DynamoDBExecutorBase.storedElementClass(Type.of(Expanding.class)));
    }

    @Test
    void aSingleBlobInATypedArrayRowSuppliesOneWholeBinaryElement() {
        final byte[] bytes = { 0, 11, 22, 0 };
        final ByteBuffer source = ByteBuffer.wrap(bytes, 1, 2).asReadOnlyBuffer();
        final QueryResult query = new QueryResult().withItems(List.of(Map.of("data", new AttributeValue().withB(source))));
        final var blob = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromB(SdkBytes.fromByteBuffer(source));
        final QueryResponse response = QueryResponse.builder().items(List.of(Map.of("data", blob))).build();
        for (final Chunks actual : List.of(DynamoDBExecutor.toList(query, Chunks[].class).getFirst()[0],
                com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(response, Chunks[].class).getFirst()[0])) {
            assertEquals(1, actual.size());
            assertArrayEquals(new byte[] { 11, 22 }, actual.getFirst());
        }
        assertEquals(1, source.position());
        assertEquals(3, source.limit());
    }

    @Test
    void typedArrayRowsDecodeTheirFixedContainerComponent() {
        final AttributeValue value = new AttributeValue().withNS(AMOUNT.toString());
        final var v2 = software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromNs(List.of(AMOUNT.toString()));

        final QueryResult query = new QueryResult().withItems(List.of(Map.of("amounts", value)));
        final QueryResponse response = QueryResponse.builder().items(List.of(Map.of("amounts", v2))).build();
        assertEquals(List.of(AMOUNT), DynamoDBExecutor.toList(query, Amounts[].class).getFirst()[0]);
        assertEquals(List.of(AMOUNT), com.landawn.abacus.da.aws.dynamodb.v2.DynamoDBExecutor.toList(response, Amounts[].class).getFirst()[0]);
    }

    public record Values(Amounts amounts, Labels labels, Reversed<Number, Long> totals) {
    }

    public record Directory(SequencedCollection<Member> all, SequencedSet<Member> unique, ImmutableCollection<Member> snapshot) {
    }

    @Entity
    public static class Group {
        public Branches branches;
        public Members members = new Members();
        public ImmutableCollection<Member> snapshot = ImmutableCollection.wrap(List.of());

        public Group() {
            final Member original = new Member();
            original.name = "North";
            original.id = 7L;
            members.add(original);
        }
    }

    public static class Branches extends ArrayList<Member> {
        private static final long serialVersionUID = 1L;
    }

    public static class Members extends LinkedHashSet<Member> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class Member {
        public String name;
        public Long id;

        @Override
        public int hashCode() {
            return Objects.hashCode(name);
        }

        @Override
        public boolean equals(final Object other) {
            return other instanceof Member member && Objects.equals(name, member.name);
        }
    }

    public record Envelope(Values child, List<Values> children) {
    }

    public record Binary(Chunks chunks, Reversed<ByteBuffer, Long> buffers) {
    }

    public record BinaryEnvelope(Binary child) {
    }

    public record Recursive(Nodes values) {
    }

    public record Repeated(Wrapped<Wrapped<Member>> values) {
    }

    public record LegacyValues(Reversed<Reversed<AttributeValue, String>, String> attributes) {
    }

    public record SdkValues(Reversed<Reversed<software.amazon.awssdk.services.dynamodb.model.AttributeValue, String>, String> attributes,
            Reversed<Reversed<SdkBytes, String>, String> binaries) {
    }

    public static class Wrapped<T> extends ArrayList<Optional<T>> {
        private static final long serialVersionUID = 1L;
    }

    public static class Amounts extends ArrayList<Number> {
        private static final long serialVersionUID = 1L;
    }

    public static class Labels extends LinkedHashMap<Long, String> {
        private static final long serialVersionUID = 1L;
    }

    public static class Reversed<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class Chunks extends ArrayList<byte[]> {
        private static final long serialVersionUID = 1L;
    }

    public static class Nodes extends ArrayList<Nodes> {
        private static final long serialVersionUID = 1L;
    }
}
