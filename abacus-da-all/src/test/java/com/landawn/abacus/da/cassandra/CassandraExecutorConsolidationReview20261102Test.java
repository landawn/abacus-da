package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.IntFunction;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableMap;

/**
 * Shared row and UDT mapping contracts for both Cassandra drivers.
 */
class CassandraExecutorConsolidationReview20261102Test {

    // An unordered collection need not return its elements in the same order on a second traversal.
    private static final class AlternatingSet<T> extends AbstractSet<T> {
        private final List<T> elements;
        private int iterations;

        AlternatingSet(final T first, final T second) {
            elements = List.of(first, second);
        }

        @Override
        public Iterator<T> iterator() {
            return (iterations++ % 2 == 0 ? elements : elements.reversed()).iterator();
        }

        @Override
        public int size() {
            return elements.size();
        }
    }

    private static final class AlternatingMap extends AbstractMap<Object, String> {
        private final Set<Entry<Object, String>> entries = new AlternatingSet<>(Map.entry(1L, "a"), Map.entry("2", "b"));

        @Override
        public Set<Entry<Object, String>> entrySet() {
            return entries;
        }
    }

    public record Converted(Set<Long> ids, Map<Long, String> labels) {
    }

    @Test
    void anUnorderedContainerCannotReplaceAnAlreadyConvertedPrefix() {
        final String[] names = { "ids", "labels" };
        final Converted expected = new Converted(Set.of(1L, 2L), Map.of(1L, "a", 2L, "b"));
        assertEquals(expected, CassandraExecutor.toEntity(v4Row(names, new AlternatingSet<>(1L, "2"), new AlternatingMap()), Converted.class));
        assertEquals(expected, com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(names, new AlternatingSet<>(1L, "2"), new AlternatingMap()),
                Converted.class));
    }

    public record Renamed(@Column(name = "other") Long id, @Column(name = "id") String label, String note) {
    }

    public record Swapped(@Column(name = "label") Long id, @Column(name = "id") String label, String note) {
    }

    public record CaseSensitive(@Column(name = "UPC") Long code, @Column(name = "upc") String label) {
    }

    public record Quoted(@Column(name = "\"UPC\"") Long code, @Column(name = "upc") String label, @Column(name = "\"odd\"\"name\"") String note) {
    }

    public record QuotedSibling(@Column(name = "\"firstName\"") String code, String firstName) {
    }

    public record TypedSibling(@Column(name = "\"firstName\"") Long code, String firstName) {
    }

    public record FoldedName(@Column(name = "FIRST_NAME") String firstName, String first_name) {
    }

    public record QuotedName(@Column(name = "\"first_name\"") String firstName, String first_name) {
    }

    public record FoldedNumber(@Column(name = "FIRST_NAME") Long id, String first_name) {
    }

    public record QuotedAcronym(@Column(name = "\"userId\"") String userID, String userId) {
    }

    public record SnakeAndCamel(String user_id, String userId) {
    }

    public record CamelAndUpper(String userId, String USERID) {
    }

    public record UpperAndCamel(String USERID, String userId) {
    }

    @Test
    void physicalSpellingsAreIndependentOfTheOrderOfSimilarProperties() throws ReflectiveOperationException {
        assertFieldOrder(SnakeAndCamel.class, new SnakeAndCamel("key", "display"), "user_id", "userid");
        assertFieldOrder(CamelAndUpper.class, new CamelAndUpper("key", "display"), "user_id", "userid");
        assertFieldOrder(UpperAndCamel.class, new UpperAndCamel("key", "display"), "userid", "user_id");
        final var first = new CamelAndUpper("one", "two");
        final var second = new UpperAndCamel("two", "one");
        final String[] columns = { "userid", "user_id" };
        for (final var row : mapBothDrivers(CamelAndUpper.class, columns, "two", "one")) {
            assertEquals(first, row);
        }
        for (final var row : mapBothDrivers(UpperAndCamel.class, columns, "two", "one")) {
            assertEquals(second, row);
        }
        for (final Object source : List.of(first, second, new SnakeAndCamel("one", "two"))) {
            assertEquals(List.of("two", "one"), List.of(CassandraExecutorBase.namedParameterValues(source, 2, false, i -> columns[i])));
        }
    }

    @Test
    void onlyTheCurrentProjectionCanDisambiguateAnExactJavaName() throws ReflectiveOperationException {
        final var value = new FoldedName("key", "display");
        final List<String> names = List.of("firstname", "first_name");
        final int[] calls = new int[names.size()];
        final IntFunction<String> once = i -> {
            assertEquals(0, calls[i]++);
            return names.get(i);
        };
        assertEquals(List.of("display", "key"), List.of(CassandraExecutorBase.namedParameterValues(value, 2, false, once)));

        // A single active Java property takes precedence over another field's unquoted alias.
        // A previous query or cached UDT binding with both names must not change that choice.
        assertFieldOrder(FoldedName.class, value, "first_name", "firstname");
        final String[] single = { "first_name" };
        for (final var row : mapBothDrivers(FoldedName.class, single, "only")) {
            assertEquals(new FoldedName(null, "only"), row);
        }
        assertEquals("display", CassandraExecutorBase.namedParameterValues(value, 1, false, i -> single[i])[0]);
        for (final var row : mapBothDrivers(QuotedName.class, single, "only")) {
            assertEquals(new QuotedName("only", null), row);
        }
        for (final var row : mapBothDrivers(FoldedName.class, new String[] { "FIRST_NAME", "first_name" }, "key", "display")) {
            assertEquals(value, row);
        }
    }

    public record ChainedName(@Column(name = "first_name") String code, String first_name, @Column(name = "code") String other) {
    }

    public record ChainedQuotes(@Column(name = "FIRST_NAME") String firstName, String first_name, @Column(name = "\"firstName\"") String other,
            @Column(name = "\"FIRST_NAME\"") String uppercase) {
    }

    @Test
    void partialProjectionsRetainTheOnlyAvailableNameOfAShadowedProperty() {
        final var dsl = CqlBuilder.Dsl.PLC;
        assertEquals("SELECT first_name FROM chainedName", dsl.select("code").from(ChainedName.class).build().query());
        assertEquals("SELECT FIRST_NAME FROM chainedQuotes", dsl.select("firstName").from(ChainedQuotes.class).build().query());
        final String[] single = { "first_name" };
        for (final var row : mapBothDrivers(ChainedName.class, single, "id")) {
            assertEquals(new ChainedName("id", null, null), row);
        }

        // Even a case-only alternative label can be occupied by an explicit quoted column.
        final var value = new ChainedQuotes("id", "display", "mixed", "upper");
        for (final var row : mapBothDrivers(ChainedQuotes.class, single, "id")) {
            assertEquals(new ChainedQuotes("id", null, null, null), row);
        }
        for (final var row : mapBothDrivers(ChainedQuotes.class, new String[] { "firstName", "FIRST_NAME", "first_name", "firstname" }, "mixed", "upper", "id",
                "display")) {
            assertEquals(value, row);
        }
        assertEquals("id", CassandraExecutorBase.namedParameterValues(value, 1, false, i -> single[i])[0]);
        assertEquals("display", CassandraExecutorBase.namedParameterValues(value, 1, true, i -> single[i])[0]);
    }

    public record SimilarNames(@Column(name = "given") String firstName, @Column(name = "family") String FirstName) {
    }

    public record ReversedNames(@Column(name = "family") String FirstName, @Column(name = "given") String firstName) {
    }

    public record SimilarFlags(boolean active, boolean isActive) {
    }

    public record ComputedField(String name) {
        public String getDisplayName() {
            return name;
        }
    }

    @Test
    void incompleteRecordMetadataCannotDropOrReplaceAComponent() throws ReflectiveOperationException {
        // The bean library can assign the same accessor to both components despite
        // their distinct annotations. Neither a partial write nor a defaulted read is safe.
        final var value = new SimilarNames("given", "family");
        final var dsl = CqlBuilder.Dsl.PSC;
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> dsl.insert(value).into("items").build());
        assertTrue(failure.getMessage().contains("FirstName"), failure.getMessage());
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(SimilarNames.class).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> dsl.batchInsert(List.of(value)).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> dsl.selectFrom(SimilarNames.class).build());
        assertThrows(IllegalArgumentException.class, () -> dsl.update(SimilarNames.class).build());
        final var update = dsl.update("items").set("start", "ok");
        assertThrows(IllegalArgumentException.class, () -> update.set(value));
        assertEquals("UPDATE items SET start = ?, note = ?", update.set("note").build().query());

        final String[] names = { "given", "family" };
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "a", "b"), SimilarNames.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3Row(names, "a", "b")), SimilarNames.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.namedParameterValues(value, 2, true, List.of("firstName", "FirstName")::get));
        final var type4 = v4UdtType(names);
        final var type3 = v3UdtType(names);
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.UDTCodec.create(type4, SimilarNames.class).encode(value, ProtocolVersion.V4));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec.create(type3, SimilarNames.class)
                .serialize(value, com.datastax.driver.core.ProtocolVersion.V4));
        // In reverse order both properties can exist yet refer to the same backing field.
        final var reversed = new ReversedNames("family", "given");
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(reversed).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "a", "b"), ReversedNames.class));
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(new SimilarFlags(true, false)).into("items").build());

        // A method-only helper is not a constructor component.
        for (final var row : mapBothDrivers(ComputedField.class, new String[] { "name" }, "ok")) {
            assertEquals(new ComputedField("ok"), row);
        }
    }

    public record PlainSnake(String first_name) {
    }

    public record OtherColumn(@Column(name = "FIRST_NAME") String code, @Column(name = "firstname") String label,
            @Column(name = "alternate") String first_name) {
    }

    @Test
    void camelCaseSelectsCannotHideTheOwnerOfAFoldedColumn() {
        final var dsl = CqlBuilder.Dsl.PLC;
        final String query = dsl.select(FoldedName.class).from("items").build().query();
        assertEquals("SELECT FIRST_NAME AS \"firstName\", firstName FROM items", query);
        assertEquals("SELECT \"first_name\" AS \"firstName\", firstName FROM items", dsl.select(QuotedName.class).from("items").build().query());
        assertEquals("SELECT firstName AS \"chosen\" FROM foldedName", dsl.select(Map.of("first_name", "chosen")).from(FoldedName.class).build().query());
        assertEquals("SELECT \"userId\" AS \"userID\", user_id FROM items", CqlBuilder.Dsl.PSC.select(QuotedAcronym.class).from("items").build().query());
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.PSC.insert(FoldedName.class).into("items").build());

        final FoldedName expected = new FoldedName("code", "label");
        for (final String first : List.of("first_name", "firstName")) {
            for (final FoldedName row : mapBothDrivers(FoldedName.class, new String[] { first, "firstname" }, "code", "label")) {
                assertEquals(expected, row);
            }
            for (final QuotedName row : mapBothDrivers(QuotedName.class, new String[] { "firstname", first }, "label", "code")) {
                assertEquals(new QuotedName("code", "label"), row);
            }
        }
        final List<String> physical = List.of("first_name", "firstname");
        assertEquals(List.of("code", "label"), List.of(CassandraExecutorBase.namedParameterValues(expected, 2, false, physical::get)));
        assertEquals(List.of("label", "code"), List.of(CassandraExecutorBase.namedParameterValues(expected, 2, true, List.of("first_name", "firstName")::get)));
    }

    @Test
    void explicitColumnTypesTakePrecedenceOverImplicitSpellingsInEitherOrder() {
        final String[] names = { "firstname", "first_name" };
        final var expected = new FoldedNumber(42L, "display");
        for (final FoldedNumber row : mapBothDrivers(FoldedNumber.class, names, "display", "42")) {
            assertEquals(expected, row);
        }
        final var v4 = CassandraExecutor.extractData(v4Result(v4Row(names, "display", "42")), FoldedNumber.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3Row(names, "display", "42")), FoldedNumber.class);
        for (final var data : List.of(v4, v3)) {
            assertEquals(42L, data.getColumn("first_name").getFirst());
            assertEquals("display", data.getColumn("firstname").getFirst());
        }
        final String[] explicit = { "firstname", "alternate", "first_name" };
        for (final OtherColumn row : mapBothDrivers(OtherColumn.class, explicit, "label", "display", "code")) {
            assertEquals(new OtherColumn("code", "label", "display"), row);
        }
    }

    @Test
    void anUnannotatedSnakeCaseNameCanBindTheFoldedCamelCaseColumn() {
        final PlainSnake value = new PlainSnake("display");
        assertEquals("display", CassandraExecutorBase.namedParameterValues(value, 1, false, ignored -> "firstname")[0]);
        assertEquals("display", CassandraExecutorBase.namedParameterValues(value, 1, true, ignored -> "first_name")[0]);
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.namedParameterValues(value, 1, false, ignored -> "anothercolumn"));
    }

    @Test
    void quotedAndFoldedAssignmentsUseTheirOwnUdtFields() throws ReflectiveOperationException {
        assertFieldOrder(FoldedName.class, new FoldedName("key", "display"), "first_name", "firstname");
        assertFieldOrder(QuotedName.class, new QuotedName("key", "display"), "first_name", "firstname");
        assertFieldOrder(QuotedAcronym.class, new QuotedAcronym("key", "display"), "userId", "user_id");
        assertFieldOrder(QuotedAcronym.class, new QuotedAcronym("key", "display"), "userId", "userid");
    }

    private static <T> void assertFieldOrder(final Class<T> bean, final T value, final String first, final String second) throws ReflectiveOperationException {
        // A round trip through the same mapper can hide a swap. Use each driver's native
        // codec to supply the incoming bytes and independently inspect the outgoing fields.
        final var type4 = v4UdtType(first, second);
        final var v4 = CassandraExecutor.UDTCodec.create(type4, bean);
        final var raw4 = com.datastax.oss.driver.api.core.type.codec.TypeCodecs.udtOf(type4);
        final var expected4 = type4.newValue().setString(0, "key").setString(1, "display");
        assertEquals(expected4, raw4.decode(v4.encode(value, ProtocolVersion.V4), ProtocolVersion.V4));
        assertEquals(value, v4.decode(raw4.encode(expected4, ProtocolVersion.V4), ProtocolVersion.V4));

        final var type3 = v3UdtType(first, second);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec.create(type3, bean);
        final var raw3 = com.datastax.driver.core.TypeCodec.userType(type3);
        final var protocol = com.datastax.driver.core.ProtocolVersion.V4;
        final var expected3 = type3.newValue().setString(0, "key").setString(1, "display");
        assertEquals(expected3, raw3.deserialize(v3.serialize(value, protocol), protocol));
        assertEquals(value, v3.deserialize(raw3.serialize(expected3, protocol), protocol));
    }

    public record Ambiguous(@Column(name = "\"code\"") String alias, String code) {
    }

    public record DuplicateQuoted(@Column(name = "\"code\"") String first, @Column(name = "\"code\"") String second) {
    }

    public record DuplicateFolded(@Column(name = "\"code\"") String first, @Column(name = "CODE") String second) {
    }

    public record DuplicateImplicit(@Column(name = "code") String alias, String code) {
    }

    public record DuplicateDeclared(@Column(name = "CODE") String first, @Column(name = "CODE") String second) {
    }

    @Test
    void quotedPhysicalNamesRemainDistinctFromAnotherPropertysAutomaticAlias() {
        final String[] names = { "firstName", "first_name" };
        final TypedSibling expected = new TypedSibling(42L, "display");
        for (final TypedSibling row : mapBothDrivers(TypedSibling.class, names, "42", "display")) {
            assertEquals(expected, row);
        }
        for (final TypedSibling row : mapBothDrivers(TypedSibling.class, new String[] { "first_name", "code" }, "display", "42")) {
            assertEquals(expected, row);
        }

        final var v4 = CassandraExecutor.extractData(v4Result(v4Row(names, "42", "display")), TypedSibling.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3Row(names, "42", "display")), TypedSibling.class);
        for (final var data : List.of(v4, v3)) {
            assertEquals(42L, data.getColumn("firstName").getFirst());
            assertEquals("display", data.getColumn("first_name").getFirst());
        }
    }

    @Test
    void quotedUdtFieldNamesArePreservedOnTheWireInBothDrivers() throws ReflectiveOperationException {
        assertFieldOrder(QuotedSibling.class, new QuotedSibling("key", "display"), "firstName", "first_name");
    }

    @Test
    void indistinguishableColumnNamesAreRejectedOnlyOnPhysicalAccess() {
        final String[] names = { "code" };
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "raw"), Ambiguous.class));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(names, "raw"), Ambiguous.class));
        final Ambiguous row = new Ambiguous("aliased", "ordinary");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.namedParameterValues(row, 1, false, ignored -> "code"));
        assertEquals(List.of("ordinary", "aliased"), List.of(CassandraExecutorBase.namedParameterValues(row, 2, true, List.of("code", "alias")::get)));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "raw"), DuplicateQuoted.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "raw"), DuplicateFolded.class));
        final IllegalArgumentException ambiguous = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutor.toEntity(v4Row(names, "raw"), DuplicateImplicit.class));
        assertTrue(ambiguous.getMessage().contains("code"));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, "raw"), DuplicateDeclared.class));
        assertEquals(List.of("ordinary", "aliased"),
                List.of(CassandraExecutorBase.namedParameterValues(new DuplicateImplicit("aliased", "ordinary"), 2, true, List.of("code", "alias")::get)));
    }

    @Test
    void physicalColumnNamesTakePrecedenceWhenTheJavaPropertyWasRenamed() {
        final String[] columns = { "other", "id", "note" };
        final Object[] values = { "42", "item", "test" };
        final Renamed renamed = new Renamed(42L, "item", "test");
        for (final Renamed row : mapBothDrivers(Renamed.class, columns, values)) {
            assertEquals(renamed, row);
        }

        final String[] swapped = { "label", "id", "note" };
        for (final Swapped row : mapBothDrivers(Swapped.class, swapped, values)) {
            assertEquals(new Swapped(42L, "item", "test"), row);
        }

        final var v4 = CassandraExecutor.extractData(v4Result(v4Row(swapped, values)), Swapped.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3Row(swapped, values)), Swapped.class);
        for (final var data : List.of(v4, v3)) {
            assertEquals(42L, data.getColumn("label").getFirst());
            assertEquals("item", data.getColumn("id").getFirst());
        }
    }

    @Test
    void quotedIdentifiersAndCaseSensitiveAliasesMatchTheDriversInternalNames() {
        for (final CaseSensitive row : mapBothDrivers(CaseSensitive.class, new String[] { "UPC", "upc" }, "42", "item")) {
            assertEquals(new CaseSensitive(42L, "item"), row);
        }

        final String[] columns = { "UPC", "upc", "odd\"name" };
        for (final Quoted row : mapBothDrivers(Quoted.class, columns, "42", "item", "test")) {
            assertEquals(new Quoted(42L, "item", "test"), row);
        }
    }

    public static class Detail {
        public String city;
        public int areaCode;
        public String note;

        @Override
        public int hashCode() {
            return areaCode;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final Detail other && areaCode == other.areaCode;
        }
    }

    public static class Branches extends ArrayList<Detail> {
        private static final long serialVersionUID = 1L;
    }

    public static class Members extends LinkedHashSet<Detail> {
        private static final long serialVersionUID = 1L;
    }

    public static class Directory {
        public Branches branches;
        public Members members = new Members();
        public Members newcomers;
        public SequencedCollection<Detail> featured;
        public SequencedSet<Detail> recent;
        public ImmutableCollection<Detail> archived;

        public Directory() {
            final Detail member = new Detail();
            member.note = "stored";
            members.add(member);
        }

        @Override
        public int hashCode() {
            return members.hashCode();
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final Directory other && members.equals(other.members);
        }
    }

    public static class Catalog {
        public LinkedHashSet<Directory> directories = new LinkedHashSet<>(List.of(new Directory()));
    }

    public static final class BuiltDirectory {
        private final Detail office;
        private final Members members;
        private final Detail imported;

        private BuiltDirectory(final Builder builder) {
            office = builder.office;
            members = builder.members;
            imported = builder.imported;
        }

        public Detail getOffice() {
            return office;
        }

        public Members getMembers() {
            return members;
        }

        public Detail getImported() {
            return imported;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private Detail office;
            private Members members;
            private Detail imported;

            public Builder office(final Detail value) {
                office = value;
                return this;
            }

            public Builder members(final Members value) {
                members = value;
                return this;
            }

            public Builder imported(final String city) {
                imported = new Detail();
                imported.city = city;
                return this;
            }

            public BuiltDirectory build() {
                return new BuiltDirectory(this);
            }
        }
    }

    private static <T> List<T> mapBothDrivers(final Class<T> type, final String[] names, final Object... values) {
        final Row v4 = v4Row(names, values);
        final com.datastax.driver.core.Row v3 = v3Row(names, values);
        return List.of(CassandraExecutor.toEntity(v4, type), CassandraExecutor.toList(v4Result(v4), type).getFirst(),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3, type),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), type).getFirst());
    }

    @Test
    void aBuilderMayAcceptScalarTextToConstructAnUnrelatedBean() {
        // This builder consumes the city itself. Treating "London" as an encoded Detail would fail.
        final String[] names = { "imported", "office.city" };
        for (final BuiltDirectory row : mapBothDrivers(BuiltDirectory.class, names, "London", "Paris")) {
            assertEquals("London", row.imported.city);
            assertEquals("Paris", row.office.city);
        }

        final var failure = assertThrows(IllegalArgumentException.class,
                () -> mapBothDrivers(BuiltDirectory.class, new String[] { "imported", "imported.area_code" }, "London", 20));
        assertTrue(failure.getMessage().contains("imported"));
    }

    @Test
    void directBuilderColumnsSupplyTheBeanAndEntireSetForSubsequentDottedWrites() {
        final String[] names = { "office", "office.area_code", "members", "members.area_code", "members.note" };
        final String members = "[{\"city\":\"Paris\",\"areaCode\":1},{\"city\":\"Oslo\",\"areaCode\":2}]";
        for (final BuiltDirectory row : mapBothDrivers(BuiltDirectory.class, names, "{\"city\":\"London\"}", "20", members, "33", "changed")) {
            assertEquals("London", row.office.city);
            assertEquals(20, row.office.areaCode);
            assertEquals(2, row.members.size());
            final Detail first = row.members.getFirst();
            assertEquals("Paris", first.city);
            assertEquals(33, first.areaCode);
            assertEquals("changed", first.note);
            assertTrue(row.members.contains(first)); // The updated area code participates in the hash.
            assertEquals("Oslo", row.members.getLast().city);
            assertEquals(2, row.members.getLast().areaCode);
            assertNull(row.members.getLast().note);
        }
    }

    @Test
    void directBuilderReplacementsAndNullsDiscardEarlierDottedColumns() {
        final String[] names = { "office.city", "office", "office.area_code" };
        for (final BuiltDirectory row : mapBothDrivers(BuiltDirectory.class, names, "old", "{\"city\":\"new\"}", 42)) {
            assertEquals("new", row.office.city);
            assertEquals(42, row.office.areaCode);
        }
        for (final BuiltDirectory row : mapBothDrivers(BuiltDirectory.class, names, "old", null, 42)) {
            assertNull(row.office.city);
            assertEquals(42, row.office.areaCode);
        }
    }

    @Test
    void dottedColumnsResolveInheritedElementsAndKeepExistingSetMembersFindable() {
        final String[] columns = { "branches.city", "branches.area_code", "members.city", "members.area_code", "newcomers.city", "newcomers.area_code" };
        for (final Directory directory : mapBothDrivers(Directory.class, columns, "Paris", "1", "London", "20", "Berlin", "30")) {
            assertDetail(directory.branches, "Paris", 1);
            assertDetail(directory.members, "London", 20);
            assertDetail(directory.newcomers, "Berlin", 30);
            assertEquals("stored", directory.members.getFirst().note);
        }
    }

    @Test
    void dottedColumnsReachInheritedCollectionsInsideAnExistingSetMember() {
        final String[] columns = { "directories.members.city", "directories.members.area_code", "directories.branches.city", "directories.branches.area_code" };
        for (final Catalog catalog : mapBothDrivers(Catalog.class, columns, "London", "20", "Paris", "1")) {
            assertEquals(1, catalog.directories.size());
            final Directory directory = catalog.directories.getFirst();
            assertDetail(directory.members, "London", 20);
            assertEquals("stored", directory.members.getFirst().note);
            assertDetail(directory.branches, "Paris", 1);
            assertTrue(catalog.directories.contains(directory));
        }
    }

    @Test
    void dottedSiblingColumnsShareOneElementInSequencedAndImmutableCollections() {
        final String[] columns = { "featured.city", "featured.area_code", "recent.city", "recent.area_code", "archived.city", "archived.area_code" };
        for (final Directory directory : mapBothDrivers(Directory.class, columns, "Paris", "1", "London", "20", "Berlin", "30")) {
            assertDetail(directory.featured, "Paris", 1);
            assertDetail(directory.recent, "London", 20);
            assertDetail(directory.archived, "Berlin", 30);
        }
    }

    private static void assertDetail(final Collection<Detail> values, final String city, final int areaCode) {
        assertNotNull(values);
        assertEquals(1, values.size());
        final Detail detail = values.iterator().next();
        assertEquals(city, detail.city);
        assertEquals(areaCode, detail.areaCode);
        // An in-place update without reinsertion leaves the member in its former hash bucket.
        assertTrue(values.contains(detail));
    }

    public static class Box<T> {
        @JsonXmlField(aliases = "payload")
        public T data;
        public Number total;

        @JsonXmlField(numberFormat = "#,##0.00")
        public Number price;
    }

    public static class Attachment {
        public ByteBuffer bytes;
        public Set<ByteBuffer> chunks;
        public Map<ByteBuffer, String> labels;
    }

    public static class BinaryBox extends Box<ByteBuffer> {
    }

    public static class BinaryBatch extends ArrayList<Iterable<ByteBuffer>> {
        private static final long serialVersionUID = 1L;
    }

    public record BinaryIterables(Iterable<ByteBuffer> chunks, BinaryBatch batch, Optional<Iterable<ByteBuffer>> wrapped) {
    }

    @Test
    void iterableElementsAreConvertedInNativeCollectionsAndInheritedDeclarations() {
        final List<String> chunks = List.of("QQ==", "Qg==");
        final String[] fields = { "chunks", "batch", "wrapped" };
        for (final BinaryIterables row : mapBothDrivers(BinaryIterables.class, fields, chunks, List.of(chunks), chunks)) {
            assertBufferContents(row, false);
        }
        assertEquals(List.of("QQ==", "Qg=="), chunks);
    }

    @Test
    void iterableBlobsRetainThePositionContractOfEachTextCodec() {
        final String chunks = "[\"QQ==\",\"Qg==\"]";
        final String[] fields = { "chunks", "batch", "wrapped" };
        for (final BinaryIterables row : mapBothDrivers(BinaryIterables.class, fields, chunks, "[" + chunks + "]", chunks)) {
            assertBufferContents(row, false);
        }

        final String literal = "'{\"chunks\":" + chunks + ",\"batch\":[" + chunks + "],\"wrapped\":" + chunks + "}'";
        final var v4 = new DefaultCodecRegistry("iterable-blob");
        final var v3 = new com.datastax.driver.core.CodecRegistry();
        CassandraExecutor.registerTypeCodec(v4, BinaryIterables.class);
        com.landawn.abacus.da.cassandra.v3.CassandraExecutor.registerTypeCodec(v3, BinaryIterables.class);
        assertBufferContents(v4.codecFor(DataTypes.TEXT, BinaryIterables.class).parse(literal), true);
        assertBufferContents(v3.codecFor(com.datastax.driver.core.DataType.varchar(), BinaryIterables.class).parse(literal), true);
    }

    private static void assertBufferContents(final BinaryIterables row, final boolean written) {
        for (final Iterable<ByteBuffer> chunks : List.of(row.chunks(), row.batch().getFirst(), row.wrapped().orElseThrow())) {
            final Iterator<ByteBuffer> iterator = chunks.iterator();
            for (final byte expected : new byte[] { 65, 66 }) {
                final ByteBuffer buffer = iterator.next();
                assertEquals(written ? 1 : 0, buffer.position());
                assertEquals(1, buffer.limit());
                assertEquals(expected, buffer.get(0));
            }
            assertFalse(iterator.hasNext());
        }
    }

    public record IterableScalars(Iterable<Long> ids, Iterable<ByteBuffer> blobs, Iterable<Map<Long, String>> maps, Iterable<Iterable<Long>> nested) {
    }

    public record VectorIterables(Iterable<Double> numbers, Optional<Iterable<String>> wrapped, Iterable<CqlVector<Float>> grouped, Iterable<Float> unchanged) {
    }

    @Test
    void aV4VectorIsAssignableToIterableButMayNeedElementConversion() {
        final CqlVector<Float> vector = CqlVector.newInstance(1.5f, 2f);
        final String[] fields = { "numbers", "wrapped", "grouped", "unchanged" };
        final Row source = v4Row(fields, vector, vector, vector, vector);
        for (int i = 0; i < fields.length; i++) {
            when(source.getColumnDefinitions().get(i).getType()).thenReturn(DataTypes.vectorOf(DataTypes.FLOAT, 2));
        }
        for (final VectorIterables row : List.of(CassandraExecutor.toEntity(source, VectorIterables.class),
                CassandraExecutor.toList(v4Result(source), VectorIterables.class).getFirst())) {
            assertEquals(List.of(1.5d, 2d), row.numbers());
            assertEquals(List.of("1.5", "2.0"), row.wrapped().orElseThrow());
            assertEquals(List.of(vector), row.grouped());
            assertSame(vector, row.unchanged());
        }
        final var data = CassandraExecutor.extractData(v4Result(source), VectorIterables.class);
        assertEquals(List.of(1.5d, 2d), data.get(0, 0));
        assertEquals(List.of(vector), data.get(0, 2));
        assertSame(vector, data.get(0, 3));
    }

    @Test
    void scalarAndArrayColumnsCanPopulateTypedIterables() {
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2, 3 }).position(1);
        final String[] fields = { "ids", "blobs", "maps", "nested" };
        for (final IterableScalars row : mapBothDrivers(IterableScalars.class, fields, new int[] { 1, 2 }, blob, Map.of("7", "seven"), 3)) {
            assertEquals(List.of(1L, 2L), row.ids());
            assertSame(blob, row.blobs().iterator().next());
            assertEquals(List.of(Map.of(7L, "seven")), row.maps());
            assertEquals(List.of(List.of(3L)), row.nested());
        }
        final var data = CassandraExecutor.extractData(v4Result(v4Row(new String[] { "blobs" }, blob)), IterableScalars.class);
        assertSame(blob, data.<Iterable<ByteBuffer>> get(0, 0).iterator().next());
        assertEquals(1, blob.position());
    }

    public record TextMembers(Set<Object> values, Set<List<String>> groups, Map<List<String>, Integer> labels) {
    }

    @Test
    void plainTextIsOneMemberEvenWhenTheContainerPreservesKeyIdentity() {
        for (final String value : List.of("http://x/y", "12:30:00", "a,b")) {
            final var expected = new TextMembers(Set.of(value), Set.of(List.of(value)), Map.of(List.of(value), 1));
            final String[] names = { "values", "groups", "labels" };
            for (final TextMembers row : mapBothDrivers(TextMembers.class, names, value, value, Map.of(value, 1))) {
                assertEquals(expected, row);
            }
            for (final TextMembers row : mapBothDrivers(TextMembers.class, names, Set.of(value), Set.of(value), Map.of(value, 1))) {
                assertEquals(expected, row);
            }
        }
        for (final TextMembers row : mapBothDrivers(TextMembers.class, new String[] { "values" }, "[\"a\",\"b\"]")) {
            assertEquals(Set.of("a", "b"), row.values());
        }
    }

    public record ScalarText(Iterable<Long> ids, Iterable<String> labels, List<Number> amounts, Set<Optional<Number>> members) {
    }

    @Test
    void iterableTextPreservesOnePlainValueAndStillReadsJsonArrays() {
        final String[] columns = { "labels" };
        for (final String value : List.of("http://x/y", "12:30:00", "a,b", " a,b ")) {
            for (final ScalarText row : mapBothDrivers(ScalarText.class, columns, value)) {
                assertEquals(List.of(value), row.labels());
            }
        }
        for (final ScalarText row : mapBothDrivers(ScalarText.class, columns, "[\"a,b\",\"http://x/y\"]")) {
            assertEquals(List.of("a,b", "http://x/y"), row.labels());
        }
    }

    @Test
    void singletonTextColumnsUseTheDeclaredElementTypeWithoutRoundingNumbers() {
        final String amount = "9007199254740993.123456789";
        final String[] fields = { "ids", "labels", "amounts", "members" };
        for (final ScalarText row : mapBothDrivers(ScalarText.class, fields, "42", "item", amount, "1.00")) {
            assertEquals(List.of(42L), row.ids());
            assertEquals(List.of("item"), row.labels());
            assertEquals(List.of(new BigDecimal(amount)), row.amounts());
            assertEquals(Set.of(Optional.of(new BigDecimal("1.00"))), row.members());
        }
    }

    public static class RecursiveIterables extends ArrayList<Iterable<RecursiveIterables>> {
        private static final long serialVersionUID = 1L;
    }

    public record RecursiveRow(RecursiveIterables tree) {
    }

    @Test
    void singletonIterableConversionStopsAtRecursiveBindings() {
        final String[] fields = { "tree" };
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(fields, 42), RecursiveRow.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(fields, 42), RecursiveRow.class));
    }

    public record DistinctNumbers(Set<Number> members, Map<Number, String> labels, Set<Optional<Number>> wrapped, Map<List<Number>, Number> nested) {
    }

    @Test
    void nativeSetMembersAndMapKeysRetainStoredScaleThroughNestedTypes() {
        final String[] fields = { "members", "labels", "wrapped", "nested" };
        final Set<String> text = Set.of("1.00", "1.000");
        final BigDecimal a = new BigDecimal("1.00");
        final BigDecimal b = new BigDecimal("1.000");
        for (final DistinctNumbers row : mapBothDrivers(DistinctNumbers.class, fields, text, Map.of("1.00", "a", "1.000", "b"), text,
                Map.of(List.of("1.00"), "2.00", List.of("1.000"), "3.00"))) {
            assertEquals(Set.of(a, b), row.members());
            assertEquals(Map.of(a, "a", b, "b"), row.labels());
            assertEquals(Set.of(Optional.of(a), Optional.of(b)), row.wrapped());
            // Ordinary map values keep the usual floating-point inference.
            assertEquals(Map.of(List.of(a), 2d, List.of(b), 3d), row.nested());
        }
    }

    public record DecimalFile(Number amount, ByteBuffer bytes) {
    }

    public record CompositeKeys(Map<List<Number>, String> labels, Set<DecimalFile> files) {
    }

    public record DynamicKeys(Map<Object, String> names, Map<Object, ByteBuffer> blobs, Set<Object> members, Map<String, Set<Object>> nested) {
    }

    @Test
    void untypedJsonKeysKeepTheirTokenKindsAndDistinctDecimalScales() {
        final String names = "{1:\"a\",\"1\":\"b\",1.00:\"c\",1.000:\"d\",[1]:\"e\",\"[1]\":\"f\"}";
        final String blobs = "{1.00:\"QQ==\",1.000:\"Qg==\"}";
        final String members = "[1,\"1\",1.00,1.000,[1],\"[1]\"]";
        final String[] fields = { "names", "blobs", "members", "nested" };
        final BigDecimal a = new BigDecimal("1.00");
        final BigDecimal b = new BigDecimal("1.000");
        final Map<Object, String> expected = Map.of(1, "a", "1", "b", a, "c", b, "d", List.of(1), "e", "[1]", "f");
        for (final DynamicKeys row : mapBothDrivers(DynamicKeys.class, fields, names, blobs, members, "{\"all\":" + members + "}")) {
            assertEquals(expected, row.names());
            assertEquals(Map.of(a, ByteBuffer.wrap(new byte[] { 65 }), b, ByteBuffer.wrap(new byte[] { 66 })), row.blobs());
            assertEquals(expected.keySet(), row.members());
            assertEquals(Map.of("all", expected.keySet()), row.nested());
        }

        final String literal = "'{\"names\":" + names + ",\"blobs\":" + blobs + ",\"members\":" + members + ",\"nested\":{\"all\":" + members + "}}'";
        final var v4 = new DefaultCodecRegistry("dynamic-keys");
        final var v3 = new com.datastax.driver.core.CodecRegistry();
        CassandraExecutor.registerTypeCodec(v4, DynamicKeys.class);
        com.landawn.abacus.da.cassandra.v3.CassandraExecutor.registerTypeCodec(v3, DynamicKeys.class);
        for (final DynamicKeys row : List.of(v4.codecFor(DataTypes.TEXT, DynamicKeys.class).parse(literal),
                v3.codecFor(com.datastax.driver.core.DataType.varchar(), DynamicKeys.class).parse(literal))) {
            assertEquals(expected, row.names());
            assertEquals(ByteBuffer.wrap(new byte[] { 65 }), row.blobs().get(a).duplicate().flip());
            assertEquals(ByteBuffer.wrap(new byte[] { 66 }), row.blobs().get(b).duplicate().flip());
            assertEquals(expected.keySet(), row.members());
            assertEquals(Map.of("all", expected.keySet()), row.nested());
        }
    }

    public record DynamicBinaryMembers(Set<Map<ByteBuffer, Object>> files) {
    }

    @Test
    void binarySetMembersRetainDecimalScaleInUntypedSlots() {
        final String files = "[{\"QQ==\":1.00},{\"QQ==\":1.000}]";
        final ByteBuffer key = ByteBuffer.wrap(new byte[] { 65 });
        for (final DynamicBinaryMembers row : mapBothDrivers(DynamicBinaryMembers.class, new String[] { "files" }, files)) {
            assertEquals(Set.of(Map.of(key, new BigDecimal("1.00")), Map.of(key, new BigDecimal("1.000"))), row.files());
        }
    }

    @Test
    void textFragmentsUsedAsNativeKeysOrMembersPreserveNestedScales() {
        final String[] fields = { "labels", "files" };
        final String first = "{\"amount\":1.00,\"bytes\":\"QQ==\"}";
        final String second = "{\"amount\":1.000,\"bytes\":\"QQ==\"}";
        final BigDecimal a = new BigDecimal("1.00");
        final BigDecimal b = new BigDecimal("1.000");
        final ByteBuffer bytes = ByteBuffer.wrap(new byte[] { 65 });
        final Set<DecimalFile> expected = Set.of(new DecimalFile(a, bytes), new DecimalFile(b, bytes));
        final Map<String, String> labels = Map.of("[1.00]", "a", "[1.000]", "b");
        for (final Object files : List.of(Set.of(first, second), "[" + first + "," + second + "]")) {
            for (final CompositeKeys row : mapBothDrivers(CompositeKeys.class, fields, labels, files)) {
                assertEquals(Map.of(List.of(a), "a", List.of(b), "b"), row.labels());
                assertEquals(expected, row.files());
            }
        }
    }

    public record BinaryDecimalMembers(Set<Map<ByteBuffer, Number>> members, List<Set<Map<ByteBuffer, Number>>> nested,
            List<Map<ByteBuffer, Number>> ordinary) {
    }

    @Test
    void binaryTextDecodingDoesNotLoseSetSemanticsWhenItStagesMembersInAList() {
        final String members = "[{\"QQ==\":1.00},{\"QQ==\":1.000}]";
        final ByteBuffer key = ByteBuffer.wrap(new byte[] { 65 });
        final Set<Map<ByteBuffer, BigDecimal>> expected = Set.of(Map.of(key, new BigDecimal("1.00")), Map.of(key, new BigDecimal("1.000")));
        final String[] fields = { "members", "nested", "ordinary" };
        for (final BinaryDecimalMembers row : mapBothDrivers(BinaryDecimalMembers.class, fields, members, "[" + members + "]", members)) {
            assertEquals(expected, row.members());
            assertEquals(List.of(expected), row.nested());
            assertEquals(List.of(Map.of(key, 1d), Map.of(key, 1d)), row.ordinary());
        }
    }

    public record InverseKeys(BiMap<String, Number> mutable, ImmutableBiMap<String, Number> immutable) {
    }

    @Test
    void inverseKeysUseTheSameNumericConversionAsForwardKeys() {
        final String[] fields = { "mutable", "immutable" };
        final Map<String, String> source = Map.of("a", "1.00", "b", "1.000");
        final Map<String, BigDecimal> expected = Map.of("a", new BigDecimal("1.00"), "b", new BigDecimal("1.000"));
        for (final Object value : List.of(source, "{\"a\":1.00,\"b\":1.000}")) {
            for (final InverseKeys row : mapBothDrivers(InverseKeys.class, fields, value, value)) {
                assertEquals(expected, row.mutable());
                assertEquals(expected, row.immutable());
            }
        }
        final Map<String, String> duplicate = Map.of("a", "1.00", "b", "1.00");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(fields, source, duplicate), InverseKeys.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(fields, source, duplicate), InverseKeys.class));
    }

    public static class Node<T> {
        public Node<List<T>> next;
        public T value;
    }

    public record AttachmentColumns(Attachment file, List<Attachment> files, BinaryBox box, Node<Attachment> nested, Node<String> text) {
    }

    @Test
    void concreteJsonBeansDecodeBinaryFieldsBeforeBuildingSetsAndMaps() {
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });
        final String file = "{\"bytes\":\"AQI=\",\"chunks\":[\"AQI=\",\"AwQ=\"],\"labels\":{\"AQI=\":\"one\",\"AwQ=\":\"two\"}}";
        final String[] names = { "file", "files", "box" };

        for (final AttachmentColumns row : mapBothDrivers(AttachmentColumns.class, names, file, "[" + file + "]", "{\"payload\":\"AwQ=\"}")) {
            for (final Attachment attachment : List.of(row.file(), row.files().getFirst())) {
                assertEquals(first, attachment.bytes);
                assertEquals(List.of(first, second), List.copyOf(attachment.chunks));
                assertEquals(Map.of(first, "one", second, "two"), attachment.labels);
            }
            assertEquals(second, row.box().data);
        }

        final String[] one = { "file" };
        final var v4 = CassandraExecutor.extractData(v4Result(v4Row(one, file)), AttachmentColumns.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.extractData(v3Result(v3Row(one, file)), AttachmentColumns.class);
        for (final var dataset : List.of(v4, v3)) {
            assertEquals(first, assertInstanceOf(Attachment.class, dataset.getColumn("file").getFirst()).bytes);
        }
    }

    @Test
    void recursiveJsonBeansHandleGrowingTypeArgumentsWithAndWithoutBuffers() {
        final String nested = "{\"next\":{\"value\":[{\"bytes\":\"AQI=\"}]}}";
        final String text = "{\"next\":{\"value\":[\"plain\"]}}";
        for (final AttachmentColumns row : mapBothDrivers(AttachmentColumns.class, new String[] { "nested", "text" }, nested, text)) {
            assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), row.nested().next.value.getFirst().bytes);
            assertEquals(List.of("plain"), row.text().next.value);
        }
    }

    public static class BinaryTree extends LinkedHashMap<ByteBuffer, BinaryTree> {
        private static final long serialVersionUID = 1L;
    }

    public record BinaryColumns(Box<ByteBuffer> item, List<Box<Set<ByteBuffer>>> items, BinaryTree tree) {
    }

    @Test
    void genericJsonBeansDecodeBinaryPropertiesWithoutLosingAliasesOrNumericPrecision() {
        final BigDecimal total = new BigDecimal("9007199254740993.12345678901234567890");
        final String item = "{\"payload\":\"AQI=\",\"total\":" + total + ",\"price\":\"9,007,199,254,740,993.12\"}";
        final String items = "[{\"data\":[\"AQI=\",\"AwQ=\"],\"total\":" + total + "},{\"payload\":null}]";
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });

        for (final BinaryColumns row : mapBothDrivers(BinaryColumns.class, new String[] { "item", "items" }, item, items)) {
            assertEquals(first, row.item().data);
            assertEquals(total, row.item().total);
            assertEquals(new BigDecimal("9007199254740993.12"), row.item().price);
            assertEquals(List.of(first, second), List.copyOf(row.items().getFirst().data));
            assertEquals(total, row.items().getFirst().total);
            assertNull(row.items().getLast().data);
        }
    }

    @Test
    void recursiveMapsDecodeEachBinaryKeyBeforeHashingIt() {
        final String[] names = { "tree" };
        final String tree = "{\"AQI=\":{\"AwQ=\":{}},\"AwQ=\":{}}";
        final ByteBuffer first = ByteBuffer.wrap(new byte[] { 1, 2 });
        final ByteBuffer second = ByteBuffer.wrap(new byte[] { 3, 4 });

        for (final BinaryColumns row : mapBothDrivers(BinaryColumns.class, names, tree)) {
            assertEquals(List.of(first, second), List.copyOf(row.tree().keySet()));
            assertTrue(row.tree().get(first).get(second).isEmpty());
            assertTrue(row.tree().get(second).isEmpty());
        }

        // These different Base64 spellings both decode to a single ASCII A.
        final String collision = "{\"AQI=\":{\"QQ==\":{},\"QR==\":{}}}";
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toEntity(v4Row(names, collision), BinaryColumns.class));
        assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toEntity(v3Row(names, collision), BinaryColumns.class));
    }

    // ---------------------------------------------------------------- 4.x

    @Test
    void v4_toList_concurrentHashMapRow_nullColumn_isIllegalArgument() {
        final ResultSet rs = v4Result(v4Row(new String[] { "id", "email" }, "1", null));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(rs, ConcurrentHashMap.class));

        assertRejected(e, "Column", "email", ConcurrentHashMap.class);
    }

    @Test
    void v4_toList_nestedMapRowInArray_nullColumn_isIllegalArgument() {
        // A nested row read as an array component goes through readRow's map branch.
        final Row outer = v4Row(new String[] { "nested" }, v4Row(new String[] { "a" }, (Object) null));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(v4Result(outer), Hashtable[].class));

        assertRejected(e, "Column", "a", Hashtable.class);
    }

    @Test
    void v4_toMap_hashtableSupplier_nullColumn_isIllegalArgument() {
        final Row row = v4Row(new String[] { "id", "email" }, "1", null);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap(row, size -> new Hashtable<>()));

        assertRejected(e, "Column", "email", Hashtable.class);
    }

    @Test
    void v4_toMap_unchangedWhenAccepted() {
        final Row row = v4Row(new String[] { "id", "nested" }, "1", v4Row(new String[] { "a" }, "x"));

        final Map<String, Object> map = CassandraExecutor.toMap(row, size -> new ConcurrentHashMap<>());

        assertEquals(ConcurrentHashMap.class, map.getClass());
        assertEquals("1", map.get("id"));
        assertEquals(Map.of("a", "x"), map.get("nested"));
        assertEquals(ConcurrentHashMap.class, map.get("nested").getClass());
        // A NULL column is still kept in a map that accepts it.
        assertTrue(CassandraExecutor.toMap(v4Row(new String[] { "a" }, (Object) null), HashMap::new).containsKey("a"));
    }

    @Test
    void v4_toMap_nullSupplierResult_keepsOldBehavior() {
        assertThrows(NullPointerException.class, () -> CassandraExecutor.toMap(v4Row(new String[] { "a" }, "x"), size -> null));
        assertNull(CassandraExecutor.toMap(v4Row(new String[0]), size -> null));
    }

    @Test
    void v4_udtDecode_concurrentHashMap_nullField_isIllegalArgument() {
        final UserDefinedType type = v4UdtType();
        final CassandraExecutor.UDTCodec<Map> hashMapCodec = CassandraExecutor.UDTCodec.create(type, Map.class);
        final CassandraExecutor.UDTCodec<ConcurrentHashMap> concurrentCodec = CassandraExecutor.UDTCodec.create(type, ConcurrentHashMap.class);
        final Map<String, Object> source = new HashMap<>();
        source.put("name", null);
        final ByteBuffer encoded = hashMapCodec.encode(source, ProtocolVersion.V4);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> concurrentCodec.decode(encoded, ProtocolVersion.V4));

        assertRejected(e, "Field", "name", ConcurrentHashMap.class);
        assertEquals(Map.of("name", "x"), concurrentCodec.decode(hashMapCodec.encode(Map.of("name", "x"), ProtocolVersion.V4), ProtocolVersion.V4));
    }

    // ---------------------------------------------------------------- 3.x

    @Test
    void v3_toList_concurrentHashMapRow_nullColumn_isIllegalArgument() {
        final com.datastax.driver.core.ResultSet rs = v3Result(v3Row(new String[] { "id", "email" }, "1", null));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rs, ConcurrentHashMap.class));

        assertRejected(e, "Column", "email", ConcurrentHashMap.class);
    }

    @Test
    void v3_toList_nestedMapRowInArray_nullColumn_isIllegalArgument() {
        final com.datastax.driver.core.Row outer = v3Row(new String[] { "nested" }, v3Row(new String[] { "a" }, (Object) null));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(outer), Hashtable[].class));

        assertRejected(e, "Column", "a", Hashtable.class);
    }

    @Test
    void v3_toMap_hashtableSupplier_nullColumn_isIllegalArgument() {
        final com.datastax.driver.core.Row row = v3Row(new String[] { "id", "email" }, "1", null);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(row, size -> new Hashtable<>()));

        assertRejected(e, "Column", "email", Hashtable.class);
    }

    @Test
    void v3_toMap_unchangedWhenAccepted() {
        final com.datastax.driver.core.Row row = v3Row(new String[] { "id", "nested" }, "1", v3Row(new String[] { "a" }, "x"));

        final Map<String, Object> map = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(row, size -> new ConcurrentHashMap<>());

        assertEquals(ConcurrentHashMap.class, map.getClass());
        assertEquals("1", map.get("id"));
        assertEquals(Map.of("a", "x"), map.get("nested"));
        assertTrue(com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(new String[] { "a" }, (Object) null), HashMap::new).containsKey("a"));
    }

    @Test
    void v3_toMap_nullSupplierResult_keepsOldBehavior() {
        assertThrows(NullPointerException.class,
                () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(new String[] { "a" }, "x"), size -> null));
        assertNull(com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(new String[0]), size -> null));
    }

    @Test
    void v3_udtDeserialize_concurrentHashMap_nullField_isIllegalArgument() throws ReflectiveOperationException {
        final com.datastax.driver.core.UserType type = v3UdtType();
        final com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec<Map> hashMapCodec = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec
                .create(type, Map.class);
        final com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec<ConcurrentHashMap> concurrentCodec = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec
                .create(type, ConcurrentHashMap.class);
        final Map<String, Object> source = new HashMap<>();
        source.put("name", null);
        final ByteBuffer encoded = hashMapCodec.serialize(source, com.datastax.driver.core.ProtocolVersion.V4);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> concurrentCodec.deserialize(encoded, com.datastax.driver.core.ProtocolVersion.V4));

        assertRejected(e, "Field", "name", ConcurrentHashMap.class);
        assertEquals(Map.of("name", "x"), concurrentCodec.deserialize(hashMapCodec.serialize(Map.of("name", "x"), com.datastax.driver.core.ProtocolVersion.V4),
                com.datastax.driver.core.ProtocolVersion.V4));
    }

    // ---------------------------------------------------------------- collection rows rejecting null (both versions)
    // Before this fix: a bare NullPointerException from Collection.add (earlier versions: the same for ArrayDeque/ConcurrentLinkedQueue rows,
    // and "Not able to create instance" for every ArrayBlockingQueue row).

    @Test
    void v4_toList_queueRow_nullColumn_isIllegalArgument() {
        final ResultSet rs = v4Result(v4Row(new String[] { "id", "email" }, "1", null));

        assertRejectedByCollection(assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(rs, ArrayBlockingQueue.class)), "Column",
                "email", ArrayBlockingQueue.class);
        assertRejectedByCollection(assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(rs, ArrayDeque.class)), "Column", "email",
                ArrayDeque.class);
        // A collection that accepts null keeps the NULL column.
        assertEquals(Arrays.asList("1", null), CassandraExecutor.toList(rs, ArrayList.class).get(0));
    }

    @Test
    void v4_toList_nestedQueueRowInArray_nullColumn_isIllegalArgument() {
        // A nested row read as an array component goes through readRow's collection branch.
        final Row outer = v4Row(new String[] { "nested" }, v4Row(new String[] { "a" }, (Object) null));

        assertRejectedByCollection(assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(v4Result(outer), ConcurrentLinkedQueue[].class)),
                "Column", "a", ConcurrentLinkedQueue.class);
    }

    @Test
    void v4_udtDecode_queue_nullField_isIllegalArgument() {
        final UserDefinedType type = v4UdtType();
        final CassandraExecutor.UDTCodec<Map> hashMapCodec = CassandraExecutor.UDTCodec.create(type, Map.class);
        final CassandraExecutor.UDTCodec<ArrayDeque> dequeCodec = CassandraExecutor.UDTCodec.create(type, ArrayDeque.class);
        final Map<String, Object> source = new HashMap<>();
        source.put("name", null);

        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class, () -> dequeCodec.decode(hashMapCodec.encode(source, ProtocolVersion.V4), ProtocolVersion.V4)),
                "Field", "name", ArrayDeque.class);
        assertEquals(List.of("x"), List.copyOf(dequeCodec.decode(hashMapCodec.encode(Map.of("name", "x"), ProtocolVersion.V4), ProtocolVersion.V4)));
    }

    @Test
    void v3_toList_queueRow_nullColumn_isIllegalArgument() {
        final com.datastax.driver.core.ResultSet rs = v3Result(v3Row(new String[] { "id", "email" }, "1", null));

        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rs, ArrayBlockingQueue.class)),
                "Column", "email", ArrayBlockingQueue.class);
        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rs, ArrayDeque.class)), "Column",
                "email", ArrayDeque.class);
        assertEquals(Arrays.asList("1", null), com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(rs, ArrayList.class).get(0));
    }

    @Test
    void v3_toList_nestedQueueRowInArray_nullColumn_isIllegalArgument() {
        final com.datastax.driver.core.Row outer = v3Row(new String[] { "nested" }, v3Row(new String[] { "a" }, (Object) null));

        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class,
                        () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(outer), ConcurrentLinkedQueue[].class)),
                "Column", "a", ConcurrentLinkedQueue.class);
    }

    @Test
    void v3_udtDeserialize_queue_nullField_isIllegalArgument() throws ReflectiveOperationException {
        final com.datastax.driver.core.UserType type = v3UdtType();
        final com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec<Map> hashMapCodec = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec
                .create(type, Map.class);
        final com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec<ArrayDeque> dequeCodec = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec
                .create(type, ArrayDeque.class);
        final Map<String, Object> source = new HashMap<>();
        source.put("name", null);
        final ByteBuffer encoded = hashMapCodec.serialize(source, com.datastax.driver.core.ProtocolVersion.V4);

        assertRejectedByCollection(
                assertThrows(IllegalArgumentException.class, () -> dequeCodec.deserialize(encoded, com.datastax.driver.core.ProtocolVersion.V4)), "Field",
                "name", ArrayDeque.class);
        assertEquals(List.of("x"), List.copyOf(dequeCodec.deserialize(hashMapCodec.serialize(Map.of("name", "x"), com.datastax.driver.core.ProtocolVersion.V4),
                com.datastax.driver.core.ProtocolVersion.V4)));
    }

    public static final class FoldedMap extends TreeMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public FoldedMap() {
            super(String.CASE_INSENSITIVE_ORDER);
        }
    }

    @Test
    void rowMapsRejectDistinctColumnsThatTheMapConsidersEqual() {
        final String[] names = { "UPC", "upc" };
        final Row v4 = v4Row(names, null, "second");
        final var v3 = v3Row(names, null, "second");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap(v4, ignored -> new FoldedMap()));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3, ignored -> new FoldedMap()));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(v4Result(v4), FoldedMap.class));
        assertThrows(IllegalArgumentException.class, () -> com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), FoldedMap.class));
        // Extra entries supplied by the caller can mask a collision in the result size.
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toMap(v4, ignored -> {
            final FoldedMap map = new FoldedMap();
            map.put("tag", "preset");
            return map;
        }));

        final String[] repeated = { "upc", "upc" };
        assertEquals(Map.of("upc", "second"), CassandraExecutor.toMap(v4Row(repeated, "first", "second"), ignored -> new FoldedMap()));
        assertEquals(Map.of("upc", "second"),
                com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(repeated, "first", "second"), ignored -> new FoldedMap()));
    }

    @Test
    void readingFieldsDoesNotReorderTheCallersAccessOrderedMap() throws ReflectiveOperationException {
        final LinkedHashMap<String, String> source = new LinkedHashMap<>(4, 0.75f, true);
        source.put("first", "one");
        source.put("second", "two");
        final List<String> initial = List.copyOf(source.keySet());
        final var v4 = CassandraExecutor.UDTCodec.create(v4UdtType("second", "first"), Map.class);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec.create(v3UdtType("second", "first"), Map.class);

        final Map<String, String> expected = Map.of("first", "one", "second", "two");
        assertEquals(expected, v4.decode(v4.encode(source, ProtocolVersion.V4), ProtocolVersion.V4));
        assertEquals(initial, List.copyOf(source.keySet()));
        final var protocol = com.datastax.driver.core.ProtocolVersion.V4;
        assertEquals(expected, v3.deserialize(v3.serialize(source, protocol), protocol));
        assertEquals(initial, List.copyOf(source.keySet()));
        assertEquals(List.of("two", "one"), List.of(CassandraExecutorBase.namedParameterValues(source, 2, true, List.of("second", "first")::get)));
        assertEquals(initial, List.copyOf(source.keySet()));
    }

    @Test
    void udtMapCodecsRejectDistinctFieldsThatTheMapConsidersEqual() throws ReflectiveOperationException {
        final var type4 = v4UdtType("UPC", "upc");
        final var bytes4 = com.datastax.oss.driver.api.core.type.codec.TypeCodecs.udtOf(type4).encode(type4.newValue("same", "same"), ProtocolVersion.V4);
        final var v4 = CassandraExecutor.UDTCodec.create(type4, FoldedMap.class);
        assertThrows(IllegalArgumentException.class, () -> v4.decode(bytes4, ProtocolVersion.V4));

        final var type3 = v3UdtType("UPC", "upc");
        final var protocol = com.datastax.driver.core.ProtocolVersion.V4;
        final var bytes3 = com.datastax.driver.core.TypeCodec.userType(type3).serialize(type3.newValue().setString(0, "same").setString(1, "same"), protocol);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec.create(type3, FoldedMap.class);
        assertThrows(IllegalArgumentException.class, () -> v3.deserialize(bytes3, protocol));
    }

    @Test
    void immutableMapRowsFinishNestedRowsButLeaveOrdinaryCellsUntouched() throws ReflectiveOperationException {
        final String[] fields = { "nested", "payload", "address" };
        final String[] inner = { "key" };
        final Map<String, String> payload = new HashMap<>(Map.of("data", "raw"));
        final var address4 = v4UdtType().newValue("here");
        final var address3 = v3UdtType().newValue().setString(0, "here");
        final Row v4 = v4Row(fields, v4Row(inner, "value"), payload, address4);
        final var v3 = v3Row(fields, v3Row(inner, "value"), payload, address3);
        for (final Class<?> rowType : List.of(ImmutableMap.class, ImmutableBiMap.class)) {
            final Map<?, ?> result4 = assertInstanceOf(Map.class, CassandraExecutor.toList(v4Result(v4), rowType).getFirst());
            final Map<?, ?> result3 = assertInstanceOf(Map.class,
                    com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toList(v3Result(v3), rowType).getFirst());
            assertSame(address4, result4.get("address"));
            assertSame(address3, result3.get("address"));
            for (final Map<?, ?> mapped : List.of(result4, result3)) {
                assertSame(payload, mapped.get("payload"));
                final Map<?, ?> nested = assertInstanceOf(Map.class, mapped.get("nested"));
                assertInstanceOf(rowType, nested);
                assertEquals(Map.of("key", "value"), nested);
                assertThrows(UnsupportedOperationException.class, nested::clear);
            }
        }
    }

    @Test
    void customMapSuppliersKeepTheirOwnMapsAtEveryDepth() {
        final String[] fields = { "nested", "value" };
        final String[] inner = { "key" };
        final List<Integer> sizes = new ArrayList<>();
        final List<Map<String, Object>> maps = new ArrayList<>();
        final IntFunction<Map<String, Object>> supplier = size -> {
            sizes.add(size);
            final Map<String, Object> map = new LinkedHashMap<>(size);
            maps.add(map);
            return map;
        };
        final var v4 = CassandraExecutor.toMap(v4Row(fields, v4Row(inner, "first"), "outer"), supplier);
        final var v3 = com.landawn.abacus.da.cassandra.v3.CassandraExecutor.toMap(v3Row(fields, v3Row(inner, "second"), "outer"), supplier);
        assertEquals(List.of(2, 1, 2, 1), sizes);
        assertSame(maps.get(0), v4);
        assertSame(maps.get(1), v4.get("nested"));
        assertSame(maps.get(2), v3);
        assertSame(maps.get(3), v3.get("nested"));
    }

    // ---------------------------------------------------------------- helpers

    private static void assertRejected(final IllegalArgumentException e, final String kind, final String name, final Class<?> mapClass) {
        assertTrue(e.getMessage().startsWith(kind + " (" + name + ", null) is not accepted by the row map " + mapClass.getName()), e.getMessage());
        assertInstanceOf(NullPointerException.class, e.getCause());
    }

    private static void assertRejectedByCollection(final IllegalArgumentException e, final String kind, final String name, final Class<?> collectionClass) {
        assertEquals(kind + " (" + name + ", null) is not accepted by the row collection " + collectionClass.getName(), e.getMessage());
        assertInstanceOf(NullPointerException.class, e.getCause());
    }

    private static Row v4Row(final String[] names, final Object... values) {
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(DataTypes.TEXT);
            when(row.getObject(i)).thenReturn(values[i]);
        }

        return row;
    }

    private static ResultSet v4Result(final Row... rows) {
        final ResultSet result = mock(ResultSet.class);
        final ColumnDefinitions metadata = rows[0].getColumnDefinitions();
        when(result.getColumnDefinitions()).thenReturn(metadata);
        when(result.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(result.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(result.all()).thenReturn(Arrays.asList(rows));
        return result;
    }

    private static UserDefinedType v4UdtType() {
        return v4UdtType("name");
    }

    private static UserDefinedType v4UdtType(final String... names) {
        final CodecRegistry registry = new DefaultCodecRegistry("consolidation-review-udt");

        return new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("named"), false,
                Arrays.stream(names).map(CqlIdentifier::fromInternal).toList(), Collections.nCopies(names.length, DataTypes.TEXT), new AttachmentPoint() {
                    @Override
                    public ProtocolVersion getProtocolVersion() {
                        return ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return registry;
                    }
                });
    }

    private static com.datastax.driver.core.Row v3Row(final String[] names, final Object... values) {
        final com.datastax.driver.core.Row row = mock(com.datastax.driver.core.Row.class);
        final com.datastax.driver.core.ColumnDefinitions columns = mock(com.datastax.driver.core.ColumnDefinitions.class);
        when(row.getColumnDefinitions()).thenReturn(columns);
        when(columns.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            when(columns.getName(i)).thenReturn(names[i]);
            when(columns.getType(i)).thenReturn(com.datastax.driver.core.DataType.text());
            when(row.getObject(i)).thenReturn(values[i]);
        }

        return row;
    }

    private static com.datastax.driver.core.ResultSet v3Result(final com.datastax.driver.core.Row... rows) {
        final com.datastax.driver.core.ResultSet result = mock(com.datastax.driver.core.ResultSet.class);
        final com.datastax.driver.core.ColumnDefinitions metadata = rows[0].getColumnDefinitions();
        when(result.getColumnDefinitions()).thenReturn(metadata);
        when(result.getAvailableWithoutFetching()).thenReturn(rows.length);
        when(result.iterator()).thenAnswer(invocation -> Arrays.asList(rows).iterator());
        when(result.all()).thenReturn(Arrays.asList(rows));
        when(result.one()).thenReturn(rows[0]);
        return result;
    }

    private static com.datastax.driver.core.UserType v3UdtType() throws ReflectiveOperationException {
        return v3UdtType("name");
    }

    private static com.datastax.driver.core.UserType v3UdtType(final String... names) throws ReflectiveOperationException {
        // Driver 3 exposes UDT metadata only through cluster discovery; construct the real metadata offline.
        final var fieldConstructor = com.datastax.driver.core.UserType.Field.class.getDeclaredConstructor(String.class,
                com.datastax.driver.core.DataType.class);
        fieldConstructor.setAccessible(true);
        final var typeConstructor = com.datastax.driver.core.UserType.class.getDeclaredConstructor(String.class, String.class, boolean.class,
                java.util.Collection.class, com.datastax.driver.core.ProtocolVersion.class, com.datastax.driver.core.CodecRegistry.class);
        typeConstructor.setAccessible(true);

        final List<com.datastax.driver.core.UserType.Field> fields = new ArrayList<>();
        for (final String name : names) {
            fields.add(fieldConstructor.newInstance(name, com.datastax.driver.core.DataType.text()));
        }
        return typeConstructor.newInstance("ks", "named", false, fields, com.datastax.driver.core.ProtocolVersion.V4,
                new com.datastax.driver.core.CodecRegistry());
    }
}
