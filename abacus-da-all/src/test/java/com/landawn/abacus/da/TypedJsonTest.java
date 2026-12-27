package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.SequencedCollection;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.function.BiFunction;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlConfig;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.BoundedBeanFixtures.Address;
import com.landawn.abacus.da.BoundedBeanFixtures.BoundedList;
import com.landawn.abacus.da.BoundedBeanFixtures.BoundedOuter;
import com.landawn.abacus.da.BoundedBeanFixtures.Box;
import com.landawn.abacus.da.BoundedBeanFixtures.Holder;
import com.landawn.abacus.da.BoundedBeanFixtures.Root;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.parser.JsonDeserConfig;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.type.AbstractType;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.ImmutableBiMap;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u;
import com.landawn.abacus.util.u.Nullable;

class TypedJsonTest {
    private static final String EXACT = "9007199254740993.1234567890";
    private static final BigDecimal DECIMAL = new BigDecimal(EXACT);
    private static final Map<String, BiFunction<String, Type<?>, Object>> READERS = Map.of("read", TypedJson::read, "readStored", TypedJson::readStored,
            "readExact", TypedJson::readExact);

    // ---- withAdapter / forCells / decode ----------------------------------------------------------------------------

    @Test
    void anAdapterCanReadALegacyTupleInPlaceOfTheDeclaredBean() {
        final List<String> seen = new ArrayList<>();
        final var reader = TypedJson.withAdapter(new RecordingAdapter(Composite.class, seen));
        final String tuple = "[\"Elm\", \"" + EXACT + "\"]";
        assertEquals(new Composite("Elm", DECIMAL), reader.decode(tuple, Type.of(Composite.class), false));
        assertEquals(List.of(tuple), seen);
    }

    @Test
    void copyOnWriteSetsReportBothInteriorAndTrailingDuplicatesToTheAdapter() {
        final List<String> rejected = new ArrayList<>();
        final var reader = TypedJson.withAdapter(new TypedJson.Adapter() {
            @Override
            public boolean handles(final Type<?> type) {
                return type.javaType() == CopyOnWriteArraySet.class || type.javaType() == String.class;
            }

            @Override
            public Object readScalar(final String text, final Type<?> type, final boolean key) {
                assertTrue(key);
                return text.toLowerCase(Locale.ROOT);
            }

            @Override
            public void checkSet(final StoredJson input, final BitSet omitted, final Type<?> type) {
                omitted.stream().forEach(index -> rejected.add(index + "=" + input.get(index).text()));
            }
        });
        final var type = Type.of("java.util.concurrent.CopyOnWriteArraySet<String>");
        final var result = reader.decode("[\"A\",\"a\",\"b\",\"A\",\"C\",\"c\"]", type, false);
        assertInstanceOf(CopyOnWriteArraySet.class, result);
        assertEquals(List.of("a", "b", "c"), List.copyOf((Set<?>) result));
        assertEquals(List.of("1=a", "3=A", "5=c"), rejected);
    }

    @Test
    void customBeanKeyDecodersOnlyHandleSelectedFields() {
        final String json = "{\"code\":\"abcd\",\"amount\":1.00}";
        final var type = Type.of(Composite.class);
        final List<String> seen = new ArrayList<>();
        final var reader = TypedJson.withAdapter(new RecordingAdapter(String.class, seen));
        assertEquals(new Composite("ABCD", new BigDecimal("1.00")), reader.decode(json, type, true));
        assertEquals(new Composite("ABCD", 1.0d), reader.decode(json, type, false));
        assertEquals(List.of("abcd", "abcd"), seen);
        assertEquals(new Composite("abcd", 1.0d), TypedJson.readStored(json, type));
    }

    @Test
    void adapterDecoderReceivesOnlySelectedNonNullValuesInWireOrder() {
        final List<String> seen = new ArrayList<>();
        final String text = "{\"raw_value\":1,\"reading\":null,\"unknown\":4,\"raw_value\":\"" + EXACT + "\"}";
        final var reader = TypedJson.withAdapter(new RecordingAdapter(Number.class, seen));
        final var row = reader.decode(text, Type.of(Metric.class), false);

        assertEquals(List.of("1", EXACT), seen);
        assertEquals(new Metric(DECIMAL), row);
    }

    @Test
    void anAdapterStillReceivesPlainScalarElements() {
        final List<String> seen = new ArrayList<>();
        final var reader = TypedJson.withAdapter(new RecordingAdapter(String.class, seen));
        assertEquals(new Codes(List.of("AB", "CD"), List.of(1, 2)), reader.decode("{\"codes\":[\"ab\",\"cd\"],\"counts\":[1,2]}", Type.of(Codes.class)));
        assertEquals(List.of("ab", "cd"), seen);
        assertEquals(new Codes(List.of("ab", "cd"), List.of(1, 2)), TypedJson.readStored("{\"codes\":[\"ab\",\"cd\"],\"counts\":[1,2]}", Type.of(Codes.class)));
    }

    // ---- checkSingletonTarget / singletonTarget / singleton promotion -----------------------------------------------

    @Test
    void singletonTargetDistinguishesFiniteNestedArgumentsFromAnExpandingType() {
        final var layers = ParserUtil.getBeanInfo(AmountLayers.class).getPropInfo("layers").jsonXmlType;
        assertEquals(Number.class, TypedJson.singletonTarget(layers).javaType());
        assertEquals(long.class, TypedJson.singletonTarget(Type.of("List<JdkOptional<long[]>>")).javaType());
        assertEquals(String.class, TypedJson.singletonTarget(Type.of("Iterable<String>")).javaType());
        assertNull(TypedJson.singletonTarget(null));
        assertNull(TypedJson.singletonTarget(Type.of(Tree.class)));

        final var growing = Type.of(Expanding.class.getName() + "<Long>");
        assertNull(TypedJson.singletonTarget(growing));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.checkSingletonTarget(growing));
        assertDoesNotThrow(() -> TypedJson.checkSingletonTarget(null));

        assertTrue(TypedJson.containsArgument(Type.of(String[].class), Type.of(String.class)));
        assertFalse(TypedJson.containsArgument(Type.of(String[].class), Type.of(Integer.class)));
        assertTrue(TypedJson.containsArgument(Type.of("List<String>[]"), Type.of(String.class)));
        assertTrue(TypedJson.containsArgument(Type.of("List<String>"), Type.of(String.class)));
        assertTrue(TypedJson.containsArgument(Type.of("List<List<String>>"), Type.of(String.class)));
        assertFalse(TypedJson.containsArgument(Type.of("List<String>"), Type.of(Integer.class)));
    }

    @Test
    void scalarCollectionMembersStillUseInheritedArgumentsAndNumberInference() {
        final String json = "{\"counts\":[7,\"8\"],\"values\":[" + EXACT + "]}";
        for (final boolean stored : List.of(false, true)) {
            final var type = Type.of(SingletonFields.class);
            final var bean = (SingletonFields) (stored ? TypedJson.readStored(json, type) : TypedJson.read(json, type));
            assertEquals(List.of(List.of(7L), List.of(8L)), bean.counts());
            assertEquals(List.of(Optional.of(List.of(DECIMAL))), bean.values());
        }
        assertEquals(List.of(List.of(DECIMAL)), TypedJson.readStored(EXACT, Type.of("List<List<Number>>")));
        assertEquals(List.of(List.of(DECIMAL)), TypedJson.readStored("[" + EXACT + "]", Type.of("List<List<Number>>")));
    }

    @Test
    void singletonPromotionCanReachTheSameCollectionClassThroughAnArrayArgument() {
        final var result = (AmountLayers) TypedJson.readStored("{\"layers\":" + EXACT + "}", Type.of(AmountLayers.class));
        final Nested<Number>[][] grid = result.layers().getFirst().getFirst();
        assertEquals(1, grid.length);
        assertEquals(1, grid[0].length);
        assertEquals(List.of(List.of(DECIMAL)), grid[0][0]);
    }

    @Test
    void promotingAScalarToASingletonCannotLoopThroughRecursiveTypes() {
        final var tree = Type.of(Tree.class);
        assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored("7", tree));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.read("[7]", tree));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored("{\"trees\":[7]}", Type.of(SingletonFields.class)));
        final var nested = Type.of("List<List<Number>>");
        assertEquals(List.of(List.of(7)), TypedJson.readStored("[7]", nested));
    }

    @Test
    void selfBoundedElementsAcceptFiniteArraysButCannotConsumeAScalar() {
        final Type<?> tree = Type.of(BoundedTree.class);
        assertNull(TypedJson.singletonTarget(tree));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored("[7]", tree));
        final var result = (BoundedTree<?>) TypedJson.readStored("[[[]],[]]", tree);
        assertEquals(List.of(List.of(List.of()), List.of()), result);
    }

    // ---- readExact --------------------------------------------------------------------------------------------------

    @Test
    void immutableContainersKeepTheirSerializedEncounterOrderWithinKeys() {
        final String entry = "{\"z\":1,\"a\":2,\"q\":3}";
        final String members = "[15,11,2,4]";
        final var map = (Map<?, ?>) TypedJson.readExact(entry, Type.of("ImmutableMap<String,Integer>"));
        final var set = (Set<?>) TypedJson.readExact(members, Type.of("ImmutableSet<Integer>"));
        assertEquals(List.of("z", "a", "q"), List.copyOf(map.keySet()));
        assertEquals(List.of(15, 11, 2, 4), List.copyOf(set));
        assertThrows(UnsupportedOperationException.class, map::clear);
        assertThrows(UnsupportedOperationException.class, set::clear);
        final String nested = "{\"k\":[" + entry + "]}";
        final var outer = (Map<?, ?>) TypedJson.readExact(nested, Type.of("Map<String,ImmutableSet<ImmutableMap<String,Integer>>>"));
        assertEquals(List.of("z", "a", "q"), List.copyOf(((Map<?, ?>) ((Set<?>) outer.get("k")).iterator().next()).keySet()));
    }

    @Test
    void structuredKeysRetainSignificantTrailingZerosThroughMapsAndWrappers() {
        final var key = (Key) TypedJson.readExact("""
                {"numbers":[1.00, 1.0, 1, -0.0, 1E+8], "values":{"1.0":2.000, "1.00":3.000}, "wrapped":[4.000, null]}
                """, Type.of(Key.class));

        assertEquals(List.of(new BigDecimal("1.00"), 1.0d, 1, -0.0d, new BigDecimal("1E+8")), key.numbers());
        assertEquals(List.of(1.0d, new BigDecimal("1.00")), List.copyOf(key.values().keySet()));
        assertEquals(List.of(new BigDecimal("2.000"), new BigDecimal("3.000")), List.copyOf(key.values().values()));
        assertEquals(List.of(Optional.of(new BigDecimal("4.000")), Optional.empty()), key.wrapped());
        assertEquals(new BigDecimal("1.00"), TypedJson.readExact("1.00", Type.of(Number.class)));

        // Non-key fields keep ordinary Number inference. Reading a key must not change cached metadata for later rows.
        assertEquals(List.of(1.0d), read("[1.00]", "values"));
        assertThrows(IllegalArgumentException.class, () -> read("{\"1.00\":1,\"1.0\":2}", "prices"));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.readExact("{\"01\":1,\"1\":2}", Type.of("Map<Integer, Integer>")));
    }

    @Test
    void unorderedInterfaceKeysRetainSourceOrderAtEveryContainerDepth() {
        final String text = """
                {"groups":[{"z":[15, 2, 1], "a":[7, 3]}], "labels":{"t":"1", "b":"2"}}
                """;
        final var row = (OrderedKey) TypedJson.readExact(text, Type.of(OrderedKey.class));
        final var group = row.groups().getFirst();
        assertEquals(List.of("z", "a"), List.copyOf(group.keySet()));
        assertEquals(List.of(15L, 2L, 1L), List.copyOf(group.get("z")));
        assertEquals(List.of(7L, 3L), List.copyOf(group.get("a")));
        assertEquals(List.of("t", "b"), List.copyOf(row.labels().keySet()));
    }

    @Test
    void concreteKeyDeclarationsRetainSourceOrderWhenTheyAcceptLinkedContainers() {
        final String json = """
                {"labels": {"z": 7, "a": 2}, "numbers": [15, 3], "days": ["MONDAY", "FRIDAY"]}
                """.strip();
        final var key = (ConcreteKey) TypedJson.readExact(json, Type.of(ConcreteKey.class));
        assertEquals(json, N.toJson(key));
        assertEquals(EnumSet.of(java.time.DayOfWeek.MONDAY, java.time.DayOfWeek.FRIDAY), key.days());
        assertTrue(((ConcreteKey) TypedJson.readExact("{\"days\":[]}", Type.of(ConcreteKey.class))).days().isEmpty());
    }

    @Test
    void keyReadsRestoreSpecialNumbersInPlainAndWrappedPositions() {
        final var number = Type.of(Number.class);
        final var wrapped = Type.of("java.util.Optional<Number>");
        for (final Double special : List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
            assertEquals(special, TypedJson.readExact(special.toString(), number));
            assertEquals(java.util.Optional.of(special), TypedJson.readExact(special.toString(), wrapped));
        }
        assertEquals(List.of(Double.NEGATIVE_INFINITY, Double.NaN), TypedJson.readExact("[\"-Infinity\", \"NaN\"]", Type.of("List<Number>")));
        assertThrows(NumberFormatException.class, () -> TypedJson.read("NaN", number));
        assertThrows(NumberFormatException.class, () -> TypedJson.readExact("nan", number));
    }

    @Test
    void keyReadsPreserveUntypedTokenKindsAndNestedEntryOrder() {
        final String text = """
                {"z": [3.00, "3.00", true, "true", null, "null"], "a": {"z": "007", "b": 2.00}}
                """.strip();
        final var decoded = (Map<?, ?>) TypedJson.readExact(text, Type.of(Map.class));
        assertEquals(List.of("z", "a"), List.copyOf(decoded.keySet()));
        assertEquals(Arrays.asList(new BigDecimal("3.00"), "3.00", true, "true", null, "null"), decoded.get("z"));
        assertEquals(List.of("z", "b"), List.copyOf(((Map<?, ?>) decoded.get("a")).keySet()));
        assertEquals(text, N.toJson(decoded));
    }

    @Test
    void untypedMapKeysRetainStructuredAndQuotedFormsEvenWhenTheirTextMatches() {
        final Map<Object, Object> original = new LinkedHashMap<>();
        original.put(List.of(DECIMAL), "a");
        original.put("[" + EXACT + "]", "quoted");
        original.put(List.of(new BigDecimal("1.00")), List.of(new BigDecimal("2.00")));
        original.put(List.of(1.0d), null);
        original.put(Map.of("a", DECIMAL), Map.of("v", "true"));

        final String text = N.stringOf(original);
        final var decoded = (Map<?, ?>) TypedJson.readExact(text, Type.of(Map.class));
        assertEquals(original, decoded);
        assertEquals(text, N.stringOf(decoded));
        assertEquals(Map.of("[1.0]", "value"), TypedJson.readExact("{\"[1.0]\":\"value\"}", Type.of(Map.class)));
    }

    @Test
    void untypedOptionalKeysKeepEachJsonKindIncludingQuotedContainerText() {
        final Type<?> type = Type.of("List<java.util.Optional<Object>>");
        final String text = "[[1.00],\"[1.00]\",true,\"true\",1.00,\"1.00\",null]";
        final BigDecimal scaled = new BigDecimal("1.00");
        assertEquals(List.of(Optional.of(List.of(scaled)), Optional.of("[1.00]"), Optional.of(true), Optional.of("true"), Optional.of(scaled),
                Optional.of("1.00"), Optional.empty()), TypedJson.readExact(text, type));

        final var strings = Type.of("Map<Object,String>");
        assertEquals(Map.of("a", "[1,2]"), TypedJson.readStored("{\"a\":\"[1,2]\"}", strings));
        assertEquals(Map.of("a", "[1,2]"), TypedJson.readExact("{\"a\":\"[1,2]\"}", strings));
    }

    @Test
    void readExactHandlesTopLevelObjectAndPlainTextConsistentlyWithReadStored() {
        assertEquals("[hello", TypedJson.readExact("[hello", Type.of(Object.class)));
        assertEquals("[1.00]", TypedJson.readExact("[1.00]", Type.of(Object.class)));
        assertEquals(Optional.of("[hello"), TypedJson.readExact("[hello", Type.of("java.util.Optional<Object>")));
        assertEquals("It's NaN", TypedJson.readStored("It's NaN", Type.of(Object.class)));
        assertFalse(TypedJson.requiresStoredRead(Type.of("List<String>"), "It's NaN"));
    }

    // ---- readStored -------------------------------------------------------------------------------------------------

    @Test
    void untypedSetKeysDistinguishBareNonfiniteValuesFromQuotedText() {
        final String text = "[NaN,\"NaN\",Infinity,\"Infinity\",-Infinity,\"-Infinity\"]";
        final var expected = List.of(Double.NaN, "NaN", Double.POSITIVE_INFINITY, "Infinity", Double.NEGATIVE_INFINITY, "-Infinity");
        for (final String name : List.of("Set<Object>", "ImmutableSet<Object>", "java.util.SequencedSet<Object>")) {
            final Type<?> type = Type.of(name);
            assertEquals(expected, List.copyOf((Set<?>) TypedJson.readStored(text, type)));
            assertEquals(expected, List.copyOf((Set<?>) TypedJson.readExact(text, type)));
        }
    }

    @Test
    void ordinaryStoredValuesKeepTheJsonKindOfNonFiniteNumbers() {
        final String json = "[NaN,\"NaN\",Infinity,\"Infinity\",-Infinity,\"-Infinity\"]";
        final var expected = List.of(Double.NaN, "NaN", Double.POSITIVE_INFINITY, "Infinity", Double.NEGATIVE_INFINITY, "-Infinity");
        assertEquals(expected, TypedJson.readStored(json, Type.of("List<Object>")));
        assertArrayEquals(expected.toArray(), (Object[]) TypedJson.readStored(json, Type.of(Object[].class)));
        assertEquals(expected.stream().map(Optional::of).toList(), TypedJson.readStored(json, Type.of("List<java.util.Optional<Object>>")));
        assertEquals(Map.of(1, Double.NaN, 2, "NaN"), TypedJson.readStored("{\"1\":NaN,\"2\":\"NaN\"}", Type.of("Map<Integer,Object>")));
        assertEquals(Map.of("values", expected), TypedJson.readStored("{\"values\":" + json + "}", Type.of("Map<String,Object>")));
        assertEquals("NaN", StoredJson.parse("NaN").scalar());
        assertEquals(expected, TypedJson.readStored(json.substring(1, json.length() - 1), Type.of("List<Object>")));
        assertTrue(TypedJson.requiresStoredRead(Type.of("List<Object>"), json));
        assertFalse(TypedJson.requiresStoredRead(Type.of("List<Object>"), "[\"NaN\",\"Infinity\"]"));
    }

    @Test
    void nestedSingletonNonFiniteNumbersAreDoublesLikeExplicitArrays() {
        final List<Object> special = List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY);
        final List<String> spellings = List.of("NaN", "Infinity", "-Infinity");
        for (int i = 0; i < spellings.size(); i++) {
            final String token = spellings.get(i);
            final Object value = special.get(i);
            for (final String container : List.of("List<Object>", "java.util.Collection<Object>", "Set<Object>")) {
                final Type<?> type = Type.of("Map<String," + container + ">");
                final Map<?, ?> bracketed = (Map<?, ?>) TypedJson.readStored("{\"a\":[" + token + "]}", type);
                final Map<?, ?> singleton = (Map<?, ?>) TypedJson.readStored("{\"a\":" + token + "}", type);
                assertEquals(List.of(value), List.copyOf((java.util.Collection<?>) bracketed.get("a")), container + " " + token);
                assertEquals(List.of(value), List.copyOf((java.util.Collection<?>) singleton.get("a")), container + " " + token);
            }
            final Map<?, ?> array = (Map<?, ?>) TypedJson.readStored("{\"a\":" + token + "}", Type.of("Map<String,Object[]>"));
            assertArrayEquals(new Object[] { value }, (Object[]) array.get("a"), token);

            assertEquals(List.of(List.of(value), List.of(value)), TypedJson.readStored("[[" + token + "]," + token + "]", Type.of("List<List<Object>>")));
            assertEquals(List.of(List.of(value)), TypedJson.readStored(token, Type.of("List<List<Object>>")));
            assertEquals(List.of(List.of(value)), TypedJson.readExact(token, Type.of("List<List<Object>>")));
        }

        // Quoted spellings remain text, and the ordinary reader keeps the codec's text reading.
        assertEquals(Map.of("a", List.of("NaN")), TypedJson.readStored("{\"a\":\"NaN\"}", Type.of("Map<String,List<Object>>")));
        assertEquals(Map.of("a", List.of("NaN")), TypedJson.read("{\"a\":NaN}", Type.of("Map<String,List<Object>>")));
        assertEquals(List.of(List.of("NaN")), TypedJson.read("[NaN]", Type.of("List<List<Object>>")));
    }

    @Test
    void valuesOfBidirectionalMapsAreKeysInTheInverseMap() {
        final BigDecimal scaled = new BigDecimal("1.00");
        for (final String cls : List.of("BiMap", "ImmutableBiMap")) {
            final Type<?> type = Type.of(cls + "<String,Number>");
            final String text = "{\"a\":1.0,\"b\":1.00}";
            assertEquals(Map.of("a", 1d, "b", scaled), TypedJson.readStored(text, type));
            assertEquals(Map.of("a", 1d, "b", scaled), TypedJson.readExact(text, type));
            assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored("{\"a\":1.00,\"b\":1.00}", type));
            final var nested = Type.of("List<" + cls + "<String,List<Number>>>");
            assertEquals(List.of(Map.of("a", List.of(1d), "b", List.of(scaled))), TypedJson.readStored("[{\"a\":[1.0],\"b\":[1.00]}]", nested));
        }
    }

    @Test
    void versionedNumbersUseTheDeclaredPayloadTypeInBeansMapsAndArrays() {
        final HBaseColumn<Number> price = HBaseColumn.valueOf(DECIMAL, 70);
        final HBaseColumn<Number> negativeInfinity = HBaseColumn.valueOf(Double.NEGATIVE_INFINITY, 3);
        final PriceHistory history = new PriceHistory(price, Optional.of(price), Arrays.asList(price, null, negativeInfinity));
        final Type<?> type = Type.of(PriceHistory.class);
        assertTrue(TypedJson.requiresTypedRead(type));
        assertEquals(history, TypedJson.readStored(N.stringOf(history), type));
        assertEquals(price, TypedJson.read("70:" + EXACT, Type.of("HBaseColumn<Number>")));
        assertEquals(Map.of(70L, price), TypedJson.readStored(N.stringOf(Map.of(70L, price)), Type.of("Map<Long, HBaseColumn<Number>>")));
        assertArrayEquals(history.values().toArray(), (Object[]) TypedJson.readStored(N.stringOf(history.values()), Type.of("HBaseColumn<Number>[]")));
    }

    @Test
    void versionedStructuredValuesAndKeysRetainOrderAndDecimalPrecision() {
        final HBaseColumn<Number> price = HBaseColumn.valueOf(DECIMAL, 41);
        final HBaseColumn<?> inner = HBaseColumn.valueOf(price, 52);
        final HBaseColumn<?> outer = HBaseColumn.valueOf(Map.of(17, DECIMAL), 53);
        assertEquals(inner, TypedJson.readStored(N.stringOf(inner), Type.of("HBaseColumn<HBaseColumn<Number>>")));
        assertEquals(outer, TypedJson.readStored(N.stringOf(outer), Type.of("HBaseColumn<Map<Integer, Number>>")));
        final HBaseColumn<Number> first = HBaseColumn.valueOf(1d, 1);
        final HBaseColumn<Number> second = HBaseColumn.valueOf(new BigDecimal("1.00"), 1);
        assertStoredKeys(Map.of(first, 1, second, 2), Type.of("Map<HBaseColumn<Number>, Integer>"));
        assertStoredKeys(Collections.singletonMap(null, 1), Type.of("Map<HBaseColumn<Number>, Integer>"));
        final Map<String, Integer> ordered = new LinkedHashMap<>();
        ordered.put("z", 7);
        ordered.put("a", 2);
        assertStoredKeys(Map.of(HBaseColumn.valueOf(ordered, 2), 1), Type.of("Map<HBaseColumn<Map<String, Integer>>, Integer>"));
    }

    @Test
    void versionedUntypedContainersDistinguishBareNonFiniteNumbersFromText() {
        final List<Object> values = List.of(Double.NaN, "NaN", Double.POSITIVE_INFINITY, 1);
        final HBaseColumn<List<Object>> column = HBaseColumn.valueOf(values, 5);
        final HBaseColumn<Map<String, Object>> fields = HBaseColumn.valueOf(Map.of("a", Double.NaN, "b", "NaN"), 6);
        assertEquals(column, TypedJson.readStored(N.stringOf(column), Type.of("HBaseColumn<List<Object>>")));
        assertEquals(fields, TypedJson.readStored(N.stringOf(fields), Type.of("HBaseColumn<Map<String, Object>>")));
        // Inside a document the payload is part of a quoted string.
        assertEquals(List.of(column), TypedJson.readStored(N.stringOf(List.of(column)), Type.of("List<HBaseColumn<List<Object>>>")));
        assertEquals(Map.of("k", column), TypedJson.readStored(N.stringOf(Map.of("k", column)), Type.of("Map<String, HBaseColumn<List<Object>>>")));
        final var versions = new Versions(column, values);
        assertEquals(versions, TypedJson.readStored(N.stringOf(versions), Type.of(Versions.class)));

        final String loose = Type.of(LooseTopic.class).name();
        for (final String payload : List.of("List", "Object[]", "Map<String, List<Object>>", "java.util.Optional<List<Object>>", loose)) {
            assertTrue(TypedJson.requiresTypedRead(Type.of("HBaseColumn<" + payload + ">")), payload);
        }
        // A payload without an untyped position keeps the ordinary column codec, and an Object payload is text.
        final String topic = Type.of(Topic.class).name();
        for (final String payload : List.of("Object", "java.util.Optional<Object>", "List<Long>", "String[]", "Map<String, List<Double>>", topic)) {
            assertFalse(TypedJson.requiresTypedRead(Type.of("HBaseColumn<" + payload + ">")), payload);
        }
        assertEquals(HBaseColumn.valueOf("NaN", 5), TypedJson.readStored("5:NaN", Type.of("HBaseColumn<Object>")));
    }

    @Test
    void versionedNullEmptyAndPopulatedWrappersRemainDistinct() {
        final var values = List.of(HBaseColumn.valueOf(null, 2), HBaseColumn.valueOf(Optional.empty(), 3), HBaseColumn.valueOf(Optional.of(DECIMAL), 4));
        final Type<?> type = Type.of("List<HBaseColumn<java.util.Optional<Number>>>");
        assertEquals(values, TypedJson.readStored(N.stringOf(values), type));
        assertEquals(values, TypedJson.readExact(N.stringOf(values), type));
        assertNull(TypedJson.readStored("", Type.of("HBaseColumn<Number>")));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored("no version", Type.of("HBaseColumn<Number>")));
        assertThrows(NumberFormatException.class, () -> TypedJson.readStored("5:bad number", Type.of("HBaseColumn<Number>")));
        final var literal = HBaseColumn.valueOf("\\~abacus-hbase-column:v1~N", 5);
        assertFalse(TypedJson.requiresTypedRead(Type.of("HBaseColumn<String>")));
        assertEquals(literal, TypedJson.readStored(N.stringOf(literal), Type.of("HBaseColumn<String>")));
    }

    @Test
    void aClassWithoutATextCodecIsRejectedInsteadOfLeavingItsTextInAWrapperOrContainer() {
        final Map<String, String> documents = new LinkedHashMap<>();
        documents.put("java.time.Year", "2024");
        documents.put("Optional<java.time.Year>", "2024");
        documents.put("java.util.Optional<Nullable<java.time.Year>>", "2024");
        documents.put("HBaseColumn<java.time.Year>", "5:2024");
        documents.put("Set<java.time.Year>", "[\"2024\"]");
        documents.put("Map<Long, java.time.Year>", "{\"1\":\"2024\"}");
        documents.put("Map<java.time.Year, String>", "{\"2024\":\"a\"}");

        // read and readStored leave these to the standard JSON codec unless something else in the type needs the token reader.
        final Map<String, String> plainDocuments = new LinkedHashMap<>();
        plainDocuments.put("List<java.time.Year>", "[\"2024\"]");
        plainDocuments.put("List<Optional<java.time.Year>>", "[\"2024\"]");
        plainDocuments.put("Map<String, java.time.Year>", "{\"a\":\"2024\"}");
        plainDocuments.put("Map<String, List<Holder<java.time.Year>>>", "{\"a\":[\"2024\"]}");
        plainDocuments.keySet().forEach(declaration -> assertFalse(TypedJson.requiresTypedRead(Type.of(declaration)), declaration));

        final Type<?> years = Type.of("Set<java.time.Year>");
        READERS.forEach((name, reader) -> {
            final Map<String, String> rejected = new LinkedHashMap<>(documents);
            if (name.equals("readExact")) {
                rejected.putAll(plainDocuments);
            }
            rejected.forEach((declaration, text) -> {
                final var failure = assertThrows(IllegalArgumentException.class, () -> reader.apply(text, Type.of(declaration)), name + " " + declaration);
                assertEquals("Conversion returned java.lang.String for java.time.Year", failure.getMessage(), name + " " + declaration);
            });
            final var number = assertThrows(IllegalArgumentException.class, () -> reader.apply("[2024]", years), name);
            assertEquals("Conversion returned java.lang.Integer for java.time.Year", number.getMessage(), name);
            assertEquals(Collections.singleton(null), reader.apply("[null]", years), name);
            assertEquals(Set.of(), reader.apply("[]", years), name);
        });
    }

    @Test
    void positionsThatCanHoldTextAndNumbersKeepTheInferredValue() {
        for (final String element : List.of("Object", "java.io.Serializable", "Comparable")) {
            final Type<?> type = Type.of("List<" + element + ">");
            assertFalse(TypedJson.requiresTypedRead(type), element);
            READERS.forEach((name, reader) -> assertEquals(List.of("a", 12, true), reader.apply("[\"a\",12,true]", type), name + " " + element));
        }
        final Type<?> links = Type.of("List<java.net.URI>");
        assertFalse(TypedJson.requiresTypedRead(links));
        READERS.forEach((name, reader) -> assertEquals(List.of(java.net.URI.create("a")), reader.apply("[\"a\"]", links), name));
    }

    @Test
    void aCharSequenceReceivesTheTextOfANumberAndDoesNotRequestATypedRead() {
        final Type<?> texts = Type.of("Map<Long, CharSequence>");
        READERS.forEach((name, reader) -> assertEquals(Map.of(1L, "12", 2L, "1.50", 3L, "a"), reader.apply("{\"1\":12,\"2\":1.50,\"3\":\"a\"}", texts), name));
        final Type<?> optionalTexts = Type.of("Set<java.util.Optional<CharSequence>>");
        READERS.forEach((name, reader) -> assertEquals(Set.of(Optional.of("12")), reader.apply("[12]", optionalTexts), name));

        // Text is a valid CharSequence. An adapter parses a text column as JSON when this is true, so [draft] would not stay one element.
        final Type<?> lines = Type.of("List<CharSequence>");
        assertFalse(TypedJson.requiresTypedRead(lines));
        READERS.forEach((name, reader) -> assertEquals(Arrays.asList("12", null), reader.apply("[\"12\",null]", lines), name));
    }

    @Test
    void aTextPropertyReceivesTheJsonTextOfAnObjectOrArray() {
        // The Map<Long, String> makes the bean use the token reader. The other properties must not depend on that.
        assertTrue(TypedJson.requiresTypedRead(Type.of(TextSlots.class)));
        for (final String text : List.of("{\"a\": 1.5}", "[\"x\", 2]")) {
            READERS.forEach((name, reader) -> {
                final var slots = (TextSlots) reader.apply("{\"text\":" + text + ",\"value\":" + text + "}", Type.of(TextSlots.class));
                assertEquals(text, slots.text, name);
                assertEquals(text, slots.value, name);
            });
        }
    }

    public static class TextSlots {
        public Map<Long, String> labels;
        public CharSequence text;
        public Comparable<?> value;
    }

    @Test
    void aContainerRejectsAnAdapterResultOfAnotherClass() {
        final Type<?> years = Type.of("List<java.time.Year>");
        final java.time.Year year = java.time.Year.of(2024);
        assertEquals(List.of(year), TypedJson.convertContainer(List.of(year), years, false, (value, type) -> value));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.convertContainer(List.of("2024"), years, false, (value, type) -> value));
        assertThrows(IllegalArgumentException.class,
                () -> TypedJson.convertContainer(List.of("2024"), Type.of("java.time.Year[]"), false, (value, type) -> value));
        assertThrows(IllegalArgumentException.class,
                () -> TypedJson.convertContainer(Map.of("2024", "a"), Type.of("Map<java.time.Year, String>"), false, (value, type) -> value));
        assertThrows(IllegalArgumentException.class,
                () -> TypedJson.convertContainer(Map.of("a", "2024"), Type.of("Map<String, java.time.Year>"), false, (value, type) -> value));
    }

    @Test
    void untypedStoredMapKeysPreserveIdentityWithoutChangingValueInference() {
        final Map<Object, Number> keys = new LinkedHashMap<>();
        keys.put(List.of(new BigDecimal("1.00")), 3);
        keys.put(List.of(1.0d), 4);
        keys.put("[1.0]", 5);
        keys.put(Map.of("key", DECIMAL), 6);
        assertEquals(keys, TypedJson.readStored(N.stringOf(keys), Type.of("Map<Object, Number>")));
        assertEquals(keys, TypedJson.readStored(N.stringOf(keys), Type.of(Map.class)));
        assertEquals(Map.of(List.of(new BigDecimal("1.00")), 1.0d), TypedJson.readStored("{[1.00]:1.00}", Type.of("Map<Object, Number>")));
    }

    @Test
    void nullKeysAreIndependentOfTheValueDecoder() {
        final Map<Long, List<Number>> values = new LinkedHashMap<>();
        values.put(null, List.of(DECIMAL));
        values.put(4L, List.of(1));
        assertEquals(values, TypedJson.readStored(N.stringOf(values), Type.of("Map<Long, List<Number>>")));
        assertEquals(values, TypedJson.readExact(N.stringOf(values), Type.of("Map<Long, List<Number>>")));
        assertEquals(Map.of("null", List.of(DECIMAL)), TypedJson.readStored("{\"null\":[" + EXACT + "]}", Type.of("Map<String, List<Number>>")));
        assertThrows(NumberFormatException.class, () -> TypedJson.read(N.stringOf(values), Type.of("Map<Long, List<Number>>")));
    }

    @Test
    void aStoredNullKeyStaysDistinctFromAListContainingNull() {
        final Map<List<Number>, Integer> keys = new LinkedHashMap<>();
        keys.put(null, 1);
        keys.put(Collections.singletonList(null), 2);
        keys.put(List.of(DECIMAL), 3);
        assertStoredKeys(keys, Type.of("Map<List<Number>, Integer>"));
        assertStoredKeys(keys, Type.of("Map<Iterable<Number>, Integer>"));
    }

    @Test
    void aStoredNullKeyDoesNotCreateABeanArrayOrEmptyContainer() {
        final var types = ParserUtil.getBeanInfo(Containers.class);
        assertStoredKeys(Collections.singletonMap(null, "v"), types.getPropInfo("beanKeys").type);
        assertStoredKeys(Collections.singletonMap(null, 1L), types.getPropInfo("mapKeys").type);
        for (final String key : List.of("Set<Long>", "String[]", "int[]")) {
            assertStoredKeys(Collections.singletonMap(null, 1), Type.of("Map<" + key + ", Integer>"));
        }
    }

    @Test
    void storedNullKeysWithUnambiguousScalarTypesAreNotPassedToTheLiteralCodec() {
        for (final String key : List.of("Boolean", "Character", "java.util.UUID", "java.time.LocalDate", "java.time.Instant")) {
            assertStoredKeys(Collections.singletonMap(null, 1), Type.of("Map<" + key + ", Integer>"));
            assertStoredKeys(Map.of(Optional.empty(), 1), Type.of("Map<java.util.Optional<" + key + ">, Integer>"));
        }
    }

    @Test
    void storedNullNumericKeysRebuildTheirDeclaredWrappers() {
        final Map<?, Integer> expected = Map.of(Optional.empty(), 1, Optional.of(3L), 2);
        assertStoredKeys(expected, Type.of("Map<java.util.Optional<Long>, Integer>"));
        assertStoredKeys(Map.of(u.Optional.empty(), 1), Type.of("Map<Optional<Long>, Integer>"));
        assertStoredKeys(Map.of(java.util.OptionalInt.empty(), 1), Type.of("Map<java.util.OptionalInt, Integer>"));
        assertStoredKeys(Map.of(u.OptionalDouble.empty(), 1), Type.of("Map<OptionalDouble, Integer>"));
        assertStoredKeys(Map.of(Nullable.of(null), 1), Type.of("Map<Nullable<BigDecimal>, Integer>"));
        assertStoredKeys(Map.of(com.landawn.abacus.util.Holder.of(Optional.empty()), 1), Type.of("Map<Holder<java.util.Optional<Long>>, Integer>"));
        assertThrows(NumberFormatException.class, () -> TypedJson.read(N.stringOf(expected), Type.of("Map<java.util.Optional<Long>, Integer>")));
    }

    @Test
    void storedNullStructuredKeysRetainOuterWrappers() {
        final var beanKeys = ParserUtil.getBeanInfo(Containers.class).getPropInfo("wrappedKeys").type;
        assertStoredKeys(Map.of(Optional.empty(), "none", Optional.of(new Metric(DECIMAL)), "metric"), beanKeys);
        assertStoredKeys(Map.of(Optional.of(Optional.empty()), 1), Type.of("Map<java.util.Optional<java.util.Optional<List<Number>>>, Integer>"));
        assertStoredKeys(Map.of(Nullable.of(null), 1), Type.of("Map<Nullable<List<Number>>, Integer>"));
    }

    @Test
    void textCompatibleStoredKeysKeepTheLiteralNullSpelling() {
        for (final String key : List.of("String", "Object", "CharSequence", "java.io.Serializable")) {
            assertStoredKeys(Map.of("null", 1), Type.of("Map<" + key + ", Integer>"));
            assertStoredKeys(Map.of(Optional.of("null"), 1), Type.of("Map<java.util.Optional<" + key + ">, Integer>"));
        }
        assertStoredKeys(Map.of(Nullable.of("null"), 1), Type.of("Map<Nullable<String>, Integer>"));
    }

    @Test
    void storedNumbersKeepDistinctScalesWhereTheyDefineMembership() {
        final String elements = "[1.0,1.00,1.000,1.0]";
        final Set<Number> expected = Set.of(1.0d, new BigDecimal("1.00"), new BigDecimal("1.000"));
        assertEquals(expected, TypedJson.readStored(elements, Type.of("Set<Number>")));
        assertEquals(List.of(1.0d, 1.0d, 1.0d, 1.0d), TypedJson.readStored(elements, Type.of("List<Number>")));
        assertEquals(Set.of(Optional.of(1.0d), Optional.of(new BigDecimal("1.00")), Optional.of(new BigDecimal("1.000"))),
                TypedJson.readStored(elements, Type.of("Set<java.util.Optional<Number>>")));
        final var map = (Map<?, ?>) TypedJson.readStored("{\"1.0\":1.00,\"1.00\":2.00,\"1.000\":3.00}", Type.of("Map<Number,Number>"));
        assertEquals(expected, map.keySet());
        assertEquals(2.0d, map.get(new BigDecimal("1.00")));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored("{\"1\":1,\"01\":null}", Type.of("Map<Number,Number>")));
        assertEquals(List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY),
                TypedJson.readStored("[NaN,Infinity,-Infinity]", Type.of("List<Number>")));
    }

    @Test
    void mapsInsideObjectSlotsKeepStructuredKeyScaleAndQuotedNames() {
        final Map<Object, Integer> keys = new LinkedHashMap<>();
        keys.put(List.of(new BigDecimal("1.00")), 2);
        keys.put(List.of(new BigDecimal("1.000")), 3);
        keys.put("[1.00]", 4);
        final String text = N.stringOf(keys);
        final String array = N.stringOf(List.of(keys, text));
        final Type<?> generic = Type.of(Leaf.class.getName() + "<Object>");

        // The literal copy beside the map must remain a string even though both look like JSON.
        assertAll(() -> assertEquals(List.of(keys, text), TypedJson.readStored(array, Type.of("List<Object>"))),
                () -> assertEquals(List.of(Optional.of(keys), Optional.of(text)), TypedJson.readStored(array, Type.of("List<java.util.Optional<Object>>"))),
                () -> assertEquals(new Leaf<>(keys), TypedJson.readStored(N.stringOf(new Leaf<>(keys)), generic)),
                () -> assertEquals(Map.of(7, keys), TypedJson.readStored(N.stringOf(Map.of(7, keys)), Type.of("Map<Integer,Object>"))));
    }

    @Test
    void nestedSetsAndUntypedMapsParticipateInTheStoredReaderSelection() {
        final BigDecimal a = new BigDecimal("1.00");
        final BigDecimal b = new BigDecimal("1.000");
        for (final String type : List.of("Set<Object>", "Set<java.util.Optional<Object>>", "List<Map<Object, String>>", "Map<String, Set<Object>>",
                "Set<Map<String, Object>>", "List<BiMap<String,Object>>")) {
            assertTrue(TypedJson.requiresTypedRead(Type.of(type)), type);
        }
        final Type<?> type = Type.of(Entries.class);
        assertTrue(TypedJson.requiresTypedRead(type));
        final String text = "{\"sets\":{\"x\":[1,\"1\",1.00,1.000]},\"data\":[{[1.00]:\"a\",[1.000]:\"b\"}]}";
        final Entries expected = new Entries(Map.of("x", Set.of(1, "1", a, b)), List.of(Map.of(List.of(a), "a", List.of(b), "b")));
        assertEquals(expected, TypedJson.readStored(text, type));
        assertEquals(expected, TypedJson.readExact(text, type));
        assertEquals(expected.sets(), TypedJson.readStored("{\"x\":[1,\"1\",1.00,1.000]}", Type.of("Map<String,Set<Object>>")));
        assertEquals(Set.of(Map.of("x", a), Map.of("x", b)), TypedJson.readStored("[{\"x\":1.00},{\"x\":1.000}]", Type.of("Set<Map<String,Object>>")));
        assertEquals(Set.of(Optional.of(a), Optional.of(b)), TypedJson.readStored("[1.00,1.000]", Type.of("Set<java.util.Optional<Object>>")));
    }

    @Test
    void unquotedStringNamesAndTheirQuotedSpellingShareOneKey() {
        final var type = Type.of("Map<Object,Long>");
        for (final String json : List.of("{a:1,\"a\":2}", "{\"a\":1,a:2}")) {
            assertEquals(Map.of("a", 2L), TypedJson.readStored(json, type));
            assertEquals(Map.of("a", 2L), TypedJson.readExact(json, type));
        }
    }

    @Test
    void repeatedCompositeNamesKeepTheLastValueAndQuotedNamesStayLiteral() {
        final var list = List.of(new BigDecimal("1.00"));
        final String json = "{[1.00]:1,[1.00]:2,\"[1.00]\":3,1:4,\"1\":5,true:6,\"true\":7}";
        final Map<Object, Integer> keys = Map.of(list, 2, "[1.00]", 3, 1, 4, "1", 5, true, 6, "true", 7);
        final var wrapped = new LinkedHashMap<Optional<Object>, Integer>();
        keys.forEach((key, value) -> wrapped.put(Optional.of(key), value));
        for (final String valueType : List.of("Object", "Number", "Integer")) {
            final Type<?> direct = Type.of("Map<Object," + valueType + ">");
            final Type<?> optional = Type.of("Map<java.util.Optional<Object>," + valueType + ">");
            assertEquals(keys, TypedJson.readStored(json, direct));
            assertEquals(keys, TypedJson.readExact(json, direct));
            assertEquals(wrapped, TypedJson.readStored(json, optional));
            assertEquals(wrapped, TypedJson.readExact(json, optional));
        }
    }

    @Test
    void distinctNamesThatBecomeTheSameListKeyCannotOverwriteEachOther() {
        final Type<?> type = Type.of("Map<List<Integer>, Number>");
        assertEquals(Map.of(List.of(1), 2), TypedJson.readStored("{[1]:1,[1]:2}", type));
        for (final String input : List.of("{[1]:null,\"[1]\":2}", "{[1]:1,[\"1\"]:2}")) {
            assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored(input, type), input);
            assertThrows(IllegalArgumentException.class, () -> TypedJson.readExact(input, type), input);
        }
    }

    @Test
    void duplicateQuotedNamesAreComparedAfterEscapeDecoding() {
        final String text = "{\"a\":1,\"\\u0061\":2,\"[1]\":3,\"\\u005b1]\":4}";
        for (final String type : List.of("Object", "java.util.Optional<Object>", "Holder<Object>", "Nullable<Object>")) {
            final Type<?> map = Type.of("Map<" + type + ",Integer>");
            final String simple = "{\"a\":2,\"[1]\":4}";
            assertEquals(TypedJson.readStored(simple, map), TypedJson.readStored(text, map));
            assertEquals(TypedJson.readExact(simple, map), TypedJson.readExact(text, map));
        }
    }

    @Test
    void structuredMapKeysUseTheirDeclaredTypesBeforeAnyUntypedNumericConversion() {
        final var metric = new Metric(DECIMAL);
        final var amounts = List.of(DECIMAL, new BigDecimal("1.00"));
        final var declarations = ParserUtil.getBeanInfo(Containers.class);
        final Map<String, Map<?, ?>> cases = Map.of("beanKeys", Map.of(metric, "a"), "wrappedKeys", Map.of(Optional.of(metric), "a"), "listKeys",
                Map.of(amounts, List.of(metric)), "mapKeys", Map.of(Map.of("v", DECIMAL), 4L));
        for (final var sample : cases.entrySet()) {
            final Type<?> type = declarations.getPropInfo(sample.getKey()).type;
            final String text = N.stringOf(sample.getValue());
            assertEquals(sample.getValue(), TypedJson.readExact(text, type), sample.getKey());
            assertEquals(sample.getValue(), TypedJson.readStored(text, type), sample.getKey());
        }
        // The ordinary reader also retains significant digits, while keeping its default scale policy.
        assertEquals(Map.of(metric, "a"), read(N.stringOf(Map.of(metric, "a")), "beanKeys"));
        assertEquals(Map.of(Optional.of(metric), "b"), read(N.stringOf(Map.of(Optional.of(metric), "b")), "wrappedKeys"));
        assertEquals(Map.of(List.of(DECIMAL, 1.0d), List.of(metric)), read(N.stringOf(Map.of(amounts, List.of(metric))), "listKeys"));
    }

    @Test
    void shorthandMapKeysAndSetMembersPreserveNumericIdentity() {
        final var first = List.of(new BigDecimal("1.00"));
        final var second = List.of(new BigDecimal("1.000"));
        final var set = Type.of("Set<List<Number>>");
        assertEquals(Set.of(first, second), TypedJson.readStored("[1.00,1.000]", set));
        assertEquals(Set.of(first, second), TypedJson.readStored("[\"1.00\",\"1.000\"]", set));
        assertEquals(Map.of(first, 1, second, 2), TypedJson.readStored("{\"1.00\":1,\"1.000\":2}", Type.of("Map<List<Number>, Integer>")));
        assertEquals(List.of(first), TypedJson.readExact("1.00", Type.of("List<List<Number>>")));
    }

    @Test
    void unbracedFieldsUseTheDeclaredKeyAndValueTypes() {
        assertThrows(IllegalArgumentException.class, () -> TypedJson.readStored("1:3,01:4", Type.of("Map<Long, Number>")));
        assertEquals(Map.of("x", DECIMAL), TypedJson.readStored("x:" + EXACT, Type.of("Map<String, Number>")));
        assertEquals(new Metric(DECIMAL), TypedJson.readStored("raw_value:" + EXACT, Type.of(Metric.class)));
        assertEquals(Map.of(1L, new BigDecimal("1.000")), TypedJson.readExact("1:1.000", Type.of("Map<Long, Number>")));
        assertEquals("x:" + EXACT, TypedJson.readStored("x:" + EXACT, Type.of(String.class)));
    }

    // ---- read -------------------------------------------------------------------------------------------------------

    @Test
    void numericContainersRetainTypesAndEverySignificantDigit() {
        final String text = "[42, 9223372036854775808, -0.0, 0.1, " + EXACT + ", \"" + EXACT + "\", null, \"3/4\"]";
        final List<Number> expected = Arrays.asList(42, new BigInteger("9223372036854775808"), -0.0d, 0.1d, DECIMAL, DECIMAL, null, Fraction.of("3/4"));

        assertEquals(expected, read(text, "values"));
        assertArrayEquals(expected.toArray(), (Number[]) read(text, "numbers"));
        assertEquals(expected, read(text, "copyOnWrite"));
        assertEquals(List.of(42, DECIMAL), List.copyOf((ArrayBlockingQueue<?>) read("[42," + EXACT + "]", "queue")));
        assertTrue(((ArrayBlockingQueue<?>) read("[]", "queue")).isEmpty());
    }

    @Test
    void emptyAndSingleElementQueuesDoNotRequireAnInvalidInitialCapacity() {
        for (final String name : List.of("priority", "blockingPriority", "blockingDeque", "queue")) {
            final Class<?> expectedClass = ParserUtil.getBeanInfo(Containers.class).getPropInfo(name).clazz;
            final Queue<?> empty = (Queue<?>) read("[]", name);
            assertInstanceOf(expectedClass, empty);
            assertTrue(empty.isEmpty());
            assertEquals(DECIMAL, ((Queue<?>) read("[" + EXACT + "]", name)).remove());
        }
    }

    @Test
    void genericMapArraysPreserveTheComponentAndExactNumber() {
        final var rows = (MapRows) TypedJson.read("[[{\"x\":" + EXACT + "}]]", Type.of(MapRows.class));
        assertEquals(Map[].class, rows.getFirst().getClass());
        assertEquals(DECIMAL, rows.getFirst()[0].get("x"));
    }

    @Test
    void nullTokensAndQuotedNullsRetainTheirDifferentWrapperSemantics() {
        final String text = "[null,\"null\",\"\"," + EXACT + "]";
        assertEquals(Arrays.asList(null, null, null, DECIMAL), read(text, "values"));
        assertEquals(List.of(Optional.empty(), Optional.of(Optional.empty()), Optional.of(Optional.empty()), Optional.of(Optional.of(DECIMAL))),
                read(text, "nested"));
        assertEquals(List.of(Nullable.empty(), Nullable.of(null), Nullable.of(null), Nullable.of(DECIMAL)), read(text, "nullable"));

        final List<?> holders = (List<?>) read(text, "holders");
        assertNull(holders.get(0));
        assertNull(((com.landawn.abacus.util.Holder<?>) holders.get(1)).value());
        assertNull(((com.landawn.abacus.util.Holder<?>) holders.get(2)).value());
        assertEquals(DECIMAL, ((com.landawn.abacus.util.Holder<?>) holders.get(3)).value());
    }

    @Test
    void nullLiteralDoesNotWrapIntoSingletonCollectionOrPresentOptional() {
        assertNull(TypedJson.read("null", Type.of("TreeSet<Number>")));
        assertNull(TypedJson.read("null", Type.of("List<Number>")));
        assertNull(TypedJson.read("null", Type.of(Number[].class)));
        assertThrows(ParsingException.class, () -> TypedJson.read("null", Type.of(Metric.class)));
        assertEquals(Optional.empty(), TypedJson.read("null", Type.of("java.util.Optional<List<Number>>")));
        assertEquals(Optional.empty(), TypedJson.read("null", Type.of("java.util.Optional<Number[]>")));
        assertEquals(Optional.empty(), TypedJson.read("null", Type.of("java.util.Optional<Iterable<Number>>")));
        assertEquals(Optional.of("null"), TypedJson.read("null", Type.of("java.util.Optional<String>")));
        assertNull(TypedJson.readStored("null", Type.of("TreeSet<String>")));
        assertNull(TypedJson.read("", Type.of("List<Number>")));
        assertEquals(List.of(1, 2), TypedJson.read("[1,2]", Type.of(Iterable.class)));
        assertEquals(List.of(Double.NaN),
                List.copyOf((SequencedCollection<?>) TypedJson.readStored("[NaN]", Type.of("java.util.SequencedCollection<Object>"))));
        assertThrows(RuntimeException.class, () -> TypedJson.readStored("invalid", Type.of(Metric.class)));
        assertThrows(RuntimeException.class, () -> TypedJson.readStored("invalid", Type.of("Map<String, Number>")));
        final var adapterReader = TypedJson.withAdapter(JsonBuffers.READABLE);
        assertEquals(Collections.singletonList(null), adapterReader.decode("null", Type.of("List<ByteBuffer>")));
    }

    @Test
    void mapKeysAreConvertedWithoutMergingDistinctNumbers() {
        final String next = "9007199254740993.1234567891";
        assertEquals(Map.of(DECIMAL, 42, new BigDecimal(next), DECIMAL), read("{\"" + EXACT + "\":42,\"" + next + "\":" + EXACT + "}", "prices"));
        assertThrows(IllegalArgumentException.class, () -> read("{\"01\":null,\"1\":2}", "prices"));

        // Repeated spelling is the same key. A later token replaces the value.
        assertEquals(Map.of(1, DECIMAL), read("{\"1\":5,\"1\":" + EXACT + "}", "prices"));
    }

    @Test
    void convertingMapKeysPreservesTheOriginalValueTokens() {
        final String json = "{\"1\":\"007\",\"2\":\"null\",\"3\":\"\",\"4\":\"ab\\nc\",\"5\":\"\\\"\",\"6\":\"[1]\",\"7\":\"true\"}";
        final Map<Integer, String> expected = Map.of(1, "007", 2, "null", 3, "", 4, "ab\nc", 5, "\"", 6, "[1]", 7, "true");
        assertEquals(expected, read(json, "strings"));
        assertEquals(expected, read(json, "objects"));
        assertEquals(Map.of(1, 7, 2, true, 3, List.of(1)), read("{\"1\":7,\"2\":true,\"3\":[1]}", "objects"));
        assertThrows(NumberFormatException.class, () -> read("{\"1\":\"1.2\"}", "integers"));
        assertThrows(IllegalArgumentException.class, () -> read("{\"1\":null,\"01\":\"007\"}", "strings"));
    }

    @Test
    void classesBindingTheirOwnContainerTypesReceiveTheActualElementAndKeyTypes() {
        final String json = "{\"totals\":[" + EXACT + ",1],\"names\":{\"12\":\"003\"},\"tags\":[7,\"007\"]}";
        final var report = (Report) TypedJson.read(json, Type.of(Report.class));
        assertEquals(List.of(DECIMAL, 1), report.totals());
        assertEquals(Map.of(12L, "003"), report.names());
        assertEquals(List.of("7", "007"), report.tags());
        assertEquals(List.of(DECIMAL, 1), TypedJson.read("[" + EXACT + ",1]", Type.of(Amounts.class)));
        assertThrows(IllegalArgumentException.class, () -> TypedJson.read("{\"1\":null,\"01\":\"lost\"}", Type.of(Labels.class)));
    }

    @Test
    void reorderedAndNestedContainerArgumentsAreSubstitutedBeforeDecoding() {
        assertEquals(Map.of(5L, DECIMAL), read("{\"5\":" + EXACT + "}", "swapped"));
        assertEquals(List.of(List.of(DECIMAL), List.of(4)), read("[[" + EXACT + "],[4]]", "nestedAmounts"));
        assertEquals(List.of(1L, 2L), read("[1,2]", "fixedLongs"));
    }

    @Test
    void recursiveContainersFollowTheFiniteDataInsteadOfExpandingTheirDeclarations() {
        final var tree = (Tree) TypedJson.read("[[[]],[]]", Type.of(Tree.class));
        assertEquals(2, tree.size());
        assertTrue(tree.getFirst().getFirst().isEmpty());
        assertTrue(tree.getLast().isEmpty());
        final var nodes = (Nodes) TypedJson.read("{\"child\":{}}", Type.of(Nodes.class));
        assertTrue(nodes.get("child").isEmpty());
    }

    @Test
    void sequencedAndImmutableContainersRetainTheirDeclaredTypes() {
        final String values = "[2,1,2]";
        assertEquals(List.of(2L, 1L, 2L), List.copyOf((SequencedCollection<?>) read(values, "ordered")));
        assertEquals(List.of(2L, 1L), List.copyOf((SequencedSet<?>) read(values, "unique")));
        final var map = (SequencedMap<?, ?>) read("{\"b\":1,\"a\":2}", "orderedMap");
        assertEquals("b", map.firstEntry().getKey());
        assertEquals(2L, map.lastEntry().getValue());

        final var immutable = (ImmutableCollection<?>) read(values, "immutable");
        assertEquals(List.of(2L, 1L, 2L), List.copyOf(immutable));
        final var index = (ImmutableBiMap<?, ?>) read("{\"a\":1,\"b\":2}", "index");
        assertEquals(Map.of("a", 1L, "b", 2L), index);
    }

    @Test
    void enumSetsUseTheirDeclaredElementClassAndRejectAnUnknownClass() {
        final var days = ParserUtil.getBeanInfo(ConcreteKey.class).getPropInfo("days").jsonXmlType;
        assertEquals(EnumSet.of(java.time.DayOfWeek.FRIDAY), TypedJson.read("[\"FRIDAY\",\"FRIDAY\"]", days));
        assertEquals(EnumSet.noneOf(java.time.DayOfWeek.class), TypedJson.read("[]", days));
        assertThrows(ParsingException.class, () -> TypedJson.readExact("[]", Type.of(EnumSet.class)));
    }

    @Test
    void customSortedMapComparatorsCannotSilentlyDropDistinctSourceKeys() {
        final Type<Names> type = Type.of(Names.class);
        assertThrows(IllegalArgumentException.class, () -> TypedJson.read("{\"key\":null,\"KEY\":\"second\"}", type));
        final Names result = (Names) TypedJson.read("{\"key\":\"first\",\"key\":\"last\",\"null\":\"text\"}", type);
        assertEquals("last", result.get("KEY"));
        assertEquals("text", result.get("null"));
    }

    @Test
    void customMapValidationKeepsItsOwnDiagnostic() {
        final var failure = assertThrows(IllegalArgumentException.class, () -> TypedJson.read("{\"1\":0}", Type.of(PositiveValues.class)));
        assertEquals("Expected a positive value", failure.getMessage());
    }

    @Test
    void insertionFailuresIdentifyTheFieldAndKeepTheOriginalCause() {
        final Type<?> queue = ParserUtil.getBeanInfo(Containers.class).getPropInfo("queue").type;
        final var ordinary = assertThrows(IllegalArgumentException.class, () -> TypedJson.read("[1,null]", queue));
        assertTrue(ordinary.getMessage().contains("index 1"));
        assertInstanceOf(NullPointerException.class, ordinary.getCause());

        final var named = assertThrows(IllegalArgumentException.class, () -> TypedJson.read("[1,null]", queue, i -> "source" + i));
        assertEquals("Field (source1, null) is not accepted by the property collection " + ArrayBlockingQueue.class.getName(), named.getMessage());
        assertInstanceOf(NullPointerException.class, named.getCause());

        final var mixed = assertThrows(IllegalArgumentException.class, () -> read("[1,1.5]", "sortedNumbers"));
        assertTrue(mixed.getMessage().contains("index 1"));
        assertInstanceOf(ClassCastException.class, mixed.getCause());

        final Type<?> index = ParserUtil.getBeanInfo(Containers.class).getPropInfo("index").type;
        final var conflict = assertThrows(IllegalArgumentException.class, () -> TypedJson.read("{\"a\":1,\"b\":1}", index, i -> "unused"));
        assertTrue(conflict.getMessage().startsWith("Field (b, 1)"), conflict.getMessage());
        assertInstanceOf(IllegalArgumentException.class, conflict.getCause());
    }

    @Test
    void iterableDeclarationsRetainTheResolvedElementTypeAtEveryDepth() {
        final var plain = ParserUtil.getBeanInfo(Containers.class).getPropInfo("iterable").type;
        final String values = "[" + EXACT + ",2]";
        assertEquals(List.of(DECIMAL, 2), TypedJson.readStored(values, plain));
        assertEquals(List.of(DECIMAL, 2), TypedJson.readExact(values, plain));
        assertEquals(List.of(List.of(DECIMAL, 2)), read("[" + values + "]", "iterables"));
        assertEquals(List.of(List.of(DECIMAL, 2)), read("[" + values + "]", "fixedIterables"));
        assertEquals(Map.of(3L, List.of(DECIMAL, new BigDecimal("2"))), read("{\"3\":" + values + "}", "groupedIterables"));
        assertArrayEquals(new Iterable<?>[] { List.of(DECIMAL, 2) }, (Iterable<?>[]) read("[" + values + "]", "iterableArray"));
    }

    @Test
    void nestedIterablesDistinguishQuotedSingletonsFromNumericEpochs() {
        final var groups = ParserUtil.getBeanInfo(Containers.class).getPropInfo("timestampGroups").type;
        final var row = List.of(Instant.ofEpochMilli(1));
        assertEquals(List.of(row), TypedJson.read("[1]", groups));
        assertEquals(List.of(row), TypedJson.read("[[1]]", groups));

        final String iso = "2020-01-01T12:23:45Z";
        final List<List<Instant>> expected = List.of(List.of(Instant.parse(iso)));
        for (final String value : List.of("[\"" + iso + "\"]", "[[\"" + iso + "\"]]")) {
            assertEquals(expected, TypedJson.read(value, groups));
            assertEquals(expected, TypedJson.readStored(value, groups));
            assertEquals(expected, TypedJson.readExact(value, groups));
        }
        // An extra collection level must not reinterpret an invalid date string as a timestamp.
        assertThrows(java.time.format.DateTimeParseException.class, () -> TypedJson.read("[\"1\"]", groups));
        assertThrows(java.time.format.DateTimeParseException.class, () -> TypedJson.read("[[\"1\"]]", groups));
        assertEquals(List.of(expected), read("[[\"" + iso + "\"]]", "timestampRows"));
    }

    @Test
    void invalidTokensFailWithoutTruncation() {
        for (final String text : List.of("[\"1x\"]", "[true]", "[{}]", "[[1,2]]", "[\"1/0\"]")) {
            assertThrows(RuntimeException.class, () -> read(text, "values"), text);
        }
    }

    @Test
    void rawInnerClassesRetainBoundsFromTheirEnclosingClass() {
        // Neither class declares the variable used by nums. Both must inherit its element type from the raw owner.
        READERS.forEach((name, reader) -> {
            final String json = "{\"nums\":[\"42\"]}";
            final BoundedOuter<?>.Inner inner = (BoundedOuter<?>.Inner) reader.apply(json, N.typeOf(BoundedOuter.Inner.class));
            final BoundedOuter<?>.Pair<?> pair = (BoundedOuter<?>.Pair<?>) reader.apply(json, N.typeOf(BoundedOuter.Pair.class));

            assertEquals(List.of(42L), inner.nums, name);
            assertEquals(List.of(42L), pair.nums, name);
        });
    }

    @Test
    void boxDecodesTheOpenBoundedPositionAsTheSuppliedArgumentThroughEveryReader() throws Exception {
        final Type<?> boxType = TypeFactory.getType(Holder.class.getDeclaredField("box").getGenericType());
        final String boxJson = "{\"key\":[\"11\"],\"value\":[\"12\"]}";

        READERS.forEach((name, reader) -> {
            assertLongLists(name + " Box", (Box<?, ?>) reader.apply(boxJson, boxType));
            assertLongLists(name + " Holder.box", ((Holder) reader.apply("{\"box\":" + boxJson + "}", N.typeOf(Holder.class))).box);
        });
    }

    @Test
    void innerBeanResolvesItsOpenPositionWithTheEnclosingArgumentThroughEveryReader() {
        final String rootJson = "{\"id\":\"r1\",\"inner\":{\"child\":{\"zipCodeSaved\":\"02134\"}}}";
        READERS.forEach((name, reader) -> {
            final Root root = (Root) reader.apply(rootJson, N.typeOf(Root.class));
            final Address child = assertInstanceOf(Address.class, root.inner.child, name);
            assertEquals("02134", child.zip, name);
        });
    }

    @Test
    void rawClassUsesItsDeclaredGenericBoundThroughEveryReader() {
        final Type<?> raw = N.typeOf(BoundedList.class);

        READERS.forEach((name, reader) -> {
            final BoundedList<?> result = (BoundedList<?>) reader.apply("{\"value\":[\"12\"]}", raw);
            assertEquals(List.of(12L), result.value, name);
        });
    }

    // ---- readObject / readToken / readBareLeaf ----------------------------------------------------------------------

    @Test
    void anIndexedObjectDecoderReceivesAliasesAndResolvedTypesInSourceOrder() {
        final var seen = new ArrayList<String>();
        final var reader = TypedJson.forCells(new RecordingAdapter(String.class, seen));
        final Type<?> type = Type.of(Indexed.class.getName() + "<Long>");
        final StoredJson row = StoredJson.parse("{\"n\":1, \"total\":\"1,234.00\", \"name\":\"elm\", \"skipped\":5, \"count\":3, \"n\":4e0}");
        final var fields = new ArrayList<String>();
        final var owner = ParserUtil.getBeanInfo(type.reflectType());
        final var result = reader.readObject(row, type, (key, value, property) -> {
            final Type<?> target = property.jsonXmlType;
            fields.add(key);
            if (TypedJson.hasFormat(owner, property)) {
                assertEquals(new BigDecimal("1234.00"), TypedJson.parseNumberProperty(owner, property, value.text()));
                return reader.decodeProperty(owner, property, value.text());
            }
            assertNull(TypedJson.parseNumberProperty(owner, property, value.text()));
            if (target.javaType() == Long.class) {
                return value.longValueExact();
            }
            return reader.readToken(value, target);
        });

        assertEquals(new Indexed<>(4L, 1234L, "ELM", null), result);
        assertEquals(List.of("n", "total", "name", "count", "n"), fields);
        assertEquals(List.of("elm"), seen);
        assertThrows(IllegalArgumentException.class, () -> reader.readObject(StoredJson.parse("[]"), type, null));
    }

    @Test
    void beanReadsIgnoreCompositeAndNullNamesButRejectAnArrayInPlaceOfTheObject() {
        final var type = Type.of(Metric.class);
        final var text = "{\"reading\":" + EXACT + ",null:1,[\"reading\"]:2,{\"reading\":3}:4}";
        assertEquals(new Metric(DECIMAL), TypedJson.readStored(text, type));
        assertThrows(ParsingException.class, () -> TypedJson.readStored("[]", type));
    }

    @Test
    void originalAndAliasedPropertiesAreAppliedInWireOrderEvenWithDuplicateNames() {
        assertEquals(new Metric(DECIMAL), TypedJson.read("{\"reading\":1,\"raw_value\":null,\"reading\":" + EXACT + "}", Type.of(Metric.class)));
        assertEquals(new Metric(DECIMAL), TypedJson.read("{\"raw_value\":1,\"reading\":2,\"raw_value\":" + EXACT + "}", Type.of(Metric.class)));
        assertEquals(new Metric(null), TypedJson.read("{\"reading\":1,\"raw_value\":null}", Type.of(Metric.class)));
    }

    @Test
    void aliasesThatDifferOnlyByCaseRemainAddressableForPlainAndTypedBeans() {
        final String strings = "{\"UPC\":\"first\",\"upc\":\"second\"}";
        final var labels = Type.of(CaseLabels.class);
        assertTrue(TypedJson.requiresTypedRead(labels));
        assertEquals(new CaseLabels("first", "second"), TypedJson.read(strings, labels));
        assertEquals(new CaseLabels("first", "second"), TypedJson.readExact(strings, labels));

        final String numbers = "{\"UPC\":1,\"upc\":" + EXACT + "}";
        final var amounts = Type.of(CaseAmounts.class);
        assertEquals(new CaseAmounts(1, DECIMAL), TypedJson.readStored(numbers, amounts));
        assertEquals(new CaseAmounts(1, DECIMAL), TypedJson.read(numbers, amounts));
        assertEquals(new CaseAmounts(1, DECIMAL), TypedJson.readExact(numbers, amounts));
    }

    @Test
    void foldedColumnNamesCanExpandBeyondTheCaseInsensitivePropertySpelling() {
        // The lowercase spelling contains one sharp S. Its uppercase alias STRASSE has two S characters.
        final var type = Type.of(StreetColumns.class);
        final var expected = new StreetColumns("Elm", DECIMAL);
        assertEquals(expected, TypedJson.read("{\"STRAẞE\":\"Elm\",\"straße\":" + EXACT + "}", type));
        assertEquals(expected, TypedJson.read("{\"STRAẞE\":\"Elm\",\"STRASSE\":" + EXACT + "}", type));
    }

    @Test
    void integralTokensWidenWithoutChangingEpochOrWrapperSemantics() {
        final String text = "{amount:1,count:2,total:-3,time:1700000000000}";
        assertEquals(new Epoch(1, 2L, -3L, new java.util.Date(1700000000000L)), TypedJson.readStored(text, Type.of(Epoch.class)));
        assertEquals(new Epoch(1, 2L, null, new java.util.Date(7)), TypedJson.readStored("{amount:1,count:2,total:null,time:7}", Type.of(Epoch.class)));
    }

    @Test
    void integralBeanFieldsKeepTheJsonArrayReadersConversions() {
        final var reader = TypedJson.withAdapter(JsonBuffers.READABLE);
        for (final Class<?> cls : List.of(float.class, Float.class, double.class, Double.class, short.class, Short.class, java.sql.Timestamp.class)) {
            final Type<?> type = Type.of(cls);
            final var config = JsonDeserConfig.create().setElementType(type);
            for (final String text : List.of("0", "-1", "32767", "-32768", "00007", "1L", "16777219", "1700000000000", "-9223372036854775808",
                    "9223372036854775807", "-0", "-000", "32768", "-32769", "1.5", "1e3", "\"7\"", "null")) {
                final StoredJson token = StoredJson.parse(text);
                final Object expected;
                try {
                    expected = N.fromJson("[" + text + "]", config, List.class).getFirst();
                } catch (final RuntimeException e) {
                    assertThrows(e.getClass(), () -> reader.readToken(token, type), cls + " " + text);
                    continue;
                }
                assertEquals(expected, reader.readToken(token, type), cls + " " + text);
            }
        }
        final var expected = new Measurements(1, 42d, -0f, (short) 7, new java.sql.Timestamp(1700000000000L));
        assertEquals(expected, TypedJson.readStored("{id:1,amount:42,ratio:-0,offset:7,time:1700000000000}", Type.of(Measurements.class)));
    }

    @Test
    void plainScalarTokensMatchTheJsonArrayReaderForEveryReader() {
        // Unless an adapter claims them, primitives, wrappers, text, big numbers and dates bypass the container checks and
        // the array-slot reparse. Each value must still equal what that reparse produced, or fail with the same exception.
        final List<String> bare = List.of("0", "-0", "7", "-7", "00007", "+5", "65", "127", "128", "-129", "32767", "32768", "2147483647", "2147483648",
                "-2147483649", "1700000000000", "999999999999999999", "9223372036854775808", "1.5", "-1.5", "12.50", "-0.0", "1e3", "1L", "true", "false",
                "null", "0x10", "1.5f", "16777217.0", "1.00000017881393432617187501", "9223372036854775807", "123456789012345678901.50", "1e400",
                "1e99999999999", "-1e99999999999", "1e-99999999999", "NaN");
        final List<String> quoted = List.of("\"x\"", "\"\"", "\"null\"", "'single'", "\"a\\\"b\"", "\"\\u0041\"", "\"7\"", "\"1.5\"", "\"true\"",
                "\"2020-01-02\"", "\" sp \"", "\" 5 \"", "\"1.50\"", "\"1700000000000\"", "\"2020-01-02T03:04:05Z\"");
        final TypedJson cells = TypedJson.forCells(JsonBuffers.READABLE);
        final TypedJson stored = TypedJson.withAdapter(JsonBuffers.WRITTEN);
        final List<BiFunction<String, Type<?>, Object>> readers = List.of(TypedJson::readStored, TypedJson::readExact, TypedJson::read,
                (json, type) -> cells.decode(json, type, true), (json, type) -> stored.decode(json, type, true));
        final List<String> mismatches = new ArrayList<>();
        final var scalars = ParserUtil.getBeanInfo(Scalars.class);
        for (final var prop : scalars.propInfoList) {
            for (final String token : bare) {
                checkSameAsArraySlot(readers, prop.jsonXmlType, token, "{\"" + prop.name + "\":" + token + "}", Scalars.class, prop.name, false, mismatches);
            }
        }
        final var lists = ParserUtil.getBeanInfo(ScalarLists.class);
        for (final var prop : lists.propInfoList) {
            for (final String token : concat(bare, quoted)) {
                checkSameAsArraySlot(readers, prop.jsonXmlType.parameterTypes().getFirst(), token, "{\"" + prop.name + "\":[" + token + "]}", ScalarLists.class,
                        prop.name, true, mismatches);
            }
        }
        assertEquals(List.of(), mismatches);
    }

    @Test
    void hexadecimalTokensKeepTheFloatingPointAndTimestampCodecErrors() {
        for (final String name : List.of("double", "Double", "float", "Float", "java.sql.Timestamp", "java.util.Date")) {
            final Type<?> type = Type.of(name);
            for (final String token : List.of("0x10", "0X10", "#10", "-0x10", "0xFFFFFFFF")) {
                final Class<? extends Throwable> expected = assertThrows(RuntimeException.class, () -> arraySlot(token, type)).getClass();
                assertThrows(expected, () -> TypedJson.read("{\"1\":[" + token + "]}", Type.of("Map<Long,List<" + name + ">>")), name + " " + token);
                assertThrows(expected, () -> TypedJson.readStored("{\"1\":[" + token + "]}", Type.of("Map<Long,List<" + name + ">>")), name + " " + token);
                assertThrows(expected, () -> TypedJson.readExact("{\"1\":[" + token + "]}", Type.of("Map<Long,List<" + name + ">>")), name + " " + token);
            }
        }
    }

    @Test
    void decimalIntegerTokensStillMatchTheCodecs() {
        for (final String name : List.of("double", "Double", "float", "Float", "java.sql.Timestamp", "long", "short", "java.util.Date")) {
            final Type<?> type = Type.of(name);
            for (final String token : List.of("0", "1", "-1", "007", "+5", "32767", "2147483648", "18014399583223809", "9223372036854775807", "-0.0")) {
                final Object expected;
                try {
                    expected = arraySlot(token, type);
                } catch (final RuntimeException e) {
                    continue;
                }
                final String json = "{\"1\":[" + token + "]}";
                final Type<?> mapType = Type.of("Map<Long,List<" + name + ">>");
                assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.read(json, mapType)).get(1L), name + " " + token);
                assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.readStored(json, mapType)).get(1L), name + " " + token);
                assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.readExact(json, mapType)).get(1L), name + " " + token);
            }
            // The fast path keeps the codecs' own meaning of -0 for floating point, Date and Timestamp values
            // (the Date and Timestamp codecs reject it).
            final Type<?> mapType = Type.of("Map<Long,List<" + name + ">>");
            final Object expected;
            try {
                expected = arraySlot("-0", type);
            } catch (final RuntimeException e) {
                assertThrows(e.getClass(), () -> TypedJson.read("{\"1\":[-0]}", mapType), name);
                assertThrows(e.getClass(), () -> TypedJson.readStored("{\"1\":[-0]}", mapType), name);
                assertThrows(e.getClass(), () -> TypedJson.readExact("{\"1\":[-0]}", mapType), name);
                continue;
            }
            assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.read("{\"1\":[-0]}", mapType)).get(1L), name);
            assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.readStored("{\"1\":[-0]}", mapType)).get(1L), name);
            assertEquals(List.of(expected), ((Map<?, ?>) TypedJson.readExact("{\"1\":[-0]}", mapType)).get(1L), name);
        }
        // Hexadecimal integers keep the codecs' acceptance for integral destinations.
        assertEquals(Map.of(1L, List.of(16L)), TypedJson.read("{\"1\":[0x10]}", Type.of("Map<Long,List<Long>>")));
    }

    @Test
    void anotherCodecOfTextOrDateReadsItsOwnTokens() {
        final TypedJson reader = TypedJson.withAdapter(JsonBuffers.READABLE);
        for (final Type<?> type : List.of(new EpochSeconds(), new Bracketed(), Type.of("JSON<String>"))) {
            for (final String token : List.of("150", "\"150\"", "\"\"", "null", "\"null\"", "1.5")) {
                final Object expected;
                try {
                    expected = N.fromJson("[" + token + "]", JsonDeserConfig.create().setElementType(type), List.class).getFirst();
                } catch (final RuntimeException e) {
                    assertThrows(e.getClass(), () -> reader.readToken(StoredJson.parse(token), type), token);
                    continue;
                }
                assertEquals(expected, reader.readToken(StoredJson.parse(token), type), type.name() + " " + token);
            }
        }
        assertEquals(new java.util.Date(150_000), reader.readToken(StoredJson.parse("150"), new EpochSeconds()));
        assertEquals("<150>", reader.readToken(StoredJson.parse("\"150\""), new Bracketed()));
    }

    @Test
    void exponentsBeyondTheIntRangeOverflowLikeTheCodec() {
        // The untyped number inference rejects these exponents. A double or float never needed that step.
        for (final String name : List.of("Double", "Float")) {
            final Type<?> element = Type.of(name);
            for (final String token : List.of("1e99999999999", "-1e99999999999", "1e-99999999999", "0e99999999999")) {
                final Object expected = N.fromJson("[" + token + "]", JsonDeserConfig.create().setElementType(element), List.class).getFirst();
                assertEquals(Map.of(1L, List.of(expected)), TypedJson.readStored("{\"1\":[" + token + "]}", Type.of("Map<Long,List<" + name + ">>")), token);
            }
        }
    }

    // ---- hasFormat / readProperty / decodeProperty / parseNumberProperty --------------------------------------------

    @Test
    void mixedRecordsKeepFormatsNullsTokensAndDuplicatePropertyOrder() {
        final String json = "{\"n\":2,\"label\":\"null\",\"flag\":true,\"prices\":{\"3\":" + EXACT + "},\"tax\":\"9,007,199,254,740,993.12\",\"n\":" + EXACT
                + "}";
        final Invoice expected = new Invoice(DECIMAL, "null", true, Map.of(3, DECIMAL), Optional.of(new BigDecimal("9007199254740993.12")));
        assertEquals(expected, TypedJson.read(json, Type.of(Invoice.class)));
        assertEquals(List.of(expected), read("[" + json + "]", "bills"));
        assertEquals(Optional.of(List.of(expected)), read("[" + json + "]", "wrappedBills"));
    }

    @Test
    void classPatternsFollowTheJsonTypeWhenStorageUsesADifferentType() {
        final var owner = ParserUtil.getBeanInfo(Overrides.class);
        final var date = Date.from(Instant.parse("2024-01-02T00:00:00Z"));

        assertEquals(0.5d, TypedJson.readProperty(owner, owner.getPropInfo("amount"), "50%"));
        assertEquals(Optional.of(50), TypedJson.readProperty(owner, owner.getPropInfo("count"), "50"));
        assertEquals(date, TypedJson.readProperty(owner, owner.getPropInfo("day"), "20240102"));

        final var row = (Overrides) TypedJson.read("{\"amount\":\"50%\",\"day\":20240102,\"count\":50}", Type.of(Overrides.class));
        assertEquals(0.5d, row.amount);
        assertEquals(date, row.day);
        assertEquals(Optional.of(50), row.count);
    }

    @Test
    void scaledNumberFormatsDoNotLoseFractionalDigitsOrUnderflowToIntegralZero() {
        // DecimalFormat can return a rounded Long for a scaled value even when the quotient is fractional.
        final var scaled = (Rates) TypedJson.read("{\"rate\":\"900719925474099310%\",\"ratio\":\"1E-324‰\"}", Type.of(Rates.class));
        assertEquals(new BigDecimal("9007199254740993.1"), scaled.rate());
        assertEquals(Optional.of(new BigDecimal("1E-327")), scaled.ratio());

        final var ordinary = (Rates) TypedJson.read("{\"rate\":\"200%\",\"ratio\":\"250‰\"}", Type.of(Rates.class));
        assertEquals(2L, ordinary.rate());
        assertEquals(Optional.of(0.25d), ordinary.ratio());
        assertEquals(-0.0d, ((Rates) TypedJson.read("{\"rate\":\"-0%\"}", Type.of(Rates.class))).rate());
    }

    // ---- requiresTypedRead / requiresStoredRead ---------------------------------------------------------------------

    @Test
    void openArgumentsDoNotForceRecursiveUnformattedObjectsThroughTheExpensiveReader() {
        assertFalse(TypedJson.requiresTypedRead(Type.of(OpenNode.class)));
        assertFalse(TypedJson.requiresTypedRead(Type.of("List<?>")));
        assertFalse(TypedJson.requiresTypedRead(Type.of("Map<String, ?>")));
        assertTrue(TypedJson.requiresTypedRead(Type.of("List<? extends Number>")));
    }

    @Test
    void defaultReadDoesNotReinterpretPlainTextOrUnrelatedTypes() {
        assertThrows(NullPointerException.class, () -> TypedJson.requiresTypedRead(null));
        assertFalse(TypedJson.requiresTypedRead(Type.of(String.class)));
        assertFalse(TypedJson.requiresTypedRead(Type.of(Number.class)));
        assertTrue(TypedJson.requiresTypedRead(Type.of(Invoice.class)));
        assertEquals("[1,2]", TypedJson.read("[1,2]", Type.of(String.class)));
        assertEquals(N.typeOf(Long.class).valueOf("7"), TypedJson.read("7", Type.of(Long.class)));
        assertNull(TypedJson.read(null, Type.of(Number.class)));
    }

    @Test
    void schemaInspectionVisitsSharedBindingsOnceAndStillChecksDifferentBindings() {
        // The metadata cache keys by identity. Use a fresh root even on a second run in the same JVM.
        final Type<?> root = Mockito.mock(Type.class, org.mockito.AdditionalAnswers.delegatesTo(Type.of(RepeatedSubtree.class)));
        final var info = ParserUtil.getBeanInfo(root.reflectType());
        final var leaf = info.getPropInfo("first").jsonXmlType.reflectType();
        ParserUtil.getBeanInfo(leaf); // Warm the parser's own metadata before counting adapter visits.

        try (var parser = Mockito.mockStatic(ParserUtil.class, Mockito.CALLS_REAL_METHODS)) {
            assertFalse(TypedJson.requiresTypedRead(root));
            parser.verify(() -> ParserUtil.getBeanInfo(leaf), Mockito.times(1));
        }

        // Two fields of the same raw class do not necessarily share a conversion policy.
        final var mixed = Type.of(DifferentBindings.class);
        assertTrue(TypedJson.requiresTypedRead(mixed));
        final var row = (DifferentBindings) TypedJson.read("{\"integer\":{\"value\":1},\"precise\":{\"value\":" + EXACT + "}}", mixed);
        assertEquals(1L, row.integer().value());
        assertEquals(DECIMAL, row.precise().value());
    }

    @Test
    void recursiveBindingsCanIntroduceNumbersAndColumnAliasesOnlyAfterTheFirstLevel() {
        final var info = ParserUtil.getBeanInfo(Containers.class);
        final var numbers = info.getPropInfo("alternatingAmounts").type;
        final var labels = info.getPropInfo("alternatingLabels").type;
        assertTrue(TypedJson.requiresTypedRead(numbers));
        assertTrue(TypedJson.requiresTypedRead(labels));
        assertEquals(new Alternating<>("first", new Alternating<>(DECIMAL, null)),
                TypedJson.readStored("{\"value\":\"first\",\"next\":{\"value\":" + EXACT + "}}", numbers));
        assertEquals(new Alternating<>("first", new Alternating<>(new CaseLabels("A", "B"), null)),
                TypedJson.readStored("{\"value\":\"first\",\"next\":{\"value\":{\"UPC\":\"A\",\"upc\":\"B\"}}}", labels));
    }

    // ---- convertFieldMap / convertContainer -------------------------------------------------------------------------

    @Test
    void aRejectedKeyOrValueCannotMaskTheOriginalFailureWithItsToString() {
        final Object value = new Object() {
            @Override
            public String toString() {
                throw new AssertionError("Unexpected toString");
            }
        };
        final var item = assertThrows(IllegalArgumentException.class,
                () -> TypedJson.convertContainer(List.of(value), Type.of("TreeSet<Object>"), false, (v, t) -> v));
        assertInstanceOf(ClassCastException.class, item.getCause());
        assertTrue(item.getMessage().contains("index 0 (" + value.getClass().getTypeName() + ")"));

        final var entry = Map.of(value, value);
        final Type<?> map = Type.of("TreeMap<Object, Object>");
        final var unnamed = assertThrows(IllegalArgumentException.class, () -> TypedJson.convertContainer(entry, map, false, (v, t) -> v));
        assertInstanceOf(ClassCastException.class, unnamed.getCause());
        assertTrue(unnamed.getMessage().contains("Converted map entry"));

        final var reader = TypedJson.forCells(new RecordingAdapter(String.class, new ArrayList<>()));
        final var named = assertThrows(IllegalArgumentException.class, () -> reader.convertFieldMap(entry, map));
        assertInstanceOf(ClassCastException.class, named.getCause());
        assertTrue(named.getMessage().startsWith("Field (" + value.getClass().getTypeName()));
    }

    @Test
    void converterErrorsAreNeverRewrittenAsContainerFailures() {
        final var expected = new ClassCastException("failed converting a value");
        final Type<?> queue = ParserUtil.getBeanInfo(Containers.class).getPropInfo("queue").type;
        final var actual = assertThrows(ClassCastException.class, () -> TypedJson.convertContainer(List.of(1), queue, false, (value, type) -> {
            throw expected;
        }));
        assertSame(expected, actual);
    }

    @Test
    void aPartiallyDecodedMapConvertsTypedKeysAndTextNamesBeforeCheckingForCollisions() {
        final var type = Type.of("Map<Long, String>");
        final Map<Object, String> source = new LinkedHashMap<>();
        source.put(null, "absent");
        source.put(7, "numeric");
        source.put("8", "text");
        final BiFunction<Object, Type<?>, Object> decoder = (value,
                target) -> target.javaType() == Long.class ? assertInstanceOf(Integer.class, value).longValue() : value;
        final var result = assertInstanceOf(Map.class, TypedJson.convertContainer(source, type, true, decoder));
        assertEquals(3, result.size());
        assertEquals("absent", result.get(null));
        assertEquals("numeric", result.get(7L));
        assertEquals("text", result.get(8L));

        source.put("07", "alias");
        assertThrows(IllegalArgumentException.class, () -> TypedJson.convertContainer(source, type, true, decoder));
    }

    @Test
    void nativeMapNamesAndJsonMapNamesUseTheSameNumberInference() {
        final Type<?> type = Type.of("Map<java.util.Optional<Number>, String>");
        for (final boolean json : List.of(true, false)) {
            assertEquals(Map.of(Optional.of(DECIMAL), "NaN"), TypedJson.convertContainer(Map.of(EXACT, "NaN"), type, json,
                    (value, target) -> target.javaType() == String.class ? value : Optional.of(Double.NaN)));
            assertThrows(NumberFormatException.class, () -> TypedJson.convertContainer(Map.of("NaN", "a"), type, json, (value, target) -> value));
        }
    }

    @Test
    void iterableNormalizationAndBareNullOptionalKeysAndEnumNullKeys() {
        assertEquals(List.of(1, 2), TypedJson.convertContainer(List.of(1, 2), Type.of("Iterable<Number>"), false, (v, t) -> v));
        assertEquals(N.typeOf(Object.class), TypedJson.singletonTarget(Type.of(Iterable.class)));
        assertEquals(Map.of(Optional.empty(), 1), TypedJson.readStored("{null: 1}", Type.of("Map<java.util.Optional<Long>, Integer>")));
        assertEquals(Collections.singletonMap((Status) null, 1),
                TypedJson.readStored("{\"null\": 1}", Type.of("Map<" + Status.class.getName() + ", Integer>")));
        assertEquals(Map.of(Optional.empty(), 1),
                TypedJson.readStored("{\"null\": 1}", Type.of("Map<java.util.Optional<" + Status.class.getName() + ">, Integer>")));
        assertFalse(TypedJson.requiresTypedRead(Type.of(ComputedGetterBean.class)));
    }

    @Test
    void elementDateFormatSupportsFieldAndClassTimeZonesAndAllTemporalTypes() throws Exception {
        final var withConfig = ParserUtil.getBeanInfo(AllDateFormatsWithConfig.class);
        for (final String fieldName : List.of("utilDate", "calendar", "sqlDate", "sqlTime", "sqlTimestamp", "localDate", "localTime", "localDateTime",
                "zonedDateTime", "jodaDateTime", "jodaMutableDateTime")) {
            assertTrue(TypedJson.hasFormat(withConfig, withConfig.getPropInfo(fieldName)), fieldName);
        }
        assertFalse(TypedJson.hasFormat(withConfig, withConfig.getPropInfo("plainText")));
        assertFalse(TypedJson.hasFormat(withConfig, withConfig.getPropInfo("virtualText")));

        final var classZoned = TypedJson.elementDateFormat(withConfig, withConfig.getPropInfo("dates"));
        assertEquals("yyyy-MM-dd", classZoned.pattern());
        assertEquals(TimeZone.getTimeZone("UTC"), classZoned.timeZone());

        final var withoutConfig = ParserUtil.getBeanInfo(DateFormatsWithoutConfig.class);
        final var defaultZoned = TypedJson.elementDateFormat(withoutConfig, withoutConfig.getPropInfo("dates"));
        assertEquals("yyyy-MM-dd", defaultZoned.pattern());
        assertEquals(TimeZone.getDefault(), defaultZoned.timeZone());

        final var fieldZoned = TypedJson.elementDateFormat(withoutConfig, withoutConfig.getPropInfo("gmtDates"));
        assertEquals(TimeZone.getTimeZone("GMT"), fieldZoned.timeZone());

        final Method optionalAttr = TypedJson.class.getDeclaredMethod("optionalAttribute", ParserUtil.PropInfo.class, String.class, String.class);
        optionalAttr.setAccessible(true);
        final var targetProp = withoutConfig.getPropInfo("dates");
        final var invocation = assertThrows(InvocationTargetException.class,
                () -> optionalAttr.invoke(null, targetProp, JsonXmlField.class.getName(), "missingAttribute"));
        assertInstanceOf(IllegalStateException.class, invocation.getCause());
    }

    @Test
    void formattedNumbersHandleAllIntegerWrappersNonFiniteAndOverflowPrecisionChecks() {
        final var info = ParserUtil.getBeanInfo(FormattedWrappers.class);
        assertEquals(Optional.of(new BigDecimal("1234")), TypedJson.readProperty(info, info.getPropInfo("decimal"), "1,234"));
        assertEquals(Optional.of(BigInteger.valueOf(1234)), TypedJson.readProperty(info, info.getPropInfo("bigInt"), "1,234"));
        assertEquals(Optional.of(1234), TypedJson.readProperty(info, info.getPropInfo("integer"), "1,234"));
        assertEquals(Optional.of(1234L), TypedJson.readProperty(info, info.getPropInfo("longVal"), "1,234"));
        assertEquals(Optional.of((short) 12), TypedJson.readProperty(info, info.getPropInfo("shortVal"), "12"));
        assertEquals(Optional.of((byte) 7), TypedJson.readProperty(info, info.getPropInfo("byteVal"), "7"));
        assertEquals(Optional.of(12.5d), TypedJson.readProperty(info, info.getPropInfo("doubleVal"), "12.5"));

        // Non-finite formatted value stays Double even with parseBigDecimal=true; huge value overflows double to Infinity.
        assertEquals(Double.POSITIVE_INFINITY, ((Rates) TypedJson.read("{\"rate\":\"∞%\"}", Type.of(Rates.class))).rate());
        final String huge = "1" + "0".repeat(320) + "%";
        assertEquals(new BigDecimal("1" + "0".repeat(318)), ((Rates) TypedJson.read("{\"rate\":\"" + huge + "\"}", Type.of(Rates.class))).rate());
    }

    @Test
    void schemaReachabilityOwnerFallbacksAndRawTypesCoverEdgePaths() throws Exception {
        assertFalse(TypedJson.isGenericWrapper(new RawOptionalType()));
        assertFalse(TypedJson.requiresTypedRead(new RawColumnType()));
        assertFalse(TypedJson.requiresTypedRead(Type.of(List.class)));
        assertEquals(HBaseColumn.valueOf("abc", 1), TypedJson.readExact("1:abc", new RawColumnType()));
        assertTrue(TypedJson.requiresTypedRead(Type.of("Set<HBaseColumn>")));
        assertTrue(TypedJson.requiresTypedRead(Type.of("TreeMap<String, String>")));
        assertTrue(TypedJson.requiresTypedRead(Type.of("java.util.SequencedMap<String, String>")));
        assertFalse(TypedJson.requiresTypedRead(Type.of("HashMap<String, String>")));

        assertTrue(TypedJson.hasReachableJsonNumberFormat(Type.of("Map<Long, String>"), new HashSet<>()));
        assertFalse(TypedJson.hasReachableJsonNumberFormat(Type.of(SkippedNumberFormatBean.class), new HashSet<>()));
        assertTrue(TypedJson.hasReachableJsonNumberFormat(Type.of(AnnotatedNumberFormatBean.class), new HashSet<>()));

        final java.lang.reflect.Type badOwnerReflect = UnexpressibleOwnerHolder.class.getDeclaredField("child").getGenericType();
        final Type<?> badOwnerChild = (Type<?>) java.lang.reflect.Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class },
                (proxy, method, args) -> "reflectType".equals(method.getName()) ? badOwnerReflect : null);
        assertFalse(TypedJson.anyOwnerArgument(badOwnerChild, t -> false));
        assertTrue(TypedJson.anyOwnerArgument(badOwnerChild, t -> ContainerTypes.element(t).javaType() == Long.class));
        final var expanding = UnexpressibleOwnerHolder.class.getDeclaredField("expanding").getGenericType();
        final Type<?> recursiveOwner = (Type<?>) java.lang.reflect.Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[] { Type.class },
                (proxy, method, args) -> "reflectType".equals(method.getName()) ? expanding : null);
        assertTrue(TypedJson.anyOwnerArgument(recursiveOwner, t -> false));
    }

    @Test
    void mapKeyStructureTokenShapesAndCopyOnWriteWithoutDuplicatesCoverRemainingBranches() {
        assertEquals(Map.of("a", 1), TypedJson.read("{a:1}", Type.of("Map<Object, Number>")));
        assertEquals(Map.of(List.of(1), "a"), TypedJson.read("{[1]:\"a\"}", Type.of("Map<Object, String>"), i -> "f" + i));
        assertEquals(Map.of("[1]", "a"), TypedJson.readStored("{[1]:\"a\"}", Type.of("Map<String, String>")));
        assertEquals(Map.of("a", 1), TypedJson.readExact("{\"a\":1}", Type.of("TreeMap<String, Integer>")));
        assertEquals(Map.of(1L, "a"), TypedJson.convertContainer(Map.of(1L, "a"), Type.of("Map<Number, String>"), false, (v, t) -> v));
        assertEquals(Map.of(Optional.empty(), "a"),
                TypedJson.convertContainer(Collections.singletonMap(null, "a"), Type.of("Map<java.util.Optional<Long>, String>"), true, (v, t) -> v));
        assertEquals(Collections.singletonMap(null, "a"),
                TypedJson.convertContainer(Collections.singletonMap(null, "a"), Type.of("Map<java.util.Optional<Long>, String>"), false, (v, t) -> v));

        assertEquals(Optional.of(Fraction.of(3, 4)), TypedJson.read("3/4", Type.of("java.util.Optional<Number>")));
        assertThrows(NumberFormatException.class, () -> TypedJson.read("NaN", Type.of("java.util.Optional<Number>")));

        final var shapeBean = (TokenShapeBean) TypedJson
                .readStored("{\"n\":1,\"computed\":9,\"iter\":[\"a\"],\"arr\":[\"b\"],\"list\":123,\"strings\":\"hello\"}", Type.of(TokenShapeBean.class));
        assertEquals(1, shapeBean.n);
        assertEquals(List.of("a"), shapeBean.iter);
        assertArrayEquals(new String[] { "b" }, shapeBean.arr);
        assertEquals(List.of(123), shapeBean.list);
        assertEquals(List.of("hello"), shapeBean.strings);

        final var cellReader = TypedJson.forCells(JsonBuffers.READABLE);
        assertEquals("[]", cellReader.readToken(StoredJson.parse("[]"), Type.of(String.class)));
        assertEquals("{}", cellReader.readToken(StoredJson.parse("{}"), Type.of(String.class)));
        assertEquals(HBaseColumn.valueOf(0, 0), cellReader.readToken(StoredJson.parse("[]"), new FallbackColumnType()));

        final var writtenReader = TypedJson.withAdapter(JsonBuffers.WRITTEN);
        final var single = (Set<?>) writtenReader.decode("[\"AQI=\"]", Type.of("java.util.concurrent.CopyOnWriteArraySet<ByteBuffer>"));
        assertEquals(1, single.size());
    }

    // ---- Helpers & fixtures -----------------------------------------------------------------------------------------

    private static Object read(final String text, final String property) {
        return TypedJson.read(text, ParserUtil.getBeanInfo(Containers.class).getPropInfo(property).type);
    }

    private static void assertStoredKeys(final Map<?, ?> expected, final Type<?> type) {
        final String text = N.stringOf(expected);
        assertEquals(expected, TypedJson.readStored(text, type), type.name());
        final Object key = TypedJson.readExact(text, type);
        assertEquals(expected, key, type.name());
        assertEquals(text, N.stringOf(key), type.name());
    }

    private static void assertLongLists(final String message, final Box<?, ?> box) {
        assertAll(message, () -> assertEquals(List.of(11L), box.key, message + " key"), () -> assertEquals(List.of(12L), box.value, message + " value"));
    }

    private static Object arraySlot(final String token, final Type<?> type) {
        return N.fromJson("[" + token + "]", JsonDeserConfig.create().setElementType(type), List.class).get(0);
    }

    private static List<String> concat(final List<String> first, final List<String> second) {
        final List<String> all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    private static void checkSameAsArraySlot(final List<BiFunction<String, Type<?>, Object>> readers, final Type<?> type, final String token, final String json,
            final Class<?> owner, final String property, final boolean element, final List<String> mismatches) {
        Object expected;
        try {
            expected = N.fromJson("[" + token + "]", JsonDeserConfig.create().setElementType(type), List.class).getFirst();
        } catch (final RuntimeException e) {
            expected = e.getClass();
        }
        final var info = ParserUtil.getBeanInfo(owner);
        for (final var reader : readers) {
            Object actual;
            try {
                final Object value = info.getPropInfo(property).getPropValue(reader.apply(json, Type.of(owner)));
                actual = element ? ((List<?>) value).getFirst() : value;
            } catch (final RuntimeException e) {
                actual = e.getClass();
            }
            final boolean same = expected instanceof final Class<?> failure && actual instanceof final Class<?> thrown
                    ? failure.isAssignableFrom(thrown) || thrown.isAssignableFrom(failure)
                    : java.util.Objects.equals(expected, actual);
            if (!same) {
                mismatches.add(json + " as " + type.name() + ": expected " + expected + " but was " + actual);
            }
        }
    }

    private record RecordingAdapter(Class<?> selected, List<String> seen) implements TypedJson.Adapter {
        @Override
        public boolean handles(final Type<?> type) {
            return type.isBean() || type.javaType() == selected;
        }

        @Override
        public Object readScalar(final String text, final Type<?> type, final boolean key) {
            assertEquals(selected, type.javaType());
            seen.add(text);
            if (selected == Composite.class) {
                final String[] fields = N.fromJson(text, String[].class);
                return new Composite(fields[0], new BigDecimal(fields[1]));
            }
            return selected == Number.class ? new BigDecimal(text) : text.toUpperCase(Locale.ROOT);
        }

        @Override
        public void checkSet(final StoredJson input, final BitSet omitted, final Type<?> type) {
            throw new AssertionError("No set conversion expected");
        }
    }

    public record Indexed<T>(@Column(name = "n") T count, @JsonXmlField(numberFormat = "#,##0.00") Number total, String name,
            @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY) Long skipped) {
    }

    public record Composite(String code, Number amount) {
    }

    public record PriceHistory(HBaseColumn<Number> price, Optional<HBaseColumn<Number>> latest, List<HBaseColumn<Number>> values) {
    }

    public record Epoch(Number amount, long count, Long total, java.util.Date time) {
    }

    public record Measurements(Number id, double amount, Float ratio, short offset, java.sql.Timestamp time) {
    }

    public record Entries(Map<String, Set<Object>> sets, List<Map<Object, String>> data) {
    }

    @JsonXmlConfig(numberFormat = "0%", dateFormat = "yyyyMMdd", timeZone = "UTC")
    public static class Overrides {
        @com.landawn.abacus.annotation.Type(name = "java.lang.String")
        @JsonXmlField(type = "java.lang.Number")
        public Object amount;

        @com.landawn.abacus.annotation.Type(name = "java.lang.String")
        @JsonXmlField(type = "java.util.Date")
        public Object day;

        @com.landawn.abacus.annotation.Type(name = "java.lang.Number")
        @JsonXmlField(type = "java.util.Optional<java.lang.Integer>")
        public Object count;
    }

    public static class PositiveValues extends LinkedHashMap<Integer, Long> {
        private static final long serialVersionUID = 1L;

        @Override
        public Long put(final Integer key, final Long value) {
            if (value <= 0) {
                throw new IllegalArgumentException("Expected a positive value");
            }
            return super.put(key, value);
        }
    }

    public record ConcreteKey(HashMap<String, Integer> labels, HashSet<Integer> numbers, EnumSet<java.time.DayOfWeek> days) {
    }

    public record Key(List<Number> numbers, Map<Number, Number> values, List<Optional<Number>> wrapped) {
    }

    public record OrderedKey(List<Map<String, Set<Long>>> groups, Map<String, String> labels) {
    }

    public record Leaf<T>(T value) {
    }

    public record RepeatedSubtree(Leaf<Long> first, Leaf<Long> second, Leaf<Long> third) {
    }

    public record DifferentBindings(Leaf<Long> integer, Leaf<Number> precise) {
    }

    public record Alternating<A, B>(A value, Alternating<B, A> next) {
    }

    public record StreetColumns(@Column(name = "STRAẞE") String label, @Column(name = "straße") Number amount) {
    }

    public record CaseLabels(@Column(name = "UPC") String upper, @Column(name = "upc") String lower) {
    }

    public record CaseAmounts(@Column(name = "UPC") Number upper, @Column(name = "upc") Number lower) {
    }

    public static class FixedIterables extends ArrayList<Iterable<Number>> {
        private static final long serialVersionUID = 1L;
    }

    public static class Containers {
        public Number[] numbers;
        public List<Number> values;
        public List<Optional<Optional<Number>>> nested;
        public List<com.landawn.abacus.util.Holder<Number>> holders;
        public List<Nullable<Number>> nullable;
        public CopyOnWriteArrayList<Number> copyOnWrite;
        public ArrayBlockingQueue<Number> queue;
        public PriorityQueue<Number> priority;
        public PriorityBlockingQueue<Number> blockingPriority;
        public LinkedBlockingDeque<Number> blockingDeque;
        public SequencedCollection<Long> ordered;
        public SequencedSet<Long> unique;
        public SequencedMap<String, Long> orderedMap;
        public ImmutableCollection<Long> immutable;
        public ImmutableBiMap<String, Long> index;
        public TreeSet<Number> sortedNumbers;
        public Map<Number, Number> prices;
        public Map<Metric, String> beanKeys;
        public Map<Optional<Metric>, String> wrappedKeys;
        public Map<List<Number>, List<Metric>> listKeys;
        public Map<Map<String, Number>, Long> mapKeys;
        public Iterable<Number> iterable;
        public Iterable<Iterable<Instant>> timestampGroups;
        public List<Iterable<Iterable<Instant>>> timestampRows;
        public List<Iterable<Number>> iterables;
        public FixedIterables fixedIterables;
        public Map<Long, Iterable<BigDecimal>> groupedIterables;
        public Iterable<Number>[] iterableArray;
        public Map<Integer, String> strings;
        public Map<Integer, Integer> integers;
        public Map<Integer, Object> objects;
        public Swapped<Number, Long> swapped;
        public Nested<Number> nestedAmounts;
        public Alternating<String, Number> alternatingAmounts;
        public Alternating<String, CaseLabels> alternatingLabels;
        public FixedLongs<String> fixedLongs;
        public List<Invoice> bills;
        public Optional<List<Invoice>> wrappedBills;
    }

    public record Invoice(Number n, String label, boolean flag, Map<Number, Number> prices, @JsonXmlField(numberFormat = "#,##0.00") Optional<Number> tax) {
    }

    public record Rates(@JsonXmlField(numberFormat = "0%") Number rate, @JsonXmlField(numberFormat = "0‰") Optional<Number> ratio) {
    }

    public record Metric(@Column(name = "raw_value") Number reading) {
    }

    public static class OpenNode<T> {
        public T value;
        public OpenNode<List<T>> next;
    }

    public record Report(Amounts totals, Labels names, Tags tags) {
    }

    public static class MapRows extends ArrayList<Map<String, Number>[]> {
        private static final long serialVersionUID = 1L;
    }

    public static class Amounts extends ArrayList<Number> {
        private static final long serialVersionUID = 1L;
    }

    public static class Labels extends LinkedHashMap<Long, String> {
        private static final long serialVersionUID = 1L;
    }

    public static class Tags extends ArrayList<String> {
        private static final long serialVersionUID = 1L;
    }

    public static class Swapped<V, K> extends LinkedHashMap<K, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class Nested<T> extends ArrayList<List<T>> {
        private static final long serialVersionUID = 1L;
    }

    public static class FixedLongs<T> extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;
    }

    public record SingletonFields(List<FixedLongs<String>> counts, List<Optional<List<Number>>> values, List<Tree> trees) {
    }

    public record AmountLayers(Nested<Nested<Number>[][]> layers) {
    }

    public static class BoundedTree<T extends BoundedTree<T>> extends ArrayList<T> {
        private static final long serialVersionUID = 1L;
    }

    public static class Expanding<T> extends ArrayList<Expanding<List<T>>> {
        private static final long serialVersionUID = 1L;
    }

    public static class Tree extends ArrayList<Tree> {
        private static final long serialVersionUID = 1L;
    }

    public static class Nodes extends LinkedHashMap<String, Nodes> {
        private static final long serialVersionUID = 1L;
    }

    public static class Names extends TreeMap<String, String> {
        private static final long serialVersionUID = 1L;

        public Names() {
            super(String.CASE_INSENSITIVE_ORDER);
        }
    }

    public record Scalars(String text, int i, Integer boxedInt, long l, Long boxedLong, short s, Short boxedShort, byte b, Byte boxedByte, double d,
            Double boxedDouble, float f, Float boxedFloat, boolean z, Boolean boxedBoolean, char c, Character boxedChar, BigDecimal decimal, BigInteger integer,
            java.util.Date date, java.sql.Timestamp timestamp) {
    }

    public record ScalarLists(List<String> text, List<Integer> i, List<Long> l, List<Short> s, List<Byte> b, List<Double> d, List<Float> f, List<Boolean> z,
            List<Character> c, List<BigDecimal> decimal, List<BigInteger> integer, List<java.util.Date> date, List<java.sql.Timestamp> timestamp) {
    }

    static final class EpochSeconds extends AbstractType<java.util.Date> {
        EpochSeconds() {
            super("EpochSeconds");
        }

        @Override
        public Class<java.util.Date> javaType() {
            return java.util.Date.class;
        }

        @Override
        public String stringOf(final java.util.Date value) {
            return value == null ? null : String.valueOf(value.getTime() / 1000);
        }

        @Override
        public java.util.Date valueOf(final String text) {
            return text == null ? null : new java.util.Date(Long.parseLong(text) * 1000);
        }
    }

    static final class Bracketed extends AbstractType<String> {
        Bracketed() {
            super("Bracketed");
        }

        @Override
        public Class<String> javaType() {
            return String.class;
        }

        @Override
        public String stringOf(final String value) {
            return value;
        }

        @Override
        public String valueOf(final String text) {
            return text == null ? null : "<" + text + ">";
        }
    }

    public record Codes(List<String> codes, List<Integer> counts) {
    }

    public enum Status {
        OPEN, CLOSED
    }

    public static class ComputedGetterBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Number getComputed() {
            return 0;
        }
    }

    @JsonXmlConfig(dateFormat = "yyyy-MM-dd", timeZone = "UTC")
    public static class AllDateFormatsWithConfig {
        public java.util.Date utilDate;
        public Calendar calendar;
        public java.sql.Date sqlDate;
        public java.sql.Time sqlTime;
        public java.sql.Timestamp sqlTimestamp;
        public LocalDate localDate;
        public LocalTime localTime;
        public LocalDateTime localDateTime;
        public ZonedDateTime zonedDateTime;
        public org.joda.time.DateTime jodaDateTime;
        public org.joda.time.MutableDateTime jodaMutableDateTime;
        public String plainText;
        @JsonXmlField(dateFormat = "yyyy-MM-dd")
        public List<java.util.Date> dates;

        public String getVirtualText() {
            return plainText;
        }

        public void setVirtualText(final String value) {
            plainText = value;
        }
    }

    public static class DateFormatsWithoutConfig {
        @JsonXmlField(dateFormat = "yyyy-MM-dd")
        public List<java.util.Date> dates;
        @JsonXmlField(dateFormat = "yyyy-MM-dd", timeZone = "GMT")
        public List<java.util.Date> gmtDates;
    }

    public static class FormattedWrappers {
        @JsonXmlField(numberFormat = "#,##0")
        public Optional<BigDecimal> decimal;
        @JsonXmlField(numberFormat = "#,##0")
        public Optional<BigInteger> bigInt;
        @JsonXmlField(numberFormat = "#,##0")
        public Optional<Integer> integer;
        @JsonXmlField(numberFormat = "#,##0")
        public Optional<Long> longVal;
        @JsonXmlField(numberFormat = "#,##0")
        public Optional<Short> shortVal;
        @JsonXmlField(numberFormat = "#,##0")
        public Optional<Byte> byteVal;
        @JsonXmlField(numberFormat = "#,##0.0")
        public Optional<Double> doubleVal;
    }

    public record Versions(HBaseColumn<List<Object>> column, List<Object> plain) {
    }

    public static class Topic {
        public String title;
        public List<Topic> children;
        public Map<String, Topic> related;
    }

    public static class LooseTopic extends Topic {
        public Object detail;
    }

    public static class SkippedNumberFormatBean {
        @JsonXmlField(direction = JsonXmlField.Direction.SERIALIZE_ONLY, numberFormat = "0%")
        public Number exportOnly;
        @JsonXmlField(dateFormat = "yyyy-MM-dd")
        public java.util.Date dated;

        public Number getComputed() {
            return 0;
        }
    }

    public static class AnnotatedNumberFormatBean {
        @JsonXmlField(numberFormat = "0%")
        public Long percentage;
    }

    public static class SingleParamMap<V> extends HashMap<String, V> {
        private static final long serialVersionUID = 1L;
    }

    public static class EnclosingOwner<T> {
        public class Child {
            public String name;
        }
    }

    @SuppressWarnings("unused")
    private static class UnexpressibleOwnerHolder {
        EnclosingOwner<SingleParamMap<Long>>.Child child;
        EnclosingOwner<Expanding<Long>>.Child expanding;
    }

    public static class TokenShapeBean {
        public Number n;
        public Iterable<String> iter;
        public String[] arr;
        public List<Object> list;
        public List<String> strings;

        public Number getComputed() {
            return 0;
        }
    }

    static final class FallbackColumnType extends AbstractType<HBaseColumn<Number>> {
        FallbackColumnType() {
            super("FallbackColumnType");
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public Class<HBaseColumn<Number>> javaType() {
            return (Class) HBaseColumn.class;
        }

        @Override
        public List<Type<?>> parameterTypes() {
            return List.of(Type.of(Number.class));
        }

        @Override
        public String stringOf(final HBaseColumn<Number> value) {
            return String.valueOf(value);
        }

        @Override
        public HBaseColumn<Number> valueOf(final String text) {
            return HBaseColumn.valueOf(0, 0);
        }
    }

    static final class RawOptionalType extends AbstractType<Optional<?>> {
        RawOptionalType() {
            super("RawOptionalType");
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public Class<Optional<?>> javaType() {
            return (Class) Optional.class;
        }

        @Override
        public String stringOf(final Optional<?> value) {
            return String.valueOf(value);
        }

        @Override
        public Optional<?> valueOf(final String text) {
            return Optional.ofNullable(text);
        }
    }

    static final class RawColumnType extends AbstractType<HBaseColumn<?>> {
        RawColumnType() {
            super("RawColumnType");
        }

        @Override
        @SuppressWarnings({ "unchecked", "rawtypes" })
        public Class<HBaseColumn<?>> javaType() {
            return (Class) HBaseColumn.class;
        }

        @Override
        public String stringOf(final HBaseColumn<?> value) {
            return String.valueOf(value);
        }

        @Override
        public HBaseColumn<?> valueOf(final String text) {
            return Type.<HBaseColumn<String>> of("HBaseColumn<String>").valueOf(text);
        }
    }
}
