/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra.v3;

import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.ADDR;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.INNER;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.INT_TEXT;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.REGISTRY;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.assertEncoded;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.inner;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.userType;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.nio.ByteBuffer;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.datastax.driver.core.exceptions.InvalidTypeException;
import com.google.common.reflect.TypeToken;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.MappedCodec;

/**
 * Driver 3 collection binding with native values, field maps and registered codecs.
 * Tests compare the encoded fields of prepared statements and embedded UDT values.
 */
@SuppressWarnings("deprecation") // Exercises the legacy driver 3 API.
public class CassandraCollectionBindingTest {
    private record Street(String street) {
    }

    public static final class AddressGroups extends ArrayList<List<Map<String, String>>> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    public void aWholeContainerCodecTakesPrecedenceEvenWhenTheFirstGroupIsEmpty() {
        final List<AddressGroups> writes = new ArrayList<>();
        final CodecRegistry registry = new CodecRegistry();
        final var raw = TypeCodec.list(TypeCodec.list(TypeCodec.userType(ADDR)));
        final var codec = new MappedCodec<>(AddressGroups.class, raw, groups -> {
            writes.add(groups);
            return List.of(List.of(addr("custom", 123)));
        }, ignored -> new AddressGroups());
        registry.register(codec);
        final DataType type = raw.getCqlType();
        final UserType holder = userType(registry, "grouped", "addresses", type);
        final var fields = CassandraExecutor.UDTCodec.create(holder, Map.class);

        try (Fixture fixture = new Fixture(registry, new String[] { "c", "id" }, type, DataType.cint())) {
            for (final boolean leading : List.of(true, false)) {
                final AddressGroups input = new AddressGroups();
                final List<Map<String, String>> addresses = List.of(Map.of("street", "raw"));
                input.add(leading ? List.of() : addresses);
                input.add(leading ? addresses : List.of());
                assertSame(codec, registry.codecFor(type, input));
                writes.clear();
                assertSame(input, fixture.bind(POSITIONAL, input, 1)[0]);
                fields.serialize(Map.of("addresses", input));
                assertEquals(List.of(input, input), writes);
            }
        }
    }

    @Test
    public void registeredTimeCodecAppliesToEachMixedElementOnce() {
        final CodecRegistry registry = new CodecRegistry();
        final LocalTime time = LocalTime.of(1, 2, 3, 8);
        final long shifted = time.toNanoOfDay() + 7;
        final List<LocalTime> writes = new ArrayList<>();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), value -> {
            writes.add(value);
            return value.toNanoOfDay() + 7;
        }, LocalTime::ofNanoOfDay));

        for (final boolean reverse : List.of(false, true)) {
            writes.clear();
            final var input = reverse ? List.of(time, 1L) : List.of(1L, time);
            final var expected = reverse ? List.of(shifted, 1L) : List.of(1L, shifted);
            assertEncoded(registry, TypeCodec.list(TypeCodec.time()), input, expected);
            assertEquals(List.of(time, time, time, time), writes);
        }

        writes.clear();
        assertEncoded(registry, TypeCodec.list(TypeCodec.time()), List.of(time, time), List.of(shifted, shifted));
        assertEquals(8, writes.size()); // Two members on each of four write paths.

        assertEncoded(registry, TypeCodec.set(TypeCodec.time()), new LinkedHashSet<>(List.of(time, 1L)), Set.of(shifted, 1L));
        assertEncoded(registry, TypeCodec.list(TypeCodec.list(TypeCodec.time())), List.of(List.of(), List.of(time)), List.of(List.of(), List.of(shifted)));
        assertEncoded(registry, TypeCodec.map(TypeCodec.time(), TypeCodec.time()), Map.of(1L, time, time, 2L), Map.of(1L, shifted, shifted, 2L));
    }

    @Test
    public void mixedRegisteredAndNativeUdtValuesPreserveEachEncoding() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType type = userType(registry, "addr", "street", DataType.text());
        final var nativeCodec = TypeCodec.userType(type);
        registry.register(new MappedCodec<>(Map.class, nativeCodec, fields -> type.newValue().setString(0, "custom:" + fields.get("street")), a -> Map.of()));
        registry.register(
                new MappedCodec<>(Street.class, nativeCodec, a -> type.newValue().setString(0, "bean:" + a.street()), a -> new Street(a.getString(0))));
        final var nativeValue = type.newValue().setString(0, "native");
        final var map = Map.of("street", "Oak");
        final var bean = new Street("Elm");
        final var fromMap = type.newValue().setString(0, "custom:Oak");
        final var fromBean = type.newValue().setString(0, "bean:Elm");

        assertEncoded(registry, TypeCodec.list(nativeCodec), List.of(map, nativeValue, bean), List.of(fromMap, nativeValue, fromBean));
        assertEncoded(registry, TypeCodec.list(nativeCodec), List.of(nativeValue, map), List.of(nativeValue, fromMap));
        assertEncoded(registry, TypeCodec.list(nativeCodec), List.of(bean, nativeValue), List.of(fromBean, nativeValue));
        assertEncoded(registry, TypeCodec.list(nativeCodec), List.of(map, bean), List.of(fromMap, fromBean));
        assertEncoded(registry, TypeCodec.map(nativeCodec, TypeCodec.cint()), Map.of(nativeValue, 1, bean, 2), Map.of(nativeValue, 1, fromBean, 2));
    }

    @Test
    public void emptyGroupsCannotSelectTheWrongRegisteredElementCodec() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType type = userType(registry, "addr", "street", DataType.text());
        final var nativeCodec = TypeCodec.userType(type);
        registry.register(new MappedCodec<>(Map.class, nativeCodec, fields -> type.newValue().setString(0, "custom:" + fields.get("street")), a -> Map.of()));
        final var nativeValue = type.newValue().setString(0, "native");
        final var groups = TypeCodec.list(TypeCodec.list(nativeCodec));
        final var nativeGroups = List.of(List.of(), List.of(nativeValue));
        assertEncoded(registry, groups, nativeGroups, nativeGroups);
        assertEncoded(registry, groups, List.of(List.of(), List.of(Map.of("street", "Oak"))),
                List.of(List.of(), List.of(type.newValue().setString(0, "custom:Oak"))));
        final var nested = TypeCodec.list(TypeCodec.map(TypeCodec.varchar(), nativeCodec));
        final var nativeMaps = List.of(Map.of(), Map.of("home", nativeValue));
        assertEncoded(registry, nested, nativeMaps, nativeMaps);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void aCodecMaySelectSomeOfTheMapsOfTheSameJavaClass() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType type = userType(registry, "addr", "street", DataType.text());
        final var nativeCodec = TypeCodec.userType(type);
        registry.register(new MappedCodec<>(Map.class, nativeCodec, fields -> type.newValue().setString(0, "custom:" + fields.get("special")), a -> Map.of()) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final Map<?, ?> fields && fields.containsKey("special");
            }
        });
        final var special = Map.of("special", "Oak");
        final var plain = Map.of("street", "Elm");
        final UDTValue custom = type.newValue().setString(0, "custom:Oak");
        final UDTValue natural = type.newValue().setString(0, "Elm");
        assertEncoded(registry, TypeCodec.list(nativeCodec), List.of(special, plain), List.of(custom, natural));
        assertEncoded(registry, TypeCodec.list(nativeCodec), List.of(plain, special), List.of(natural, custom));
    }

    @Test
    public void aRegisteredNestedGroupKeepsItsCodecBesideOrdinaryGroups() {
        final CodecRegistry registry = new CodecRegistry();
        final var nativeGroups = TypeCodec.list(TypeCodec.list(TypeCodec.userType(ADDR)));
        final var custom = List.of(List.of(addr("custom", 123)));
        registry.register(new MappedCodec<>(AddressGroups.class, nativeGroups, groups -> custom, ignored -> new AddressGroups()));
        final AddressGroups input = new AddressGroups();
        input.add(List.of(Map.of("street", "raw")));
        final var ordinary = List.of(List.of(addr("other", 1)));
        assertEncoded(registry, TypeCodec.list(nativeGroups), List.of(input, ordinary), List.of(custom, ordinary));
        assertEncoded(registry, TypeCodec.list(nativeGroups), List.of(ordinary, input), List.of(ordinary, custom));

        final CodecRegistry facade = mock(CodecRegistry.class, org.mockito.AdditionalAnswers.delegatesTo(registry));
        assertEncoded(facade, TypeCodec.list(nativeGroups), List.of(input, ordinary), List.of(custom, ordinary));
        assertEncoded(facade, TypeCodec.list(nativeGroups), List.of(ordinary, input), List.of(ordinary, custom));
    }

    @Test
    public void aRegisteredGenericListCodecMustRecognizeEveryMember() {
        final CodecRegistry registry = new CodecRegistry();
        final var group = TypeCodec.list(TypeCodec.userType(ADDR));
        registry.register(new MappedCodec<>(new TypeToken<List<Street>>() {
        }, group, items -> items.stream().map(p -> addr(p.street(), 99)).toList(), ignored -> List.of()));
        registry.register(new MappedCodec<>(Street.class, TypeCodec.userType(ADDR), p -> addr(p.street(), 7), value -> new Street(value.getString(0))));

        final Street oak = new Street("Oak");
        final UDTValue elm = addr("Elm", 6);
        final List<Street> mapped = List.of(oak);
        final List<UDTValue> nativeGroup = List.of(elm);
        assertEncoded(registry, group, mapped, List.of(addr("Oak", 99)));
        assertEncoded(registry, group, nativeGroup, nativeGroup);
        assertEncoded(registry, group, List.of(oak, elm), List.of(addr("Oak", 7), elm));
        assertEncoded(registry, group, List.of(elm, oak), List.of(elm, addr("Oak", 7)));
        assertEncoded(registry, TypeCodec.list(group), List.of(mapped, nativeGroup), List.of(List.of(addr("Oak", 99)), nativeGroup));
        assertEncoded(registry, TypeCodec.list(group), List.of(nativeGroup, mapped), List.of(nativeGroup, List.of(addr("Oak", 99))));
    }

    @Test
    public void compatibleGenericCodecCanFollowAnotherWithTheSameRawType() {
        final CodecRegistry registry = new CodecRegistry();
        final var group = TypeCodec.list(TypeCodec.userType(ADDR));
        registry.register(new MappedCodec<>(new TypeToken<List<Street>>() {
        }, group, items -> items.stream().map(p -> addr(p.street(), 99)).toList(), ignored -> List.of()));
        registry.register(new MappedCodec<>(new TypeToken<List<String>>() {
        }, group, items -> items.stream().map(p -> addr(p, 8)).toList(), ignored -> List.of()));
        final var input = List.of("Elm");
        final var mapped = List.of(new Street("Oak"));
        assertEncoded(registry, group, input, List.of(addr("Elm", 8)));
        assertEncoded(registry, TypeCodec.list(group), List.of(input, mapped), List.of(List.of(addr("Elm", 8)), List.of(addr("Oak", 99))));
    }

    @Test
    public void oneElementArgumentBundlesRespectGenericCodecMembers() {
        final CodecRegistry registry = new CodecRegistry();
        final var group = TypeCodec.list(TypeCodec.userType(ADDR));
        registry.register(new MappedCodec<>(new TypeToken<List<Street>>() {
        }, group, items -> items.stream().map(p -> addr(p.street(), 99)).toList(), ignored -> List.of()));
        final var custom = List.of(new Street("Oak"));
        final var nativeGroup = List.of(addr("Elm", 8));
        try (Fixture fixture = Fixture.single(registry, group.getCqlType())) {
            fixture.bind(SINGLE_POSITIONAL, List.of(custom));
            assertEquals(List.of(addr("Oak", 99)), group.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            fixture.bind(SINGLE_POSITIONAL, List.of(nativeGroup));
            assertEquals(nativeGroup, group.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }

        // For a genuinely nested column, a single native group is already the value.
        final var nested = TypeCodec.list(group);
        registry.register(new MappedCodec<>(new TypeToken<List<List<Street>>>() {
        }, nested, items -> List.of(List.of(addr("custom", 1))), ignored -> List.of()));
        assertEncoded(registry, nested, List.of(nativeGroup), List.of(nativeGroup));
    }

    @Test
    public void aSingleMapBundleCannotBeClaimedByAnIncompatibleGenericCodec() {
        final CodecRegistry registry = new CodecRegistry();
        final var group = TypeCodec.map(TypeCodec.varchar(), TypeCodec.userType(ADDR));
        registry.register(new MappedCodec<>(new TypeToken<Map<String, Street>>() {
        }, group, values -> Map.of("c", addr(values.get("c").street(), 99)), ignored -> Map.of()));
        final var custom = Map.of("c", new Street("Oak"));
        final var nativeGroup = Map.of("c", addr("Elm", 8));
        try (Fixture fixture = Fixture.single(registry, group.getCqlType())) {
            for (final Object input : List.of(custom, Map.of("c", custom))) {
                fixture.bind(SINGLE_POSITIONAL, input);
                assertEquals(Map.of("c", addr("Oak", 99)), group.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            }
            for (final Object input : List.of(nativeGroup, Map.of("c", nativeGroup))) {
                fixture.bind(SINGLE_POSITIONAL, input);
                assertEquals(nativeGroup, group.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            }
        }
    }

    @Test
    public void severalExplicitCodecsPreserveTheOtherParametersAndTheCallersArray() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), t -> t.toNanoOfDay() + 1, LocalTime::ofNanoOfDay));
        final var nativeCodec = TypeCodec.list(TypeCodec.time());
        final DataType type = nativeCodec.getCqlType();
        final List<?> first = List.of(2L, LocalTime.MIDNIGHT);
        final List<?> last = List.of(LocalTime.NOON, 5L);
        final Object[] input = { first, 11, last, null };
        try (Fixture fixture = new Fixture(registry, new String[] { "a", "b", "c", "d" }, type, DataType.cint(), type, DataType.text())) {
            fixture.bind("INSERT INTO t(a, b, c, d) VALUES (?, ?, ?, ?)", input);
            assertEquals(List.of(2L, 1L), nativeCodec.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            assertEquals(11, TypeCodec.cint().deserialize(fixture.encoded[1], ProtocolVersion.V4));
            assertEquals(List.of(LocalTime.NOON.toNanoOfDay() + 1, 5L), nativeCodec.deserialize(fixture.encoded[2], ProtocolVersion.V4));
            assertNull(fixture.encoded[3]);
            assertSame(first, input[0]);
            assertSame(last, input[2]);
            assertArrayEquals(new Object[] { first, 11, last, null }, input);
        }
    }

    // As in the 4.x executor. The driver holds a time as a Long, so the one-element list needs the driver's value.
    @Test
    public void aSingleTimeBecomesTheOneElementOfAListOrSet() {
        final CodecRegistry registry = new CodecRegistry();
        final LocalTime noon = LocalTime.NOON;
        final Long nanos = noon.toNanoOfDay();

        for (final Object value : List.of(noon, Optional.of(noon))) {
            try (Fixture list = Fixture.of(registry, DataType.list(DataType.time()));
                 Fixture set = Fixture.of(registry, DataType.set(DataType.time()))) {
                assertEquals(List.of(nanos), list.bind(POSITIONAL, value, 1)[0]);
                assertEquals(Set.of(nanos), set.bind(POSITIONAL, value, 1)[0]);
            }

            try (Fixture single = Fixture.single(registry, DataType.list(DataType.time()))) {
                assertEquals(List.of(nanos), single.bind(SINGLE_POSITIONAL, value)[0]);
            }
        }

        try (Fixture texts = Fixture.of(registry, DataType.list(DataType.text()))) {
            assertThrows(CodecNotFoundException.class, () -> texts.bind(POSITIONAL, noon, 1));
        }
    }

    @Test
    public void ordinaryNestedCollectionsAlsoUseTheirDeclaredCqlKind() {
        final CodecRegistry registry = new CodecRegistry();
        final var list = TypeCodec.list(TypeCodec.varchar());
        final var set = TypeCodec.set(TypeCodec.varchar());
        final var mixed = List.of(List.of("a"), Set.of("b"));
        assertEncoded(registry, TypeCodec.list(list), mixed, List.of(List.of("a"), List.of("b")));
        assertEncoded(registry, TypeCodec.list(set), mixed, List.of(Set.of("a"), Set.of("b")));
        assertSingleAndBundled(registry, TypeCodec.list(list), List.of(Set.of("a")), List.of(List.of("a")));
        final var groups = TypeCodec.map(TypeCodec.cint(), list);
        assertEncoded(registry, groups, Map.of(1, Set.of("a")), Map.of(1, List.of("a")));
        assertEncoded(registry, TypeCodec.map(TypeCodec.time(), groups), Map.of(LocalTime.NOON, Map.of(1, Set.of("b"))),
                Map.of(LocalTime.NOON.toNanoOfDay(), Map.of(1, List.of("b"))));
    }

    @Test
    public void oneCollectionMarkerAcceptsTheOtherCollectionKindWithoutUnpackingItsMembers() {
        final CodecRegistry registry = new CodecRegistry();
        final var list = TypeCodec.list(TypeCodec.cint());
        final var set = TypeCodec.set(TypeCodec.cint());
        for (final List<Integer> input : List.of(List.<Integer> of(), List.of(3), List.of(3, 1))) {
            final var ordered = new LinkedHashSet<>(input);
            assertEncoded(registry, list, ordered, input);
            assertEncoded(registry, set, input, ordered);
        }
        assertEncoded(registry, TypeCodec.list(TypeCodec.time()), Set.of(LocalTime.NOON), List.of(LocalTime.NOON.toNanoOfDay()));
        assertEncoded(registry, TypeCodec.set(TypeCodec.userType(ADDR)), List.of(Map.of("street", "Elm", "zip", 4)), Set.of(addr("Elm", 4)));
        assertSingleAndBundled(registry, TypeCodec.set(list), List.of(List.of(1, 2)), Set.of(List.of(1, 2)));
        assertSingleAndBundled(registry, TypeCodec.set(set), List.of(List.of(1, 2)), Set.of(Set.of(1, 2)));
    }

    @Test
    public void anOrdinaryNestedCollectionKeyCannotOverwriteAnEarlierKey() {
        final CodecRegistry registry = new CodecRegistry();
        final var type = DataType.map(DataType.list(DataType.text(), true), DataType.cint());
        final Map<Object, Integer> keys = new LinkedHashMap<>();
        keys.put(List.of("a"), 1);
        keys.put(Set.of("a"), 2);
        try (Fixture fixture = Fixture.of(registry, type)) {
            final var failure = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            assertTrue(failure.getMessage().contains("parameter 'c'") && failure.getMessage().contains("entry 1"), failure.getMessage());
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
        final var nested = assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", keys)));
        assertTrue(nested.getMessage().contains("items") && nested.getMessage().contains("entry 1"), nested.getMessage());
    }

    @Test
    public void emptyGroupsKeepTheCodecDecisionWhenNeitherShapeHasData() {
        final var flat = TypeCodec.list(TypeCodec.cint());
        final var nested = TypeCodec.list(flat);
        try (Fixture fixture = Fixture.single(new CodecRegistry(), flat.getCqlType())) {
            // Neither kind is accepted as-is. The Set is the whole column.
            fixture.bind(SINGLE_POSITIONAL, List.of(Set.of()));
            assertEquals(List.of(), flat.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
        try (Fixture fixture = Fixture.single(new CodecRegistry(), nested.getCqlType())) {
            fixture.bind(SINGLE_POSITIONAL, List.of(Set.of()));
            assertEquals(List.of(List.of()), nested.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }

        final var grid = TypeCodec.list(TypeCodec.list(TypeCodec.list(TypeCodec.userType(ADDR))));
        final var emptyGroups = List.of(List.of(), List.of());
        try (Fixture fixture = Fixture.single(new CodecRegistry(), grid.getCqlType())) {
            fixture.bind(SINGLE_POSITIONAL, List.of(emptyGroups));
            assertEquals(List.of(emptyGroups), grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            fixture.bind(SINGLE_POSITIONAL, Set.of(emptyGroups));
            assertEquals(emptyGroups, grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
    }

    @Test
    public void aSetCodecForAListDoesNotClaimItsOneParameterBundle() {
        final var registry = new CodecRegistry();
        final var addresses = TypeCodec.list(TypeCodec.userType(ADDR));
        final var streets = Set.of(new Street("Oak"));
        final var encoded = List.of(addr("Oak", 99));
        registry.register(new MappedCodec<>(new TypeToken<Set<Street>>() {
        }, addresses, values -> {
            assertSame(streets, values);
            return encoded;
        }, ignored -> streets));

        try (Fixture fixture = Fixture.single(registry, addresses.getCqlType())) {
            // Both sets match the codec's raw class, but only the inner set contains streets.
            fixture.bind(SINGLE_POSITIONAL, Set.of(streets));
            assertEquals(encoded, addresses.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            final var nativeValue = addr("Elm", 3);
            fixture.bind(SINGLE_POSITIONAL, Set.of(Set.of(nativeValue)));
            assertEquals(List.of(nativeValue), addresses.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
    }

    @Test
    public void registeredGroupsCanUseFewerJavaLevelsThanTheirColumn() {
        final CodecRegistry registry = new CodecRegistry();
        final var grid = TypeCodec.list(TypeCodec.list(TypeCodec.list(TypeCodec.userType(ADDR))));
        final List<List<Street>> groups = List.of(List.of(), List.of(new Street("Oak")));
        final var expected = List.of(List.of(List.of(addr("Oak", 99))));
        registry.register(new MappedCodec<>(new TypeToken<List<List<Street>>>() {
        }, grid, rows -> expected, ignored -> groups));
        try (Fixture fixture = Fixture.single(registry, grid.getCqlType())) {
            for (final Object value : List.of(groups, Set.of(groups), List.of(groups))) {
                fixture.bind(SINGLE_POSITIONAL, value);
                assertEquals(expected, grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            }
        }
    }

    @Test
    public void nativeOuterGroupTakesPriorityWhenBothShapesAreValid() {
        final CodecRegistry registry = new CodecRegistry();
        final var grid = TypeCodec.list(TypeCodec.list(TypeCodec.list(TypeCodec.userType(ADDR))));
        final List<List<UDTValue>> groups = List.of(List.of(), List.of(addr("Oak", 7)));
        final var custom = List.of(List.of(List.of(addr("custom", 99))));
        registry.register(new MappedCodec<>(new TypeToken<List<List<UDTValue>>>() {
        }, grid, rows -> custom, ignored -> groups));
        try (Fixture fixture = Fixture.single(registry, grid.getCqlType())) {
            fixture.bind(SINGLE_POSITIONAL, List.of(groups));
            assertEquals(List.of(groups), grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            fixture.bind(SINGLE_POSITIONAL, Set.of(groups));
            assertEquals(custom, grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
    }

    @Test
    public void inferredOuterListHonorsACompatibleRegistrationForItsNestedGroups() {
        final CodecRegistry registry = new CodecRegistry();
        final var pairs = TypeCodec.list(TypeCodec.list(TypeCodec.userType(ADDR)));
        final var grid = TypeCodec.list(pairs);
        registry.register(new MappedCodec<>(new TypeToken<List<List<String>>>() {
        }, pairs, groups -> groups.stream().map(row -> row.stream().map(name -> addr(name, 9)).toList()).toList(), ignored -> List.of()));

        final var value = List.of(List.of(List.of(), List.of("Oak")));
        final var expected = List.of(List.of(List.of(), List.of(addr("Oak", 9))));
        assertEncoded(registry, grid, value, expected);
        assertSingleAndBundled(registry, grid, value, expected);

        // The same driver codec also accepts a raw List of native UDT values.
        // Those groups still use the native encoding, in either outer collection kind.
        final var nativeGroup = List.of(List.of(), List.of(addr("Elm", 2)));
        assertEncoded(registry, grid, List.of(nativeGroup), List.of(nativeGroup));
        assertEncoded(registry, grid, Set.of(nativeGroup), List.of(nativeGroup));
    }

    @Test
    public void incompatibleRegistrationDoesNotMakeAnEmptyFirstGroupDecisive() {
        final CodecRegistry registry = new CodecRegistry();
        final var pairs = TypeCodec.list(TypeCodec.list(TypeCodec.userType(ADDR)));
        final var grid = TypeCodec.list(pairs);
        // Both registrations match a raw List and an empty first child. Neither
        // can encode a later UDT, so use that populated child to decide depth.
        registry.register(new MappedCodec<>(new TypeToken<List<List<String>>>() {
        }, pairs, rows -> List.of(), ignored -> List.of()));
        registry.register(new MappedCodec<>(new TypeToken<List<List<String>>>() {
        }, grid, rows -> List.of(), ignored -> List.of()));
        final UDTValue nativeValue = addr("Oak", 2);
        try (Fixture fixture = Fixture.single(registry, grid.getCqlType())) {
            final var shallow = List.of(List.of(), List.of(nativeValue));
            fixture.bind(SINGLE_POSITIONAL, Set.of(shallow));
            assertEquals(List.of(shallow), grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));

            final var deep = List.of(List.of(), List.of(List.of(nativeValue)));
            fixture.bind(SINGLE_POSITIONAL, List.of(deep));
            assertEquals(deep, grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
    }

    @Test
    public void emptyFirstGroupsDoNotHideTheDepthOfLaterData() {
        final CodecRegistry registry = new CodecRegistry();
        final var grid = TypeCodec.list(TypeCodec.list(TypeCodec.list(TypeCodec.userType(ADDR))));
        final var mapped = Map.of("street", "Oak", "zip", 2);
        final var nativeAddress = addr("Oak", 2);
        final var expected = List.of(List.of(List.of(), List.of(nativeAddress)));
        final var deeper = List.of(List.of(), List.of(List.of(nativeAddress)));
        try (Fixture fixture = Fixture.single(registry, grid.getCqlType())) {
            for (final Object leaf : List.of(mapped, nativeAddress)) {
                // The first empty child also matches a list one level deeper or shallower.
                final var group = List.of(List.of(), List.of(leaf));
                for (final Object value : List.of(List.of(group), Set.of(group), List.of(Set.of(group)))) {
                    fixture.bind(SINGLE_POSITIONAL, value);
                    assertEquals(expected, grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));
                }
                final var rows = List.of(List.of(), List.of(List.of(leaf)));
                for (final Object value : List.of(rows, List.of(rows), Set.of(rows))) {
                    fixture.bind(SINGLE_POSITIONAL, value);
                    assertEquals(deeper, grid.deserialize(fixture.encoded[0], ProtocolVersion.V4));
                }
            }
        }
    }

    @Test
    public void positionalListBundlesUnwrapBeforeConvertingFieldMapsAndTimes() {
        final CodecRegistry registry = new CodecRegistry();
        final var address = TypeCodec.userType(ADDR);
        final var input = List.of(Map.of("street", "Oak", "zip", 9), addr("Elm", 2));
        final var expected = List.of(addr("Oak", 9), addr("Elm", 2));
        assertSingleAndBundled(registry, TypeCodec.list(address), input, expected);
        assertSingleAndBundled(registry, TypeCodec.list(TypeCodec.list(address)), List.of(input), List.of(expected));
        assertSingleAndBundled(registry, TypeCodec.list(TypeCodec.map(address, TypeCodec.cint())), List.of(Map.of(input.getFirst(), 1)),
                List.of(Map.of(expected.getFirst(), 1)));
        assertSingleAndBundled(registry, TypeCodec.list(TypeCodec.time()), List.of(LocalTime.NOON, 5L), List.of(LocalTime.NOON.toNanoOfDay(), 5L));
        // A real outer list containing an empty group must keep that group.
        try (Fixture fixture = Fixture.single(registry, DataType.list(DataType.list(ADDR, true)))) {
            assertEquals(List.of(List.of()), fixture.bind(SINGLE_POSITIONAL, List.of(Set.of()))[0]);
        }
    }

    private static void assertSingleAndBundled(final CodecRegistry registry, final TypeCodec<?> codec, final List<?> value, final Collection<?> expected) {
        try (Fixture fixture = Fixture.single(registry, codec.getCqlType())) {
            fixture.bind(SINGLE_POSITIONAL, value);
            assertEquals(expected, codec.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            fixture.bind(SINGLE_POSITIONAL, List.of(value));
            assertEquals(expected, codec.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
    }

    @Test
    public void aRegisteredUdtCodecCanOwnASingleListElementAfterANativeLookup() {
        final CodecRegistry registry = new CodecRegistry();
        final var address = TypeCodec.userType(ADDR);
        final var values = TypeCodec.list(address);
        final var input = List.of(addr("Elm", 2));
        registry.codecFor(values.getCqlType());
        // A registered application type may itself be a list. Keep the enclosing column list intact.
        registry.register(new MappedCodec<>(new TypeToken<List<UDTValue>>() {
        }, address, items -> addr(items.getFirst().getString(0), 77), List::of));
        try (Fixture fixture = Fixture.single(registry, values.getCqlType())) {
            fixture.bind(SINGLE_POSITIONAL, List.of(input));
            assertEquals(List.of(addr("Elm", 77)), values.deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
    }

    @Test
    public void laterUdtValuesMustMatchTheDeclaredSchema() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType a = userType(registry, "a", "street", DataType.text());
        final UserType b = userType(registry, "b", "street", DataType.text());
        final var values = List.of(a.newValue().setString(0, "Oak"), b.newValue().setString(0, "Elm"));
        final DataType type = DataType.list(a);
        try (Fixture fixture = Fixture.of(registry, type)) {
            assertThrows(InvalidTypeException.class, () -> fixture.bind(POSITIONAL, values, 1));
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
        assertThrows(InvalidTypeException.class, () -> codec.serialize(Map.of("items", values)));
    }

    @Test
    public void aMixedSetWritesIdenticalValuesOnce() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), time -> time.toNanoOfDay() + 7, LocalTime::ofNanoOfDay));
        final var nativeCodec = TypeCodec.set(TypeCodec.time());
        final var input = Set.of(LocalTime.MIDNIGHT, 7L);
        // Deserializing into a Java set would hide duplicate entries on the wire.
        final ByteBuffer expected = nativeCodec.serialize(Set.of(7L), ProtocolVersion.V4);
        try (Fixture fixture = Fixture.of(registry, nativeCodec.getCqlType())) {
            fixture.bind(POSITIONAL, input, 1);
            assertEquals(expected, fixture.encoded[0]);
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", nativeCodec.getCqlType()), Map.class);
        assertEquals(expected, codec.serialize(Map.of("items", input)).getBytesUnsafe(0));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void aCollisionDoesNotAskTheDefaultMapCodecToFormatANativeUdt() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType address = userType(registry, "addr", "street", DataType.text());
        final UDTValue nativeAddress = address.newValue().setString(0, "Elm");
        registry.register(new MappedCodec<>(Map.class, TypeCodec.userType(address), fields -> nativeAddress, a -> Map.of()) {
            @Override
            public String format(final Map fields) {
                return fields.toString();
            }
        });
        // UDTValue.toString() calls the registry's default codec. This codec's
        // format method only accepts Map, so formatting a native key would fail.
        final var keys = new LinkedHashMap<Object, Integer>();
        keys.put(nativeAddress, 1);
        keys.put(Map.of("street", "Elm"), 2);
        final DataType type = DataType.map(address, DataType.cint());
        try (Fixture fixture = Fixture.of(registry, type)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            assertTrue(error.getMessage().contains("parameter 'c'"), error.getMessage());
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
        final var error = assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", keys)));
        assertTrue(error.getMessage().contains("items"), error.getMessage());
    }

    @Test
    public void aNativeUdtFieldCannotSilentlyUseTheSchemaOfAnotherType() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType address = userType(registry, "addr", "street", DataType.text());
        final UserType holder = userType(registry, "holder", "home", address);
        final UserType other = userType(registry, "other", "street", DataType.text());
        final UDTValue wrong = other.newValue().setString(0, "Elm");
        final var codec = CassandraExecutor.UDTCodec.create(holder, Map.class);
        assertThrows(InvalidTypeException.class, () -> codec.serialize(Map.of("home", wrong)));
        try (Fixture fixture = Fixture.of(registry, DataType.list(holder))) {
            assertThrows(InvalidTypeException.class, () -> fixture.bind(POSITIONAL, List.of(Map.of("home", wrong)), 1));
        }
        final UDTValue right = address.newValue().setString(0, "Elm");
        assertEquals(right, codec.serialize(Map.of("home", right)).getUDTValue("home"));
    }

    @Test
    public void nestedListsAndSetsFollowTheDeclaredCqlKindAfterCodecSelection() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), value -> value.toNanoOfDay() + 7, LocalTime::ofNanoOfDay));
        final var times = List.of(LocalTime.MIDNIGHT, 20L);
        final var ordered = new LinkedHashSet<>(times);
        assertEncoded(registry, TypeCodec.list(TypeCodec.list(TypeCodec.time())), List.of(ordered), List.of(List.of(7L, 20L)));
        assertEncoded(registry, TypeCodec.list(TypeCodec.set(TypeCodec.time())), List.of(times), List.of(Set.of(7L, 20L)));
        assertEncoded(registry, TypeCodec.list(TypeCodec.list(TypeCodec.time())), List.of(Set.of(20L)), List.of(List.of(20L)));
        assertEquals(times, List.copyOf(ordered));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void aWholeListCodecStillWinsIfRegisteredCodecsAreNotVisible() {
        final CodecRegistry real = new CodecRegistry();
        final var times = TypeCodec.list(TypeCodec.time());
        final var expected = List.of(2000L);
        real.register(new MappedCodec<>(List.class, times, input -> expected, value -> value));
        // Simulate a driver that only exposes codecFor through its public API.
        final CodecRegistry facade = mock(CodecRegistry.class, org.mockito.AdditionalAnswers.delegatesTo(real));
        assertEncoded(facade, times, List.of(10L, 20L), expected);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void aDuplicateConvertedKeyCannotInvokeAnIncompatibleFormatter() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType address = userType(registry, "addr", "street", DataType.text());
        final UDTValue elm = address.newValue().setString(0, "Elm");
        registry.register(new MappedCodec<>(Map.class, TypeCodec.userType(address), fields -> elm, a -> Map.of()) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final Map<?, ?> map && map.containsKey("special");
            }

            @Override
            public String format(final Map fields) {
                return fields.toString();
            }
        });
        final DataType type = DataType.map(address, DataType.cint());
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
        try (Fixture fixture = Fixture.of(registry, type)) {
            for (final Object first : List.of(elm, Map.of("street", "Elm", "extra", 0))) {
                final var input = Map.of(first, 1, Map.of("street", "Elm"), 2);
                final var parameter = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, input, 1));
                assertTrue(parameter.getMessage().contains("parameter 'c'"), parameter.getMessage());
                final var nested = assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", input)));
                assertTrue(nested.getMessage().contains("items"), nested.getMessage());
            }
        }
    }

    @Test
    public void aLateRegistrationCanChangeTheCodecSelectedByAnEmptyFirstGroup() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType type = userType(registry, "addr", "street", DataType.text());
        final var nativeCodec = TypeCodec.userType(type);
        final var groups = TypeCodec.list(TypeCodec.list(nativeCodec));
        // A lookup by type can stay cached after registration. A lookup by
        // value samples the empty first list with the current registration.
        registry.codecFor(groups.getCqlType());
        registry.register(new MappedCodec<>(Map.class, nativeCodec, fields -> type.newValue().setString(0, "custom:" + fields.get("street")), a -> Map.of()));
        final var nativeGroups = List.of(List.of(), List.of(type.newValue().setString(0, "native")));
        assertEncoded(registry, groups, nativeGroups, nativeGroups);
        assertEncoded(registry, groups, List.of(List.of(), List.of(Map.of("street", "Oak"))),
                List.of(List.of(), List.of(type.newValue().setString(0, "custom:Oak"))));
    }

    @Test
    public void aBroadScalarCodecCannotOverrideLaterBuiltInValues() {
        final CodecRegistry registry = new CodecRegistry();
        for (final var member : List.of(TypeCodec.time(), TypeCodec.bigint())) {
            registry.register(new MappedCodec<>(Number.class, member, number -> number.longValue() + 100, value -> value));
            final var list = TypeCodec.list(member);
            assertEncoded(registry, list, List.of(2, 3L), List.of(102L, 3L));
            assertEncoded(registry, list, List.of(3L, 2), List.of(3L, 102L));
            assertEncoded(registry, TypeCodec.list(list), List.of(List.of(), List.of(2, 3L)), List.of(List.of(), List.of(102L, 3L)));

            final Map<String, Number> input = new LinkedHashMap<>();
            input.put("a", 2);
            input.put("b", 3L);
            assertEncoded(registry, TypeCodec.map(TypeCodec.varchar(), member), input, Map.of("a", 102L, "b", 3L));
        }
        registry.register(new MappedCodec<>(CharSequence.class, TypeCodec.varchar(), value -> value + "#", value -> value));
        assertEncoded(registry, TypeCodec.list(TypeCodec.varchar()), List.of(new StringBuilder("a"), "b"), List.of("a#", "b"));
    }

    @Test
    public void aValueSpecificNumberCodecCannotEncodeRejectedCollectionMembers() {
        final var registry = new CodecRegistry();
        registry.register(new MappedCodec<>(Number.class, TypeCodec.bigint(), number -> {
            assertTrue(number instanceof Integer && number.intValue() % 2 == 0);
            return number.longValue() + 100;
        }, value -> value) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final Integer number && number % 2 == 0;
            }
        });
        final var list = TypeCodec.list(TypeCodec.bigint());
        final var set = TypeCodec.set(TypeCodec.bigint());
        final var map = TypeCodec.map(TypeCodec.bigint(), TypeCodec.bigint());
        assertEncoded(registry, list, List.of(2, 4), List.of(102L, 104L));
        assertEncoded(registry, set, Set.of(2, 4), Set.of(102L, 104L));
        assertEncoded(registry, map, Map.of(2, 4, 6, 8), Map.of(102L, 104L, 106L, 108L));
        for (final var input : List.of(List.of(1, 2), List.of(2, 1))) {
            assertMissingCodec(registry, list.getCqlType(), input);
            assertMissingCodec(registry, set.getCqlType(), new LinkedHashSet<>(input));
            final var entries = new LinkedHashMap<Integer, Integer>();
            entries.put(4, 6);
            entries.put(input.getFirst(), input.getLast());
            assertMissingCodec(registry, map.getCqlType(), entries);
            assertMissingCodec(registry, map.getCqlType(), entries.reversed());
        }
    }

    private static void assertMissingCodec(final CodecRegistry registry, final DataType type, final Object input) {
        try (Fixture fixture = Fixture.of(registry, type)) {
            assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, input, 1));
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
        assertThrows(CodecNotFoundException.class, () -> codec.serialize(Map.of("items", input)));
    }

    @Test
    public void rejectedUdtValuesCannotUseAnInferredApplicationCodec() {
        final var registry = new CodecRegistry();
        final UserType udt = userType(registry, "address", "street", DataType.text());
        final var accepted = new Street("Elm");
        final var rejected = new Street("Oak");
        registry.register(new MappedCodec<>(Street.class, TypeCodec.userType(udt), street -> {
            assertSame(accepted, street);
            return udt.newValue().setString(0, street.street());
        }, row -> new Street(row.getString(0))) {
            @Override
            public boolean accepts(final Object value) {
                return value == accepted;
            }
        });
        final var list = TypeCodec.list(TypeCodec.userType(udt));
        assertEncoded(registry, list, List.of(accepted), List.of(udt.newValue().setString(0, "Elm")));
        assertMissingCodec(registry, list.getCqlType(), List.of(rejected));
        assertMissingCodec(registry, list.getCqlType(), List.of(accepted, rejected));
    }

    @Test
    public void registeredMapKeysAndValuesAreCheckedIndependently() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(
                new MappedCodec<>(StringBuilder.class, TypeCodec.varchar(), value -> value.toString().toUpperCase(java.util.Locale.ROOT), StringBuilder::new));
        for (final var member : List.of(TypeCodec.time(), TypeCodec.bigint())) {
            final var keys = TypeCodec.map(TypeCodec.varchar(), member);
            final var items = TypeCodec.map(member, TypeCodec.varchar());
            final var first = new StringBuilder("first");
            final var input = new LinkedHashMap<Object, Long>();
            input.put(first, 1L);
            input.put("second", 2L);
            assertEncoded(registry, keys, input, Map.of("FIRST", 1L, "second", 2L));
            assertEncoded(registry, keys, input.reversed(), Map.of("FIRST", 1L, "second", 2L));
            final var values = new LinkedHashMap<Long, Object>();
            values.put(1L, first);
            values.put(2L, "second");
            assertEncoded(registry, items, values, Map.of(1L, "FIRST", 2L, "second"));
            assertEncoded(registry, items, values.reversed(), Map.of(1L, "FIRST", 2L, "second"));
            assertEquals("first", first.toString());
        }
    }

    @Test
    public void aTextCodecCannotSilentlyMergeKeysInAMapOfTimesOrIntegers() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(
                new MappedCodec<>(StringBuilder.class, TypeCodec.varchar(), value -> value.toString().toUpperCase(java.util.Locale.ROOT), StringBuilder::new));
        for (final var member : List.of(DataType.time(), DataType.bigint())) {
            final DataType type = DataType.map(DataType.text(), member);
            final var input = Map.of(new StringBuilder("key"), 1L, new StringBuilder("KEY"), 2L);
            try (Fixture fixture = Fixture.of(registry, type)) {
                assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, input, 1));
            }
            final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
            assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", input)));
        }
    }

    @Test
    public void aCodecForOneNestedMapCanFollowANativeSibling() {
        final CodecRegistry registry = new CodecRegistry();
        final var map = TypeCodec.map(TypeCodec.varchar(), TypeCodec.cint());
        registry.register(new MappedCodec<>(new TypeToken<Map<String, Integer>>() {
        }, map, fields -> Map.of("converted", fields.get("convert")), Function.identity()) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof final Map<?, ?> fields && fields.containsKey("convert");
            }
        });
        final var keep = Map.of("native", 2);
        final var input = Map.of("convert", 3);
        final var converted = Map.of("converted", 3);
        assertEncoded(registry, TypeCodec.list(map), List.of(keep, input), List.of(keep, converted));
        assertEncoded(registry, TypeCodec.list(map), List.of(input, keep), List.of(converted, keep));
    }

    @Test
    public void aMemberCodecMayAcceptMultipleUdtNamesWithTheSameLayout() {
        final var registry = new CodecRegistry();
        final var home = userType(registry, "home", "street", DataType.text());
        final var office = userType(registry, "office", "street", DataType.text());
        final var codec = new MappedCodec<>(Street.class, TypeCodec.userType(home), street -> home.newValue().setString(0, street.street()),
                udt -> new Street(udt.getString(0))) {
            @Override
            public boolean accepts(final DataType type) {
                return home.equals(type) || office.equals(type);
            }
        };
        registry.register(codec);
        final var street = new Street("Oak");
        final var expected = office.newValue().setString(0, "Oak");
        final var other = office.newValue().setString(0, "Elm");
        final var offices = TypeCodec.list(TypeCodec.userType(office));

        // The driver's inferred list codec uses the codec's primary UDT name.
        assertSame(codec, registry.codecFor(office, street));
        assertEncoded(registry, offices, List.of(street), List.of(expected));
        assertEncoded(registry, offices, List.of(street, other), List.of(expected, other));
        assertEncoded(registry, offices, Set.of(street), List.of(expected));
        assertEncoded(registry, TypeCodec.set(TypeCodec.userType(office)), List.of(street), Set.of(expected));
        assertEncoded(registry, TypeCodec.map(TypeCodec.varchar(), offices), Map.of("work", List.of(street)), Map.of("work", List.of(expected)));
    }

    @Test
    public void crossingAMapAndASequenceRequiresACompatibleWholeCodec() {
        final var registry = new CodecRegistry();
        final var list = TypeCodec.list(TypeCodec.varchar());
        final var map = TypeCodec.map(TypeCodec.varchar(), TypeCodec.varchar());
        registry.register(new MappedCodec<>(new TypeToken<List<Street>>() {
        }, map, streets -> Map.of("street", streets.getFirst().street()), ignored -> List.of()));
        registry.register(new MappedCodec<>(new TypeToken<Map<String, Street>>() {
        }, list, fields -> List.of(fields.get("street").street()), ignored -> Map.of()));
        final var street = new Street("Oak");
        final var names = List.of("Oak");
        final var fields = Map.of("street", "Oak");
        assertEncoded(registry, map, List.of(street), fields);
        assertEncoded(registry, list, Map.of("street", street), names);
        assertMissingCodec(registry, map.getCqlType(), names);
        assertMissingCodec(registry, list.getCqlType(), fields);

        // A later registration with the same raw Java type can still own the whole value.
        registry.register(new MappedCodec<>(new TypeToken<List<String>>() {
        }, map, values -> Map.of("street", values.getFirst()), ignored -> List.of()));
        registry.register(new MappedCodec<>(new TypeToken<Map<String, String>>() {
        }, list, values -> List.of(values.get("street")), ignored -> Map.of()));
        assertEncoded(registry, map, names, fields);
        assertEncoded(registry, list, fields, names);
    }

    @Test
    public void genericScalarCodecsDoNotRequireAccessToTheRegistrations() {
        final var registry = new CodecRegistry();
        registry.register(new MappedCodec<>(new TypeToken<Optional<Long>>() {
        }, TypeCodec.bigint(), value -> value.orElse(null), Optional::of));
        final var facade = mock(CodecRegistry.class, org.mockito.AdditionalAnswers.delegatesTo(registry));
        final var list = TypeCodec.list(TypeCodec.bigint());
        assertEncoded(facade, list, List.of(Optional.of(1L), 2L), List.of(1L, 2L));
        assertEncoded(facade, list, List.of(2L, Optional.of(1L)), List.of(2L, 1L));
        assertNullMemberRejected(facade, list, List.of(Optional.empty()));
    }

    @Test
    public void aMemberCodecCannotWriteNullIntoACollection() {
        final var registry = new CodecRegistry();
        final var bigint = TypeCodec.bigint();
        final var optional = new MappedCodec<>(OptionalLong.class, bigint, value -> value.isPresent() ? value.getAsLong() : null, OptionalLong::of);
        registry.register(optional);
        final var empty = OptionalLong.empty();
        final var present = OptionalLong.of(7L);
        final var list = TypeCodec.list(bigint);
        final var map = TypeCodec.map(bigint, bigint);
        assertEncoded(registry, list, List.of(present, 5L), List.of(7L, 5L));
        assertNullMemberRejected(registry, list, List.of(5L, empty));
        assertNullMemberRejected(registry, list, List.of(empty, present));
        assertNullMemberRejected(registry, TypeCodec.set(bigint), Set.of(present, empty));
        assertNullMemberRejected(registry, map, Map.of(empty, 1L));
        assertNullMemberRejected(registry, map, Map.of(1L, empty));
        assertNullMemberRejected(registry, TypeCodec.list(list), List.of(List.of(), List.of(empty)));

        // The same codec may still write a null scalar. A whole-list mapping can supply its own representation.
        assertEncoded(registry, bigint, empty, null);
        final var whole = new CodecRegistry();
        whole.register(new MappedCodec<>(new TypeToken<List<OptionalLong>>() {
        }, list, values -> List.of(values.getFirst().orElse(-1L)), ignored -> List.of()), optional);
        assertEncoded(whole, list, List.of(empty), List.of(-1L));
    }

    @Test
    public void aCodecMayWriteANullCollectionOnlyOutsideAnotherCollection() {
        record Group(List<Long> values) {
        }
        final var registry = new CodecRegistry();
        final var list = TypeCodec.list(TypeCodec.bigint());
        final var groups = TypeCodec.list(list);
        final List<Group> writes = new ArrayList<>();
        registry.register(new MappedCodec<>(Group.class, list, group -> {
            writes.add(group);
            return group.values();
        }, Group::new));

        final var missing = new Group(null);
        final var empty = new Group(List.of());
        assertEncoded(registry, groups, List.of(empty, List.of(5L)), List.of(List.of(), List.of(5L)));
        assertEquals(List.of(empty, empty, empty, empty), writes);
        writes.clear();
        assertNullMemberRejected(registry, groups, List.of(missing));
        assertNullMemberRejected(registry, groups, List.of(List.of(1L), missing));
        assertEquals(List.of(missing, missing, missing, missing), writes);

        // The native list decoder maps null to an empty list. Check the original field bytes.
        try (Fixture fixture = Fixture.of(registry, list.getCqlType())) {
            fixture.bind(POSITIONAL, missing, 1);
            assertNull(fixture.encoded[0]);
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "holder", "items", list.getCqlType()), Map.class);
        assertNull(codec.serialize(Map.of("items", missing)).getBytesUnsafe(0));
        assertEquals(6, writes.size());
    }

    private static void assertNullMemberRejected(final CodecRegistry registry, final TypeCodec<?> decoder, final Object input) {
        final var type = decoder.getCqlType();
        try (Fixture fixture = Fixture.of(registry, type)) {
            final var failure = assertThrows(NullPointerException.class, () -> fixture.bind(POSITIONAL, input, 1));
            assertTrue(failure.getMessage().contains("null after codec conversion"), failure.getMessage());
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
        final var failure = assertThrows(NullPointerException.class, () -> codec.serialize(Map.of("items", input)));
        assertTrue(failure.getMessage().contains("null after codec conversion"), failure.getMessage());
    }

    @Test
    public void nullStillFailsWhenDifferentMembersUseDifferentCodecs() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), LocalTime::toNanoOfDay, LocalTime::ofNanoOfDay));
        final var list = DataType.list(DataType.time());
        final List<?> values = Arrays.asList(1L, LocalTime.NOON, null);
        try (Fixture fixture = Fixture.of(registry, list)) {
            assertThrows(NullPointerException.class, () -> fixture.bind(POSITIONAL, values, 1));
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", list), Map.class);
        assertThrows(NullPointerException.class, () -> codec.serialize(Map.of("items", values)));
    }

    @Test
    public void incompatibleTuplesCannotBeCopiedIntoFieldsOrLaterCollectionMembers() {
        final CodecRegistry registry = new CodecRegistry();
        final var first = INT_TEXT.newValue(1, "ok");
        // A float and an int both occupy four bytes. Reading the float as an int
        // produces a plausible number, so an eventual length check cannot catch this.
        final var wrong = TupleType.of(ProtocolVersion.V4, registry, DataType.cfloat(), DataType.text()).newValue(1f, "bad");
        final var extended = TupleType.of(ProtocolVersion.V4, registry, DataType.cint(), DataType.text(), DataType.cint()).newValue(1, "bad", 3);
        final var list = DataType.list(INT_TEXT);
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "one", INT_TEXT, "items", list), Map.class);
        try (Fixture fixture = Fixture.of(registry, list)) {
            for (final var invalid : List.of(wrong, extended)) {
                assertThrows(InvalidTypeException.class, () -> fixture.bind(POSITIONAL, List.of(first, invalid), 1));
                assertThrows(InvalidTypeException.class, () -> codec.serialize(Map.of("one", invalid)));
                assertThrows(InvalidTypeException.class, () -> codec.serialize(Map.of("items", List.of(first, invalid))));
            }
        }
    }

    @Test
    public void aRegisteredCodecCanSupplyACompatibleRepresentationOfAnotherTupleType() {
        final CodecRegistry registry = new CodecRegistry();
        final var tuple = TypeCodec.tuple(INT_TEXT);
        final var custom = TupleType.of(ProtocolVersion.V4, registry, DataType.text()).newValue("convert");
        final var nativeValue = INT_TEXT.newValue(2, "keep");
        final var converted = INT_TEXT.newValue(1, "converted");
        registry.register(new MappedCodec<>(Object.class, tuple, ignored -> converted, value -> value) {
            @Override
            public boolean accepts(final Object value) {
                return value == custom;
            }
        });
        assertEncoded(registry, tuple, custom, converted);
        assertEncoded(registry, TypeCodec.list(tuple), List.of(nativeValue, custom), List.of(nativeValue, converted));
        assertEncoded(registry, TypeCodec.list(tuple), List.of(custom, nativeValue), List.of(converted, nativeValue));
    }

    @Test
    public void aCodecRejectingOneNativeUdtCannotClaimItAfterConvertingAFieldMap() {
        final CodecRegistry registry = new CodecRegistry();
        final var type = TypeCodec.userType(ADDR);
        final var keep = addr("Elm", 2);
        final var special = addr("Oak", 1);
        final var converted = addr("converted", 4);
        registry.register(new MappedCodec<>(UDTValue.class, type, ignored -> converted, Function.identity()) {
            @Override
            public boolean accepts(final Object value) {
                return value == special;
            }
        });
        assertEncoded(registry, type, special, converted);
        assertEncoded(registry, type, keep, keep);
        assertEncoded(registry, type, Map.of("street", "Elm", "zip", 2), keep);
    }

    @Test
    public void tuplePrefixesArePaddedAndCannotOverwriteAnEquivalentKey() {
        final CodecRegistry registry = new CodecRegistry();
        final var prefix = TupleType.of(ProtocolVersion.V4, registry, DataType.cint()).newValue(1);
        final var complete = INT_TEXT.newValue(1, "ok");
        final var padded = INT_TEXT.newValue(1, null);
        final var tuple = TypeCodec.tuple(INT_TEXT);
        assertEncoded(registry, tuple, prefix, padded);
        assertEncoded(registry, TypeCodec.list(tuple), List.of(complete, prefix), List.of(complete, padded));

        final var keys = Map.of(prefix, "a", padded, "b");
        final var type = DataType.map(INT_TEXT, DataType.text());
        try (Fixture fixture = Fixture.of(registry, type)) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", keys)));
    }

    @Test
    public void aTuplePrefixMatchesAnExplicitNullInsideAnIndexedCollection() {
        final var tuple = TypeCodec.tuple(INT_TEXT);
        final var prefix = TupleType.of(ProtocolVersion.V4, REGISTRY, DataType.cint()).newValue(1);
        final var padded = INT_TEXT.newValue(1, null);
        final var input = Set.of(prefix, padded);
        final var set = TypeCodec.set(tuple);
        // Assert the element count on the wire. Decoding into a Java set would hide duplicates.
        final ByteBuffer expected = set.serialize(Set.of(padded), ProtocolVersion.V4);
        final var keys = Map.of(List.of(prefix), 1, List.of(padded), 2);
        final var map = DataType.map(DataType.frozenList(INT_TEXT), DataType.cint());

        for (final boolean registered : List.of(false, true)) {
            final CodecRegistry registry = new CodecRegistry();
            if (registered) {
                // An unrelated codec must not disable validation of native keys.
                registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), LocalTime::toNanoOfDay, LocalTime::ofNanoOfDay));
            }
            try (Fixture fixture = Fixture.of(registry, set.getCqlType())) {
                fixture.bind(POSITIONAL, input, 1);
                assertEquals(expected, fixture.encoded[0]);
            }
            try (Fixture fixture = Fixture.of(registry, map)) {
                assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            }

            final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", set.getCqlType(), "groups", map), Map.class);
            assertEquals(expected, codec.serialize(Map.of("items", input)).getBytesUnsafe(0));
            assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("groups", keys)));
        }
    }

    @Test
    public void lateCustomTupleSurvivesADelegatedRegistry() {
        final CodecRegistry real = new CodecRegistry();
        final var tuple = TypeCodec.tuple(INT_TEXT);
        final var prefix = TupleType.of(ProtocolVersion.V4, real, DataType.cint()).newValue(1);
        final var complete = INT_TEXT.newValue(1, "ok");
        final var padded = INT_TEXT.newValue(1, null);
        final var special = INT_TEXT.newValue(1, "special");
        final var encoded = INT_TEXT.newValue(2, "converted");
        real.register(new MappedCodec<>(Object.class, tuple, ignored -> encoded, value -> value) {
            @Override
            public boolean accepts(final Object value) {
                return value == special;
            }
        });
        // A facade can delegate codecFor without exposing the registrations of the underlying registry.
        final CodecRegistry facade = mock(CodecRegistry.class, org.mockito.AdditionalAnswers.delegatesTo(real));
        assertEncoded(facade, TypeCodec.list(tuple), List.of(complete, prefix, special), List.of(complete, padded, encoded));
        assertEncoded(facade, TypeCodec.list(tuple), List.of(special, prefix, complete), List.of(encoded, padded, complete));
        assertEncoded(facade, TypeCodec.map(tuple, TypeCodec.cint()), Map.of(prefix, 1, special, 2), Map.of(padded, 1, encoded, 2));
    }

    @Test
    public void anApplicationTypeCanRepresentOneOfSeveralNestedMaps() {
        final CodecRegistry registry = new CodecRegistry();
        final var map = TypeCodec.map(TypeCodec.varchar(), TypeCodec.cint());
        registry.register(new MappedCodec<>(String.class, map, name -> Map.of(name, 3), values -> values.keySet().iterator().next()));
        final var keep = Map.of("native", 2);
        final var converted = Map.of("custom", 3);
        final var list = TypeCodec.list(map);
        assertEncoded(registry, list, List.of(keep, "custom"), List.of(keep, converted));
        assertEncoded(registry, list, List.of("custom", keep), List.of(converted, keep));
        final CodecRegistry facade = mock(CodecRegistry.class, org.mockito.AdditionalAnswers.delegatesTo(registry));
        assertEncoded(facade, list, List.of(keep, "custom"), List.of(keep, converted));
        assertEncoded(facade, list, List.of("custom", keep), List.of(converted, keep));
    }

    @Test
    public void aCodecForJustOneTuplePrefixSeesTheOriginalValue() {
        final CodecRegistry registry = new CodecRegistry();
        final var tuple = TypeCodec.tuple(INT_TEXT);
        final var prefix = TupleType.of(ProtocolVersion.V4, registry, DataType.cint()).newValue(1);
        final var padded = INT_TEXT.newValue(1, null);
        final var converted = INT_TEXT.newValue(1, "special");
        registry.register(new MappedCodec<>(TupleValue.class, tuple, ignored -> converted, Function.identity()) {
            @Override
            public boolean accepts(final Object value) {
                return value == prefix;
            }
        });
        assertEncoded(registry, tuple, prefix, converted);
        assertEncoded(registry, tuple, padded, padded);
        assertEncoded(registry, TypeCodec.map(tuple, TypeCodec.cint()), Map.of(prefix, 1, padded, 2), Map.of(converted, 1, padded, 2));
        assertEncoded(registry, TypeCodec.list(tuple), List.of(prefix, padded), List.of(converted, padded));
        assertEncoded(registry, TypeCodec.list(tuple), List.of(padded, prefix), List.of(padded, converted));
    }

    @Test
    public void aRegisteredNativeCodecStillChecksTheSchemaOfEachUdt() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType first = userType(registry, "first", "field", DataType.text());
        final UserType other = userType(registry, "other", "field", DataType.text());
        registry.register(new MappedCodec<>(UDTValue.class, TypeCodec.userType(first), Function.identity(), Function.identity()));
        final var list = DataType.list(first);
        final var correct = first.newValue().setString(0, "ok");
        final var wrong = other.newValue().setString(0, "mismatch");
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", list), Map.class);
        try (Fixture fixture = Fixture.of(registry, list)) {
            for (final var input : List.of(List.of(correct, wrong), List.of(wrong, correct))) {
                assertThrows(InvalidTypeException.class, () -> fixture.bind(POSITIONAL, input, 1));
                assertThrows(InvalidTypeException.class, () -> codec.serialize(Map.of("items", input)));
            }
        }
    }

    @Test
    public void aValueSpecificCodecWithABroadTypeCanMatchALaterNativeUdt() {
        assertConditionalCodec(TypeCodec.userType(ADDR), addr("Elm", 1), addr("Oak", 2));
    }

    @Test
    public void tupleMapAndCustomTypeMembersHonorValueSpecificCodecs() {
        assertConditionalCodec(TypeCodec.tuple(INT_TEXT), INT_TEXT.newValue(1, "x"), INT_TEXT.newValue(2, "y"));
        assertConditionalCodec(TypeCodec.map(TypeCodec.varchar(), TypeCodec.cint()), Map.of("native", 1), Map.of("converted", 2));
        assertConditionalCodec(TypeCodec.custom(DataType.custom("example.BinaryType")), ByteBuffer.wrap(new byte[] { 1 }), ByteBuffer.wrap(new byte[] { 2 }));
    }

    private static <T> void assertConditionalCodec(final TypeCodec<T> nativeCodec, final T first, final T second) {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(Object.class, nativeCodec, ignored -> first, value -> value) {
            @Override
            public boolean accepts(final Object value) {
                return value == second;
            }
        });
        // Direct column and UDT fields must use the same value-specific choice.
        assertEncoded(registry, nativeCodec, first, first);
        assertEncoded(registry, nativeCodec, second, first);
        assertEncoded(registry, TypeCodec.list(nativeCodec), List.of(first, second), List.of(first, first));
        assertEncoded(registry, TypeCodec.list(nativeCodec), List.of(second, first), List.of(first, first));
        final Map<T, Integer> keys = new LinkedHashMap<>();
        keys.put(first, 1);
        keys.put(second, 2);
        final DataType type = DataType.map(nativeCodec.getCqlType(), DataType.cint());
        try (Fixture fixture = Fixture.of(registry, type)) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", type), Map.class);
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", keys)));
    }

    @Test
    public void aRegisteredNativeCodecCanAlsoCollapseKeys() {
        final CodecRegistry registry = new CodecRegistry();
        final UserType address = userType(registry, "addr", "street", DataType.text());
        final var first = address.newValue().setString(0, "Elm");
        final var second = address.newValue().setString(0, "ELM");
        registry.register(new MappedCodec<>(UDTValue.class, TypeCodec.userType(address), value -> first, Function.identity()));
        try (Fixture fixture = Fixture.of(registry, DataType.map(address, DataType.cint()))) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, Map.of(first, 1, second, 2), 1));
        }
    }

    @Test
    public void homogeneousCustomKeysAreComparedAfterEncoding() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), time -> time.withNano(0).toNanoOfDay(), LocalTime::ofNanoOfDay));
        final var type = DataType.map(DataType.time(), DataType.text(), true);
        final LocalTime precise = LocalTime.NOON.plusNanos(100);
        final var keys = Map.of(LocalTime.NOON, "a", precise, "b");
        try (Fixture fixture = Fixture.of(registry, type)) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
        }
        final var nested = DataType.list(type);
        try (Fixture fixture = Fixture.of(registry, nested)) {
            assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, List.of(keys), 1));
        }
        final var codec = CassandraExecutor.UDTCodec.create(userType(registry, "grouped", "items", nested), Map.class);
        assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("items", List.of(keys))));
        final var set = TypeCodec.set(TypeCodec.time());
        try (Fixture fixture = Fixture.of(registry, set.getCqlType())) {
            fixture.bind(POSITIONAL, Set.of(LocalTime.NOON, precise), 1);
            assertEquals(set.serialize(Set.of(LocalTime.NOON.toNanoOfDay()), ProtocolVersion.V4), fixture.encoded[0]);
        }
    }

    @Test
    public void duplicateEncodedMapKeysAreRejectedForRegisteredCodecs() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), time -> time.toNanoOfDay() + 7, LocalTime::ofNanoOfDay));
        final var type = DataType.map(DataType.time(), DataType.text());
        final var keys = Map.of(LocalTime.MIDNIGHT, "a", 7L, "b");
        try (Fixture fixture = Fixture.of(registry, type)) {
            final var error = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            assertTrue(error.getMessage().contains("parameter 'c'") && error.getMessage().contains("duplicates an encoded key"), error.getMessage());
        }
        final UserType holder = userType(registry, "grouped", "slots", type);
        final var codec = CassandraExecutor.UDTCodec.create(holder, Map.class);
        final var error = assertThrows(IllegalArgumentException.class, () -> codec.serialize(Map.of("slots", keys)));
        assertTrue(error.getMessage().contains("slots") && error.getMessage().contains("duplicates an encoded key"), error.getMessage());
    }

    @Test
    public void emptyFirstNestedListDoesNotPreventLaterFieldMapConversion() {
        final DataType type = DataType.list(DataType.list(ADDR, true));
        final List<?> input = List.of(List.of(), List.of(Map.of("street", "Oak", "zip", 1)));
        final List<?> expected = List.of(List.of(), List.of(addr("Oak", 1)));
        try (Fixture fixture = Fixture.single(REGISTRY, type)) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, input)[0]);
        }

        final UserType holder = userType(REGISTRY, "grouped", "addresses", type);
        final var encoded = CassandraExecutor.UDTCodec.create(holder, Map.class).serialize(Map.of("addresses", input));
        assertEquals(expected, encoded.getObject(0));
    }

    @Test
    public void emptyFirstNestedMapDoesNotPreventLaterTimeConversion() {
        final DataType type = DataType.list(DataType.map(DataType.text(), DataType.time(), true));
        final LocalTime time = LocalTime.of(5, 6, 7, 123_456_789);
        final List<?> input = List.of(Map.of(), Map.of("slot", time));
        final List<?> expected = List.of(Map.of(), Map.of("slot", time.toNanoOfDay()));
        try (Fixture fixture = Fixture.single(REGISTRY, type)) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, input)[0]);
        }

        final UserType holder = userType(REGISTRY, "grouped", "times", type);
        final var encoded = CassandraExecutor.UDTCodec.create(holder, Map.class).serialize(Map.of("times", input));
        assertEquals(expected, encoded.getObject(0));
    }

    @Test
    public void udtCollectionFieldsConvertMapsFollowingDriverValues() {
        try (Fixture fixture = Fixture.of(REGISTRY, userType(REGISTRY, "holder", "lst", DataType.list(INNER, true), "n", DataType.cint()))) {
            final UDTValue first = inner(1);
            final UDTValue second = inner(2);
            final Object bound = fixture.bind(POSITIONAL, Map.of("lst", List.of(first, Map.of("a", 2))), 1)[0];
            assertEquals(List.of(first, second), ((UDTValue) bound).getObject(0));
        }
    }
}
