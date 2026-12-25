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
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.NAMED;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.REGISTRY;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_NAMED;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.SINGLE_POSITIONAL;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.addr;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.assertEncoded;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.immediateFuture;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.inner;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.mapOf;
import static com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.userType;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.Duration;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.Token;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.datastax.driver.core.exceptions.InvalidTypeException;
import com.google.common.reflect.TypeToken;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.Fixture;
import com.landawn.abacus.da.cassandra.v3.CassandraBindingTestSupport.MappedCodec;
import com.landawn.abacus.da.cassandra.v3.CassandraExecutor.UDTCodec;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u.Nullable;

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

    // ---- Positional SP, single-marker disambiguation & container codec precedence ----

    @Test
    public void positionalSpSingleMapAndCollectionAndSingleMarkerMapDisambiguation() throws Exception {
        final DataType mapType = DataType.map(DataType.text(), DataType.cint());
        final Map<String, Integer> mapValue = Map.of("otherKey", 9);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(mapType, "longMap");
            when(fixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            fixture.executor.delete(MapTargetBean.class, Filters.eq("longMap", mapValue));
            assertEquals(1, fixture.values.size());
            assertEquals(mapValue, fixture.values.get(0)[0]);

            fixture.values.clear();
            final ResultSetFuture rsFuture = immediateFuture(mock(ResultSet.class));
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(rsFuture);
            fixture.executor.async().delete(MapTargetBean.class, Filters.eq("longMap", mapValue)).get();
            assertEquals(1, fixture.values.size());
            assertEquals(mapValue, fixture.values.get(0)[0]);

            fixture.values.clear();
            final Map<String, Integer> columnMap = Map.of("longMap", 123);
            fixture.executor.execute("UPDATE items SET longMap = ? WHERE id = 1", columnMap);
            assertEquals(columnMap, fixture.values.get(0)[0]);
        }

        try (CassandraTestFixture scalarFixture = new CassandraTestFixture()) {
            scalarFixture.columns(DataType.cint(), "id");
            when(scalarFixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));

            scalarFixture.executor.execute("DELETE FROM items WHERE id = ?", Map.of("id", 42));
            assertEquals(42, scalarFixture.values.get(0)[0]);

            scalarFixture.values.clear();
            scalarFixture.executor.execute("DELETE FROM items WHERE id = ?", Set.of(77));
            assertEquals(77, scalarFixture.values.get(0)[0]);
        }

        try (CassandraTestFixture listFixture = new CassandraTestFixture()) {
            listFixture.columns(DataType.list(DataType.text()), "tags");
            when(listFixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            listFixture.executor.delete(TagsBean.class, Filters.eq("tags", new String[] { "a", "b" }));
            assertEquals(1, listFixture.values.size());
            assertEquals(1, listFixture.values.get(0).length);
            assertEquals(List.of("a", "b"), listFixture.values.get(0)[0]);

            listFixture.values.clear();
            final ResultSetFuture rsFuture = immediateFuture(mock(ResultSet.class));
            when(listFixture.session.executeAsync(any(Statement.class))).thenReturn(rsFuture);
            listFixture.executor.async().delete(TagsBean.class, Filters.eq("tags", new String[] { "a", "b" })).get();
            assertEquals(1, listFixture.values.size());
            assertEquals(1, listFixture.values.get(0).length);
            assertEquals(List.of("a", "b"), listFixture.values.get(0)[0]);
        }

        try (CassandraTestFixture mapFixture = new CassandraTestFixture()) {
            mapFixture.columns(DataType.map(DataType.text(), DataType.cint()), "tags");
            when(mapFixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            mapFixture.executor.execute("UPDATE t SET tags = ? WHERE id = 1", Map.of("tags", Map.of("a", 1)));
            assertEquals(Map.of("a", 1), mapFixture.values.get(0)[0]);
        }

        try (CassandraTestFixture nestedFixture = new CassandraTestFixture()) {
            nestedFixture.columns(DataType.list(DataType.cint()), "nums");
            when(nestedFixture.session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            nestedFixture.executor.execute("UPDATE t SET nums = ? WHERE id = 1", List.of(List.of(1, 2)));
            assertEquals(List.of(1, 2), nestedFixture.values.get(0)[0]);

            nestedFixture.values.clear();
            nestedFixture.executor.execute("UPDATE t SET nums = ? WHERE id = 1", List.of(1, 2));
            assertEquals(List.of(1, 2), nestedFixture.values.get(0)[0]);
        }
    }

    @Test
    public void toBindValueDoesNotWrapMapIntoSingleElementListOrSet() {
        final DataType listOfMap = DataType.list(DataType.frozenMap(DataType.text(), DataType.cint()));
        final Map<String, Integer> mapValue = Map.of("k", 1);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.columns.size()).thenReturn(2);
            when(fixture.columns.getName(0)).thenReturn("c");
            when(fixture.columns.getName(1)).thenReturn("id");
            when(fixture.columns.getType(0)).thenReturn(listOfMap);
            when(fixture.columns.getType(1)).thenReturn(DataType.cint());

            fixture.executor.prepareStatement(POSITIONAL, mapValue, 1);
            assertSame(mapValue, fixture.values.get(0)[0]);

            fixture.values.clear();
            fixture.executor.prepareStatement(POSITIONAL, Optional.of(mapValue), 1);
            assertFalse(fixture.values.get(0)[0] instanceof List);
        }
    }

    @Test
    public void bindStatementHandlesTokenWrapperArrayBundlesAndLateElementCodec() throws Exception {
        final CodecRegistry trackingRegistry = spy(new CodecRegistry());
        try (CassandraTestFixture fixture = new CassandraTestFixture(trackingRegistry)) {
            fixture.columns(DataType.bigint(), "tok");
            final Token token = murmur3Token(42L);
            fixture.executor.prepareStatement("SELECT * FROM t WHERE token(k) > ?", token);
            assertEquals(1, fixture.values.size());
            assertSame(token, fixture.values.get(0)[0]);
            verify(trackingRegistry, never()).codecFor(any(DataType.class), any(Token.class));

            fixture.values.clear();
            final Token mockToken = mock(Token.class);
            fixture.executor.prepareStatement("SELECT * FROM t WHERE token(k) > ?", mockToken);
            assertSame(mockToken, fixture.values.get(0)[0]);
            verify(trackingRegistry, never()).codecFor(any(DataType.class), any(Token.class));
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(DataType.cint()), "c");

            fixture.executor.prepareStatement("UPDATE t SET c = ?", List.of(Optional.of(List.of(1, 2))));
            assertEquals(List.of(1, 2), fixture.values.get(0)[0]);

            fixture.values.clear();
            fixture.executor.prepareStatement("UPDATE t SET c = ?", List.of(Optional.empty()));
            assertNull(fixture.values.get(0)[0]);

            fixture.values.clear();
            fixture.executor.prepareStatement("UPDATE t SET c = ?", List.of(new int[] { 3, 4 }));
            assertEquals(List.of(3, 4), fixture.values.get(0)[0]);
        }

        final CodecRegistry registry = new CodecRegistry();
        registry.register(new TypeCodec<>(DataType.text(), CustomTag.class) {
            @Override
            public ByteBuffer serialize(final CustomTag value, final ProtocolVersion protocolVersion) throws InvalidTypeException {
                return value == null ? null : TypeCodec.varchar().serialize(value.text, protocolVersion);
            }

            @Override
            public CustomTag deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws InvalidTypeException {
                final String s = TypeCodec.varchar().deserialize(bytes, protocolVersion);
                return s == null ? null : new CustomTag(s);
            }

            @Override
            public CustomTag parse(final String value) throws InvalidTypeException {
                return value == null ? null : new CustomTag(value);
            }

            @Override
            public String format(final CustomTag value) throws InvalidTypeException {
                return value == null ? "NULL" : TypeCodec.varchar().format(value.text);
            }
        });
        try (CassandraTestFixture fixture = new CassandraTestFixture(registry)) {
            fixture.columns(DataType.list(DataType.text()), "c");
            final List<CustomTag> tags = List.of(new CustomTag("alpha"));
            fixture.executor.prepareStatement("UPDATE t SET c = ?", tags);
            assertEquals(1, fixture.statements.size());
            verify(fixture.statements.get(0)).set(eq(0), same(tags), any(TypeCodec.class));
        }
    }

    @Test
    public void containersWithANullFirstElementDoNotFailCodecAcceptance() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.map(DataType.text(), DataType.text()), "tags");

            final Map<String, Object> tagsNull = new HashMap<>();
            tagsNull.put("tags", null);
            fixture.executor.prepareStatement("UPDATE t SET tags = ? WHERE id = 1", tagsNull);
            assertNull(fixture.values.getLast()[0]);

            final Map<String, Object> otherNull = new HashMap<>();
            otherNull.put("a", null);
            fixture.executor.prepareStatement("UPDATE t SET tags = ? WHERE id = 1", otherNull);
            assertEquals(otherNull, fixture.values.getLast()[0]);

            fixture.executor.prepareStatement("UPDATE t SET tags = ? WHERE id = 1", Map.of("tags", Map.of("a", "b")));
            assertEquals(Map.of("a", "b"), fixture.values.getLast()[0]);
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(DataType.cint()), "nums");

            final List<Object> nested = List.of(Arrays.asList((Object) null));
            fixture.executor.prepareStatement("UPDATE t SET nums = ?", nested);
            assertEquals(nested, fixture.values.getLast()[0]);

            fixture.executor.prepareStatement("UPDATE t SET nums = ?", Arrays.asList(null, 1));
            assertEquals(Arrays.asList(null, 1), fixture.values.getLast()[0]);

            fixture.executor.prepareStatement("UPDATE t SET nums = ?", Arrays.asList((Object) null));
            assertNull(fixture.values.getLast()[0]);

            fixture.executor.prepareStatement("UPDATE t SET nums = ?", List.of(List.of(1, 2)));
            assertEquals(List.of(1, 2), fixture.values.getLast()[0]);
        }
    }

    @Test
    public void singleMarkerMapRuleWithRegisteredCodecs() {
        final var timestamps = TypeCodec.map(TypeCodec.varchar(), new InstantCodec());
        try (Fixture fixture = new Fixture(instantRegistry(), new String[] { "ts" }, timestamps.getCqlType())) {
            for (final var value : List.of(Map.of("ts", Instant.EPOCH), Map.of("x", Instant.EPOCH))) {
                fixture.bind("UPDATE t SET ts = ? WHERE id = 1", value);
                assertEquals(value, timestamps.deserialize(fixture.encoded[0], ProtocolVersion.V4));
            }
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.map(DataType.text(), DataType.timestamp()), "ts");
            fixture.executor.prepareStatement("UPDATE t SET ts = ? WHERE id = 1", Map.of("ts", Instant.EPOCH));
            assertEquals(Instant.EPOCH, fixture.values.getLast()[0]);
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture(containerTextRegistry())) {
            fixture.columns(DataType.text(), "name");
            fixture.executor.prepareStatement("SELECT * FROM t WHERE name = ?", Map.of("name", "x"));
            assertEquals("x", fixture.values.getLast()[0]);
            fixture.executor.prepareStatement("SELECT * FROM t WHERE name = ?", Map.of("k", "v"));
            assertEquals(Map.of("k", "v"), fixture.values.getLast()[0]);
            fixture.executor.prepareStatement("SELECT * FROM t WHERE name = :name", Map.of("k", "v"));
            assertEquals(Map.of("k", "v"), fixture.values.getLast()[0]);
            fixture.executor.prepareStatement("SELECT * FROM t WHERE name = ?", Optional.of(Map.of("k", "v")));
            assertEquals(Map.of("k", "v"), fixture.values.getLast()[0]);
        }
    }

    @Test
    public void registeredCodecTakesPrecedenceForContainerBindValues() {
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
            assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("k", "v"), 1)[0]);
            assertEquals(List.of("k"), fixture.bind(query, List.of("k"), 1)[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, Optional.of(Map.of("k", "v")), 1)[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, (Object) new Object[] { Map.of("k", "v"), 1 })[0]);
            assertEquals(Map.of("k", "v"), fixture.bind(query, Map.of("data", Map.of("k", "v"), "id", 1))[0]);
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
            assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);
            assertEquals("[null]", fixture.bind(query, Arrays.asList((Object) null), 1)[0]);
        }
    }

    @Test
    public void spBatchValuesUseARegisteredCodecForContainers() {
        try (Fixture fixture = new Fixture(containerTextRegistry(), new String[] { "id", "data" }, DataType.cint(), DataType.text())) {
            final DataBean bean = new DataBean();
            bean.setId(1);
            bean.setData(Map.of("k", "v"));

            fixture.binds.clear();
            fixture.executor.batchInsert(List.of(bean), BatchStatement.Type.LOGGED);

            assertEquals(1, fixture.binds.size());
            assertTrue(Arrays.asList(fixture.binds.get(0)).contains(Map.of("k", "v")), Arrays.deepToString(fixture.binds.get(0)));
        }
    }

    @Test
    public void emptyContainerOfAnotherKindIsConvertedToTheColumnType() {
        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "c", "id" }, DataType.list(DataType.text()), DataType.cint())) {
            assertInstanceOf(List.class, fixture.bind(POSITIONAL, new HashSet<>(), 1)[0]);
            assertInstanceOf(List.class, fixture.bind(POSITIONAL, Optional.of(new HashSet<>()), 1)[0]);
            assertEquals(List.of("a", "b"), fixture.bind(POSITIONAL, new String[] { "a", "b" }, 1)[0]);
        }

        try (Fixture fixture = new Fixture(new CodecRegistry(), new String[] { "c", "id" }, DataType.set(DataType.text()), DataType.cint())) {
            assertInstanceOf(Set.class, fixture.bind(POSITIONAL, new ArrayList<>(), 1)[0]);
            assertInstanceOf(Set.class, fixture.bind(POSITIONAL, Optional.of(new ArrayList<>()), 1)[0]);
        }

        try (Fixture fixture = Fixture.single(new CodecRegistry(), DataType.set(DataType.text()))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(SINGLE_POSITIONAL, new HashMap<>()));
            assertTrue(e.getMessage().contains("Missing required parameter"), e.getMessage());
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void containerCodecMissIsNotRemembered() {
        final CodecRegistry registry = new CodecRegistry();
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
            assertEquals("[\"k\"]", fixture.bind(query, List.of("k"), 1)[0]);

            registry.register(new TextCodec<>((Class) List.class, value -> true));

            assertEquals(List.of("x"), fixture.bind(query, List.of("x"), 1)[0]);
            assertEquals(List.of(1), fixture.bind(query, List.of(1), 1)[0]);
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, Map.of("k", "v"), 1)[0]);
        }
    }

    @Test
    public void aListOfAnotherElementTypeIsBoundUnchanged() {
        final List<Long> longs = List.of(1L, 2L);

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.columns.size()).thenReturn(2);
            when(fixture.columns.getType(0)).thenReturn(DataType.list(DataType.cint()));
            when(fixture.columns.getName(0)).thenReturn("nums");
            when(fixture.columns.getType(1)).thenReturn(DataType.cint());
            when(fixture.columns.getName(1)).thenReturn("id");

            fixture.executor.prepareStatement("UPDATE t SET nums = ? WHERE id = ?", longs, 1);
            assertSame(longs, fixture.values.getFirst()[0]);
        }

        assertThrows(CodecNotFoundException.class, () -> new CodecRegistry().codecFor(DataType.list(DataType.cint()), longs));
    }

    @Test
    public void containerCodecAcceptanceDoesNotDependOnEarlierBinds() {
        final String query = "UPDATE t SET data = ? WHERE id = ?";
        final List<Object> mixed = List.of("a", 1);
        final List<Object> strings = List.of("a", "b");
        assertSame(mixed.getClass(), strings.getClass());

        for (final boolean mixedFirst : new boolean[] { true, false }) {
            final CodecRegistry registry = new CodecRegistry();
            registry.register(allStringsListCodec());

            try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
                if (mixedFirst) {
                    assertEquals("[\"a\", 1]", fixture.bind(query, mixed, 1)[0]);
                }

                for (int i = 0; i < 2; i++) {
                    assertSame(strings, fixture.bind(query, strings, 1)[0], "mixedFirst=" + mixedFirst);
                    assertEquals("[\"a\", 1]", fixture.bind(query, mixed, 1)[0], "mixedFirst=" + mixedFirst);
                    assertSame(strings, fixture.bind(query, Optional.of(strings), 1)[0], "mixedFirst=" + mixedFirst);
                }
            }
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void codecRegisteredAfterAFailedContainerBindIsUsed() {
        final CodecRegistry registry = new CodecRegistry();
        final String query = "UPDATE t SET data = ? WHERE id = ?";

        try (Fixture fixture = new Fixture(registry, new String[] { "data", "id" }, DataType.text(), DataType.cint())) {
            final List<String> list = List.of("k");
            final Map<String, String> map = Map.of("k", "v");
            final String[] array = { "k" };

            assertEquals("[\"k\"]", fixture.bind(query, list, 1)[0]);
            assertEquals("{\"k\": \"v\"}", fixture.bind(query, map, 1)[0]);
            assertInstanceOf(String.class, fixture.bind(query, array, 1)[0]);

            registry.register(allStringsListCodec());
            registry.register(new TextCodec<>((Class) Map.class, value -> true));
            registry.register(new TextCodec<>(String[].class, value -> true));

            assertSame(list, fixture.bind(query, list, 1)[0]);
            assertSame(map, fixture.bind(query, map, 1)[0]);
            assertSame(array, fixture.bind(query, array, 1)[0]);
        }
    }

    @Test
    public void arrayIsBoundAsIsForACodecThatIsNotTheFirstRegisteredForTheListColumn() {
        final DataType listInt = DataType.list(DataType.cint());
        final CodecRegistry registry = twoCodecRegistry();
        final int[] array = { 1 };

        final TypeCodec<int[]> selected = registry.codecFor(listInt, array);
        assertEquals(List.of(101), TypeCodec.list(TypeCodec.cint()).deserialize(selected.serialize(array, ProtocolVersion.V4), ProtocolVersion.V4));
        assertTrue(registry.codecFor(listInt).accepts(new Box(List.of(1))));

        try (Fixture fixture = Fixture.of(registry, listInt)) {
            assertSame(array, fixture.bind(POSITIONAL, array, 1)[0]);
            assertSame(array, fixture.bind(NAMED, array, 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, List.of(array, 1))[0]);
            assertSame(array, fixture.bind(POSITIONAL, (Object) new Object[] { array, 1 })[0]);
            assertSame(array, fixture.bind(NAMED, mapOf("c", array, "id", 1))[0]);
            assertSame(array, fixture.bind(POSITIONAL, mapOf("c", array, "id", 1))[0]);
            assertSame(array, fixture.bind(NAMED, new ArrayBean(array, 1))[0]);

            assertSame(array, fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Nullable.of(array), 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Holder.of(array), 1)[0]);
            assertSame(array, fixture.bind(NAMED, mapOf("c", Optional.of(array), "id", 1))[0]);

            fixture.binds.clear();
            fixture.executor.prepareBatchUpdateStatement(POSITIONAL, List.of(List.of(array, 1), List.of(Optional.of(array), 2)), BatchStatement.Type.UNLOGGED);
            assertEquals(2, fixture.binds.size());
            assertSame(array, fixture.binds.get(0)[0]);
            assertSame(array, fixture.binds.get(1)[0]);

            final Box box = new Box(List.of(1));
            final List<Integer> list = List.of(1);
            assertSame(box, fixture.bind(POSITIONAL, box, 1)[0]);
            assertSame(list, fixture.bind(POSITIONAL, list, 1)[0]);

            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new Integer[] { 1, 2 }, 1)[0]);
            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new LinkedHashSet<>(List.of(1, 2)), 1)[0]);
        }
    }

    @Test
    public void singleArrayParameterIsBoundAsIsForARegisteredCodec() {
        final int[] array = { 1, 2 };

        try (Fixture fixture = Fixture.single(twoCodecRegistry(), DataType.list(DataType.cint()))) {
            assertSame(array, fixture.bind("UPDATE t SET c = ?", array)[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = :c", array)[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = ?", Optional.of(array))[0]);
            assertSame(array, fixture.bind("UPDATE t SET c = :c", Map.of("c", array))[0]);
        }
    }

    @Test
    public void codecRegisteredAfterAnArrayWasConvertedIsUsed() {
        final DataType listInt = DataType.list(DataType.cint());
        final CodecRegistry registry = new CodecRegistry();
        registry.register(boxCodec(TypeCodec.list(TypeCodec.cint())));
        final int[] array = { 1, 2 };

        try (Fixture fixture = Fixture.of(registry, listInt)) {
            for (int i = 0; i < 2; i++) {
                assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, array, 1)[0]);
                assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
            }

            registry.register(plus100ArrayCodec());

            assertSame(array, fixture.bind(POSITIONAL, array, 1)[0]);
            assertSame(array, fixture.bind(POSITIONAL, Optional.of(array), 1)[0]);
            assertSame(array, fixture.bind(NAMED, mapOf("c", array, "id", 1))[0]);
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void collectionOfAnotherKindIsBoundAsIsForARegisteredCodec() {
        final CodecRegistry listRegistry = new CodecRegistry();
        listRegistry.register(boxCodec(TypeCodec.list(TypeCodec.varchar())));
        listRegistry.register(new MappedCodec<>(Set.class, TypeCodec.list(TypeCodec.varchar()), set -> new ArrayList<String>(set), LinkedHashSet::new));

        try (Fixture fixture = Fixture.of(listRegistry, DataType.list(DataType.varchar()))) {
            final Set<String> set = new LinkedHashSet<>(List.of("b", "a"));
            final Set<String> sorted = new TreeSet<>(List.of("b", "a"));
            final Set<String> empty = new LinkedHashSet<>();

            assertSame(set, fixture.bind(POSITIONAL, set, 1)[0]);
            assertSame(sorted, fixture.bind(POSITIONAL, sorted, 1)[0]);
            assertSame(empty, fixture.bind(POSITIONAL, empty, 1)[0]);
            assertSame(set, fixture.bind(NAMED, mapOf("c", set, "id", 1))[0]);
            assertSame(set, fixture.bind(POSITIONAL, Optional.of(set), 1)[0]);

            assertEquals(List.of("a", "b"), fixture.bind(POSITIONAL, new ArrayDeque<>(List.of("a", "b")), 1)[0]);
            assertEquals(List.of("a", "b"), fixture.bind(POSITIONAL, new String[] { "a", "b" }, 1)[0]);
        }

        final CodecRegistry setRegistry = new CodecRegistry();
        setRegistry.register(boxCodec(TypeCodec.set(TypeCodec.varchar())));
        setRegistry.register(new MappedCodec<>(List.class, TypeCodec.set(TypeCodec.varchar()), list -> new LinkedHashSet<String>(list), ArrayList::new));

        try (Fixture fixture = Fixture.of(setRegistry, DataType.set(DataType.varchar()))) {
            final List<String> list = new ArrayList<>(List.of("b", "a"));

            assertSame(list, fixture.bind(POSITIONAL, list, 1)[0]);
            assertSame(list, fixture.bind(NAMED, mapOf("c", list, "id", 1))[0]);
            assertSame(list, fixture.bind(POSITIONAL, Nullable.of(list), 1)[0]);
        }
    }

    @Test
    public void valuesNoCodecAcceptsAreConvertedAsBefore() {
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.columns.size()).thenReturn(2);
            when(fixture.columns.getName(0)).thenReturn("c");
            when(fixture.columns.getType(0)).thenReturn(DataType.list(DataType.varchar()));
            when(fixture.columns.getName(1)).thenReturn("id");
            when(fixture.columns.getType(1)).thenReturn(DataType.cint());

            for (final Object value : new Object[] { new String[] { "a", "b" }, new Object[] { "a", "b" }, new LinkedHashSet<>(List.of("a", "b")),
                    new TreeSet<>(List.of("b", "a")), new ArrayDeque<>(List.of("a", "b")) }) {
                fixture.executor.prepareStatement(POSITIONAL, value, 1);
                final Object bound = fixture.values.getLast()[0];

                assertEquals(List.of("a", "b"), bound, value.getClass().getName());
                assertNotSame(value, bound);
                fixture.executor.prepareStatement(POSITIONAL, Optional.of(value), 1);
                assertEquals(bound, fixture.values.getLast()[0]);
            }

            for (final Object value : new Object[] { new String[0], new LinkedHashSet<>(), new TreeSet<>(), new ArrayDeque<>(), Collections.emptySet() }) {
                fixture.executor.prepareStatement(POSITIONAL, value, 1);
                assertEquals(List.of(), fixture.values.getLast()[0], value.getClass().getName());
            }

            final Set<String> nullFirst = new LinkedHashSet<>();
            nullFirst.add(null);
            nullFirst.add("a");
            fixture.executor.prepareStatement(POSITIONAL, nullFirst, 1);
            assertEquals(Arrays.asList(null, "a"), fixture.values.getLast()[0]);

            final List<Object> nullList = Arrays.asList((Object) null);
            fixture.executor.prepareStatement(POSITIONAL, nullList, 1);
            assertSame(nullList, fixture.values.getLast()[0]);
        }

        try (Fixture fixture = Fixture.of(new CodecRegistry(), DataType.list(DataType.cint()))) {
            assertEquals(List.of(1, 2), fixture.bind(POSITIONAL, new int[] { 1, 2 }, 1)[0]);
            assertEquals(List.of(), fixture.bind(POSITIONAL, new int[0], 1)[0]);
        }

        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            when(fixture.columns.size()).thenReturn(2);
            when(fixture.columns.getName(0)).thenReturn("c");
            when(fixture.columns.getType(0)).thenReturn(DataType.set(DataType.varchar()));
            when(fixture.columns.getName(1)).thenReturn("id");
            when(fixture.columns.getType(1)).thenReturn(DataType.cint());

            fixture.executor.prepareStatement(POSITIONAL, new ArrayList<>(List.of("a", "b")), 1);
            assertEquals(Set.of("a", "b"), fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(POSITIONAL, new String[] { "a", "b" }, 1);
            assertEquals(Set.of("a", "b"), fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(POSITIONAL, new ArrayList<>(), 1);
            assertEquals(Set.of(), fixture.values.getLast()[0]);
            fixture.executor.prepareStatement(POSITIONAL, Arrays.asList((Object) null), 1);
            assertEquals(Collections.singleton(null), fixture.values.getLast()[0]);
        }
    }

    @Test
    public void fieldMapsBoundForTheUdtsOfACollectionColumn() {
        final List<UDTValue> expected = List.of(addr("x", 5), addr("y", 6));
        final List<Map<String, Object>> maps = List.of(mapOf("street", "x", "zip", 5), mapOf("street", "y", "zip", 6));

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(ADDR, true))) {
            assertEquals(expected, fixture.bind(POSITIONAL, maps, 1)[0]);
            assertEquals(expected, fixture.bind(NAMED, Map.of("c", maps, "id", 1))[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Optional.of(maps), 1)[0]);
            assertSame(expected, fixture.bind(POSITIONAL, expected, 1)[0]);
        }

        try (Fixture fixture = Fixture.single(REGISTRY, DataType.list(ADDR, true))) {
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, maps)[0]);
            assertEquals(List.of(addr("x", 5)), fixture.bind(SINGLE_POSITIONAL, List.of(mapOf("street", "x", "zip", 5)))[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.set(ADDR, true))) {
            assertEquals(Set.of(addr("x", 5)), fixture.bind(POSITIONAL, new LinkedHashSet<>(List.of(mapOf("street", "x", "zip", 5))), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.map(DataType.text(), ADDR, true))) {
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(POSITIONAL, Map.of("k", mapOf("street", "x", "zip", 5)), 1)[0]);
        }

        try (Fixture fixture = Fixture.single(REGISTRY, DataType.map(DataType.text(), ADDR, true))) {
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(SINGLE_POSITIONAL, Map.of("k", mapOf("street", "x", "zip", 5)))[0]);
            assertEquals(Map.of("k", addr("x", 5)), fixture.bind(SINGLE_NAMED, Map.of("k", mapOf("street", "x", "zip", 5)))[0]);
        }
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void fieldMapsInACollectionOfAnotherKindAnArrayAWrapperOrBesideDriverValues() {
        final List<UDTValue> expected = List.of(addr("x", 5), addr("y", 6));
        final Set<Map<String, Object>> set = new LinkedHashSet<>(List.of(mapOf("street", "x", "zip", 5), mapOf("street", "y", "zip", 6)));

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(ADDR, true))) {
            assertEquals(expected, fixture.bind(POSITIONAL, set, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Optional.of(set), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, Holder.of(Optional.of(set)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Object[] { mapOf("street", "x", "zip", 5), mapOf("street", "y", "zip", 6) }, 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, new Map[] { mapOf("street", "x", "zip", 5), mapOf("street", "y", "zip", 6) }, 1)[0]);

            assertEquals(expected, fixture.bind(POSITIONAL, List.of(addr("x", 5), mapOf("street", "y", "zip", 6)), 1)[0]);
            assertEquals(expected, fixture.bind(POSITIONAL, List.of(mapOf("street", "x", "zip", 5), addr("y", 6)), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.set(ADDR, true))) {
            assertEquals(Set.copyOf(expected), fixture.bind(POSITIONAL, List.of(mapOf("street", "x", "zip", 5), mapOf("street", "y", "zip", 6)), 1)[0]);
        }

        try (Fixture fixture = Fixture.single(REGISTRY, DataType.list(ADDR, true))) {
            fixture.binds.clear();
            fixture.executor.update(MapColumnBean.class, Map.of("c", set), Filters.expr("id = 1"));
            assertEquals(1, fixture.binds.size());
            assertEquals(expected, fixture.binds.get(0)[0]);

            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(addr("x", 5), mapOf("street", "y", "zip", 6)))[0]);
            assertEquals(expected, fixture.bind(SINGLE_POSITIONAL, List.of(List.of(addr("x", 5), mapOf("street", "y", "zip", 6))))[0]);
        }

        for (final DataType collectionType : List.of(DataType.list(ADDR, true), DataType.set(ADDR, true))) {
            try (Fixture fixture = Fixture.of(REGISTRY, collectionType)) {
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, mapOf("street", "x", "zip", 5), 1));
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(POSITIONAL, Optional.of(mapOf("street", "x", "zip", 5)), 1));
                assertThrows(CodecNotFoundException.class, () -> fixture.bind(NAMED, Map.of("c", mapOf("street", "x", "zip", 5), "id", 1)));
                assertEquals(0, fixture.binds.size());
            }

            try (Fixture fixture = Fixture.single(REGISTRY, collectionType)) {
                assertThrows(CodecNotFoundException.class,
                        () -> fixture.executor.update(MapColumnBean.class, Map.of("c", mapOf("street", "x", "zip", 5)), Filters.expr("id = 1")));
                assertEquals(0, fixture.binds.size());
            }
        }
    }

    @Test
    public void nativeTupleAndDurationSurviveWrappedParameterBinding() {
        final TupleValue tuple = INT_TEXT.newValue(1, "x");
        final Duration duration = Duration.from("1h30m");
        try (Fixture fixture = new Fixture(REGISTRY, new String[] { "c", "d" }, INT_TEXT, DataType.duration())) {
            final Object[] bound = fixture.bind("INSERT INTO t(c,d) VALUES (?,?)", Holder.of(tuple), Optional.of(duration));
            assertSame(tuple, bound[0]);
            assertSame(duration, bound[1]);
        }
    }

    @Test
    public void mixedTimeValuesAreConvertedInUdtFieldsAndColumns() {
        final long nanos = LocalTime.of(1, 2, 3).toNanoOfDay();
        final UserType wrap = userType(REGISTRY, "wrap_mixed_time", "lt", DataType.list(DataType.time()));
        final List<Object> input = List.of(123L, LocalTime.of(1, 2, 3));
        final List<Long> expected = List.of(123L, nanos);

        try (Fixture fixture = Fixture.of(REGISTRY, wrap)) {
            assertEquals(expected, ((UDTValue) fixture.bind(POSITIONAL, mapOf("lt", input), 1)[0]).getList("lt", Long.class));
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(DataType.time()))) {
            assertEquals(expected, fixture.bind(POSITIONAL, input, 1)[0]);
            assertEquals(List.of(nanos), fixture.bind(POSITIONAL, List.of(LocalTime.of(1, 2, 3)), 1)[0]);
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void aSetForAListKeepsEveryElementAndCollidingMapKeysAreRejected() {
        final UserType outer = userType(REGISTRY, "outer_set_list", "name", DataType.text(), "inn", ADDR, "items", DataType.list(ADDR, true));
        final UserType wrap = userType(REGISTRY, "wrap_set_list", "keys", DataType.map(ADDR, DataType.cint(), true), "lt", DataType.list(DataType.time()));
        final UDTValue one = ADDR.newValue().setString("street", "s");
        final Set<Object> twoMaps = new LinkedHashSet<>();
        twoMaps.add(mapOf("street", "s", "note", 1));
        twoMaps.add(mapOf("street", "s", "note", 2));

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(ADDR, true))) {
            assertEquals(List.of(one, one), fixture.bind(POSITIONAL, twoMaps, 1)[0]);
            assertEquals(List.of(one, one), fixture.bind(POSITIONAL, Optional.of(twoMaps), 1)[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.set(ADDR, true))) {
            assertEquals(Set.of(one), fixture.bind(POSITIONAL, twoMaps, 1)[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, outer)) {
            assertEquals(List.of(one, one), ((UDTValue) fixture.bind(POSITIONAL, mapOf("items", twoMaps), 1)[0]).getList("items", UDTValue.class));
        }

        final Set<Object> times = new LinkedHashSet<>();
        times.add(LocalTime.of(1, 0));
        times.add(LocalDateTime.of(2020, 1, 1, 1, 0));

        try (Fixture fixture = Fixture.of(REGISTRY, wrap)) {
            assertEquals(List.of(3_600_000_000_000L, 3_600_000_000_000L),
                    ((UDTValue) fixture.bind(POSITIONAL, mapOf("lt", times), 1)[0]).getList("lt", Long.class));
        }

        final UDTCodec<Map> codec = UDTCodec.create(wrap, Map.class);
        final Map decoded = codec.deserialize(codec.serialize(mapOf("lt", times), ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals(List.of(LocalTime.of(1, 0), LocalTime.of(1, 0)), decoded.get("lt"));

        final UDTCodec<Map> outerCodec = UDTCodec.create(outer, Map.class);
        final Map decodedOuter = outerCodec.deserialize(outerCodec.serialize(mapOf("items", twoMaps), ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals(2, ((List<?>) decodedOuter.get("items")).size());

        final Map<Object, Object> keys = new LinkedHashMap<>();
        keys.put(mapOf("street", "s", "x", 1), 1);
        keys.put(mapOf("street", "s", "x", 2), 2);

        try (Fixture fixture = Fixture.of(REGISTRY, DataType.map(ADDR, DataType.cint(), true))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, keys, 1));
            assertTrue(e.getMessage().contains("parameter 'c'") && e.getMessage().contains("both written as the key"), e.getMessage());

            final Map<Object, Object> distinct = new LinkedHashMap<>();
            distinct.put(mapOf("street", "s"), 1);
            distinct.put(mapOf("street", "t"), 2);
            assertEquals(Map.of(one, 1, ADDR.newValue().setString("street", "t"), 2), fixture.bind(POSITIONAL, distinct, 1)[0]);
        }

        try (Fixture fixture = Fixture.of(REGISTRY, wrap)) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.bind(POSITIONAL, mapOf("keys", keys), 1));
            assertTrue(e.getMessage().contains("UDT field 'keys'") && e.getMessage().contains("parameter 'c'"), e.getMessage());
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void memberCheckCoversNonParameterizedAndNonCollectionSampledTypes() {
        final DataType listInt = DataType.list(DataType.cint());
        final TypeCodec<Object> rawListCodec = (TypeCodec) new TypeCodec.AbstractCollectionCodec<Integer, List<Integer>>((DataType.CollectionType) listInt,
                (TypeToken) TypeToken.of(List.class), TypeCodec.cint()) {
            @Override
            protected List<Integer> newInstance(final int size) {
                return new ArrayList<>(size);
            }

            @Override
            public boolean accepts(final Object value) {
                return value instanceof List;
            }
        };

        final CodecRegistry rawRegistry = spy(new CodecRegistry());
        rawRegistry.register(new MappedCodec<>(Street.class, TypeCodec.cint(), s -> s.street().length(), len -> new Street("x")));
        doReturn(rawListCodec).when(rawRegistry).codecFor(listInt);

        try (Fixture fixture = Fixture.of(rawRegistry, listInt)) {
            fixture.bind(POSITIONAL, List.of(1, 2), 1);
            assertEquals(List.of(1, 2), TypeCodec.list(TypeCodec.cint()).deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }

        // Also register an AbstractCollectionCodec directly to hit inferredContainer L4149 (!registered.contains(codec) == false).
        final CodecRegistry directCollectionReg = new CodecRegistry();
        final TypeCodec<List<Integer>> directCollCodec = new TypeCodec.AbstractCollectionCodec<Integer, List<Integer>>((DataType.CollectionType) listInt,
                new TypeToken<List<Integer>>() {
                }, TypeCodec.cint()) {
            @Override
            protected List<Integer> newInstance(final int size) {
                return new ArrayList<>(size);
            }
        };
        directCollectionReg.register(directCollCodec);
        try (Fixture fixture = Fixture.of(directCollectionReg, listInt)) {
            fixture.bind(POSITIONAL, List.of(1, 2), 1);
            assertEquals(List.of(1, 2), TypeCodec.list(TypeCodec.cint()).deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }

        final TypeCodec<Object> mismatchedNestedCodec = (TypeCodec) new TypeCodec.AbstractCollectionCodec<Integer, List<Integer>>(
                (DataType.CollectionType) listInt, (TypeToken) new TypeToken<List<List<Integer>>>() {
                }, TypeCodec.cint()) {
            @Override
            protected List<Integer> newInstance(final int size) {
                return new ArrayList<>(size);
            }

            @Override
            public boolean accepts(final Object value) {
                return value instanceof List;
            }
        };

        final CodecRegistry nestedRegistry = spy(new CodecRegistry());
        nestedRegistry.register(new MappedCodec<>(Street.class, TypeCodec.cint(), s -> s.street().length(), len -> new Street("x")));
        doReturn(mismatchedNestedCodec).when(nestedRegistry).codecFor(listInt);

        try (Fixture fixture = Fixture.of(nestedRegistry, listInt)) {
            fixture.bind(POSITIONAL, List.of(1, 2), 1);
            assertEquals(List.of(1, 2), TypeCodec.list(TypeCodec.cint()).deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }

        // Sampled non-native scalar classes for TIME, UserType, and TupleType cover memberCheck L4250, L4265, L4278.
        for (final DataType memberType : List.of(DataType.time(), ADDR, INT_TEXT)) {
            final DataType listOfMember = DataType.list(memberType);
            final TypeCodec<Object> stringElemListCodec = (TypeCodec) new TypeCodec.AbstractCollectionCodec<String, List<String>>(
                    (DataType.CollectionType) listOfMember, new TypeToken<List<String>>() {
                    }, TypeCodec.varchar()) {
                @Override
                protected List<String> newInstance(final int size) {
                    return new ArrayList<>(size);
                }

                @Override
                public boolean accepts(final Object value) {
                    return value instanceof List;
                }
            };
            final CodecRegistry spyReg = spy(new CodecRegistry());
            spyReg.register(new MappedCodec<>(Street.class, TypeCodec.cint(), s -> s.street().length(), len -> new Street("x")));
            doReturn(stringElemListCodec).when(spyReg).codecFor(listOfMember);
            try (CassandraTestFixture fixture = new CassandraTestFixture(spyReg)) {
                fixture.columns(listOfMember, "xs", "id");
                fixture.executor.prepareStatement(POSITIONAL, List.of("v"), 1);
                assertTrue(!fixture.values.isEmpty());
            }
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void containerCodecAndMemberCheckCoverKindMismatchTimeTupleCustomNullsAndEqualTypes() {
        // Scalar registration + Set supplied for list<int> hits containerCodec L4198 rawType mismatch,
        // and Map supplied for list<int> hits L4208 matchesContainerKind == false with converted == true.
        final CodecRegistry scalarReg = new CodecRegistry();
        scalarReg.register(new MappedCodec<>(Street.class, TypeCodec.cint(), s -> s.street().length(), len -> new Street("s".repeat(len))));
        try (Fixture fixture = Fixture.of(scalarReg, DataType.list(DataType.cint()))) {
            fixture.bind(POSITIONAL, new LinkedHashSet<>(List.of(1, 2)), 1);
            assertEquals(List.of(1, 2), TypeCodec.list(TypeCodec.cint()).deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }
        try (CassandraTestFixture fixture = new CassandraTestFixture(scalarReg)) {
            fixture.columns(DataType.list(DataType.cint()), "xs", "id");
            final Map<String, Integer> mapForList = Map.of("k", 1);
            fixture.executor.prepareStatement(POSITIONAL, mapForList, 1);
            assertSame(mapForList, fixture.values.get(0)[0]);
        }

        // TIME with custom LocalTime codec hits memberCheck TIME && sampled != Long.class.
        final CodecRegistry timeReg = new CodecRegistry();
        timeReg.register(new MappedCodec<>(LocalTime.class, TypeCodec.time(), LocalTime::toNanoOfDay, LocalTime::ofNanoOfDay));
        try (Fixture fixture = Fixture.of(timeReg, DataType.list(DataType.time()))) {
            fixture.bind(POSITIONAL, List.of(LocalTime.of(1, 2, 3)), 1);
            assertEquals(List.of(LocalTime.of(1, 2, 3).toNanoOfDay()), TypeCodec.list(TypeCodec.time()).deserialize(fixture.encoded[0], ProtocolVersion.V4));
        }

        // Shorter tuple in list (not indexed) vs set (indexed) hits memberCheck L4283 both arms.
        final CodecRegistry tupleReg = new CodecRegistry();
        tupleReg.register(new MappedCodec<>(Street.class, TypeCodec.varchar(), Street::street, Street::new));
        final TupleType twoTuple = TupleType.of(ProtocolVersion.V4, tupleReg, DataType.cint(), DataType.text());
        final TupleType oneTuple = TupleType.of(ProtocolVersion.V4, tupleReg, DataType.cint());
        final TupleValue shortVal = oneTuple.newValue(5);
        try (Fixture fixture = Fixture.of(tupleReg, DataType.list(twoTuple))) {
            fixture.bind(POSITIONAL, List.of(shortVal), 1);
            assertEquals(1, ((List<?>) fixture.binds.get(0)[0]).size());
        }
        try (Fixture fixture = Fixture.of(tupleReg, DataType.set(twoTuple))) {
            fixture.bind(POSITIONAL, Set.of(shortVal), 1);
            assertNotSame(null, fixture.encoded[0]);
        }

        // Distinct equal TupleType of same length hits checkTupleType L4346 and toDriverStructValue L5621 (!checkTupleType == true).
        final TupleType equalTwoTuple = TupleType.of(ProtocolVersion.V4, REGISTRY, DataType.cint(), DataType.text());
        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(twoTuple))) {
            final TupleValue equalVal = equalTwoTuple.newValue(9, "ok");
            fixture.bind(POSITIONAL, Set.of(equalVal), 1);
            assertEquals(List.of(equalVal), fixture.binds.get(0)[0]);
        }
        // Non-TupleValue second element in list<tuple> hits memberCheck L4282 (value instanceof TupleValue == false).
        try (CassandraTestFixture fixture = new CassandraTestFixture(tupleReg)) {
            fixture.columns(DataType.list(twoTuple), "ts", "id");
            fixture.executor.prepareStatement(POSITIONAL, List.of(twoTuple.newValue(1, "a"), "not-a-tuple"), 1);
            verify(fixture.statements.get(0)).set(eq(0), eq(List.of(twoTuple.newValue(1, "a"), "not-a-tuple")), any(TypeCodec.class));
        }

        // Distinct equal UserType hits checkUdtType L4330 (type != value.getType() && type.equals(...)).
        final UserType equalAddr = userType(REGISTRY, "addr", "street", DataType.text(), "zip", DataType.cint());
        try (Fixture fixture = Fixture.of(REGISTRY, DataType.list(ADDR, true))) {
            final UDTValue equalUdt = equalAddr.newValue().setString("street", "x").setInt("zip", 1);
            fixture.bind(POSITIONAL, List.of(equalUdt), 1);
            assertEquals(List.of(equalUdt), fixture.binds.get(0)[0]);
        }

        // CustomType with custom codec and non-ByteBuffer second element hits memberCheck L4287 scalar.isInstance false.
        final DataType.CustomType customType = (DataType.CustomType) DataType.custom("org.example.MixedBin");
        final CodecRegistry customReg = new CodecRegistry();
        customReg.register(
                new MappedCodec<>(Street.class, TypeCodec.custom(customType), s -> ByteBuffer.wrap(s.street().getBytes()), buf -> new Street("decoded")));
        try (Fixture fixture = Fixture.of(customReg, DataType.list(customType))) {
            fixture.bind(POSITIONAL, List.of(ByteBuffer.wrap(new byte[] { 1 }), new Street("ab")), 1);
            assertNotSame(null, fixture.encoded[0]);
        }

        // Map with null key/value and List with null second element hit memberCheck L4305 and L4319 null checks.
        final CodecRegistry unrelatedReg = new CodecRegistry();
        unrelatedReg.register(new MappedCodec<>(Street.class, TypeCodec.cint(), s -> s.street().length(), len -> new Street("x")));
        final Map<Object, Object> mapWithNulls = new LinkedHashMap<>();
        mapWithNulls.put(1, "a");
        mapWithNulls.put(null, "b");
        mapWithNulls.put(2, null);
        try (CassandraTestFixture fixture = new CassandraTestFixture(unrelatedReg)) {
            fixture.columns(DataType.map(DataType.cint(), DataType.text()), "m", "id");
            fixture.executor.prepareStatement(POSITIONAL, mapWithNulls, 1);
            assertSame(mapWithNulls, fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.columns(DataType.list(DataType.cint()), "xs", "id");
            final List<Integer> listWithNull = Arrays.asList(1, null);
            fixture.executor.prepareStatement(POSITIONAL, listWithNull, 1);
            assertSame(listWithNull, fixture.values.get(fixture.values.size() - 1)[0]);
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void collectionShapeAndCompatibleParameterCoverTimeDateAndGenericFallbackBranches() {
        // collectionShape for list<time> and list<date> (1-element positional bundles) hits L4867 and L4868.
        try (CassandraTestFixture fixture = new CassandraTestFixture()) {
            fixture.columns(DataType.list(DataType.time()), "times");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of(LocalTime.NOON)));
            assertEquals(List.of(LocalTime.NOON.toNanoOfDay()), fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of("not-a-time")));
            assertEquals(List.of(List.of("not-a-time")), fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.columns(DataType.list(DataType.date()), "dates");
            final java.time.LocalDate day = java.time.LocalDate.of(2025, 1, 2);
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of(day)));
            assertEquals(List.of(com.datastax.driver.core.LocalDate.fromYearMonthDay(2025, 1, 2)), fixture.values.get(fixture.values.size() - 1)[0]);

            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of("not-a-date")));
            assertEquals(List.of(List.of("not-a-date")), fixture.values.get(fixture.values.size() - 1)[0]);
        }

        final CodecRegistry leafReg = new CodecRegistry();
        leafReg.register(new MappedCodec<>(Street.class, TypeCodec.cint(), s -> s.street().length(), len -> new Street("x")));
        try (CassandraTestFixture fixture = new CassandraTestFixture(leafReg)) {
            fixture.columns(DataType.list(DataType.list(DataType.cint())), "nums");
            final List<List<Street>> streets = List.of(List.of(new Street("ab")));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, streets);
            verify(fixture.statements.get(fixture.statements.size() - 1)).set(eq(0), eq(streets), any(TypeCodec.class));

            final List<List<Object>> invalid = List.of(List.of(new Object()));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, invalid);
            verify(fixture.statements.get(fixture.statements.size() - 1)).set(eq(0), eq(invalid), any(TypeCodec.class));
        }

        // Generic whole-collection codecs whose accepts(Object) matches raw Map/List/Set exercise compatibleParameter L4893-L4903.
        final CodecRegistry genericReg = new CodecRegistry();
        genericReg.register(new MappedCodec<>(new TypeToken<Map<String, Street>>() {
        }, TypeCodec.map(TypeCodec.varchar(), TypeCodec.cint()), m -> Map.of(), m -> Map.of()) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof Map || value instanceof List;
            }
        });
        genericReg.register(new MappedCodec<>(new TypeToken<List<Street>>() {
        }, TypeCodec.list(TypeCodec.cint()), l -> List.of(), l -> List.of()));
        genericReg.register(new MappedCodec<>(new TypeToken<Set<Street>>() {
        }, TypeCodec.set(TypeCodec.cint()), s -> Set.of(), s -> Set.of()) {
            @Override
            public boolean accepts(final Object value) {
                return value instanceof Collection;
            }
        });
        genericReg.register(new MappedCodec<>(new TypeToken<List<List<Street>>>() {
        }, TypeCodec.list(TypeCodec.list(TypeCodec.cint())), l -> List.of(), l -> List.of()));

        try (CassandraTestFixture fixture = new CassandraTestFixture(genericReg)) {
            fixture.columns(DataType.map(DataType.varchar(), DataType.cint()), "m");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Map.of());
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Map.of("k", 1));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(1));
            final Map<Object, Object> nullKey = new LinkedHashMap<>();
            nullKey.put(null, 1);
            nullKey.put("k2", "bad");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, nullKey);
            final Map<Object, Object> nullVal = new LinkedHashMap<>();
            nullVal.put("k", null);
            nullVal.put("k2", "bad");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, nullVal);
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Map.of(123, 1));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Map.of("k", "bad"));

            fixture.columns(DataType.list(DataType.cint()), "xs");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of());
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Set.of(1));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Arrays.asList(null, "bad"));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of("bad"));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(1));

            fixture.columns(DataType.set(DataType.cint()), "ys");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, Set.of(1));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(1));

            fixture.columns(DataType.list(DataType.list(DataType.cint())), "nested");
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of(1)));
            fixture.executor.prepareStatement(SINGLE_POSITIONAL, List.of(List.of(), List.of("bad")));
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void mockedCodecRegistryCoversInferredContainerAcceptsRegistrationAndAcceptsAsIs() {
        // Mocked CodecRegistry has codecs == null so RegisteredCodecs.of(registry) returns null.
        final DataType listTime = DataType.list(DataType.time());
        final CodecRegistry regReturningCodec = mock(CodecRegistry.class);
        final TypeCodec<LocalTime> localTimeCodec = new MappedCodec<>(LocalTime.class, TypeCodec.time(), LocalTime::toNanoOfDay, LocalTime::ofNanoOfDay);
        when(regReturningCodec.codecFor(any(DataType.class))).thenThrow(new CodecNotFoundException("none", listTime, null));
        when(regReturningCodec.codecFor(eq(listTime), any(Object.class))).thenThrow(new CodecNotFoundException("none", listTime, null));
        when(regReturningCodec.codecFor(eq(DataType.time()), any(Object.class))).thenReturn((TypeCodec) localTimeCodec);
        try (CassandraTestFixture fixture = new CassandraTestFixture(regReturningCodec)) {
            fixture.columns(listTime, "ts", "id");
            fixture.executor.prepareStatement(POSITIONAL, List.of(LocalTime.NOON), 1);
            verify(fixture.statements.get(0)).set(eq(0), eq(List.of(LocalTime.NOON)), any(TypeCodec.class));
        }

        final CodecRegistry regReturningNull = mock(CodecRegistry.class);
        when(regReturningNull.codecFor(any(DataType.class))).thenThrow(new CodecNotFoundException("none", listTime, null));
        when(regReturningNull.codecFor(eq(listTime), any(Object.class))).thenReturn(null);
        when(regReturningNull.codecFor(eq(DataType.time()), any(Object.class))).thenReturn(null);
        try (CassandraTestFixture fixture = new CassandraTestFixture(regReturningNull)) {
            fixture.columns(listTime, "ts", "id");
            fixture.executor.prepareStatement(POSITIONAL, List.of(LocalTime.NOON), 1);
            verify(fixture.statements.get(0)).set(eq(0), eq(List.of(LocalTime.NOON.toNanoOfDay())), any(TypeCodec.class));
        }

        // Throwing CodecNotFoundException in acceptsAsIs hits L5739-5740.
        final CodecRegistry regThrowing = mock(CodecRegistry.class);
        when(regThrowing.codecFor(any(DataType.class))).thenThrow(new CodecNotFoundException("none", listTime, null));
        when(regThrowing.codecFor(any(DataType.class), any(Object.class))).thenThrow(new CodecNotFoundException("none", DataType.time(), null));
        try (CassandraTestFixture fixture = new CassandraTestFixture(regThrowing)) {
            fixture.columns(listTime, "ts", "id");
            fixture.executor.prepareStatement(POSITIONAL, List.of(LocalTime.NOON), 1);
            verify(fixture.statements.get(0)).set(eq(0), eq(List.of(LocalTime.NOON.toNanoOfDay())), any(TypeCodec.class));
        }

        // acceptsRegistration with null RegisteredCodecs: inferred container, non-matching generic codec, and matching generic codec.
        final DataType listInt = DataType.list(DataType.cint());
        final TypeCodec<List<Street>> streetListCodec = new MappedCodec<>(new TypeToken<List<Street>>() {
        }, TypeCodec.list(TypeCodec.cint()), l -> List.of(), l -> List.of());

        final CodecRegistry inferredReg = mock(CodecRegistry.class);
        when(inferredReg.codecFor(listInt)).thenReturn((TypeCodec) TypeCodec.list(TypeCodec.cint()));
        when(inferredReg.codecFor(eq(listInt), any(Object.class))).thenReturn((TypeCodec) TypeCodec.list(TypeCodec.cint()));
        try (CassandraTestFixture fixture = new CassandraTestFixture(inferredReg)) {
            fixture.columns(listInt, "xs", "id");
            fixture.executor.prepareStatement(POSITIONAL, Set.of(1), 1);
            verify(fixture.statements.get(0)).set(eq(0), eq(List.of(1)), any(TypeCodec.class));
        }

        final CodecRegistry genericMatchReg = mock(CodecRegistry.class);
        when(genericMatchReg.codecFor(listInt)).thenThrow(new CodecNotFoundException("none", listInt, null));
        when(genericMatchReg.codecFor(eq(listInt), any(Object.class))).thenReturn((TypeCodec) streetListCodec);
        try (CassandraTestFixture fixture = new CassandraTestFixture(genericMatchReg)) {
            fixture.columns(listInt, "xs", "id");
            // Non-matching members (Integer in List<Street>) -> acceptsRegistration returns false, converts Set to List.
            fixture.executor.prepareStatement(POSITIONAL, Set.of(1), 1);
            verify(fixture.statements.get(0)).set(eq(0), eq(List.of(1)), any(TypeCodec.class));

            // Matching members (Street in List<Street>) -> acceptsRegistration returns true, preserves original List.
            final List<Street> streets = List.of(new Street("a"));
            fixture.executor.prepareStatement(POSITIONAL, streets, 1);
            assertSame(streets, fixture.values.get(fixture.values.size() - 1)[0]);
        }
    }

    // ---- Helpers & fixtures ----

    private static Token murmur3Token(final long value) throws ReflectiveOperationException {
        final Constructor<?> constructor = Class.forName("com.datastax.driver.core.Token$M3PToken").getDeclaredConstructor(long.class);
        constructor.setAccessible(true);
        return (Token) constructor.newInstance(value);
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static CodecRegistry containerTextRegistry() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new TextCodec<>((Class) Map.class, value -> true));
        registry.register(new TextCodec<>((Class) List.class, value -> true));
        return registry;
    }

    private static CodecRegistry instantRegistry() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(new InstantCodec());
        return registry;
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static TypeCodec<List> allStringsListCodec() {
        return new TextCodec<>((Class) List.class, value -> ((List<?>) value).stream().allMatch(e -> e instanceof String));
    }

    @SuppressWarnings("unchecked")
    private static <E> TypeCodec<Box> boxCodec(final TypeCodec<E> inner) {
        return new MappedCodec<>(Box.class, inner, box -> (E) box.content, Box::new);
    }

    private static TypeCodec<int[]> plus100ArrayCodec() {
        return new MappedCodec<>(int[].class, TypeCodec.list(TypeCodec.cint()), array -> {
            final List<Integer> list = new ArrayList<>();
            for (final int i : array) {
                list.add(i + 100);
            }
            return list;
        }, list -> list.stream().mapToInt(i -> i - 100).toArray());
    }

    private static CodecRegistry twoCodecRegistry() {
        final CodecRegistry registry = new CodecRegistry();
        registry.register(boxCodec(TypeCodec.list(TypeCodec.cint())));
        registry.register(plus100ArrayCodec());
        return registry;
    }

    private static final class TextCodec<T> extends TypeCodec<T> {
        private final Predicate<Object> accepted;

        TextCodec(final Class<T> javaClass, final Predicate<Object> accepted) {
            super(DataType.varchar(), javaClass);
            this.accepted = accepted;
        }

        @Override
        public boolean accepts(final Object value) {
            return super.accepts(value) && accepted.test(value);
        }

        @Override
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion) {
            return value == null ? null : TypeCodec.varchar().serialize(String.valueOf(value), protocolVersion);
        }

        @Override
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            return null;
        }

        @Override
        public T parse(final String value) {
            return null;
        }

        @Override
        public String format(final T value) {
            return String.valueOf(value);
        }
    }

    private static final class InstantCodec extends TypeCodec<Instant> {
        InstantCodec() {
            super(DataType.timestamp(), Instant.class);
        }

        @Override
        public ByteBuffer serialize(final Instant value, final ProtocolVersion protocolVersion) {
            return value == null ? null : TypeCodec.timestamp().serialize(Date.from(value), protocolVersion);
        }

        @Override
        public Instant deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) {
            final Date date = TypeCodec.timestamp().deserialize(bytes, protocolVersion);
            return date == null ? null : date.toInstant();
        }

        @Override
        public Instant parse(final String value) {
            return null;
        }

        @Override
        public String format(final Instant value) {
            return String.valueOf(value);
        }
    }

    public static final class CustomTag {
        final String text;

        CustomTag(final String text) {
            this.text = text;
        }
    }

    public static final class Box {
        final Object content;

        Box(final Object content) {
            this.content = content;
        }
    }

    public static class ArrayBean {
        private int[] c;
        private int id;

        public ArrayBean() {
        }

        public ArrayBean(final int[] c, final int id) {
            this.c = c;
            this.id = id;
        }

        public int[] getC() {
            return c;
        }

        public void setC(final int[] c) {
            this.c = c;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }

    public static class DataBean {
        private int id;
        private Map<String, String> data;

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }

        public Map<String, String> getData() {
            return data;
        }

        public void setData(final Map<String, String> data) {
            this.data = data;
        }
    }

    public static class MapTargetBean {
        private Map<String, Long> longMap;

        public Map<String, Long> getLongMap() {
            return longMap;
        }

        public void setLongMap(final Map<String, Long> longMap) {
            this.longMap = longMap;
        }
    }

    public static class TagsBean {
        @Id
        private String id;
        private List<String> tags;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }
    }

    public static class MapColumnBean {
        private Map<String, Object> c;
        private int id;

        public Map<String, Object> getC() {
            return c;
        }

        public void setC(final Map<String, Object> c) {
            this.c = c;
        }

        public int getId() {
            return id;
        }

        public void setId(final int id) {
            this.id = id;
        }
    }
}
