package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.ValueWrappers.CyclicWrapperException;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.u;

class ValueWrappersTest {

    // ---- isObjectWrapperClass / isObjectWrapper / contentOf / wrapElement -------------------------------------------

    @Test
    void oneLevelDoesNotFollowCyclesOrTreatScalarsAsObjectWrappers() {
        final Holder<Object> link = new Holder<>();
        link.setValue(link);
        assertSame(link, ValueWrappers.contentOf(link));
        assertFalse(ValueWrappers.isObjectWrapper(null));
        assertFalse(ValueWrappers.isObjectWrapperClass(null));
        assertNull(ValueWrappers.contentOf(null));
        assertThrows(IllegalArgumentException.class, () -> ValueWrappers.wrapElement(null, link));
        for (final Object scalar : List.of(1L, OptionalInt.empty(), u.OptionalLong.of(2))) {
            assertFalse(ValueWrappers.isObjectWrapper(scalar));
            assertNull(ValueWrappers.contentOf(scalar));
            assertThrows(IllegalArgumentException.class, () -> ValueWrappers.wrapElement(scalar.getClass(), 1));
        }
    }

    // ---- primitiveOptionalValue -------------------------------------------------------------------------------------

    @Test
    void primitiveOptionalsGiveTheirBoxedContentOrNull() {
        final List<Object> present = List.of(OptionalInt.of(1), java.util.OptionalLong.of(2), java.util.OptionalDouble.of(2.5), u.OptionalBoolean.of(true),
                u.OptionalChar.of('c'), u.OptionalByte.of((byte) 3), u.OptionalShort.of((short) 4), u.OptionalInt.of(5), u.OptionalLong.of(6),
                u.OptionalFloat.of(1.5f), u.OptionalDouble.of(3.5));
        assertEquals(List.of(1, 2L, 2.5, true, 'c', (byte) 3, (short) 4, 5, 6L, 1.5f, 3.5),
                present.stream().map(ValueWrappers::primitiveOptionalValue).toList());

        for (final Object empty : List.of(OptionalInt.empty(), java.util.OptionalLong.empty(), java.util.OptionalDouble.empty(), u.OptionalBoolean.empty(),
                u.OptionalChar.empty(), u.OptionalByte.empty(), u.OptionalShort.empty(), u.OptionalInt.empty(), u.OptionalLong.empty(), u.OptionalFloat.empty(),
                u.OptionalDouble.empty())) {
            assertNull(ValueWrappers.primitiveOptionalValue(empty));
        }

        assertSame(ValueWrappers.NOT_A_WRAPPER, ValueWrappers.primitiveOptionalValue(null));
        assertSame(ValueWrappers.NOT_A_WRAPPER, ValueWrappers.primitiveOptionalValue(1));
        assertSame(ValueWrappers.NOT_A_WRAPPER, ValueWrappers.primitiveOptionalValue(Optional.of(1)));
    }

    // ---- contentOf / wrapElement ------------------------------------------------------------------------------------

    @Test
    void oneLevelRetainsTheInnerObjectAndTheRequestedNullSemantics() {
        final Object inner = Optional.empty();
        for (final Class<?> cls : List.of(Optional.class, u.Optional.class, u.Nullable.class, Holder.class)) {
            final Object outer = ValueWrappers.wrapElement(cls, inner);
            assertEquals(cls, outer.getClass());
            assertTrue(ValueWrappers.isObjectWrapper(outer));
            assertSame(inner, ValueWrappers.contentOf(outer));
            assertNull(ValueWrappers.unwrap(outer));
        }

        assertEquals(Optional.empty(), ValueWrappers.wrapElement(Optional.class, null));
        assertEquals(u.Optional.empty(), ValueWrappers.wrapElement(u.Optional.class, null));
        final u.Nullable<?> nullable = (u.Nullable<?>) ValueWrappers.wrapElement(u.Nullable.class, null);
        assertTrue(nullable.isPresent());
        assertNull(nullable.get());
        final Holder<?> holder = (Holder<?>) ValueWrappers.wrapElement(Holder.class, null);
        assertNull(holder.value());
    }

    // ---- unwrap -----------------------------------------------------------------------------------------------------

    @Test
    void emptyWrappersEndTheChainWithoutOfferingNullToACodec() {
        assertNull(ValueWrappers.unwrap(null, v -> fail("Unexpected value")));
        for (final Object empty : List.of(Optional.empty(), u.Optional.empty(), u.Nullable.empty(), u.Nullable.of(null), new Holder<>())) {
            assertNull(ValueWrappers.contentOf(empty));
            assertNull(ValueWrappers.unwrap(empty, v -> fail("Unexpected value")));
            assertNull(ValueWrappers.unwrap(Holder.of(Optional.of(empty))));
        }
    }

    @Test
    void primitiveOptionalsAreScalarsForTheAdapter() {
        for (final Object value : List.of(OptionalInt.empty(), OptionalInt.of(5), u.OptionalInt.empty(), u.OptionalInt.of(5), new Object())) {
            assertSame(value, ValueWrappers.unwrap(value, v -> fail("The caller checks the original object")));
            assertSame(value, ValueWrappers.unwrap(u.Nullable.of(Holder.of(value))));
        }
    }

    @Test
    void codecCanStopAtAnyExtractedValueOrSeeTheLeafExactlyOnce() {
        final Object leaf = new Object();
        final Object holder = Holder.of(leaf);
        final Object nullable = u.Nullable.of(holder);
        final Object wrapped = Optional.of(u.Optional.of(nullable));
        final List<Object> visited = new ArrayList<>();

        assertSame(holder, ValueWrappers.unwrap(wrapped, candidate -> {
            visited.add(candidate);
            return candidate == holder;
        }));
        assertEquals(List.of(u.Optional.of(nullable), nullable, holder), visited);
        visited.clear();
        assertSame(leaf, ValueWrappers.unwrap(wrapped, candidate -> {
            visited.add(candidate);
            return false;
        }));
        assertEquals(List.of(u.Optional.of(nullable), nullable, holder, leaf), visited);
    }

    @Test
    void codecFailuresPassThroughUnmodified() {
        final IllegalArgumentException failure = new IllegalArgumentException("codec error");
        assertSame(failure, assertThrows(IllegalArgumentException.class, () -> ValueWrappers.unwrap(Holder.of("a"), v -> {
            throw failure;
        })));
    }

    @Test
    void deepChainsAndCyclesUseIdentityWithoutCallingWrapperEqualsOrToString() {
        final Holder<Object> link = new Holder<>();
        Object outer = link;
        for (int i = 0; i < 20_000; ++i) {
            outer = Holder.of(outer);
        }
        final Object root = outer;
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            assertNull(ValueWrappers.unwrap(root));
            link.setValue(link);
            assertThrows(CyclicWrapperException.class, () -> ValueWrappers.unwrap(link));
            link.setValue(u.Nullable.of(Optional.of(u.Optional.of(link))));
            assertThrows(CyclicWrapperException.class, () -> ValueWrappers.unwrap(root));
            assertSame(link, ValueWrappers.unwrap(root, v -> v == link));
            link.setValue("recovered");
            assertEquals("recovered", ValueWrappers.unwrap(root));
        });
    }
}
