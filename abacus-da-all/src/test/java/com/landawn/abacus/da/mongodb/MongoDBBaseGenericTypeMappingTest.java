/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.Callable;

import org.bson.BsonArray;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.BoundedBeanFixtures;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ListMultimap;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.Range;
import com.landawn.abacus.util.SetMultimap;
import com.landawn.abacus.util.Triple;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.u;

import lombok.Data;

/**
 * Unit tests for generic bean, bounded type-variable, and enclosing-type resolution in {@link MongoDBBase},
 * covering parameterized beans/records, bounded wildcards ({@link BoundedBeanFixtures}), enclosing generic
 * owners, {@code Box<Optional<T>>} wrappers, {@code Holder} vs {@code Optional} parity, {@code Iterable<T>} vs
 * {@code List<T>} parity, and {@code BeanInfo} cache rebuild resilience.
 */
@SuppressWarnings("serial")
class MongoDBBaseGenericTypeMappingTest {

    private static final BigDecimal AMOUNT = new BigDecimal("1.00000000000000000001");
    private static final long MILLIS = 1_700_000_000_000L;
    private static final long XML_MILLIS = 31_536_000_000L; // 1971-01-01T00:00:00Z

    // ---- Generic beans, bound type variables & BeanInfo cache rebuild ----

    @Test
    void genericBeanElementsPropertiesAndBsonValuesReceiveDeclaredTypeArguments() {
        final Document pageDoc = new Document("items", list(9, 10L)).append("byKey", new Document("k", 11))
                .append("name", "p")
                .append("computed", "read-only, skipped");
        final Document row = new Document("boxes", list(box(1), null, box(2L), box(null))).append("boxByName", new Document("a", box(3)).append("n", null))
                .append("boxArray", list(box(4)))
                .append("boxSet", list(box(5)))
                .append("listBoxes", list(box(list(6, 7L))))
                .append("boxedBoxes", list(box(box(8))))
                .append("childBoxes", list(box(new Document("id", "c1").append("name", "bob"))))
                .append("pages", list(pageDoc))
                .append("pairs", list(new Document("key", 12).append("val", 13)));

        final GenericBoxEntity entity = MongoDBBase.toEntity(row, GenericBoxEntity.class);
        assertEquals(Long.valueOf(1L), entity.getBoxes().get(0).getValue());
        assertNull(entity.getBoxes().get(1));
        assertEquals(Long.valueOf(2L), entity.getBoxes().get(2).getValue());
        assertNull(entity.getBoxes().get(3).getValue());
        assertEquals(Long.valueOf(3L), entity.getBoxByName().get("a").getValue());
        assertTrue(entity.getBoxByName().containsKey("n"));
        assertNull(entity.getBoxByName().get("n"));
        assertEquals(Long.valueOf(4L), entity.getBoxArray()[0].getValue());
        assertEquals(Long.valueOf(5L), entity.getBoxSet().iterator().next().getValue());
        assertEquals(Arrays.asList(6L, 7L), entity.getListBoxes().get(0).getValue());
        assertEquals(Long.valueOf(8L), entity.getBoxedBoxes().get(0).getValue().getValue());
        assertEquals("bob", entity.getChildBoxes().get(0).getValue().getName());

        final Page<Long> page = entity.getPages().get(0);
        assertEquals(Arrays.asList(9L, 10L), page.getItems());
        assertEquals(Collections.singletonMap("k", 11L), page.getByKey());
        assertEquals("p", page.getName());
        assertNull(page.getComputed());
        assertEquals("12", entity.getPairs().get(0).getKey());
        assertEquals(Long.valueOf(13L), entity.getPairs().get(0).getVal());
        assertEquals(Integer.valueOf(1), ((Document) ((List<?>) row.get("boxes")).get(0)).get("value"));
        assertEquals(Integer.valueOf(11), ((Document) pageDoc.get("byKey")).get("k"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("boxes", list(box("abc"))), GenericBoxEntity.class));

        final GenericBoxEntity propsEntity = MongoDBBase
                .toEntity(new Document("box", box(1)).append("childBox", box(new Document("id", "c2").append("name", "ann")))
                        .append("longBox", box(2))
                        .append("longBoxes", list(box(3)))
                        .append("records", list(new Document("name", "r").append("value", 4))), GenericBoxEntity.class);
        assertEquals(Long.valueOf(1L), propsEntity.getBox().getValue());
        assertEquals("ann", propsEntity.getChildBox().getValue().getName());
        assertEquals(Long.valueOf(2L), propsEntity.getLongBox().getValue());
        assertEquals(Long.valueOf(3L), propsEntity.getLongBoxes().get(0).getValue());
        assertEquals(Long.valueOf(4L), propsEntity.getRecords().get(0).value());
        assertEquals(Long.valueOf(5L), MongoDBBase.toEntity(box(5), LongBox.class).getValue());

        final GenericBoxEntity rawAndWild = MongoDBBase.toEntity(new Document("rawBoxes", list(box(1))).append("wildcardBoxes", list(box(2))),
                GenericBoxEntity.class);
        assertEquals(Integer.valueOf(1), rawAndWild.getRawBoxes().get(0).getValue());
        assertEquals(Integer.valueOf(2), rawAndWild.getWildcardBoxes().get(0).getValue());

        final Box<Long> existing = new Box<>();
        existing.setValue(9L);
        final List<Object> existingList = list(existing);
        assertSame(existingList, MongoDBBase.toEntity(new Document("boxes", existingList), GenericBoxEntity.class).getBoxes());

        final ObjectId id = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
        final Date day = new Date(LocalDate.of(2024, 1, 2).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
        final GenericBsonEntity bsonEntity = MongoDBBase.toEntity(new Document("strings", list(box(id), box(5))).append("ids", list(box(id)))
                .append("days", list(box(day)))
                .append("decimals", list(box(Decimal128.parse("1.10"))))
                .append("blobs", list(box(new Binary(new byte[] { 1, 2 }))))
                .append("buffer", box(new Binary(new byte[] { 3 })))
                .append("dates", list(box(day))), GenericBsonEntity.class);
        assertEquals(MongoDBBaseTestFixtures.SAMPLE_OID_HEX, bsonEntity.getStrings().get(0).getValue());
        assertEquals("5", bsonEntity.getStrings().get(1).getValue());
        assertSame(id, bsonEntity.getIds().get(0).getValue());
        assertEquals(LocalDate.of(2024, 1, 2), bsonEntity.getDays().get(0).getValue());
        assertEquals(new BigDecimal("1.10"), bsonEntity.getDecimals().get(0).getValue());
        assertArrayEquals(new byte[] { 1, 2 }, bsonEntity.getBlobs().get(0).getValue());
        assertEquals(ByteBuffer.wrap(new byte[] { 3 }), bsonEntity.getBuffer().getValue());
        assertSame(day, bsonEntity.getDates().get(0).getValue());
    }

    @Test
    void fieldlessBoundTypeVariablesAndRebuiltBeanInfoRetainDeclaredTypes() {
        assertAll(() -> assertEquals(Long.valueOf(1L), MongoDBBase.toEntity(box(1), LongSetterBox.class).getValue()),
                () -> assertEquals(Long.valueOf(2L), MongoDBBase.toEntity(new Document("setterBox", box(2)), BoundEntity.class).getSetterBox().getValue()),
                () -> assertEquals(Long.valueOf(3L),
                        MongoDBBase.toEntity(new Document("setterBoxes", list(box(3))), BoundEntity.class).getSetterBoxes().get(0).getValue()),
                () -> {
                    final LongPage page = MongoDBBase.toEntity(
                            new Document("items", list(4)).append("byKey", new Document("k", 5)).append("computed", "read-only, skipped"), LongPage.class);
                    assertEquals(List.of(4L), page.getItems());
                    assertEquals(Map.of("k", 5L), page.getByKey());
                }, () -> assertEquals(List.of(6L),
                        MongoDBBase.toEntity(new Document("pages", list(new Document("items", list(6)))), BoundEntity.class).getPages().get(0).getItems()));

        final Document doc = new Document("box", new Document("items", List.of(1, 2)).append("value", 3));
        final ItemBox<Long> before = MongoDBBase.toEntity(doc, LongItemBoxHolder.class).getBox();
        final Object firstBeanInfo = ParserUtil.getBeanInfo(ItemBox.class);
        ParserUtil.refreshBeanPropInfo(ItemBox.class);
        final ItemBox<Long> after = MongoDBBase.toEntity(doc, LongItemBoxHolder.class).getBox();

        assertAll(() -> assertNotSame(firstBeanInfo, ParserUtil.getBeanInfo(ItemBox.class)),
                () -> assertEquals(List.of(Long.class, Long.class), elementClasses(before.getItems())),
                () -> assertEquals(List.of(Long.class, Long.class), elementClasses(after.getItems())), () -> assertEquals(List.of(1L, 2L), after.getItems()),
                () -> assertEquals(Long.class, after.getValue().getClass()));
    }

    // ---- Bounded generic beans (BoundedBeanFixtures) & partly wildcarded containers ----

    @Test
    void boundedBeansResolveOpenPositionsInDocumentsAndStoredJson() {
        final Document listDoc = new Document("value", List.of("12"));
        assertEquals(List.of(12L), MongoDBBase.toEntity(listDoc, BoundedBeanFixtures.BoundedList.class).value);
        for (final Object value : List.of(listDoc, "{\"value\":[\"12\"]}")) {
            assertEquals(List.of(12L), MongoDBBase.toEntity(new Document("raw", value), RawBoundedHolder.class).raw.value);
        }

        final BoundedBeanFixtures.Holder fromDoc = MongoDBBase.toEntity(new Document("box", new Document("key", List.of("11")).append("value", List.of("12"))),
                BoundedBeanFixtures.Holder.class);
        assertAll(() -> assertEquals(List.of(11L), fromDoc.box.key), () -> assertEquals(List.of(12L), fromDoc.box.value));

        final BoundedBeanFixtures.Holder fromJson = MongoDBBase.toEntity(new Document("box", "{\"key\":[\"11\"],\"value\":[\"12\"]}"),
                BoundedBeanFixtures.Holder.class);
        assertAll(() -> assertEquals(List.of(11L), fromJson.box.key), () -> assertEquals(List.of(12L), fromJson.box.value));

        final BoundedBeanFixtures.Root innerDoc = MongoDBBase.toEntity(new Document("inner", new Document("child", new Document("zipCodeSaved", "02134"))),
                BoundedBeanFixtures.Root.class);
        assertEquals("02134", assertInstanceOf(BoundedBeanFixtures.Address.class, innerDoc.inner.child).zip);

        final BoundedBeanFixtures.Root innerJson = MongoDBBase.toEntity(new Document("inner", "{\"child\":{\"zipCodeSaved\":\"02134\"}}"),
                BoundedBeanFixtures.Root.class);
        assertEquals("02134", assertInstanceOf(BoundedBeanFixtures.Address.class, innerJson.inner.child).zip);

        final PairBean partial = MongoDBBase.toEntity(new Document("partial", new Document("a", List.of("7"))), PairBean.class);
        final List<?> values = partial.getPartial().get("a");
        assertAll(() -> assertEquals(1, values.size()), () -> assertInstanceOf(Number.class, values.get(0)),
                () -> assertEquals(7, ((Number) values.get(0)).intValue()));
    }

    // ---- Enclosing generic types ----

    @Test
    void enclosingGenericTypesPreserveElementBindingsAcrossJsonArraysWrappersAndRecursion() {
        final List<BigDecimal> expected = List.of(AMOUNT);
        final String numbers = "[" + AMOUNT + "]";

        assertEquals(List.of(expected), MongoDBBase.toEntity(new Document("groups", numbers), Receipt.class).groups());
        final String text = "[{amounts:" + AMOUNT + ",wrapped:" + AMOUNT + ",catalog:{net:" + AMOUNT + "}}]";
        final var ledgerRow = MongoDBBase.toEntity(new Document("rows", text), Ledger.class).rows().getFirst();
        assertEquals(expected, ledgerRow.amounts());
        assertEquals(Optional.of(expected), ledgerRow.wrapped());
        assertEquals(Map.of("net", expected), ledgerRow.catalog());

        final var single = MongoDBBase.toEntity(new Document("amounts", numbers).append("totals", "[{net:" + AMOUNT + "}]"), SingleValues.class);
        assertEquals(List.of(expected), single.amounts);
        assertEquals(List.of(List.of(Map.of("net", AMOUNT))), single.totals);

        for (final Object input : List.of(numbers, "[[" + numbers + "]]", List.of(List.of(List.of(AMOUNT.toString()))))) {
            assertEquals(List.of(List.of(List.of(AMOUNT))), MongoDBBase.toEntity(new Document("rows", input), SingleValues.class).rows);
        }

        final byte[] source = { 1, 2 };
        final var binarySingle = MongoDBBase
                .toEntity(new Document("bytes", source).append("wrapped", source).append("groups", source).append("buffers", source), SingleValues.class);
        assertEquals(1, binarySingle.bytes.size());
        assertArrayEquals(source, binarySingle.bytes.getFirst());
        assertEquals(1, binarySingle.groups.size());
        assertEquals(1, binarySingle.groups.getFirst().size());
        assertArrayEquals(source, binarySingle.groups.getFirst().getFirst());
        assertEquals(Optional.of(List.of(ByteBuffer.wrap(source))), binarySingle.wrapped);
        assertEquals(List.of(List.of(ByteBuffer.wrap(source))), binarySingle.buffers);

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("children", 3), SingleValues.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("children", "[[3]]"), SingleValues.class));
        for (final Object input : List.of("[[]]", List.of(List.of()))) {
            final var children = MongoDBBase.toEntity(new Document("children", input), SingleValues.class).children;
            assertEquals(List.of(List.of()), children);
            assertInstanceOf(Group.Items.class, children.getFirst());
        }
        assertEquals(List.of(List.of(3L)), MongoDBBase.toEntity(new Document("counts", 3), SingleValues.class).counts);
    }

    @Test
    void enclosingGenericTypesKeepTextAndBsonParityKeysAndDottedGenericBindings() {
        final String array = "[" + AMOUNT + "]";
        final String object = "{\"net\":" + AMOUNT + "}";
        for (final Document input : List.of(new Document("amounts", array).append("prices", object).append("times", "[0,1]"),
                new Document("amounts", List.of(AMOUNT)).append("prices", new Document("net", AMOUNT)).append("times", List.of(0, 1)))) {
            final Invoice invoice = MongoDBBase.toEntity(input, Invoice.class);
            assertEquals(List.of(AMOUNT), invoice.amounts);
            assertEquals(Map.of("net", AMOUNT), invoice.prices);
            assertEquals(List.of(Instant.EPOCH, Instant.ofEpochMilli(1)), invoice.times);

            final Receipt receipt = MongoDBBase.toEntity(input, Receipt.class);
            assertEquals(invoice.amounts, receipt.amounts());
            assertEquals(invoice.prices, receipt.prices());
        }
        final Invoice empty = MongoDBBase.toEntity(new Document("amounts", "[]").append("codes", "[abc]"), Invoice.class);
        assertEquals(List.of(), empty.amounts);
        assertEquals(List.of("[abc]"), empty.codes);

        final Receipt nestedReceipt = MongoDBBase.toEntity(new Document("wrapped", array).append("groups", "[" + array + "]")
                .append("batches", "[" + array + "]")
                .append("catalog", "{net:" + array + "}")
                .append("byPrice", "{" + array + ":3}"), Receipt.class);
        final List<BigDecimal> amounts = List.of(AMOUNT);
        assertEquals(Optional.of(amounts), nestedReceipt.wrapped());
        assertEquals(List.of(amounts), nestedReceipt.groups());
        assertEquals(amounts, nestedReceipt.batches()[0]);
        assertEquals(Map.of("net", amounts), nestedReceipt.catalog());
        assertEquals(Map.of(amounts, 3), nestedReceipt.byPrice());

        final Ledger ledger = MongoDBBase
                .toEntity(new Document("rows", "[{amounts:" + array + ",prices:{net:" + AMOUNT + "}}]").append("invoice.amounts", array), Ledger.class);
        assertEquals(amounts, ledger.rows().getFirst().amounts());
        assertEquals(Map.of("net", AMOUNT), ledger.rows().getFirst().prices());
        assertEquals(amounts, ledger.invoice().amounts);

        final String pairText = "{1.0:" + AMOUNT + "," + AMOUNT + ":2}";
        final var expectedPairs = Map.of(new BigDecimal("1.0"), AMOUNT, AMOUNT, new BigDecimal("2"));
        assertEquals(expectedPairs, MongoDBBase.toEntity(new Document("pairs", pairText), Invoice.class).pairs);
        assertEquals(expectedPairs, MongoDBBase.toEntity(new Document("pairs", pairText), Receipt.class).pairs());
        final Document dupPair = new Document("pairs", "{01:2,1:3}");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(dupPair, Invoice.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(dupPair, Receipt.class));

        final String boxJson = "{item:" + array + ",many:[" + array + "],array:[" + array + "],maybe:" + array + "}";
        final Cart cart = MongoDBBase.toEntity(new Document("costs", boxJson).append("names", new Document("item", List.of(7)))
                .append("packet", new Document("item", List.of(AMOUNT.toString())))
                .append("numbers", new Document("item", List.of(3))), Cart.class);
        assertEquals(amounts, cart.costs.item);
        assertEquals(List.of(amounts), cart.costs.many);
        assertEquals(amounts, cart.costs.array[0]);
        assertEquals(Optional.of(amounts), cart.costs.maybe);
        assertEquals(List.of("7"), cart.names.item);
        assertEquals(amounts, cart.packet.item());
        assertEquals(List.of(3L), cart.numbers.item);

        final String pricesJson = "{net:" + AMOUNT + "}";
        final Cart subCart = MongoDBBase.toEntity(new Document("typed", new Document("values", List.of(1)).append("prices", pricesJson)).append("inherited",
                new Document("values", List.of(1)).append("prices", pricesJson)), Cart.class);
        assertEquals(List.of(BigDecimal.ONE), subCart.typed.values);
        assertEquals(List.of(BigDecimal.ONE), subCart.inherited.values);
        assertEquals(Map.of("net", AMOUNT), subCart.typed.prices);
        assertEquals(Map.of("net", AMOUNT), subCart.inherited.prices);

        final Cart direct = MongoDBBase.toEntity(new Document("costs.item", array).append("names.item", List.of(7))
                .append("inherited.values", array)
                .append("typed.values", array)
                .append("numbers.item", List.of(3)), Cart.class);
        final String orderJson = "[{costs:{item:" + array + "},names:{item:[7]},typed:{values:" + array + "},inherited:{values:" + array
                + "},numbers:{item:[3]}}]";
        final Cart nested = MongoDBBase.toEntity(new Document("carts", orderJson), Order.class).carts().getFirst();
        for (final Cart c : List.of(direct, nested)) {
            assertEquals(amounts, c.costs.item);
            assertEquals(List.of("7"), c.names.item);
            assertEquals(amounts, c.typed.values);
            assertEquals(amounts, c.inherited.values);
            assertEquals(List.of(3L), c.numbers.item);
        }

        final String ownedText = "{items:[" + AMOUNT + "],pairs:{1:" + AMOUNT + "}}";
        final var ownedRow = MongoDBBase.toEntity(new Document("prices", ownedText).append("ids.items", List.of(7)).append("inherited", ownedText),
                Owned.class);
        assertEquals(List.of(7L), ownedRow.ids.items);
        for (final var p : List.of(ownedRow.prices, ownedRow.inherited)) {
            assertEquals(amounts, p.items);
            assertEquals(Map.of(BigDecimal.ONE, AMOUNT), p.pairs);
        }
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("inherited.pairs", new Document("01", 1).append("1", 2)), Owned.class));

        final List<BigDecimal> scaled = List.of(new BigDecimal("1.00"));
        for (final Object input : List.of("1.00", List.of("1.00"))) {
            assertEquals(scaled, MongoDBBase.toEntity(new Document("prices", input), Measurements.class).prices);
            assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("quantities", input), Measurements.class));
            final var rec = MongoDBBase.toEntity(new Document("direct", input).append("groups", input), DecimalValues.class);
            assertEquals(scaled, rec.direct());
            assertEquals(1, rec.groups().length);
            assertEquals(scaled, rec.groups()[0]);
        }

        final var openRow = MongoDBBase.toEntity(new Document("open", new Document("7", "8")).append("counts", "{\"7\":\"8\"}"), Measurements.class);
        assertEquals(Map.of(7, 8), openRow.open);
        assertEquals(Map.of(7L, 8L), openRow.counts);
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.toEntity(new Document("open", new Document("01", 1).append("1", 2)), Measurements.class));

        final String parcelItem = "{item:" + array + "}";
        final DecimalParcel parcel = MongoDBBase.toEntity(new Document("bills.item", array).append("rows.item", List.of(AMOUNT.toString()))
                .append("wrapped", parcelItem)
                .append("index", "{a:" + parcelItem + "}"), DecimalParcel.class);
        assertEquals(amounts, parcel.cost.item);
        assertEquals(amounts, parcel.rows.getFirst().item);
        assertEquals(amounts, parcel.wrapped.orElseThrow().item);
        assertEquals(amounts, parcel.index.get("a").item);

        final Invoice wrappedSingle = MongoDBBase.toEntity(new Document("ranges", 3).append("ids", 4), Invoice.class);
        assertInstanceOf(Group.Items.class, wrappedSingle.ranges[0]);
        assertEquals(List.of(3L), wrappedSingle.ranges[0]);
        assertEquals(List.of(List.of(4L)), wrappedSingle.ids);
    }

    // ---- Generic Optional / Nullable / Holder wrappers & Iterable parity ----

    @Test
    void embeddedGenericBoxesOfOptionalNullableAndHolderConvertDeclaredTypeArguments() {
        assertOptionalOfLong(5, readGeneric("optional", new Document("value", 5)).getOptional().getValue());
        assertOptionalOfLong(5,
                MongoDBBase.toEntity(new Document("optionalBox", new Document("value", 5)), OptionalBoxHolder.class).getOptionalBox().getValue());

        final Object nullable = readGeneric("nullable", new Document("value", 5)).getNullable().getValue();
        final Object abacusOpt = readGeneric("abacusOptional", new Document("value", 5)).getAbacusOptional().getValue();
        assertAll(() -> assertEquals(u.Nullable.of(5L), nullable), () -> assertInstanceOf(Long.class, ((u.Nullable<?>) nullable).get()),
                () -> assertEquals(u.Optional.of(5L), abacusOpt), () -> assertInstanceOf(Long.class, ((u.Optional<?>) abacusOpt).get()));

        final Object optList = readGeneric("optionalList", new Document("value", List.of(1, 2))).getOptionalList().getValue();
        final Object optChild = readGeneric("optionalChild", new Document("value", new Document("data", new Binary(new byte[] { 1, 2 })))).getOptionalChild()
                .getValue();
        assertAll(() -> assertEquals(Optional.of(List.of(1L, 2L)), optList),
                () -> assertInstanceOf(Long.class, ((List<?>) ((Optional<?>) optList).orElseThrow()).get(0)),
                () -> assertArrayEquals(new byte[] { 1, 2 }, ((BinaryChild) ((Optional<?>) optChild).orElseThrow()).getData()));

        assertOptionalOfLong(5, readGeneric("boxOfBox", new Document("value", new Document("value", 5))).getBoxOfBox().getValue().getValue());
        final List<Box<Optional<Long>>> boxes = readGeneric("boxes", List.of(new Document("value", 5), new Document("value", 6))).getBoxes();
        assertAll(() -> assertOptionalOfLong(5, boxes.get(0).getValue()), () -> assertOptionalOfLong(6, boxes.get(1).getValue()));

        final OptionalRecord rec = MongoDBBase.toEntity(new Document("count", 4).append("box", new Document("value", 5)), OptionalRecord.class);
        assertAll(() -> assertOptionalOfLong(4, rec.count()), () -> assertOptionalOfLong(5, rec.box().getValue()));

        final Object listVal = readGeneric("list", new Document("value", List.of(1, 2))).getList().getValue();
        final Object mapVal = readGeneric("map", new Document("value", new Document("a", 1))).getMap().getValue();
        assertAll(() -> assertEquals(OptionalLong.of(5), readGeneric("optionalLong", new Document("value", 5)).getOptionalLong().getValue()),
                () -> assertEquals(List.of(1L, 2L), listVal), () -> assertInstanceOf(Long.class, ((List<?>) listVal).get(0)),
                () -> assertEquals(Map.of("a", 1L), mapVal), () -> assertInstanceOf(Long.class, ((Map<?, ?>) mapVal).get("a")),
                () -> assertOptionalOfLong(5, readGeneric("optional.value", 5).getOptional().getValue()));

        final Document nullValue = new Document();
        nullValue.put("value", null);
        assertAll(() -> assertNull(readGeneric("optional", nullValue).getOptional().getValue()), () -> assertNull(readGeneric("optional", null).getOptional()),
                () -> assertNull(MongoDBBase.toEntity(new Document(), GenericHolder.class).getOptional()));

        inLosAngeles(() -> {
            final Date date = new Date(MILLIS);
            final Dataset dataset = MongoDBBase.extractData(List.of(new Document("day", date)), OptionalContainers.class);
            assertAll(
                    () -> assertEquals(Optional.of(LocalDate.of(2023, 11, 14)),
                            MongoDBBase.toEntity(new Document("day", date), OptionalContainers.class).getDay()),
                    () -> assertEquals(Optional.of(LocalDate.of(2023, 11, 14)), dataset.getColumn("day").get(0)));
        });

        final List<Object> counts = new ArrayList<>(Arrays.asList(1, null));
        final Document byName = new Document("a", 2);
        byName.put("b", null);
        final List<Optional<Long>> listOpts = MongoDBBase.toEntity(new Document("counts", counts), OptionalContainers.class).getCounts();
        final Map<String, Optional<Long>> mapOpts = MongoDBBase.toEntity(new Document("countByName", byName), OptionalContainers.class).getCountByName();
        assertAll(() -> assertEquals(2, listOpts.size()), () -> assertOptionalOfLong(1, listOpts.get(0)), () -> assertNull(listOpts.get(1)),
                () -> assertEquals(2, mapOpts.size()), () -> assertOptionalOfLong(2, mapOpts.get("a")), () -> assertTrue(mapOpts.containsKey("b")),
                () -> assertNull(mapOpts.get("b")));

        final Object nestedWrapper = MongoDBBase.toEntity(new Document("nullableOptional", new Document("value", 5)), OptionalContainers.class)
                .getNullableOptional()
                .getValue();
        assertInstanceOf(u.Nullable.class, nestedWrapper);
        assertOptionalOfLong(5, ((u.Nullable<?>) nestedWrapper).get());

        final Object optBytes = MongoDBBase
                .toEntity(new Document("optionalBytes", new Document("value", new Binary(new byte[] { 1, 2 }))), OptionalContainers.class)
                .getOptionalBytes()
                .getValue();
        assertInstanceOf(Optional.class, optBytes);
        assertArrayEquals(new byte[] { 1, 2 }, (byte[]) ((Optional<?>) optBytes).orElseThrow());

        assertAll(() -> assertThrows(NumberFormatException.class, () -> readGeneric("optional", new Document("value", "abc"))),
                () -> assertThrows(NumberFormatException.class,
                        () -> MongoDBBase.toEntity(new Document("longBox", new Document("value", "abc")), OptionalContainers.class)));
    }

    @Test
    void holderParityRecursiveWrappersEnclosingInnerSingleValuesAndIterableParity() {
        final IllegalArgumentException optRec = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", 5), RecBean.class));
        assertAll(() -> assertTrue(optRec.getMessage().contains("without end"), optRec.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", List.of(5)), RecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("recs", List.of(5)), RecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("maybe", 5), RecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, OptRec.class)),
                () -> assertEquals(1, MongoDBBase.toEntity(new Document("rec", List.of(List.of())), RecBean.class).getRec().size()),
                () -> assertInstanceOf(OptRec.class, MongoDBBase.toEntity(new Document("rec", List.of(List.of())), RecBean.class).getRec().get(0).get()));

        final IllegalArgumentException holderRec = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, HRecList.class));
        assertAll(() -> assertTrue(holderRec.getMessage().contains("without end"), holderRec.getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.readRow(new Document("v", 5), HRecList.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", 5), HRecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", List.of(5)), HRecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("rec", 5), HRecRecord.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("mutual", 5), HRecBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.convertBsonValue(5, HMutualA.class)),
                () -> assertInstanceOf(HRecList.class,
                        ((Holder<?>) MongoDBBase.toEntity(new Document("rec", List.of(List.of())), HRecBean.class).getRec().get(0)).value()));

        inLosAngeles(() -> {
            final RowsBean rowsBean = MongoDBBase.toEntity(new Document("longs", 5).append("days", new Date(XML_MILLIS)).append("nested", 5).append("maybe", 5),
                    RowsBean.class);
            assertAll(() -> assertEquals(List.of(5L), new ArrayList<>(rowsBean.getLongs())), () -> assertInstanceOf(Enclosing.Rows.class, rowsBean.getLongs()),
                    () -> assertEquals(List.of(LocalDate.of(1971, 1, 1)), new ArrayList<>(rowsBean.getDays())),
                    () -> assertEquals(List.of(List.of(5L)), List.of(new ArrayList<>(rowsBean.getNested().get(0)))),
                    () -> assertEquals(List.of(5L), new ArrayList<>(rowsBean.getMaybe().orElseThrow())),
                    () -> assertEquals(List.of(5L), new ArrayList<>(MongoDBBase.toEntity(new Document("longs", List.of(5)), RowsBean.class).getLongs())),
                    () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("longs", "x"), RowsBean.class)));

            final String[][] twins = { { "holderLongs", "optionalLongs" }, { "holderLongsList", "optionalLongsList" },
                    { "holderListOfLongs", "optionalListOfLongs" }, { "holderRows", "optionalRows" }, { "holderDays", "optionalDays" } };
            for (final Object stored : new Object[] { 5, "x", List.of(5), new Date(XML_MILLIS), 7L, List.of(7L) }) {
                for (final String[] twin : twins) {
                    assertEquals(twinOutcome(twin[1], stored), twinOutcome(twin[0], stored), twin[0] + " <- " + stored);
                }
            }
            assertAll(() -> assertEquals("wrapped([Long:5,])", twinOutcome("holderLongs", 5)),
                    () -> assertEquals(NumberFormatException.class.getName(), twinOutcome("holderLongs", "x")),
                    () -> assertEquals("wrapped([Long:5,])", twinOutcome("holderRows", 5)),
                    () -> assertEquals("[wrapped(LocalDate:1971-01-01),]", twinOutcome("holderDays", new Date(XML_MILLIS))),
                    () -> assertEquals("[wrapped(LocalDate:1970-01-01),]", twinOutcome("holderDays", 7L)));
        });

        assertAll(() -> assertNull(MongoDBBase.toEntity(new Document("beans", ""), CellBean.class).getBeans()),
                () -> assertNull(MongoDBBase.toEntity(new Document("cells", ""), CellBean.class).getCells()));

        assertAll(() -> assertEquals(List.of(1L, 2L), MongoDBBase.toEntity(new Document("longs", List.of(1, 2)), IterableBean.class).getLongs()),
                () -> assertEquals(List.of(3L), MongoDBBase.toEntity(new Document("longs", List.of("3")), IterableBean.class).getLongs()),
                () -> assertEquals(List.of(5L), MongoDBBase.toEntity(new Document("longs", 5), IterableBean.class).getLongs()));

        final List<Object> values = Arrays.asList(5, 2.5, true, "5", "x", "", " ", "[1, 2]", "+01:00", new Date(86400000L), List.of(1, 2), List.of("1", "a"),
                List.of(new Document("d", new Date(0))), new Document("d", new Date(0)), new Document(), List.of(), new Object[] { 1, "2" },
                new String[] { "a" }, new ObjectId("65530f000000000000000001"), List.of(List.of(1), List.of(2, 3)));
        for (final String property : List.of("longs", "strs", "inners", "objects", "nested", "maybe")) {
            for (final Object value : values) {
                final String asList = readOutcome(() -> getProperty(MongoDBBase.toEntity(new Document(property, value), ListBean.class), property));
                final String asIterable = readOutcome(() -> getProperty(MongoDBBase.toEntity(new Document(property, value), IterableBean.class), property));
                assertEquals(asList, asIterable, property + " <- " + (value instanceof final Object[] a ? Arrays.toString(a) : value));
            }
        }

        final OwnerIterableBean ownerIter = MongoDBBase
                .toEntity(new Document("iterableRows", List.of(List.of(1, 2))).append("listRows", List.of(List.of(1, 2))), OwnerIterableBean.class);
        final List<?> iterableRows = (List<?>) ownerIter.getIterableRows();
        final Class<?> listFailure = assertThrows(RuntimeException.class,
                () -> MongoDBBase.toEntity(new Document("listRows", List.of(List.of("x"))), OwnerIterableBean.class)).getClass();
        assertAll(() -> assertEquals(ownerIter.getListRows().get(0).getClass(), iterableRows.get(0).getClass()),
                () -> assertEquals(List.of(1L, 2L), ownerIter.getListRows().get(0)), () -> assertEquals(List.of(1L, 2L), iterableRows.get(0)),
                () -> assertEquals(listFailure, assertThrows(RuntimeException.class,
                        () -> MongoDBBase.toEntity(new Document("iterableRows", List.of(List.of("x"))), OwnerIterableBean.class)).getClass()));
    }

    // ---- Pair, Triple, Tuple, Range, Map.Entry & Multiset ----

    @Test
    void thePartsOfAPairReceiveTheirDeclaredTypesInEveryPosition() {
        for (final Object right : List.of(7, 7L, 7.0, "7", "007")) {
            final List<Object> stored = List.of("x", right);
            final Pair<String, Long> expected = Pair.of("x", 7L);
            final PartsBean bean = MongoDBBase.toEntity(new Document("pair", stored).append("pairs", List.of(stored))
                    .append("array", List.of(stored))
                    .append("byName", new Document("a", stored))
                    .append("maybe", stored)
                    .append("box", new Document("value", stored)), PartsBean.class);
            final PartsRecord record = MongoDBBase.toEntity(new Document("pair", stored), PartsRecord.class);
            final BuiltParts built = MongoDBBase.toEntity(new Document("pair", stored), BuiltParts.class);

            assertAll("right part " + right, () -> assertEquals(expected, bean.getPair()), () -> assertEquals(List.of(expected), bean.getPairs()),
                    () -> assertArrayEquals(new Pair[] { expected }, bean.getArray()), () -> assertEquals(Map.of("a", expected), bean.getByName()),
                    () -> assertEquals(Optional.of(expected), bean.getMaybe()), () -> assertEquals(expected, bean.getBox().getValue()),
                    () -> assertEquals(expected, record.pair()), () -> assertEquals(expected, built.getPair()));
        }

        final PartsRecord written = MongoDBBase.toEntity(new Document("pair", "[\"x\", 7]"), PartsRecord.class);
        final PartsRecord exact = MongoDBBase.toEntity(new Document("pair", List.of(Decimal128.parse("0.10"), 1)), PartsRecord.class);

        assertAll(() -> assertEquals(Pair.of("x", 7L), written.pair()), () -> assertEquals(Pair.of("0.10", 1L), exact.pair()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("pair", List.of("a", "b")), PartsRecord.class)));
    }

    @Test
    void datesAndBeansInPartsAreReadAsPropertiesInEveryTimeZone() {
        final TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            final LocalDate day = LocalDate.of(1970, 1, 1);
            final LocalDate next = LocalDate.of(1970, 1, 2);
            final Date date = new Date(0);
            final Pair<String, LocalDate> pair = Pair.of("x", day);
            final List<Object> stored = List.of("x", date);
            final Document source = new Document("pair", stored).append("triple", List.of(date, 0L, new Date(86_400_000)))
                    .append("tuple", List.of("x", date, 3))
                    .append("range", List.of(date, new Date(86_400_000)))
                    .append("entry", new Document("k", date))
                    .append("fixedEntry", new Document("k", date))
                    .append("listMultimap", new Document("a", List.of(date, date)))
                    .append("setMultimap", new Document("a", List.of(date, date)))
                    .append("child", List.of("x", new Document("_id", 5).append("day", date)))
                    .append("pairs", List.of(stored))
                    .append("byName", new Document("a", stored))
                    .append("maybe", stored);
            final DatePartsBean bean = MongoDBBase.toEntity(source, DatePartsBean.class);
            final DatePartsRecord record = MongoDBBase.toEntity(source, DatePartsRecord.class);
            final BsonArray nativePair = new BsonArray(List.of(new BsonString("x"), new BsonDateTime(0)));

            assertAll(() -> assertEquals(pair, bean.getPair()), () -> assertEquals(Triple.of(day, day, next), bean.getTriple()),
                    () -> assertEquals(Tuple.of("x", day, 3L), bean.getTuple()), () -> assertEquals(Range.closed(day, next), bean.getRange()),
                    () -> assertEquals(Map.entry("k", day), bean.getEntry()), () -> assertEquals(Map.entry("k", day), bean.getFixedEntry()),
                    () -> assertEquals(List.of(day, day), bean.getListMultimap().get("a")), () -> assertEquals(Set.of(day), bean.getSetMultimap().get("a")),
                    () -> assertEquals(5L, bean.getChild().right().getId()), () -> assertEquals(day, bean.getChild().right().getDay()),
                    () -> assertEquals(List.of(pair), bean.getPairs()), () -> assertEquals(Map.of("a", pair), bean.getByName()),
                    () -> assertEquals(Optional.of(pair), bean.getMaybe()),
                    () -> assertEquals(pair, MongoDBBase.toEntity(new Document("pair", nativePair), DatePartsBean.class).getPair()));

            // A single value is the one element of its key, beside an array too.
            final Document mixed = new Document("a", date).append("b", List.of(date, new Date(86_400_000)))
                    .append("missing", null)
                    .append("array", new Date[] { date, new Date(86_400_000), date })
                    .append("epochs", new long[] { 0, 86_400_000 })
                    .append("nullable", new Date[] { date, null });
            final DatePartsBean single = MongoDBBase.toEntity(new Document("listMultimap", mixed).append("setMultimap", mixed), DatePartsBean.class);
            assertAll(() -> assertEquals(List.of(day), single.getListMultimap().get("a")),
                    () -> assertEquals(List.of(day, next), single.getListMultimap().get("b")), () -> assertNull(single.getListMultimap().get("missing")),
                    () -> assertNull(single.getSetMultimap().get("missing")),
                    () -> assertEquals(List.of(day, next, day), single.getListMultimap().get("array")),
                    () -> assertEquals(Set.of(day, next), single.getSetMultimap().get("array")),
                    () -> assertEquals(List.of(day, next), single.getListMultimap().get("epochs")),
                    () -> assertEquals(Arrays.asList(day, null), single.getListMultimap().get("nullable")),
                    () -> assertEquals(List.of(day), MongoDBBase.toEntity(new Document("listMultimap", mixed), DatePartsRecord.class).listMultimap().get("a")),
                    () -> assertEquals(Set.of(day), single.getSetMultimap().get("a")));
            assertAll(() -> assertEquals(pair, record.pair()), () -> assertEquals(Range.closed(day, next), record.range()),
                    () -> assertEquals(Map.entry("k", day), record.entry()), () -> assertEquals(List.of(day, day), record.listMultimap().get("a")),
                    () -> assertEquals(day, record.child().right().getDay()), () -> assertEquals(List.of(pair), record.pairs()));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void multimapsKeepDistinctDecimalIdentitiesAndRejectConvertedKeyCollisions() {
        final Document values = new Document("1", List.of("1.0", "1.00", "1.0"));
        final NumericMultimaps result = MongoDBBase.toEntity(new Document("sets", values).append("lists", values), NumericMultimaps.class);
        assertEquals(Set.of(1d, new BigDecimal("1.00")), result.sets().get(1));
        assertEquals(3, result.lists().get(1).size());

        // The first field must reserve its key even when it adds no entries to the multimap.
        for (final Object first : Arrays.asList(null, List.of(), List.of("1"))) {
            final Document collision = new Document("1", first).append("01", List.of("2"));
            for (final String field : List.of("sets", "lists")) {
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document(field, collision), NumericMultimaps.class));
            }
        }
    }

    @Test
    void hashedPartsRejectCyclicMembersAndAcceptSharedBranches() {
        final List<Object> cyclic = new ArrayList<>();
        cyclic.add(cyclic);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("counts", List.of(cyclic)), HashedParts.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("sets", new Document("k", List.of(cyclic))), HashedParts.class));

        final List<?> child = List.of(1);
        final List<?> member = List.of(child, child);
        final List<?> repeated = List.of(member, member);
        final HashedParts parts = MongoDBBase.toEntity(new Document("counts", repeated).append("sets", new Document("k", repeated)), HashedParts.class);
        assertEquals(Multiset.of(member, member), parts.counts());
        assertEquals(Set.of(member), parts.sets().get("k"));
    }

    @Test
    void aNullPartStaysNullAndPartsThatDoNotFitAreRejected() {
        final PartsBean bean = MongoDBBase.toEntity(new Document("pair", Arrays.asList("x", null)), PartsBean.class);

        assertAll(() -> assertEquals(Pair.of("x", null), bean.getPair()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("pair", List.of("a", "b")), PartsBean.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("range", List.of("a", "b")), PartsRecord.class)));
    }

    @Test
    void thePartsOfTriplesTuplesRangesEntriesAndMultisetsReceiveTheirDeclaredTypes() {
        final PartsRecord parts = MongoDBBase.toEntity(new Document("triple", List.of("a", 1, 2.0)).append("tuple", List.of("3", 4))
                .append("range", List.of(1.0, 2.0))
                .append("entry", new Document("k", 5))
                .append("counts", new Document("1", 2)), PartsRecord.class);

        assertAll(() -> assertEquals(Triple.of("a", 1L, 2), parts.triple()), () -> assertEquals(Tuple.of(3L, "4"), parts.tuple()),
                () -> assertEquals(Integer.valueOf(1), parts.range().lowerEndpoint()), () -> assertEquals(Integer.valueOf(2), parts.range().upperEndpoint()),
                () -> assertEquals(Map.entry("k", 5L), parts.entry()), () -> assertEquals(Multiset.of(1L, 1L), parts.counts()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.toEntity(new Document("counts", new BsonString("007")), PartsRecord.class)));
    }

    @Test
    void tuplesOfEverySizeReceiveTheirDeclaredTypes() {
        final Tuples tuples = MongoDBBase.toEntity(new Document("t1", List.of(1)).append("t4", List.of(1, 2, 3, 4))
                .append("t5", List.of(1, 2, 3, 4, 5))
                .append("t6", List.of(1, 2, 3, 4, 5, 6))
                .append("t7", List.of(1, 2, 3, 4, 5, 6, 7))
                .append("t8", List.of(1, 2, 3, 4, 5, 6, 7, 8))
                .append("t9", List.of(1, 2, 3, 4, 5, 6, 7, 8, 9)), Tuples.class);

        assertAll(() -> assertEquals(Tuple.of(1L), tuples.t1()), () -> assertEquals(Tuple.of(1L, "2", 3L, "4"), tuples.t4()),
                () -> assertEquals(Tuple.of(1L, "2", 3L, "4", 5L), tuples.t5()), () -> assertEquals(Tuple.of(1L, "2", 3L, "4", 5L, "6"), tuples.t6()),
                () -> assertEquals(Tuple.of(1L, "2", 3L, "4", 5L, "6", 7L), tuples.t7()),
                () -> assertEquals(Tuple.of(1L, "2", 3L, "4", 5L, "6", 7L, "8"), tuples.t8()),
                () -> assertEquals(Tuple.of(1L, "2", 3L, "4", 5L, "6", 7L, "8", 9L), tuples.t9()));
    }

    @Test
    void anEmptyElementOfASortedComponentIsRejectedAsAConversionFailure() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("values", Arrays.asList((Object) null)), SortedRecord.class));
    }

    @Test
    void aNativeDocumentStoredForAListOfMapsIsAnOrdinaryMap() {
        final MapListBean bean = MongoDBBase.toEntity(new Document("maps", new BsonDocument("a", new BsonString("x"))), MapListBean.class);
        final Map<String, Object> only = bean.getMaps().get(0);
        only.put("b", 1);
        assertEquals(Set.of("a", "b"), only.keySet());
    }

    @Test
    void partsOfTheWrongNumberOrOrderAreRejected() {
        for (final Document source : List.of(new Document("pair", List.of("a")), new Document("range", List.of(5, 1)),
                new Document("entry", new Document("a", 1).append("b", 2)))) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(source, PartsRecord.class), source.toString());
        }
    }

    @Test
    void byteArraysAndInstancesOfADeclaredPairAreNotConvertedByTheirType() {
        final Pair<Object, Object> held = Pair.of(1, 2);
        final Binary binary = new Binary(new byte[] { 1, 2 });
        final BlobsRecord blobs = MongoDBBase.toEntity(new Document("data", binary).append("list", List.of(binary)), BlobsRecord.class);

        assertAll(() -> assertSame(held, MongoDBBase.toEntity(new Document("pair", held), PartsRecord.class).pair()),
                () -> assertArrayEquals(new byte[] { 1, 2 }, blobs.data()), () -> assertArrayEquals(new byte[] { 1, 2 }, blobs.list().getFirst()));
    }

    // ---- Helpers & Fixtures ----

    private static Document box(final Object value) {
        return new Document("value", value);
    }

    private static List<Object> list(final Object... values) {
        return new ArrayList<>(Arrays.asList(values));
    }

    private static List<Class<?>> elementClasses(final Iterable<?> values) {
        final List<Class<?>> classes = new ArrayList<>();
        for (final Object value : values) {
            classes.add(value == null ? null : value.getClass());
        }
        return classes;
    }

    private static void assertOptionalOfLong(final long expected, final Object actual) {
        assertInstanceOf(Optional.class, actual);
        final Object value = ((Optional<?>) actual).orElseThrow();
        assertInstanceOf(Long.class, value);
        assertEquals(expected, value);
    }

    private static GenericHolder readGeneric(final String key, final Object value) {
        return MongoDBBase.toEntity(new Document(key, value), GenericHolder.class);
    }

    private static void inLosAngeles(final Runnable body) {
        final TimeZone saved = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            body.run();
        } finally {
            TimeZone.setDefault(saved);
        }
    }

    private static String twinOutcome(final String name, final Object value) {
        try {
            final Object read = WrapperTwinBean.class.getMethod("get" + Character.toUpperCase(name.charAt(0)) + name.substring(1))
                    .invoke(MongoDBBase.toEntity(new Document(name, value), WrapperTwinBean.class));
            return describeWrapped(read);
        } catch (final java.lang.reflect.InvocationTargetException e) {
            return e.getCause().getClass().getName();
        } catch (final RuntimeException e) {
            return e.getClass().getName();
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static String describeWrapped(final Object value) {
        if (value instanceof final Holder<?> holder) {
            return "wrapped(" + describeWrapped(holder.value()) + ")";
        } else if (value instanceof final Optional<?> optional) {
            return "wrapped(" + describeWrapped(optional.orElse(null)) + ")";
        } else if (value instanceof final Collection<?> collection) {
            final StringBuilder sb = new StringBuilder("[");
            for (final Object element : collection) {
                sb.append(describeWrapped(element)).append(',');
            }
            return sb.append(']').toString();
        }
        return value == null ? "null" : value.getClass().getSimpleName() + ":" + value;
    }

    private static Object getProperty(final Object bean, final String property) throws Exception {
        return bean.getClass().getMethod("get" + Character.toUpperCase(property.charAt(0)) + property.substring(1)).invoke(bean);
    }

    private static String readOutcome(final Callable<Object> call) {
        try {
            return describeIterable(call.call());
        } catch (final Exception e) {
            return "THROWS " + (e instanceof java.lang.reflect.InvocationTargetException ? e.getCause() : e).getClass().getName();
        }
    }

    private static String describeIterable(final Object value) {
        if (value == null) {
            return "null";
        } else if (value instanceof final Optional<?> optional) {
            return "Optional(" + (optional.isPresent() ? describeIterable(optional.get()) : "") + ")";
        } else if (value instanceof final Iterable<?> iterable) {
            final StringBuilder sb = new StringBuilder("[");
            for (final Object element : iterable) {
                sb.append(describeIterable(element)).append(',');
            }
            return sb.append(']').toString();
        }
        return value.getClass().getSimpleName() + ':' + (value instanceof final InnerD inner ? inner.getD() : value);
    }

    private static <T> Owner<T> owner() {
        return new Owner<>();
    }

    public static class ChildEntity {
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

    public static class Box<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class LongBox extends Box<Long> {
    }

    public static class OptionalLongBox extends Box<Optional<Long>> {
    }

    public static class ItemBox<T> {
        private List<T> items;
        private T value;

        public List<T> getItems() {
            return items;
        }

        public void setItems(final List<T> items) {
            this.items = items;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class LongItemBoxHolder {
        private ItemBox<Long> box;

        public ItemBox<Long> getBox() {
            return box;
        }

        public void setBox(final ItemBox<Long> box) {
            this.box = box;
        }
    }

    public static class KeyValPair<K, V> {
        private K key;
        private V val;

        public K getKey() {
            return key;
        }

        public void setKey(final K key) {
            this.key = key;
        }

        public V getVal() {
            return val;
        }

        public void setVal(final V val) {
            this.val = val;
        }
    }

    public static class Page<T> {
        private List<T> items;
        private Map<String, T> byKey;
        private String name;

        public List<T> getItems() {
            return items;
        }

        public void setItems(final List<T> items) {
            this.items = items;
        }

        public Map<String, T> getByKey() {
            return byKey;
        }

        public void setByKey(final Map<String, T> byKey) {
            this.byKey = byKey;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public T getComputed() {
            return null;
        }
    }

    @Data
    public static class PartsBean {
        private Pair<String, Long> pair;
        private List<Pair<String, Long>> pairs;
        private Pair<String, Long>[] array;
        private Map<String, Pair<String, Long>> byName;
        private Optional<Pair<String, Long>> maybe;
        private Box<Pair<String, Long>> box;
    }

    @Data
    public static class DatePartsBean {
        private Pair<String, LocalDate> pair;
        private Triple<LocalDate, LocalDate, LocalDate> triple;
        private Tuple.Tuple3<String, LocalDate, Long> tuple;
        private Range<LocalDate> range;
        private Map.Entry<String, LocalDate> entry;
        private AbstractMap.SimpleImmutableEntry<String, LocalDate> fixedEntry;
        private ListMultimap<String, LocalDate> listMultimap;
        private SetMultimap<String, LocalDate> setMultimap;
        private Pair<String, DatedPart> child;
        private List<Pair<String, LocalDate>> pairs;
        private Map<String, Pair<String, LocalDate>> byName;
        private Optional<Pair<String, LocalDate>> maybe;
    }

    @Data
    public static class DatedPart {
        private long id;
        private LocalDate day;
    }

    public record DatePartsRecord(Pair<String, LocalDate> pair, Range<LocalDate> range, Map.Entry<String, LocalDate> entry,
            ListMultimap<String, LocalDate> listMultimap, Pair<String, DatedPart> child, List<Pair<String, LocalDate>> pairs) {
    }

    public record NumericMultimaps(ListMultimap<Integer, Number> lists, SetMultimap<Integer, Number> sets) {
    }

    public record HashedParts(Multiset<Object> counts, SetMultimap<String, Object> sets) {
    }

    public record Tuples(Tuple.Tuple1<Long> t1, Tuple.Tuple4<Long, String, Long, String> t4, Tuple.Tuple5<Long, String, Long, String, Long> t5,
            Tuple.Tuple6<Long, String, Long, String, Long, String> t6, Tuple.Tuple7<Long, String, Long, String, Long, String, Long> t7,
            Tuple.Tuple8<Long, String, Long, String, Long, String, Long, String> t8,
            Tuple.Tuple9<Long, String, Long, String, Long, String, Long, String, Long> t9) {
    }

    public record SortedRecord(java.util.SortedSet<Long> values) {
    }

    @Data
    public static class MapListBean {
        private List<Map<String, Object>> maps;
    }

    public record PartsRecord(Pair<String, Long> pair, Triple<String, Long, Integer> triple, Tuple.Tuple2<Long, String> tuple, Range<Integer> range,
            Map.Entry<String, Long> entry, Multiset<Long> counts) {
    }

    public record BlobsRecord(byte[] data, List<byte[]> list) {
    }

    public static final class BuiltParts {
        private final Pair<String, Long> pair;

        private BuiltParts(final Pair<String, Long> pair) {
            this.pair = pair;
        }

        public Pair<String, Long> getPair() {
            return pair;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private Pair<String, Long> pair;

            public Builder pair(final Pair<String, Long> pair) {
                this.pair = pair;
                return this;
            }

            public BuiltParts build() {
                return new BuiltParts(pair);
            }
        }
    }

    public record BoxRecord<T>(String name, T value) {
    }

    @Data
    @SuppressWarnings("rawtypes")
    public static class GenericBoxEntity {
        private List<Box<Long>> boxes;
        private Map<String, Box<Long>> boxByName;
        private Box<Long>[] boxArray;
        private Set<Box<Long>> boxSet;
        private List<Box<List<Long>>> listBoxes;
        private List<Box<Box<Long>>> boxedBoxes;
        private List<Box<ChildEntity>> childBoxes;
        private List<Page<Long>> pages;
        private List<KeyValPair<String, Long>> pairs;
        private Box<Long> box;
        private Box<ChildEntity> childBox;
        private LongBox longBox;
        private List<LongBox> longBoxes;
        private List<BoxRecord<Long>> records;
        private List<Box> rawBoxes;
        private List<Box<?>> wildcardBoxes;
    }

    @Data
    public static class GenericBsonEntity {
        private List<Box<String>> strings;
        private List<Box<ObjectId>> ids;
        private List<Box<LocalDate>> days;
        private List<Box<BigDecimal>> decimals;
        private List<Box<byte[]>> blobs;
        private Box<ByteBuffer> buffer;
        private List<Box<Date>> dates;
    }

    public static class SetterBox<T> {
        private Object stored;

        @SuppressWarnings("unchecked")
        public T getValue() {
            return (T) stored;
        }

        public void setValue(final T value) {
            this.stored = value;
        }
    }

    public static class LongSetterBox extends SetterBox<Long> {
    }

    public static class LongPage extends Page<Long> {
    }

    @Data
    public static class BoundEntity {
        private LongSetterBox setterBox;
        private List<LongSetterBox> setterBoxes;
        private List<LongPage> pages;
    }

    public static class RawBoundedHolder {
        @SuppressWarnings("rawtypes")
        public BoundedBeanFixtures.BoundedList raw;
    }

    public static class PairMap<A, B extends Number> extends HashMap<String, List<B>> {
    }

    public static class PairBean {
        private PairMap<String, ?> partial;

        public PairMap<String, ?> getPartial() {
            return partial;
        }

        public void setPartial(final PairMap<String, ?> partial) {
            this.partial = partial;
        }
    }

    public static class Group<T> {
        public class Items extends ArrayList<T> {
        }

        public class Prices extends LinkedHashMap<String, T> {
        }

        public class Pairs extends LinkedHashMap<T, T> {
        }

        public class Rows extends ArrayList<Iterable<Items>> {
        }
    }

    public static class Invoice {
        public Group<BigDecimal>.Items amounts;
        public Group<BigDecimal>.Prices prices;
        public Group<BigDecimal>.Pairs pairs;
        public Group<String>.Items codes;
        public Group<Instant>.Items times;
        public Group<Long>.Items[] ranges;
        public List<? extends Group<Long>.Items> ids;
    }

    public record Receipt(Group<BigDecimal>.Items amounts, Group<Number>.Prices prices, Group<BigDecimal>.Pairs pairs,
            Optional<Group<BigDecimal>.Items> wrapped, List<? extends Group<BigDecimal>.Items> groups, Group<BigDecimal>.Items[] batches,
            Map<String, Group<BigDecimal>.Items> catalog, Map<Group<BigDecimal>.Items, Integer> byPrice) {
    }

    public record Ledger(List<Receipt> rows, Invoice invoice) {
    }

    public static class SingleValues {
        public Group<byte[]>.Items bytes;
        public Optional<Group<ByteBuffer>.Items> wrapped;
        public List<Group<byte[]>.Items> groups;
        public Group<Group<ByteBuffer>.Items>.Items buffers;
        public Group<Group<Long>.Items>.Items counts;
        public List<List<BigDecimal>> amounts;
        public List<List<Group<BigDecimal>.Prices>> totals;
        public Group<BigDecimal>.Rows rows;
        public Recursive children;
    }

    public static class Recursive extends ArrayList<Group<Recursive>.Items> {
    }

    public static class FieldBox<T> {
        public T item;
        public List<T> many;
        public Optional<T> maybe;
        public T[] array;
    }

    public record Packet<T>(T item) {
    }

    public static class Numbers extends FieldBox<Group<Long>.Items> {
    }

    public static class Labels<T> {
        public Group<T>.Items values;
        public Group<T>.Prices prices;
    }

    public static class Amounts extends Labels<BigDecimal> {
    }

    public static class Cart {
        public FieldBox<Group<BigDecimal>.Items> costs;
        public FieldBox<Group<String>.Items> names;
        public Packet<Group<BigDecimal>.Items> packet;
        public Labels<BigDecimal> typed;
        public Amounts inherited;
        public Numbers numbers;
    }

    public record Order(List<Cart> carts) {
    }

    public static class Parcel<T> {
        @Column(name = "bills")
        public FieldBox<Group<T>.Items> cost;
        public List<FieldBox<Group<T>.Items>> rows;
        public Optional<FieldBox<Group<T>.Items>> wrapped;
        public Map<String, FieldBox<Group<T>.Items>> index;
    }

    public static class DecimalParcel extends Parcel<BigDecimal> {
    }

    public static class Owner<T> {
        public class Contents {
            public Group<T>.Items items;
            public Group<T>.Pairs pairs;
        }
    }

    public static class DecimalContents extends Owner<BigDecimal>.Contents {
        public DecimalContents() {
            MongoDBBaseGenericTypeMappingTest.<BigDecimal> owner().super();
        }
    }

    public static class Owned {
        public Owner<BigDecimal>.Contents prices;
        public Owner<Long>.Contents ids;
        public DecimalContents inherited;
    }

    public static class Numeric<K extends Number, V extends K> {
        public class Members extends ArrayList<K> {
        }

        public class Pairs extends LinkedHashMap<K, V> {
        }
    }

    public static class Measurements {
        public Numeric<?, ?>.Pairs open;
        public Numeric<Long, ?>.Pairs counts;
        public Numeric<BigDecimal, ?>.Members prices;
        public Numeric<Integer, ?>.Members quantities;
    }

    public static class NumericList<T extends Number> extends ArrayList<T> {
    }

    public record DecimalValues(NumericList<BigDecimal> direct, Numeric<BigDecimal, ?>.Members[] groups) {
    }

    public static class BinaryChild {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }

    public static class OptionalBoxHolder {
        private OptionalLongBox optionalBox;

        public OptionalLongBox getOptionalBox() {
            return optionalBox;
        }

        public void setOptionalBox(final OptionalLongBox optionalBox) {
            this.optionalBox = optionalBox;
        }
    }

    public record OptionalRecord(Optional<Long> count, Box<Optional<Long>> box) {
    }

    @Data
    public static class GenericHolder {
        private Box<Optional<Long>> optional;
        private Box<u.Nullable<Long>> nullable;
        private Box<u.Optional<Long>> abacusOptional;
        private Box<OptionalLong> optionalLong;
        private Box<List<Long>> list;
        private Box<Map<String, Long>> map;
        private Box<Optional<List<Long>>> optionalList;
        private Box<Optional<BinaryChild>> optionalChild;
        private Box<Optional<LocalDate>> optionalDay;
        private Box<Box<Optional<Long>>> boxOfBox;
        private List<Box<Optional<Long>>> boxes;
    }

    @Data
    public static class OptionalContainers {
        private Optional<LocalDate> day;
        private List<Optional<Long>> counts;
        private Map<String, Optional<Long>> countByName;
        private Box<u.Nullable<Optional<Long>>> nullableOptional;
        private Box<Optional<byte[]>> optionalBytes;
        private Box<Long> longBox;
    }

    public static class LongList extends ArrayList<Long> {
    }

    public static class OptRec extends ArrayList<Optional<OptRec>> {
    }

    @Data
    public static class RecBean {
        private OptRec rec;
        private List<Optional<OptRec>> recs;
        private Optional<OptRec> maybe;
    }

    public static class HRecList extends ArrayList<Holder<HRecList>> {
    }

    public static class HMutualA extends ArrayList<Holder<HMutualB>> {
    }

    public static class HMutualB extends ArrayList<HMutualA> {
    }

    @Data
    public static class HRecBean {
        private HRecList rec;
        private HMutualA mutual;
    }

    public record HRecRecord(HRecList rec) {
    }

    public static class Enclosing<T> {
        public class Rows extends ArrayList<T> {
        }

        public class Cell {
            private T value;

            public T getValue() {
                return value;
            }

            public void setValue(final T value) {
                this.value = value;
            }
        }
    }

    @Data
    public static class RowsBean {
        private Enclosing<Long>.Rows longs;
        private Enclosing<LocalDate>.Rows days;
        private List<Enclosing<Long>.Rows> nested;
        private Optional<Enclosing<Long>.Rows> maybe;
    }

    @Data
    public static class WrapperTwinBean {
        private Holder<LongList> holderLongs;
        private Optional<LongList> optionalLongs;
        private List<Holder<LongList>> holderLongsList;
        private List<Optional<LongList>> optionalLongsList;
        private Holder<List<LongList>> holderListOfLongs;
        private Optional<List<LongList>> optionalListOfLongs;
        private Holder<Enclosing<Long>.Rows> holderRows;
        private Optional<Enclosing<Long>.Rows> optionalRows;
        private List<Holder<LocalDate>> holderDays;
        private List<Optional<LocalDate>> optionalDays;
    }

    @Data
    public static class IdBean {
        private Long id;
    }

    @Data
    public static class CellBean {
        private List<Enclosing<Long>.Cell> cells;
        private List<IdBean> beans;
    }

    public static class InnerD {
        private LocalDate d;

        public LocalDate getD() {
            return d;
        }

        public void setD(final LocalDate d) {
            this.d = d;
        }
    }

    @Data
    public static class IterableBean {
        private Iterable<Long> longs;
        private Iterable<String> strs;
        private Iterable<InnerD> inners;
        private Iterable<Object> objects;
        private List<Iterable<Long>> nested;
        private Optional<Iterable<Long>> maybe;
    }

    @Data
    public static class ListBean {
        private List<Long> longs;
        private List<String> strs;
        private List<InnerD> inners;
        private List<Object> objects;
        private List<List<Long>> nested;
        private Optional<List<Long>> maybe;
    }

    @Data
    public static class OwnerIterableBean {
        private Iterable<Enclosing<Long>.Rows> iterableRows;
        private List<Enclosing<Long>.Rows> listRows;
    }
}
