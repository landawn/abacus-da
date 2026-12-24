package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;

/** A nested class's own generic arguments need not mention the type of its elements. */
class MongoEnclosingTypeTest {
    private static final BigDecimal AMOUNT = new BigDecimal("1.00000000000000000001");

    public static class Group<T> {
        public class Items extends ArrayList<T> {
            private static final long serialVersionUID = 1L;
        }

        public class Prices extends LinkedHashMap<String, T> {
            private static final long serialVersionUID = 1L;
        }

        public class Pairs extends LinkedHashMap<T, T> {
            private static final long serialVersionUID = 1L;
        }

        public class Rows extends ArrayList<Iterable<Items>> {
            private static final long serialVersionUID = 1L;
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
        private static final long serialVersionUID = 1L;
    }

    @Test
    void singletonValuesInsideStoredJsonUseTheSamePrecisionAsExplicitArrays() {
        final List<BigDecimal> expected = List.of(AMOUNT);
        final String numbers = "[" + AMOUNT + "]";
        final var receipt = MongoDBBase.toEntity(new Document("groups", numbers), Receipt.class);
        assertEquals(List.of(expected), receipt.groups());
        final String text = "[{amounts:" + AMOUNT + ",wrapped:" + AMOUNT + ",catalog:{net:" + AMOUNT + "}}]";
        final var row = MongoDBBase.toEntity(new Document("rows", text), Ledger.class).rows().getFirst();
        assertEquals(expected, row.amounts());
        assertEquals(Optional.of(expected), row.wrapped());
        assertEquals(Map.of("net", expected), row.catalog());

        final var fields = new Document("amounts", numbers).append("totals", "[{net:" + AMOUNT + "}]");
        final var single = MongoDBBase.toEntity(fields, SingleValues.class);
        assertEquals(List.of(expected), single.amounts);
        assertEquals(List.of(List.of(Map.of("net", AMOUNT))), single.totals);
    }

    @Test
    void anInheritedIterableKeepsTheEnclosingArgumentOfItsElement() {
        final String number = "[" + AMOUNT + "]";
        for (final Object input : List.of(number, "[[" + number + "]]", List.of(List.of(List.of(AMOUNT.toString()))))) {
            final var result = MongoDBBase.toEntity(new Document("rows", input), SingleValues.class);
            assertEquals(List.of(List.of(List.of(AMOUNT))), result.rows);
        }
    }

    @Test
    void aBinaryValueStaysOneElementThroughEnclosingTypesAndWrappers() {
        final byte[] source = { 1, 2 };
        final var fields = new Document("bytes", source).append("wrapped", source).append("groups", source).append("buffers", source);
        final var result = MongoDBBase.toEntity(fields, SingleValues.class);
        assertEquals(1, result.bytes.size());
        assertArrayEquals(source, result.bytes.getFirst());
        assertEquals(1, result.groups.size());
        assertEquals(1, result.groups.getFirst().size());
        assertArrayEquals(source, result.groups.getFirst().getFirst());
        assertEquals(Optional.of(List.of(ByteBuffer.wrap(source))), result.wrapped);
        assertEquals(List.of(List.of(ByteBuffer.wrap(source))), result.buffers);
    }

    @Test
    void recursiveSingletonsAreRejectedEvenWhenAnEnclosingTypeClosesTheCycle() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("children", 3), SingleValues.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("children", "[[3]]"), SingleValues.class));
        // A finite input with the actual nesting needs no implicit singleton conversion.
        for (final Object input : List.of("[[]]", List.of(List.of()))) {
            final var children = MongoDBBase.toEntity(new Document("children", input), SingleValues.class).children;
            assertEquals(List.of(List.of()), children);
            assertInstanceOf(Group.Items.class, children.getFirst());
        }
        // The same raw Items class appears twice here, but the second declaration reaches Long.
        assertEquals(List.of(List.of(3L)), MongoDBBase.toEntity(new Document("counts", 3), SingleValues.class).counts);
    }

    @Test
    void textAndDecodedBsonUseTheSameElementTypesForAnInnerCollection() {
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
        // A bracketed string is still one scalar when the declared element can hold text.
        assertEquals(List.of("[abc]"), empty.codes);
    }

    @Test
    void nestedJsonKeepsTheOriginalDigitsForMapValuesKeysAndArrayMembers() {
        final String array = "[" + AMOUNT + "]";
        final Document doc = new Document("wrapped", array).append("groups", "[" + array + "]")
                .append("batches", "[" + array + "]")
                .append("catalog", "{net:" + array + "}")
                .append("byPrice", "{" + array + ":3}");
        final Receipt receipt = MongoDBBase.toEntity(doc, Receipt.class);
        final List<BigDecimal> amounts = List.of(AMOUNT);
        assertEquals(Optional.of(amounts), receipt.wrapped());
        assertEquals(List.of(amounts), receipt.groups());
        assertEquals(amounts, receipt.batches()[0]);
        assertEquals(Map.of("net", amounts), receipt.catalog());
        assertEquals(Map.of(amounts, 3), receipt.byPrice());
    }

    @Test
    void embeddedPropertiesKeepTheirEnclosingTypeForTextAndDottedFields() {
        final String items = "[" + AMOUNT + "]";
        final Document row = new Document("rows", "[{amounts:" + items + ",prices:{net:" + AMOUNT + "}}]").append("invoice.amounts", items);
        final Ledger ledger = MongoDBBase.toEntity(row, Ledger.class);
        assertEquals(List.of(AMOUNT), ledger.rows().getFirst().amounts());
        assertEquals(Map.of("net", AMOUNT), ledger.rows().getFirst().prices());
        assertEquals(List.of(AMOUNT), ledger.invoice().amounts);
    }

    @Test
    void convertedKeysStayDistinctOrFailBeforeOneReplacesAnother() {
        // Both numbers would round to the same double. Their written decimals differ.
        final String text = "{1.0:" + AMOUNT + "," + AMOUNT + ":2}";
        final var expected = Map.of(new BigDecimal("1.0"), AMOUNT, AMOUNT, new BigDecimal("2"));
        final var row = new Document("pairs", text);
        assertEquals(expected, MongoDBBase.toEntity(row, Invoice.class).pairs);
        assertEquals(expected, MongoDBBase.toEntity(row, Receipt.class).pairs());

        final Document duplicate = new Document("pairs", "{01:2,1:3}");
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(duplicate, Invoice.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(duplicate, Receipt.class));
    }

    public static class Box<T> {
        public T item;
        public List<T> many;
        public Optional<T> maybe;
        public T[] array;
    }

    public record Packet<T>(T item) {
    }

    public static class Numbers extends Box<Group<Long>.Items> {
    }

    public static class Labels<T> {
        public Group<T>.Items values;
        public Group<T>.Prices prices;
    }

    public static class Amounts extends Labels<BigDecimal> {
    }

    public static class Cart {
        public Box<Group<BigDecimal>.Items> costs;
        public Box<Group<String>.Items> names;
        public Packet<Group<BigDecimal>.Items> packet;
        public Labels<BigDecimal> typed;
        public Amounts inherited;
        public Numbers numbers;
    }

    public record Order(List<Cart> carts) {
    }

    @Test
    void declaringAContainerThroughAGenericBeanKeepsItsEnclosingType() {
        final String items = "[" + AMOUNT + "]";
        final String object = "{item:" + items + ",many:[" + items + "],array:[" + items + "],maybe:" + items + "}";
        final var fields = new Document("costs", object).append("names", new Document("item", List.of(7)))
                .append("packet", new Document("item", List.of(AMOUNT.toString())))
                .append("numbers", new Document("item", List.of(3)));
        final List<BigDecimal> expected = List.of(AMOUNT);
        final Cart cart = MongoDBBase.toEntity(fields, Cart.class);
        assertEquals(expected, cart.costs.item);
        assertEquals(List.of(expected), cart.costs.many);
        assertEquals(expected, cart.costs.array[0]);
        assertEquals(Optional.of(expected), cart.costs.maybe);
        assertEquals(List.of("7"), cart.names.item);
        assertEquals(expected, cart.packet.item());
        assertEquals(List.of(3L), cart.numbers.item);
    }

    @Test
    void bothASubclassAndAParameterizedFieldCanSupplyTheElementType() {
        final String prices = "{net:" + AMOUNT + "}";
        final Document row = new Document("typed", new Document("values", List.of(1)).append("prices", prices)).append("inherited",
                new Document("values", List.of(1)).append("prices", prices));
        final Cart cart = MongoDBBase.toEntity(row, Cart.class);
        assertEquals(List.of(BigDecimal.ONE), cart.typed.values);
        assertEquals(List.of(BigDecimal.ONE), cart.inherited.values);
        assertEquals(Map.of("net", AMOUNT), cart.typed.prices);
        assertEquals(Map.of("net", AMOUNT), cart.inherited.prices);
    }

    @Test
    void dottedAndEmbeddedGenericValuesUseTheSameBindings() {
        final List<BigDecimal> expected = List.of(AMOUNT);
        final String values = "[" + AMOUNT + "]";
        final Cart direct = MongoDBBase.toEntity(new Document("costs.item", values).append("names.item", List.of(7))
                .append("inherited.values", values)
                .append("typed.values", values)
                .append("numbers.item", List.of(3)), Cart.class);
        final String item = "{item:" + values + "}";
        final String group = "{values:" + values + "}";
        final String json = "[{costs:" + item + ",names:{item:[7]},typed:" + group + ",inherited:" + group + ",numbers:{item:[3]}}]";
        final Cart nested = MongoDBBase.toEntity(new Document("carts", json), Order.class).carts().getFirst();
        for (final Cart cart : List.of(direct, nested)) {
            assertEquals(expected, cart.costs.item);
            assertEquals(List.of("7"), cart.names.item);
            assertEquals(expected, cart.typed.values);
            assertEquals(expected, cart.inherited.values);
            assertEquals(List.of(3L), cart.numbers.item);
        }
    }

    public static class Parcel<T> {
        @Column(name = "bills")
        public Box<Group<T>.Items> cost;
        public List<Box<Group<T>.Items>> rows;
        public Optional<Box<Group<T>.Items>> wrapped;
        public Map<String, Box<Group<T>.Items>> index;
    }

    public static class DecimalParcel extends Parcel<BigDecimal> {
    }

    public static class Owner<T> {
        public class Contents {
            public Group<T>.Items items;
            public Group<T>.Pairs pairs;
        }
    }

    // Creates the enclosing instance that a subclass of an inner class passes to its superclass. The type is stated in the call because
    // Eclipse does not infer it in "new Owner<>().super()", and its clean-up shortens "new Owner<BigDecimal>().super()" to that.
    private static <T> Owner<T> owner() {
        return new Owner<>();
    }

    public static class DecimalContents extends Owner<BigDecimal>.Contents {
        public DecimalContents() {
            MongoEnclosingTypeTest.<BigDecimal> owner().super();
        }
    }

    public static class Owned {
        public Owner<BigDecimal>.Contents prices;
        public Owner<Long>.Contents ids;
        public DecimalContents inherited;
    }

    @Test
    void aBeanCanUseOnlyItsEnclosingParameterToBindACollection() {
        final String text = "{items:[" + AMOUNT + "],pairs:{1:" + AMOUNT + "}}";
        final var input = new Document("prices", text).append("ids.items", List.of(7)).append("inherited", text);
        final var row = MongoDBBase.toEntity(input, Owned.class);
        assertEquals(List.of(7L), row.ids.items);
        for (final var prices : List.of(row.prices, row.inherited)) {
            assertEquals(List.of(AMOUNT), prices.items);
            assertEquals(Map.of(BigDecimal.ONE, AMOUNT), prices.pairs);
        }
        final var duplicate = new Document("inherited.pairs", new Document("01", 1).append("1", 2));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(duplicate, Owned.class));
    }

    public static class Numeric<K extends Number, V extends K> {
        public class Members extends ArrayList<K> {
            private static final long serialVersionUID = 1L;
        }

        public class Pairs extends LinkedHashMap<K, V> {
            private static final long serialVersionUID = 1L;
        }
    }

    public static class Measurements {
        public Numeric<?, ?>.Pairs open;
        public Numeric<Long, ?>.Pairs counts;
        public Numeric<BigDecimal, ?>.Members prices;
        public Numeric<Integer, ?>.Members quantities;
    }

    public static class NumericList<T extends Number> extends ArrayList<T> {
        private static final long serialVersionUID = 1L;
    }

    public record DecimalValues(NumericList<BigDecimal> direct, Numeric<BigDecimal, ?>.Members[] groups) {
    }

    @Test
    void singleTextUsesTheDeclaredElementBeforeItsRawNumberBound() {
        final List<BigDecimal> expected = List.of(new BigDecimal("1.00"));
        for (final Object input : List.of("1.00", List.of("1.00"))) {
            final var value = MongoDBBase.toEntity(new Document("prices", input), Measurements.class);
            assertEquals(expected, value.prices);
            assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("quantities", input), Measurements.class));

            final var record = MongoDBBase.toEntity(new Document("direct", input).append("groups", input), DecimalValues.class);
            assertEquals(expected, record.direct());
            assertEquals(1, record.groups().length);
            assertEquals(expected, record.groups()[0]);
        }
    }

    @Test
    void anOpenOwnerArgumentKeepsItsBoundIncludingAnEarlierTypeParameter() {
        final var input = new Document("open", new Document("7", "8")).append("counts", "{\"7\":\"8\"}");
        final var row = MongoDBBase.toEntity(input, Measurements.class);
        assertEquals(Map.of(7, 8), row.open);
        assertEquals(Map.of(7L, 8L), row.counts);
        final var duplicate = new Document("open", new Document("01", 1).append("1", 2));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(duplicate, Measurements.class));
    }

    @Test
    void aNestedBindingFollowsTheDeclaredBeanThroughAliasesAndContainers() {
        final String values = "[" + AMOUNT + "]";
        final String item = "{item:" + values + "}";
        final Document fields = new Document("bills.item", values).append("rows.item", List.of(AMOUNT.toString()))
                .append("wrapped", item)
                .append("index", "{a:" + item + "}");
        final DecimalParcel result = MongoDBBase.toEntity(fields, DecimalParcel.class);
        final List<BigDecimal> expected = List.of(AMOUNT);
        assertEquals(expected, result.cost.item);
        assertEquals(expected, result.rows.getFirst().item);
        assertEquals(expected, result.wrapped.orElseThrow().item);
        assertEquals(expected, result.index.get("a").item);
    }

    @Test
    void singleValuesAreWrappedForGenericArraysAndWildcards() {
        final Invoice invoice = MongoDBBase.toEntity(new Document("ranges", 3).append("ids", 4), Invoice.class);
        assertInstanceOf(Group.Items.class, invoice.ranges[0]);
        assertEquals(List.of(3L), invoice.ranges[0]);
        assertEquals(List.of(List.of(4L)), invoice.ids);
    }
}
