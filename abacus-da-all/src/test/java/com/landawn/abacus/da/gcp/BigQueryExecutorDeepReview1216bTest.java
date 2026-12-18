package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.NamingPolicy;

import lombok.Data;

/**
 * Deep review 2026-12-16b (slice S21): pins behavior verified line by line and by probes. No defect was found in
 * BigQueryExecutor this round; these tests cover the combinations the probes exercised that no existing test pinned:
 * a composite key with a {@code @Column} spelling under every naming policy, microsecond TIMESTAMP precision for every
 * java.time/SQL/cloud target, and the same client-shaped nested row read identically by toList, extractData and stream.
 */
public class BigQueryExecutorDeepReview1216bTest extends BigQueryExecutorTestSupport {

    @Data
    @Table(name = "ds.orders")
    public static class Order {
        @Id
        @Column(name = "order_no")
        private String orderId;
        @Id
        private long lineNo;
        private String customerName;
        @Column(name = "amt")
        private Double amount;
    }

    @Data
    public static class Times {
        private Instant instant;
        private java.time.OffsetDateTime offset;
        private java.time.ZonedDateTime zoned;
        private java.time.LocalDateTime local;
        private java.time.LocalTime localTime;
        private java.sql.Timestamp sqlTs;
        private com.google.cloud.Timestamp cloudTs;
    }

    @Data
    public static class Addr {
        private String city;
        private Instant seen;
        private List<Long> codes;
    }

    @Data
    public static class Person {
        private long id;
        private Addr home;
        private List<Addr> addrs;
        private Set<String> tags;
    }

    private static FieldValue cell(final Object value) {
        return FieldValue.of(FieldValue.Attribute.PRIMITIVE, value);
    }

    private QueryJobConfiguration capture(final Runnable call) throws InterruptedException {
        clearInvocations(mockBigQuery);
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        call.run();
        final ArgumentCaptor<QueryJobConfiguration> captor = ArgumentCaptor.forClass(QueryJobConfiguration.class);
        verify(mockBigQuery).query(captor.capture());
        return captor.getValue();
    }

    private static List<String> params(final QueryJobConfiguration config) {
        return config.getPositionalParameters().stream().map(p -> p.getType() + ":" + p.getValue()).toList();
    }

    /**
     * A composite key whose first part has a {@code @Column} name: the WHERE clause names the column under every naming
     * policy, the keys stay out of SET, a key named by its column spelling resolves to the property, and a zero-valued key
     * is still bound (BigQuery generates no ids).
     */
    @Test
    public void compositeColumnKeyStatementsUnderEveryNamingPolicy() throws Exception {
        final Order order = new Order();
        order.setOrderId("A1");
        order.setLineNo(0);
        order.setCustomerName("Bob");
        order.setAmount(1.5);
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.getValues()).thenReturn(List.of());

        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final BigQueryExecutor ex = new BigQueryExecutor(mockBigQuery, policy);
            final String line = switch (policy) {
                case SNAKE_CASE -> "line_no";
                case SCREAMING_SNAKE_CASE -> "LINE_NO";
                default -> "lineNo";
            };
            final String customer = switch (policy) {
                case SNAKE_CASE -> "customer_name";
                case SCREAMING_SNAKE_CASE -> "CUSTOMER_NAME";
                default -> "customerName";
            };

            QueryJobConfiguration config = capture(() -> ex.insert(order));
            assertEquals("INSERT INTO ds.orders (order_no, " + line + ", " + customer + ", amt) VALUES (?, ?, ?, ?)", config.getQuery(), policy.name());
            assertEquals(List.of("STRING:A1", "INT64:0", "STRING:Bob", "FLOAT64:1.5"), params(config));

            config = capture(() -> ex.update(order));
            assertEquals("UPDATE ds.orders SET " + customer + " = ?, amt = ? WHERE (order_no = ?) AND (" + line + " = ?)", config.getQuery(), policy.name());
            assertEquals(List.of("STRING:Bob", "FLOAT64:1.5", "STRING:A1", "INT64:0"), params(config));

            config = capture(() -> ex.update(order, Set.of("order_no")));
            assertEquals("UPDATE ds.orders SET " + line + " = ?, " + customer + " = ?, amt = ? WHERE order_no = ?", config.getQuery(), policy.name());

            config = capture(() -> ex.delete(order));
            assertEquals("DELETE FROM ds.orders WHERE (order_no = ?) AND (" + line + " = ?)", config.getQuery(), policy.name());
            assertEquals(List.of("STRING:A1", "INT64:0"), params(config));

            assertEquals(config.getQuery(), capture(() -> ex.delete(Order.class, "A1", 0L)).getQuery(), policy.name());

            config = capture(() -> ex.exists(Order.class, "A1", 0L));
            assertEquals("SELECT order_no AS `orderId`, " + line + " AS `lineNo` FROM ds.orders WHERE (order_no = ?) AND (" + line + " = ?) LIMIT 1",
                    config.getQuery(), policy.name());

            config = capture(() -> ex.queryForSingleValue(Order.class, Double.class, "amount", Filters.eq("orderId", "A1")));
            assertEquals("SELECT amt AS `amount` FROM ds.orders WHERE order_no = ? LIMIT 1", config.getQuery(), policy.name());
        }
    }

    /** A TIMESTAMP cell keeps its microseconds for every target that can hold them. */
    @Test
    public void timestampMicrosecondsReachEveryTemporalTarget() {
        final String text = "1700000000.123456";
        final String[] names = { "instant", "offset", "zoned", "local", "local_time", "sql_ts", "cloud_ts" };
        final FieldList fields = FieldList.of(java.util.Arrays.stream(names).map(n -> Field.of(n, StandardSQLTypeName.TIMESTAMP)).toList());
        final FieldValueList row = FieldValueList.of(java.util.Arrays.stream(names).map(n -> cell(text)).toList(), fields);

        final Times times = BigQueryExecutor.toEntity(fields, row, Times.class);

        final Instant expected = Instant.ofEpochSecond(1_700_000_000L, 123_456_000L);
        assertEquals(expected, times.getInstant());
        assertEquals(expected, times.getOffset().toInstant());
        assertEquals(expected, times.getZoned().toInstant());
        assertEquals(123_456_000, times.getLocal().getNano());
        assertEquals(123_456_000, times.getLocalTime().getNano());
        assertEquals(expected, times.getSqlTs().toInstant());
        assertEquals(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1_700_000_000L, 123_456_000), times.getCloudTs());
    }

    /**
     * A client-shaped row (a STRUCT with its schema, a REPEATED STRUCT whose records carry none, a REPEATED STRING) is read
     * into the same bean by toList, the bean-class Dataset of extractData and stream.
     */
    @Test
    public void nestedRowReadsTheSameThroughEveryBeanPath() throws Exception {
        final FieldList addrFields = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("seen", StandardSQLTypeName.TIMESTAMP),
                fixBqRepeatedField("codes", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), Field.of("home", StandardSQLTypeName.STRUCT, addrFields),
                verifyRepeatedStruct("addrs", addrFields), fixBqRepeatedField("tags", StandardSQLTypeName.STRING));
        final FieldValue home = FieldValue.of(FieldValue.Attribute.RECORD,
                FieldValueList.of(List.of(cell("SF"), cell("1.5"), fixBqRepeated(cell("1"), cell("2"))), addrFields));
        final FieldValue addrs = fixBqRepeated(fixBqRecord(cell("LA"), cell("2.25"), fixBqRepeated(cell("3"))),
                fixBqRecord(cell("NY"), cell(null), fixBqRepeated()));
        final FieldValueList row = FieldValueList.of(List.of(cell("7"), home, addrs, fixBqRepeated(cell("a"), cell("b"), cell("a"))), fields);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(List.of(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);

        final Person expected = new Person();
        expected.setId(7);
        expected.setHome(addr("SF", Instant.ofEpochMilli(1500), List.of(1L, 2L)));
        expected.setAddrs(List.of(addr("LA", Instant.ofEpochMilli(2250), List.of(3L)), addr("NY", null, List.of())));
        expected.setTags(Set.of("a", "b"));

        assertEquals(List.of(expected), BigQueryExecutor.toList(mockTableResult, Person.class));
        assertEquals(List.of(expected), BigQueryExecutor.extractData(mockTableResult, Person.class).toList(Person.class));
        assertEquals(List.of(expected), executor.stream(Person.class, "SELECT * FROM ds.people").toList());
    }

    private static Addr addr(final String city, final Instant seen, final List<Long> codes) {
        final Addr addr = new Addr();
        addr.setCity(city);
        addr.setSeen(seen);
        addr.setCodes(codes);
        return addr;
    }
}
