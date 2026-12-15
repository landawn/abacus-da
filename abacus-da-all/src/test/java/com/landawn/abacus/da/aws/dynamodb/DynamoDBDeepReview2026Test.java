package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.alibaba.fastjson2.annotation.JSONField;
import com.amazonaws.AmazonServiceException;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.AttributeValueUpdate;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemResult;
import com.amazonaws.services.dynamodbv2.model.Condition;
import com.amazonaws.services.dynamodbv2.model.PutItemRequest;
import com.amazonaws.services.dynamodbv2.model.PutItemResult;
import com.amazonaws.services.dynamodbv2.model.QueryRequest;
import com.amazonaws.services.dynamodbv2.model.QueryResult;
import com.amazonaws.services.dynamodbv2.model.ScanRequest;
import com.amazonaws.services.dynamodbv2.model.ScanResult;
import com.amazonaws.services.dynamodbv2.model.UpdateItemRequest;
import com.amazonaws.services.dynamodbv2.model.UpdateItemResult;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;

public class DynamoDBDeepReview2026Test extends DynamoDBExecutorTestSupport {

    @Entity
    public static class EntityMapWithoutTable extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Table(name = "TestTable")
    public static class SubTestEntity extends TestEntity {
        private String extra;

        public String getExtra() {
            return extra;
        }

        public void setExtra(final String extra) {
            this.extra = extra;
        }
    }

    public static class FormatAndReadOnlyBean {
        @Id
        private String id;

        @JSONField(format = "yyyy/MM/dd")
        private LocalDate fastjsonDate;

        @JsonFormat(pattern = "yyyy/MM/dd")
        private LocalDate jacksonDate;

        @JsonXmlField(numberFormat = "#,##0.00")
        private Double formattedAmount;

        private Number genericNumber;

        private List<Optional<Boolean>> nestedFlags;

        private Map<String, Object> root;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public LocalDate getFastjsonDate() {
            return fastjsonDate;
        }

        public void setFastjsonDate(final LocalDate fastjsonDate) {
            this.fastjsonDate = fastjsonDate;
        }

        public LocalDate getJacksonDate() {
            return jacksonDate;
        }

        public void setJacksonDate(final LocalDate jacksonDate) {
            this.jacksonDate = jacksonDate;
        }

        public Double getFormattedAmount() {
            return formattedAmount;
        }

        public void setFormattedAmount(final Double formattedAmount) {
            this.formattedAmount = formattedAmount;
        }

        public Number getGenericNumber() {
            return genericNumber;
        }

        public void setGenericNumber(final Number genericNumber) {
            this.genericNumber = genericNumber;
        }

        public List<Optional<Boolean>> getNestedFlags() {
            return nestedFlags;
        }

        public void setNestedFlags(final List<Optional<Boolean>> nestedFlags) {
            this.nestedFlags = nestedFlags;
        }

        public Integer getReadOnlyCount() {
            return null;
        }

        public Map<String, Object> getRoot() {
            return root;
        }

        public void setRoot(final Map<String, Object> root) {
            this.root = root;
        }
    }

    public static class DeepNode {
        private DeepNode next;
        private String leaf;

        public DeepNode() {
        }

        public DeepNode(final DeepNode copy) {
            this.next = copy.next;
            this.leaf = copy.leaf;
        }

        public DeepNode getNext() {
            return next == null ? null : new DeepNode(next);
        }

        public void setNext(final DeepNode next) {
            this.next = next == null ? null : new DeepNode(next);
        }

        public String getLeaf() {
            return leaf;
        }

        public void setLeaf(final String leaf) {
            this.leaf = leaf;
        }
    }

    public static class EnvelopeBean {
        @Id
        private String id;

        private List<FormatAndReadOnlyBean> nestedItems;

        @JsonXmlField(type = "java.lang.Long")
        private Object typedCount;

        private DeepNode root;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<FormatAndReadOnlyBean> getNestedItems() {
            return nestedItems;
        }

        public void setNestedItems(final List<FormatAndReadOnlyBean> nestedItems) {
            this.nestedItems = nestedItems;
        }

        public Object getTypedCount() {
            return typedCount;
        }

        public void setTypedCount(final Object typedCount) {
            this.typedCount = typedCount;
        }

        public Integer getReadOnlyCount() {
            return null;
        }

        public DeepNode getRoot() {
            return root == null ? null : new DeepNode(root);
        }

        public void setRoot(final DeepNode root) {
            this.root = root == null ? null : new DeepNode(root);
        }
    }

    @Test
    public void testAsyncConstructor_NullChecks() {
        final AsyncExecutor syncRunner = new AsyncExecutor(Runnable::run);
        assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(null, syncRunner));
        assertThrows(IllegalArgumentException.class, () -> new AsyncDynamoDBExecutor(executor, null));
    }

    @Test
    public void testAsItemAndAsUpdateItem_VarargsRejectNullAndEmptyAttrName() {
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", 1, "", 2, "c", 3, "d", 4));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asItem("a", 1, null, 2, "c", 3, "d", 4));
        assertThrows(ClassCastException.class, () -> DynamoDBExecutor.asItem("a", 1, 123, 2, "c", 3, "d", 4));

        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, "", 2, "c", 3, "d", 4));
        assertThrows(IllegalArgumentException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, null, 2, "c", 3, "d", 4));
        assertThrows(ClassCastException.class, () -> DynamoDBExecutor.asUpdateItem("a", 1, 123, 2, "c", 3, "d", 4));
    }

    @Test
    public void testConditionBuilder_PreservesInsertionOrder() {
        final Map<String, Condition> conds = DynamoDBExecutor.Filters.builder().eq("zeta", "1").gt("alpha", 10).notNull("middle").in("omega", "a", "b").build();

        assertEquals(List.of("zeta", "alpha", "middle", "omega"), new ArrayList<>(conds.keySet()));
    }

    @Test
    public void testMapper_RejectsEntityAnnotatedMapWithoutTableWithEntityMessage() {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> executor.mapper(EntityMapWithoutTable.class));
        assertTrue(ex.getMessage().contains("is not an entity class"));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testMapper_BatchGetItem_LooksUpConfiguredTable() {
        final DynamoDBExecutor.Mapper<TestEntity> syncMapper = executor.mapper(TestEntity.class);

        final Map<String, List<Map<String, AttributeValue>>> responses = new LinkedHashMap<>();
        responses.put("OtherTable", List.of(Map.of("id", new AttributeValue("wrong"))));
        when(mockDynamoDBClient.batchGetItem(anyMap())).thenReturn(new BatchGetItemResult().withResponses(responses));

        final TestEntity key = new TestEntity();
        key.setId("k1");

        assertTrue(syncMapper.batchGetItem(List.of(key)).isEmpty());

        when(mockDynamoDBClient.batchGetItem(any(BatchGetItemRequest.class))).thenReturn(new BatchGetItemResult().withResponses(responses));
        assertTrue(syncMapper.batchGetItem(new BatchGetItemRequest()).isEmpty());
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testMapper_SinglePassEncodingAndSubclassFallback() {
        when(mockDynamoDBClient.putItem(eq("TestTable"), anyMap())).thenReturn(new PutItemResult());
        when(mockDynamoDBClient.updateItem(eq("TestTable"), anyMap(), anyMap())).thenReturn(new UpdateItemResult());

        final DynamoDBExecutor.Mapper<TestEntity> mapper = executor.mapper(TestEntity.class, "TestTable", NamingPolicy.NO_CHANGE);

        final SubTestEntity sub = new SubTestEntity();
        sub.setId("sub-1");
        sub.setName("Alice");
        sub.setExtra("bonus");

        mapper.putItem(sub);
        final ArgumentCaptor<Map<String, AttributeValue>> putCaptor = (ArgumentCaptor) ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).putItem(eq("TestTable"), putCaptor.capture());
        assertEquals("bonus", putCaptor.getValue().get("extra").getS());

        mapper.updateItem(sub);
        final ArgumentCaptor<Map<String, AttributeValueUpdate>> updateCaptor = (ArgumentCaptor) ArgumentCaptor.forClass(Map.class);
        verify(mockDynamoDBClient).updateItem(eq("TestTable"), anyMap(), updateCaptor.capture());
        final Map<String, AttributeValueUpdate> updates = updateCaptor.getValue();
        assertFalse(updates.containsKey("id"));
        assertEquals("Alice", updates.get("name").getValue().getS());
        assertEquals("bonus", updates.get("extra").getValue().getS());
    }

    @Test
    public void testNullPageResponsesAndNullItemsInQueryStreamScan() throws Exception {
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(null);
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(null);

        assertTrue(executor.query(new QueryRequest().withTableName("TestTable"), Map.class).isEmpty());
        try (Stream<TestEntity> s = executor.stream(new QueryRequest().withTableName("TestTable"), TestEntity.class)) {
            assertTrue(s.toList().isEmpty());
        }
        try (Stream<TestEntity> s = executor.scan(new ScanRequest().withTableName("TestTable"), TestEntity.class)) {
            assertTrue(s.toList().isEmpty());
        }

        // Paginated query where page 1 has null getItems() (e.g. Select=COUNT / empty filter page) and page 2 has items, followed by null later page.
        final QueryResult page1 = new QueryResult().withLastEvaluatedKey(Map.of("id", new AttributeValue("u0")));
        final QueryResult page2 = new QueryResult().withItems(List.of(Map.of("id", new AttributeValue("u1"), "name", new AttributeValue("Bob"))))
                .withLastEvaluatedKey(Map.of("id", new AttributeValue("u1")));
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(page1, page2, null);

        final AsyncDynamoDBExecutor asyncExec = new AsyncDynamoDBExecutor(executor, new AsyncExecutor(Runnable::run));
        final Dataset ds = asyncExec.query(new QueryRequest().withTableName("TestTable"), Map.class).get();
        assertEquals(1, ds.size());
    }

    @Test
    public void testBaseFixes_FormatAnnotationsTrimmedNumbersReadOnlySkipAndDeepDottedPath() {
        final Map<String, AttributeValue> nestedBeanAttr = new LinkedHashMap<>();
        nestedBeanAttr.put("id", new AttributeValue("nested-1"));
        nestedBeanAttr.put("fastjsonDate", new AttributeValue("2026/05/19"));
        nestedBeanAttr.put("jacksonDate", new AttributeValue("2026/05/20"));
        nestedBeanAttr.put("formattedAmount", new AttributeValue("1,234.50"));
        nestedBeanAttr.put("genericNumber", new AttributeValue().withN("42.5"));
        nestedBeanAttr.put("nestedFlags", new AttributeValue().withL(new AttributeValue().withBOOL(true), new AttributeValue().withNULL(true)));
        nestedBeanAttr.put("readOnlyCount", new AttributeValue("not-an-int"));

        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", new AttributeValue("1"));
        item.put("nestedItems", new AttributeValue().withL(new AttributeValue().withM(nestedBeanAttr)));
        item.put("typedCount", new AttributeValue("9876543210"));
        // Invalid attribute shapes on @ReadOnly and unmatched dotted properties must be skipped without decoding.
        item.put("readOnlyCount", new AttributeValue());
        item.put("unmatched.deep.path", new AttributeValue());

        // 67-segment dotted bean path: the value is written at the end of the whole path. DeepNode's fields share the property
        // names, so the mapper accesses them directly and its copying accessors are not exercised here; the former 64-bit setAgain
        // mask's wrap-around (1L << (i + 64) == 1L << i) is pinned by testDottedPath_DeepMixedCopyingPathSetsOnlyCopyingSegmentsAgain.
        final StringBuilder deepKey = new StringBuilder("root");
        for (int i = 0; i < 65; i++) {
            deepKey.append(".next");
        }
        deepKey.append(".leaf");
        item.put(deepKey.toString(), new AttributeValue("deepLeaf"));

        final EnvelopeBean envelope = DynamoDBExecutor.toEntity(item, EnvelopeBean.class);
        assertEquals(9876543210L, envelope.getTypedCount());
        assertNull(envelope.getReadOnlyCount());

        final FormatAndReadOnlyBean bean = envelope.getNestedItems().get(0);
        assertEquals(LocalDate.of(2026, 5, 19), bean.getFastjsonDate());
        assertEquals(LocalDate.of(2026, 5, 20), bean.getJacksonDate());
        assertEquals(1234.50d, bean.getFormattedAmount());
        assertEquals(42.5d, bean.getGenericNumber().doubleValue());
        assertEquals(List.of(Optional.of(true), Optional.empty()), bean.getNestedFlags());
        assertNull(bean.getReadOnlyCount());

        DeepNode cursor = envelope.getRoot();
        for (int i = 0; i < 65; i++) {
            assertNotNull(cursor);
            cursor = cursor.getNext();
        }
        assertNotNull(cursor);
        assertEquals("deepLeaf", cursor.getLeaf());

        // NamingPolicy.NO_CHANGE keeps raw Map keys untouched.
        final Map<String, Object> rawMap = new LinkedHashMap<>();
        rawMap.put("first_name", "Ada");
        assertTrue(DynamoDBExecutor.toItem(rawMap, NamingPolicy.NO_CHANGE).containsKey("first_name"));
        assertTrue(DynamoDBExecutor.toUpdateItem(rawMap, NamingPolicy.NO_CHANGE).containsKey("first_name"));
    }

    public static class TrimmedFormatNumberBean {
        // "\u0001" is not whitespace for isBlank but trims to empty, as PropInfo trims it: no number format.
        @JsonXmlField(numberFormat = "\u0001")
        private Number controlCharFormatNumber;

        // An EM SPACE is whitespace for isBlank but survives trim, so PropInfo applies it as the number format.
        @JsonXmlField(numberFormat = "\u2003")
        private Number emSpaceFormatNumber;

        @JsonFormat(pattern = "yyyy")
        private Number jacksonDateFormatNumber;

        @JSONField(format = "yyyy")
        private Number fastjsonDateFormatNumber;

        public Number getControlCharFormatNumber() {
            return controlCharFormatNumber;
        }

        public void setControlCharFormatNumber(final Number controlCharFormatNumber) {
            this.controlCharFormatNumber = controlCharFormatNumber;
        }

        public Number getEmSpaceFormatNumber() {
            return emSpaceFormatNumber;
        }

        public void setEmSpaceFormatNumber(final Number emSpaceFormatNumber) {
            this.emSpaceFormatNumber = emSpaceFormatNumber;
        }

        public Number getJacksonDateFormatNumber() {
            return jacksonDateFormatNumber;
        }

        public void setJacksonDateFormatNumber(final Number jacksonDateFormatNumber) {
            this.jacksonDateFormatNumber = jacksonDateFormatNumber;
        }

        public Number getFastjsonDateFormatNumber() {
            return fastjsonDateFormatNumber;
        }

        public void setFastjsonDateFormatNumber(final Number fastjsonDateFormatNumber) {
            this.fastjsonDateFormatNumber = fastjsonDateFormatNumber;
        }
    }

    public static class TrimmedFormatEnvelope {
        private String id;
        private List<TrimmedFormatNumberBean> items;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<TrimmedFormatNumberBean> getItems() {
            return items;
        }

        public void setItems(final List<TrimmedFormatNumberBean> items) {
            this.items = items;
        }
    }

    private static TrimmedFormatNumberBean readNestedTrimmedFormatBean(final String attrName, final AttributeValue attrValue) {
        final Map<String, AttributeValue> nested = new LinkedHashMap<>();
        nested.put(attrName, attrValue);
        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", new AttributeValue("1"));
        item.put("items", new AttributeValue().withL(new AttributeValue().withM(nested)));

        return DynamoDBExecutor.toEntity(item, TrimmedFormatEnvelope.class).getItems().get(0);
    }

    /**
     * A nested bean's Number property detects its format as PropInfo (and so the JSON reader) does: a pattern that only trims to
     * empty is no format, one that survives trim is applied even if isBlank calls it blank, and a fastjson/Jackson date pattern
     * counts as a format. The former isBlank checks, and a date check limited to @JsonXmlField, got each case backwards: the
     * control-character format failed with "No public static method or constructor found in java.lang.Number", while the EM SPACE
     * format and both date patterns were ignored and the text was read as a plain number.
     */
    @Test
    public void testNestedNumberFormatDetection_FormatTrimmingToEmptyIsNoFormat() {
        // Trims to empty: no format, so the text is inferred as a JSON number (from S and N attributes alike).
        assertEquals(42, readNestedTrimmedFormatBean("controlCharFormatNumber", new AttributeValue("42")).getControlCharFormatNumber());
        assertEquals(42, readNestedTrimmedFormatBean("controlCharFormatNumber", new AttributeValue().withN("42")).getControlCharFormatNumber());
        assertEquals(42, N.fromJson("{\"controlCharFormatNumber\":42}", TrimmedFormatNumberBean.class).getControlCharFormatNumber());
    }

    @Test
    public void testNestedNumberFormatDetection_FormatSurvivingTrimIsAppliedEvenIfBlank() {
        // Survives trim: PropInfo applies the EM SPACE pattern, which cannot parse "42", exactly as the JSON reader rejects it.
        assertThrows(ParsingException.class, () -> readNestedTrimmedFormatBean("emSpaceFormatNumber", new AttributeValue("42")));
        assertThrows(ParsingException.class, () -> readNestedTrimmedFormatBean("emSpaceFormatNumber", new AttributeValue().withN("42")));
        assertThrows(ParsingException.class, () -> N.fromJson("{\"emSpaceFormatNumber\":42}", TrimmedFormatNumberBean.class));
    }

    @Test
    public void testNestedNumberFormatDetection_OptionalLibraryDatePatternIsAFormat() {
        // A date pattern from the optional fastjson/Jackson annotations is a format too; PropInfo rejects it for a Number property.
        for (final String attrName : List.of("jacksonDateFormatNumber", "fastjsonDateFormatNumber")) {
            assertThrows(UnsupportedOperationException.class, () -> readNestedTrimmedFormatBean(attrName, new AttributeValue("2026")), attrName);
            assertThrows(UnsupportedOperationException.class, () -> readNestedTrimmedFormatBean(attrName, new AttributeValue().withN("2026")), attrName);
            assertThrows(UnsupportedOperationException.class, () -> N.fromJson("{\"" + attrName + "\":2026}", TrimmedFormatNumberBean.class), attrName);
        }
    }

    public static class CountingNode {
        static final AtomicInteger NEXT_SETS = new AtomicInteger();

        // Deliberately not named "next": with no field of the property's name, the mapper must call setNext, which counts the sets.
        private CountingNode nextNode;
        private String leaf;

        public CountingNode() {
        }

        CountingNode(final CountingNode copy) {
            this.nextNode = copy.nextNode;
            this.leaf = copy.leaf;
        }

        public CountingNode getNext() {
            return nextNode;
        }

        public void setNext(final CountingNode next) {
            NEXT_SETS.incrementAndGet();
            this.nextNode = next;
        }

        public String getLeaf() {
            return leaf;
        }

        public void setLeaf(final String leaf) {
            this.leaf = leaf;
        }
    }

    public static class CopyingRootEnvelope {
        @Id
        private String id;

        // Not named "root", so the mapper goes through the copying getter (a field of the property's name is accessed directly).
        private CountingNode rootNode;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public CountingNode getRoot() {
            return rootNode == null ? null : new CountingNode(rootNode);
        }

        public void setRoot(final CountingNode root) {
            this.rootNode = root;
        }
    }

    /**
     * Segment 0 of the path (a copying getter) must be set on its owner again; segments 1..65 (plain accessors) must not. The
     * former 64-bit mask marked segment 0 with bit 0, and 1L << 64 is 1L << 0, so segment 64 was set again too: setNext ran once
     * more than the 65 creations.
     */
    @Test
    public void testDottedPath_DeepMixedCopyingPathSetsOnlyCopyingSegmentsAgain() {
        final StringBuilder deepKey = new StringBuilder("root");
        for (int i = 0; i < 65; i++) {
            deepKey.append(".next");
        }
        deepKey.append(".leaf");

        final Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", new AttributeValue("1"));
        item.put(deepKey.toString(), new AttributeValue("deepLeaf"));

        CountingNode.NEXT_SETS.set(0);
        final CopyingRootEnvelope envelope = DynamoDBExecutor.toEntity(item, CopyingRootEnvelope.class);

        // One setNext per created intermediate (segments 1..65), none again: they are the instances their owners hold.
        assertEquals(65, CountingNode.NEXT_SETS.get());

        CountingNode cursor = envelope.getRoot();
        for (int i = 0; i < 65; i++) {
            assertNotNull(cursor);
            cursor = cursor.getNext();
        }
        assertNotNull(cursor);
        assertEquals("deepLeaf", cursor.getLeaf());
    }

    /**
     * A failed first page request is sent again when the caller retries hasNext(). The iterator must keep its first-page flag set until the first request succeeds; clearing it before the request
     * would make the retry see "no first page and no last key" and end the stream without a request.
     */
    @Test
    @SuppressWarnings("rawtypes")
    public void testStream_RetryAfterFailedFirstPageSendsTheRequestAgain() {
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenThrow(new AmazonServiceException("throttled"))
                .thenReturn(new QueryResult().withItems(List.of(Map.of("id", new AttributeValue("1")))));

        try (Stream<Map> s = executor.stream(new QueryRequest().withTableName("TestTable"), Map.class)) {
            assertRetriedFirstPage(s.iterator());
        }

        verify(mockDynamoDBClient, times(2)).query(any(QueryRequest.class));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testScan_RetryAfterFailedFirstPageSendsTheRequestAgain() {
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenThrow(new AmazonServiceException("throttled"))
                .thenReturn(new ScanResult().withItems(List.of(Map.of("id", new AttributeValue("1")))));

        try (Stream<Map> s = executor.scan(new ScanRequest().withTableName("TestTable"), Map.class)) {
            assertRetriedFirstPage(s.iterator());
        }

        verify(mockDynamoDBClient, times(2)).scan(any(ScanRequest.class));
    }

    @SuppressWarnings("rawtypes")
    private static void assertRetriedFirstPage(final Iterator<Map> iter) {
        assertThrows(AmazonServiceException.class, iter::hasNext);
        assertTrue(iter.hasNext());
        assertEquals("1", iter.next().get("id"));
        assertFalse(iter.hasNext());
    }

    public abstract static class AbstractRowMap extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    /**
     * A Map row class that cannot be instantiated fails when a row is converted, as documented, not when the row mapper is
     * created. The map supplier must stay lazily resolved; resolving it
     * eagerly would make an empty result fail instead of returning no rows.
     */
    @Test
    public void testUnconstructibleMapRowClass_EmptyResultReturnsNoRowsAndRowConversionStillFails() {
        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult().withItems(new ArrayList<>()));
        when(mockDynamoDBClient.scan(any(ScanRequest.class))).thenReturn(new ScanResult().withItems(new ArrayList<>()));

        assertTrue(executor.list(new QueryRequest().withTableName("TestTable"), AbstractRowMap.class).isEmpty());
        try (Stream<AbstractRowMap> s = executor.stream(new QueryRequest().withTableName("TestTable"), AbstractRowMap.class)) {
            assertTrue(s.toList().isEmpty());
        }
        try (Stream<AbstractRowMap> s = executor.scan(new ScanRequest().withTableName("TestTable"), AbstractRowMap.class)) {
            assertTrue(s.toList().isEmpty());
        }

        when(mockDynamoDBClient.query(any(QueryRequest.class))).thenReturn(new QueryResult().withItems(List.of(Map.of("id", new AttributeValue("1")))));

        assertThrows(IllegalArgumentException.class, () -> executor.list(new QueryRequest().withTableName("TestTable"), AbstractRowMap.class));
        try (Stream<AbstractRowMap> s = executor.stream(new QueryRequest().withTableName("TestTable"), AbstractRowMap.class)) {
            assertThrows(IllegalArgumentException.class, s::toList);
        }
    }

    public static class ConflictingTypeBean {
        @com.landawn.abacus.annotation.Type(value = "Integer", scope = com.landawn.abacus.annotation.Type.Scope.ALL)
        @JsonXmlField(type = "Long")
        private Object count;

        @com.landawn.abacus.annotation.Type(value = "Boolean", scope = com.landawn.abacus.annotation.Type.Scope.ALL)
        @JsonXmlField(type = "Object")
        private Object flag;

        private List<ConflictingTypeBean> children;

        public Object getCount() {
            return count;
        }

        public void setCount(final Object count) {
            this.count = count;
        }

        public Object getFlag() {
            return flag;
        }

        public void setFlag(final Object flag) {
            this.flag = flag;
        }

        public List<ConflictingTypeBean> getChildren() {
            return children;
        }

        public void setChildren(final List<ConflictingTypeBean> children) {
            this.children = children;
        }
    }

    /**
     * A property whose @Type (scope ALL) and @JsonXmlField type differ is converted to the @JsonXmlField type (propInfo.jsonXmlType),
     * the type that also drives its JSON text, assignability and enum codes: an N or S value for the Object slot below is a Long,
     * not an Integer (before, the top-level scalar conversion targeted propInfo.clazz, the class of the @Type; a nested bean's N
     * value was already a Long). A nested BOOL for an Object-typed @JsonXmlField slot keeps its Boolean, as for any
     * supertype-of-Boolean slot (before, the @Type's Boolean class sent it through text conversion, yielding the String "true").
     */
    @Test
    public void testConflictingTypeAnnotations_ConversionTargetsJsonXmlFieldType() {
        final Map<String, AttributeValue> item = new HashMap<>();
        item.put("count", new AttributeValue().withN("5"));
        assertEquals(Long.valueOf(5L), DynamoDBExecutor.toEntity(item, ConflictingTypeBean.class).getCount());

        item.put("count", new AttributeValue("7"));
        assertEquals(Long.valueOf(7L), DynamoDBExecutor.toEntity(item, ConflictingTypeBean.class).getCount());

        final Map<String, AttributeValue> child = new HashMap<>();
        child.put("count", new AttributeValue().withN("9"));
        child.put("flag", new AttributeValue().withBOOL(true));
        item.put("children", new AttributeValue().withL(new AttributeValue().withM(child)));

        final ConflictingTypeBean nested = DynamoDBExecutor.toEntity(item, ConflictingTypeBean.class).getChildren().get(0);
        assertEquals(Long.valueOf(9L), nested.getCount());
        assertEquals(Boolean.TRUE, nested.getFlag());
    }
}
