package com.landawn.abacus.da.aws.dynamodb.v2;

import static com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.idOf;
import static com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.nameOf;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.AbstractDoc;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.BuiltBox;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.CollHolder;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.CollWrap;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.JpaStyle;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.NullHolder;
import com.landawn.abacus.da.aws.dynamodb.DynamoDBFix20261214Test.Outer;
import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.Condition;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;

/**
 * SDK v2 twin of {@code DynamoDBFix20261214Test} (sync and async executors, with the types declared there):
 * <ul>
 * <li>a dotted attribute through a read-only property whose getter returns {@code null} is ignored, without its value being
 * decoded, as the same property named directly is (it failed the whole item with {@link UnsupportedOperationException}), also
 * on a path through a collection property, including newly created first elements;</li>
 * <li>a sync or async mapper of a concrete entity class that no item can be read into still writes, updates and deletes,
 * while each of its read methods throws {@link IllegalArgumentException} naming the class before a request is sent (the
 * async one on the calling thread); a mapper of any class an item can be read into reads as before.</li>
 * </ul>
 */
public class DynamoDBV2Fix20261214Test {

    private DynamoDbClient client;
    private DynamoDbAsyncClient asyncClient;
    private DynamoDBExecutor executor;
    private AsyncDynamoDBExecutor asyncExecutor;

    @BeforeEach
    public void setUp() {
        client = mock(DynamoDbClient.class);
        asyncClient = mock(DynamoDbAsyncClient.class);
        executor = new DynamoDBExecutor(client);
        asyncExecutor = new AsyncDynamoDBExecutor(asyncClient);
    }

    private static AttributeValue s(final String value) {
        return AttributeValue.fromS(value);
    }

    private static AttributeValue n(final String value) {
        return AttributeValue.fromN(value);
    }

    private static AttributeValue m(final Map<String, AttributeValue> value) {
        return AttributeValue.fromM(value);
    }

    private static Map<String, AttributeValue> item(final Object... namesAndValues) {
        final Map<String, AttributeValue> item = new LinkedHashMap<>();

        for (int i = 0; i < namesAndValues.length; i += 2) {
            item.put((String) namesAndValues[i], (AttributeValue) namesAndValues[i + 1]);
        }

        return item;
    }

    // ---- a dotted attribute through a read-only property whose getter returns null ----

    @Test
    public void dottedAttributeThroughANullReadOnlyPropertyIsIgnored() {
        final Map<String, AttributeValue> dotted = item("id", s("x"), "info.a", s("A"));
        // The value does not fit the leaf's type: it is not decoded, as for the property named directly.
        final Map<String, AttributeValue> undecodable = item("id", s("x"), "info.n", s("not-a-number"));

        assertAll(() -> assertEquals("x", DynamoDBExecutor.toEntity(dotted, NullHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(undecodable, NullHolder.class).getId()),
                // Through the row reader (query/scan/list).
                () -> assertEquals("x", DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(dotted)).build(), NullHolder.class).get(0).getId()),
                // In a bean read from an M attribute (direct map-to-bean rules).
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("child", m(dotted)), Outer.class).getChild().getId()),
                // Unchanged: the same property named directly is skipped.
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("id", s("x"), "info", m(item("a", s("A")))), NullHolder.class).getId()));
    }

    @Test
    public void aSkippedDottedValueDoesNotCreateAnEmptyChild() {
        assertNull(DynamoDBExecutor.toEntity(item("child.info.a", s("A")), Outer.class).getChild());
        assertNull(DynamoDBExecutor.toEntity(item("child.info.n", s("invalid")), Outer.class).getChild());

        final NullHolder same = DynamoDBExecutor.toEntity(item("child.id", s("x"), "child.info.a", s("A")), Outer.class).getChild();
        assertEquals("x", same.getId());
    }

    // ---- a path through a collection property ----

    @Test
    public void pathThroughACollectionDropsTheValueAtANullReadOnlyProperty() {
        final Map<String, AttributeValue> roList = item("id", s("x"), "roListNull.a", s("A"));
        final Map<String, AttributeValue> roBox = item("id", s("x"), "roBoxNull.items.a", s("A"));
        final Map<String, AttributeValue> roBoxUndecodable = item("id", s("x"), "roBoxNull.items.n", s("not-a-number"));
        final Map<String, AttributeValue> inElement = item("id", s("x"), "mids", AttributeValue.fromL(List.of(m(item("s", s("first"))))), "mids.roBox.items.a",
                s("A"));

        assertAll(() -> assertEquals("x", DynamoDBExecutor.toEntity(roList, CollHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roBox, CollHolder.class).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(roBoxUndecodable, CollHolder.class).getId()),
                () -> assertEquals("first", DynamoDBExecutor.toEntity(inElement, CollHolder.class).getMids().get(0).getS()),
                () -> assertEquals("x", DynamoDBExecutor.toList(QueryResponse.builder().items(List.of(roBox)).build(), CollHolder.class).get(0).getId()),
                () -> assertEquals("x", DynamoDBExecutor.toEntity(item("h", m(roList)), CollWrap.class).getH().getId()));
    }

    @Test
    public void aSkippedDottedValueDoesNotCreateAnEmptyCollectionOwner() {
        final CollHolder read = DynamoDBExecutor.toEntity(item("id", s("x"), "m2.roBox.items.a", s("A")), CollHolder.class);

        assertEquals("x", read.getId());
        assertNull(read.getM2());
    }

    @Test
    public void pathThroughACollectionStillWritesIntoItsFirstElement() {
        final CollHolder read = DynamoDBExecutor.toEntity(item("box.items.a", s("A"), "box.items.n", n("7")), CollHolder.class);

        assertEquals(1, read.getBox().getItems().size());
        assertEquals("A", read.getBox().getItems().get(0).getA());
        assertEquals(7, read.getBox().getItems().get(0).getN());
    }

    @Test
    public void pathThroughACollectionBehindTheFirstPropertyOfABuilderBuiltBean() {
        final BuiltBox read = DynamoDBExecutor.toEntity(item("id", s("x"), "box.items.a", s("A"), "box.items.n", n("7")), BuiltBox.class);

        assertEquals("x", read.getId());
        assertEquals("A", read.getBox().getItems().get(0).getA());
        assertEquals(7, read.getBox().getItems().get(0).getN());
        final BuiltBox direct = DynamoDBExecutor.toEntity(item("id", s("x"), "items.a", s("A"), "items.n", n("7")), BuiltBox.class);
        assertEquals(1, direct.getItems().size());
        assertEquals("A", direct.getItems().getFirst().getA());
        assertEquals(7, direct.getItems().getFirst().getN());
    }

    @Test
    public void firstElementWithANullReadOnlyPropertySkipsTheColumnBeforeDecoding() {
        final CollHolder read = DynamoDBExecutor.toEntity(item("id", s("x"), "mids.roBox.items.n", s("invalid")), CollHolder.class);
        assertEquals("x", read.getId());
        assertNull(read.getMids());

        final CollHolder withSibling = DynamoDBExecutor.toEntity(item("mids.s", s("first"), "mids.roBox.items.a", s("A")), CollHolder.class);
        assertEquals("first", withSibling.getMids().getFirst().getS());
    }

    // ---- the mappers of a class no item can be read into write, and refuse reads ----

    @Test
    public void mappersReadEveryClassAnItemCanBeReadInto() throws Exception {
        final GetItemResponse found = GetItemResponse.builder().item(item("id", s("k"), "name", s("Ann"))).build();
        when(client.getItem(any(GetItemRequest.class))).thenReturn(found);
        when(asyncClient.getItem(any(GetItemRequest.class))).thenReturn(CompletableFuture.completedFuture(found));
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> cls : DynamoDBFix20261214Test.READABLE) {
            checks.add(() -> {
                final DynamoDBExecutor.Mapper<?> mapper = executor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);
                final AsyncDynamoDBExecutor.Mapper<?> asyncMapper = asyncExecutor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);

                // Twice: the first read checks the class, the second one reuses the result.
                for (int i = 0; i < 2; i++) {
                    final Object read = mapper.getItem(item("id", s("k")));
                    assertEquals("k", idOf(read), cls.getSimpleName());
                    assertEquals("Ann", nameOf(read), cls.getSimpleName());

                    final Object asyncRead = asyncMapper.getItem(item("id", s("k"))).get(5, TimeUnit.SECONDS);
                    assertEquals("k", idOf(asyncRead), cls.getSimpleName());
                    assertEquals("Ann", nameOf(asyncRead), cls.getSimpleName());
                }
            });
        }

        // An abstract class is not checked: no item is read into it, but its mapper writes instances of its subclasses.
        checks.add(() -> assertNotNull(executor.mapper(AbstractDoc.class, "T", NamingPolicy.CAMEL_CASE)));
        checks.add(() -> assertNotNull(asyncExecutor.mapper(AbstractDoc.class, "T", NamingPolicy.CAMEL_CASE)));

        assertAll(checks);
    }

    private static List<Executable> checksOfRefusedReads(final List<Executable> reads) {
        final List<Executable> checks = new ArrayList<>();

        for (final Executable read : reads) {
            checks.add(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read);
                assertTrue(e.getMessage().contains("JpaStyle") && e.getMessage().contains("setters"), e.getMessage());
            });
        }

        return checks;
    }

    private static BatchGetItemRequest batchGetRequest() {
        return BatchGetItemRequest.builder().requestItems(Map.of("J", KeysAndAttributes.builder().keys(List.of(item("id", s("k")))).build())).build();
    }

    @Test
    public void mapperOfAClassNoItemCanBeReadIntoWritesAndRefusesEveryRead() {
        when(client.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        when(client.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder().build());
        when(client.deleteItem(any(DeleteItemRequest.class))).thenReturn(DeleteItemResponse.builder().build());
        when(client.batchWriteItem(any(BatchWriteItemRequest.class))).thenReturn(BatchWriteItemResponse.builder().build());

        final DynamoDBExecutor.Mapper<JpaStyle> mapper = executor.mapper(JpaStyle.class);
        final JpaStyle doc = new JpaStyle("k", "Ann", 0);

        mapper.putItem(doc);
        mapper.batchPutItem(List.of(doc));
        mapper.updateItem(doc);
        mapper.deleteItem(doc);
        mapper.batchDeleteItem(List.of(doc));
        final int sent = mockingDetails(client).getInvocations().size();
        assertTrue(sent >= 5, "every write reached the client: " + sent);

        final Map<String, Condition> noFilter = new HashMap<>();
        assertAll(checksOfRefusedReads(List.of(() -> mapper.getItem(doc), () -> mapper.getItem(doc, true), () -> mapper.getItem(item("id", s("k"))),
                () -> mapper.getItem(GetItemRequest.builder().key(item("id", s("k"))).build()), () -> mapper.batchGetItem(List.of(doc)),
                () -> mapper.batchGetItem(List.of(doc), "NONE"), () -> mapper.batchGetItem(batchGetRequest()),
                () -> mapper.list(QueryRequest.builder().build()), () -> mapper.query(QueryRequest.builder().build()),
                () -> mapper.stream(QueryRequest.builder().build()), () -> mapper.scan(List.of("id")), () -> mapper.scan(noFilter),
                () -> mapper.scan(List.of("id"), noFilter), () -> mapper.scan(ScanRequest.builder().build()))));
        // No read request was sent.
        assertEquals(sent, mockingDetails(client).getInvocations().size());
    }

    @Test
    public void asyncMapperOfAClassNoItemCanBeReadIntoWritesAndRefusesEveryReadOnTheCallingThread() throws Exception {
        when(asyncClient.putItem(any(PutItemRequest.class))).thenReturn(CompletableFuture.completedFuture(PutItemResponse.builder().build()));
        when(asyncClient.updateItem(any(UpdateItemRequest.class))).thenReturn(CompletableFuture.completedFuture(UpdateItemResponse.builder().build()));
        when(asyncClient.deleteItem(any(DeleteItemRequest.class))).thenReturn(CompletableFuture.completedFuture(DeleteItemResponse.builder().build()));
        when(asyncClient.batchWriteItem(any(BatchWriteItemRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build()));

        final AsyncDynamoDBExecutor.Mapper<JpaStyle> mapper = asyncExecutor.mapper(JpaStyle.class);
        final JpaStyle doc = new JpaStyle("k", "Ann", 0);

        mapper.putItem(doc).get(5, TimeUnit.SECONDS);
        mapper.batchPutItem(List.of(doc)).get(5, TimeUnit.SECONDS);
        mapper.updateItem(doc).get(5, TimeUnit.SECONDS);
        mapper.deleteItem(doc).get(5, TimeUnit.SECONDS);
        mapper.batchDeleteItem(List.of(doc)).get(5, TimeUnit.SECONDS);
        final int sent = mockingDetails(asyncClient).getInvocations().size();
        assertTrue(sent >= 5, "every write reached the client: " + sent);

        final Map<String, Condition> noFilter = new HashMap<>();
        assertAll(checksOfRefusedReads(List.of(() -> mapper.getItem(doc), () -> mapper.getItem(doc, true), () -> mapper.getItem(item("id", s("k"))),
                () -> mapper.getItem(GetItemRequest.builder().key(item("id", s("k"))).build()), () -> mapper.batchGetItem(List.of(doc)),
                () -> mapper.batchGetItem(List.of(doc), "NONE"), () -> mapper.batchGetItem(batchGetRequest()),
                () -> mapper.list(QueryRequest.builder().build()), () -> mapper.query(QueryRequest.builder().build()),
                () -> mapper.stream(QueryRequest.builder().build()), () -> mapper.scan(List.of("id")), () -> mapper.scan(noFilter),
                () -> mapper.scan(List.of("id"), noFilter), () -> mapper.scan(ScanRequest.builder().build()))));
        assertEquals(sent, mockingDetails(asyncClient).getInvocations().size());
    }

    @Test
    public void everyReadOfAClassNoItemCanBeReadIntoNamesTheClassAndTheRemedy() {
        final List<Executable> checks = new ArrayList<>();

        for (final Class<?> cls : DynamoDBFix20261214Test.UNREADABLE) {
            checks.add(() -> {
                final DynamoDBExecutor.Mapper<?> mapper = executor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);
                final AsyncDynamoDBExecutor.Mapper<?> asyncMapper = asyncExecutor.mapper(cls, "T", NamingPolicy.CAMEL_CASE);

                for (int i = 0; i < 2; i++) {
                    for (final Executable read : List.<Executable> of(() -> mapper.getItem(item("id", s("k"))),
                            () -> asyncMapper.getItem(item("id", s("k"))))) {
                        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read, cls.getSimpleName());
                        assertTrue(e.getMessage().contains(cls.getSimpleName()) && e.getMessage().contains("setters"), e.getMessage());
                        assertTrue(e.getMessage().contains("no no-args constructor that can be invoked"), e.getMessage());
                    }
                }

                assertThrows(UnsupportedOperationException.class, () -> DynamoDBExecutor.toEntity(item("id", s("k")), cls), cls.getSimpleName());
            });
        }

        assertAll(checks);
    }

    @Test
    public void unreadableClassIsStillWrittenByToItem() {
        assertEquals(item("id", s("k"), "name", s("Ann")), DynamoDBExecutor.toItem(new JpaStyle("k", "Ann", 0)));
    }
}
