package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonWriter;
import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.u.Optional;
import com.mongodb.MongoNamespace;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.FindOneAndDeleteOptions;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.InsertOneModel;

public class MongoCollectionExecutorTest extends MongoCollectionExecutorTestSupport {

    // ---- Accessors and API surface ----

    @Test
    public void testColl() {
        assertSame(mockCollection, executor.coll());
    }

    @Test
    public void testAsync() {
        final AsyncMongoCollectionExecutor asyncExecutor = executor.async();
        assertSame(asyncExecutor, executor.async());
        assertSame(executor, asyncExecutor.sync());
    }

    @Test
    public void testThreeArgQueryForDateExistsOnSyncMapperAndAsyncApis() throws Exception {
        assertNotNull(MongoCollectionExecutor.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
        assertNotNull(MongoCollectionMapper.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
        assertNotNull(AsyncMongoCollectionExecutor.class.getMethod("queryForDate", String.class, Bson.class, Class.class));
    }

    // ---- Null-argument and validation-order contracts ----

    @Test
    public void testReadMethodsRejectNullFilterWithIAE() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson sort = new Document("name", 1);
        final Bson projection = new Document("name", 1);

        assertThrows(IllegalArgumentException.class, () -> executor.findFirst((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(selectPropNames, (Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(selectPropNames, (Bson) null, sort, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(projection, (Bson) null, sort, Document.class));

        assertThrows(IllegalArgumentException.class, () -> executor.list((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.list((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list((Bson) null, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list(selectPropNames, (Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list(selectPropNames, (Bson) null, sort, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list(projection, (Bson) null, sort, 0, 10, Document.class));

        assertThrows(IllegalArgumentException.class, () -> executor.query((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.query((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query((Bson) null, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(selectPropNames, (Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(selectPropNames, (Bson) null, sort, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(projection, (Bson) null, sort, 0, 10, Document.class));

        assertThrows(IllegalArgumentException.class, () -> executor.stream((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.stream((Bson) null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(selectPropNames, (Bson) null, sort, 0, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue("name", (Bson) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull("name", (Bson) null, String.class));
        assertThrows(IllegalArgumentException.class, () -> executor.count((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.count((Bson) null, new CountOptions()));
        assertThrows(IllegalArgumentException.class, () -> executor.exists((Bson) null));
        assertThrows(IllegalArgumentException.class, () -> executor.distinct("name", (Bson) null, String.class));

        verify(mockCollection, never()).find();
        verify(mockCollection, never()).find(any(Bson.class));
        verify(mockCollection, never()).countDocuments(any(Bson.class));
        verify(mockCollection, never()).countDocuments(any(Bson.class), any(CountOptions.class));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testTypedReadAndModifyMethodsRejectNullRowTypeWithIAE() {
        final Collection<String> selectPropNames = Arrays.asList("name");
        final Bson filter = new Document("id", 1);
        final Bson sort = new Document("name", 1);
        final Bson projection = new Document("name", 1);
        final Document update = new Document("$set", new Document("a", 1));

        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(selectPropNames, filter, sort, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findFirst(projection, filter, sort, null));
        assertThrows(IllegalArgumentException.class, () -> executor.query(selectPropNames, filter, sort, 0, 10, null));
        assertThrows(IllegalArgumentException.class, () -> executor.query(projection, filter, sort, 0, 10, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, update, (FindOneAndUpdateOptions) null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndUpdate(filter, Arrays.asList(update), (FindOneAndUpdateOptions) null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndReplace(filter, new Document("a", 1), (FindOneAndReplaceOptions) null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete(filter, (FindOneAndDeleteOptions) null, null));
        assertThrows(IllegalArgumentException.class, () -> executor.findOneAndDelete(filter, (Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.mapReduce("function(){}", "function(k,v){}", null));
    }

    @SuppressWarnings({ "unchecked", "deprecation" })
    @Test
    public void testDriverFactoriesRejectNullArgumentsBeforeOpeningPublishersOrCursors() {
        assertThrows(IllegalArgumentException.class, () -> executor.watch((Class<Document>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.watch((List<? extends Bson>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.watch(List.of(), null));
        assertThrows(IllegalArgumentException.class, () -> executor.distinct("category", (Class<String>) null));
        assertThrows(IllegalArgumentException.class, () -> executor.aggregate(null, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.mapReduce("", "function(k, v) { return 1; }", Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.mapReduce("function() { emit(1, 1); }", "", Document.class));

        verify(mockCollection, never()).watch((Class<Document>) any());
        verify(mockCollection, never()).aggregate(anyList(), eq(Document.class));
    }

    @Test
    public void testValidatesEmptyCollectionNameBeforeResultType() {
        final MongoDB database = new MongoDB(mock(MongoDatabase.class));

        assertArgument("collectionName", () -> database.collection("", null));
        assertArgument("collectionName", () -> database.collectionMapper("", null));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testValidatesAllBatchElementsBeforeConvertingBeansOrCallingDriver() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final MongoCollectionExecutor exec = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));
        final ValidationBean bean = new ValidationBean();

        assertThrows(IllegalArgumentException.class, () -> exec.insertMany(Arrays.asList(bean, null)));
        assertThrows(IllegalArgumentException.class, () -> exec.bulkInsert(Arrays.asList(bean, null)));
        assertThrows(IllegalArgumentException.class, () -> exec.updateMany(new Document(), Arrays.asList(bean, null)));
        assertThrows(IllegalArgumentException.class, () -> exec.bulkWrite(Arrays.asList(new InsertOneModel<>(new Document()), null)));

        assertEquals(0, bean.readCount);
        verifyNoInteractions(collection);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testValidatesReadArgumentsBeforeAccessingCollection() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final MongoCollectionExecutor exec = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));

        assertArgument("filter", () -> exec.list((Bson) null, -1, -1, null));
        assertArgument("offset", () -> exec.list(new Document(), -1, -1, null));
        assertArgument("count", () -> exec.list(new Document(), 0, -1, null));
        assertArgument("rowType", () -> exec.list(new Document(), 0, 0, null));
        verifyNoInteractions(collection);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testValidatesWritePayloadBeforeResultType() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final MongoCollectionExecutor exec = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));

        assertArgument("update", () -> exec.findOneAndUpdate(new Document(), (Object) null, (Class<?>) null));
        assertArgument("objList", () -> exec.findOneAndUpdate(new Document(), (Collection<?>) null, (Class<?>) null));
        assertArgument("replacement", () -> exec.findOneAndReplace(new Document(), null, (Class<?>) null));
        verifyNoInteractions(collection);
    }

    // ---- Codec, map extraction, and selected-property null validation ----

    @Test
    public void testCodecRegistryRejectsNullClassAndRetainsIgnoredNullRegistry() {
        final MongoDBBase.GeneralCodecRegistry registry = new MongoDBBase.GeneralCodecRegistry();

        assertArgument("clazz", () -> registry.get(null));
        assertArgument("clazz", () -> registry.get(null, (CodecRegistry) null));
        assertSame(registry.get(String.class), registry.get(String.class, (CodecRegistry) null));
    }

    @Test
    public void testBeanCodecValidatesArgumentsBeforeReadingBeanOrWritingBson() {
        final MongoDBBase.GeneralCodec<ValidationBean> codec = new MongoDBBase.GeneralCodec<>(ValidationBean.class);
        final BsonWriter writer = mock(BsonWriter.class);
        final ValidationBean bean = new ValidationBean();

        assertArgument("writer", () -> codec.encode(null, null, null));
        assertArgument("value", () -> codec.encode(writer, null, null));
        assertArgument("encoderContext", () -> codec.encode(writer, bean, null));
        assertArgument("reader", () -> codec.decode(null, null));

        assertEquals(0, bean.readCount);
        verifyNoInteractions(writer);
    }

    @Test
    public void testScalarCodecRetainsUnusedNullContexts() {
        final MongoDBBase.GeneralCodec<String> codec = new MongoDBBase.GeneralCodec<>(String.class);
        final BsonDocument document = new BsonDocument();
        final BsonDocumentWriter writer = new BsonDocumentWriter(document);
        writer.writeStartDocument();
        writer.writeName("value");
        codec.encode(writer, "test", null);
        writer.writeEndDocument();

        final BsonDocumentReader reader = new BsonDocumentReader(document);
        reader.readStartDocument();
        reader.readName();
        assertEquals("test", codec.decode(reader, null));
        reader.readEndDocument();
    }

    @Test
    public void testScalarCodecRetainsWriterDependentNullHandling() {
        final MongoDBBase.GeneralCodec<String> codec = new MongoDBBase.GeneralCodec<>(String.class);
        final BsonWriter writer = mock(BsonWriter.class);
        codec.encode(writer, null, null);
        verify(writer).writeString(null);

        final BsonDocumentWriter strictWriter = new BsonDocumentWriter(new BsonDocument());
        strictWriter.writeStartDocument();
        strictWriter.writeName("value");
        assertThrows(IllegalArgumentException.class, () -> codec.encode(strictWriter, null, null));
    }

    @Test
    public void testEmptyBeanDocumentRetainsUnusedNullDecoderContext() {
        final MongoDBBase.GeneralCodec<ValidationBean> codec = new MongoDBBase.GeneralCodec<>(ValidationBean.class);

        assertNotNull(codec.decode(new BsonDocumentReader(new BsonDocument()), null));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testInferredMapColumnsRejectNullRowsBeforeReadingAnyMap() {
        final Map<String, Object> row = mock(Map.class);

        assertArgument("row", () -> MongoDBBase.extractData(Arrays.asList(row, null)));
        verifyNoInteractions(row);
        assertEquals(0, MongoDBBase.extractData(Arrays.asList(null, null)).size());
        assertEquals(0, MongoDBBase.extractData((List<?>) null).size());
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testSelectedNullPropertyIsRejectedOnlyWhenExtractingScalarResult() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> iterable = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(iterable);
        final MongoCollectionExecutor exec = new MongoCollectionExecutor(collection, mock(AsyncExecutor.class));
        final Document row = new Document("value", "test");
        when(iterable.first()).thenReturn(row);

        assertArgument("propName", () -> exec.findFirst(Collections.singletonList(null), new Document(), String.class));
        assertSame(row, exec.findFirst(Collections.singletonList(null), new Document(), Document.class).get());

        when(iterable.first()).thenReturn(null);
        assertTrue(exec.findFirst(Collections.singletonList(null), new Document(), String.class).isEmpty());
    }

    @Test
    public void testScalarMapperDefersNullPropertyValidationUntilARealRowArrives() throws Exception {
        final Method factory = MongoCollectionExecutor.class.getDeclaredMethod("singleFieldScalarMapper", String.class, Class.class);
        factory.setAccessible(true);
        @SuppressWarnings("unchecked")
        final Function<Document, String> mapper = (Function<Document, String>) factory.invoke(null, null, String.class);

        assertNull(mapper.apply(null));
        assertArgument("propName", () -> mapper.apply(new Document("name", "Ada")));
    }

    // ---- Driver boundaries and debug logging ----

    @Test
    public void testNonListProjectionUsesFieldsInEncounterOrder() {
        final Document filter = new Document("active", true);
        final Document result = new Document("name", "Pat").append("age", 30);
        when(mockFindIterable.first()).thenReturn(result);
        assertSame(result, executor.findFirst(new LinkedHashSet<>(List.of("name", "age")), filter, Document.class).get());

        final ArgumentCaptor<Bson> projection = ArgumentCaptor.forClass(Bson.class);
        verify(mockFindIterable).projection(projection.capture());
        final BsonDocument fields = projection.getValue().toBsonDocument();
        assertEquals(List.of("name", "age"), List.copyOf(fields.keySet()));
        assertEquals(BsonDocument.parse("{name:1,age:1}"), fields);
    }

    @Test
    public void testEmptyProjectionHasNoScalarButIsAValidZeroColumnRow() {
        when(mockFindIterable.first()).thenReturn(new Document());
        assertTrue(executor.findFirst(new Document(), String.class).isEmpty());
        assertEquals(0, executor.findFirst(new Document(), String[].class).get().length);
    }

    @Test
    public void testDottedColumnsRetainPositionOfNullRow() {
        final var rows = Arrays.asList(new Document("a", new Document("city", "Paris")), null);
        final var data = MongoCollectionSupport.extractDottedColumns(List.of("a.city"), rows, Document.class);
        assertEquals(Arrays.asList("Paris", null), data.getColumn("a.city"));
    }

    @Test
    public void testExecuteQueryLogsWhenDebugIsEnabled() throws Exception {
        when(mockCollection.getNamespace()).thenReturn(new MongoNamespace("demo", "people")).thenReturn(null);
        when(mockFindIterable.first()).thenReturn(new Document("name", "Ada"), new Document("name", "Lin"));

        try (AutoCloseable ignored = TestLogging.enableDebug(MongoCollectionExecutor.class)) {
            assertTrue(LoggerFactory.getLogger(MongoCollectionExecutor.class).isDebugEnabled());
            final Optional<String> found = executor.findFirst((Bson) null, new Document("id", "1"), (Bson) null, String.class);
            assertEquals("Ada", found.orElse(null));
            assertEquals("Lin", executor.findFirst((Bson) null, new Document("id", "2"), (Bson) null, String.class).get());
        }

        verify(mockCollection, times(2)).find(any(Bson.class));
        verify(mockCollection, times(2)).getNamespace();
    }

    // ---- Helpers and fixtures ----

    private static void assertArgument(final String parameter, final Executable action) {
        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, action);
        assertTrue(exception.getMessage().contains(parameter), exception.getMessage());
    }

    public static class ValidationBean {
        private int readCount;
        private String name;
        private String value;

        public String getName() {
            readCount++;
            return name == null ? "name" : name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getValue() {
            readCount++;
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }
}
