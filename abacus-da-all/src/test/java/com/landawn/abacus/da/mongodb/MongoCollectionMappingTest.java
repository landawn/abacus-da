package com.landawn.abacus.da.mongodb;

import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.DAY;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.LOCAL_AT;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.LOCAL_DAY;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.LOCAL_TIME;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.OID_HEX;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.assertEntity;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.assertEntityDataset;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.dayDoc;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.entityDoc;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.expectedRecord;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.firstOf;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.longBoxDoc;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.mockCollectionReturning;
import static com.landawn.abacus.da.mongodb.MongoMappingFixtures.recordDoc;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.SimpleTimeZone;
import java.util.TimeZone;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.mongodb.MongoMappingFixtures.LongBox;
import com.landawn.abacus.da.mongodb.MongoMappingFixtures.MappedEntity;
import com.landawn.abacus.da.mongodb.MongoMappingFixtures.MappedRecord;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Triple;

public class MongoCollectionMappingTest extends MongoCollectionExecutorTestSupport {

    private static final List<Class<?>> ROUTING_TYPES = Arrays.asList(String.class, int.class, Integer.class, boolean.class, Date.class, byte[].class,
            ObjectId.class, Decimal128.class, Binary.class, Code.class, Symbol.class, BsonString.class, BsonInt32.class, BsonValue.class, BsonArray.class,
            BsonDocument.class, RawBsonDocument.class, Document.class, Map.class, Object.class, Bson.class, Object[].class, String[].class, List.class,
            Holder.class, MutableBoolean.class, Triple.class, GregorianCalendar.class, ByteBuffer.class, TimeZone.class, SimpleTimeZone.class, Item.class);

    @Test
    public void testEntityReadPathsConvertDecodedValuesToDeclaredTypes() {
        final MongoCollectionExecutor exec = new MongoCollectionExecutor(mockCollectionReturning(entityDoc()), mockAsyncExecutor);
        final Bson filter = new Document();
        final Bson update = new Document("$set", new Document("x", 1));
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document()));
        final Class<MappedEntity> type = MappedEntity.class;

        assertAll(() -> assertEntity("list", exec.list(filter, type).get(0)),
                () -> assertEntity("list(Collection)", exec.list(Arrays.asList("nums", "day"), filter, type).get(0)),
                () -> assertEntity("findFirst", exec.findFirst(filter, type).get()),
                () -> assertEntity("get(ObjectId)", exec.get(new ObjectId(OID_HEX), type).get()), () -> assertEntity("gett(String)", exec.gett(OID_HEX, type)),
                () -> assertEntity("stream", firstOf(exec.stream(filter, type))),
                () -> assertEntity("stream(Collection)", firstOf(exec.stream(Arrays.asList("nums", "day"), filter, type))),
                () -> assertEntity("aggregate", firstOf(exec.aggregate(pipeline, type))),
                () -> assertEntity("findOneAndUpdate", exec.findOneAndUpdate(filter, update, type)),
                () -> assertEntity("findOneAndDelete", exec.findOneAndDelete(filter, type)),
                () -> assertEntityDataset("query(Bson, Class)", exec.query(filter, type)));
    }

    @Test
    public void testGenericSubclassRowsOnEveryReadPath() {
        final MongoCollectionExecutor boxExec = new MongoCollectionExecutor(mockCollectionReturning(longBoxDoc()), mockAsyncExecutor);
        final Bson filter = new Document();
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document()));
        final Class<LongBox> boxType = LongBox.class;

        assertAll(() -> assertEquals((Object) 9L, boxExec.list(filter, boxType).get(0).getValue(), "list"),
                () -> assertEquals((Object) 9L, boxExec.findFirst(filter, boxType).get().getValue(), "findFirst"),
                () -> assertEquals((Object) 9L, firstOf(boxExec.stream(filter, boxType)).getValue(), "stream"),
                () -> assertEquals((Object) 9L, firstOf(boxExec.aggregate(pipeline, boxType)).getValue(), "aggregate"),
                () -> assertEquals((Object) 9L, boxExec.findOneAndDelete(filter, boxType).getValue(), "findOneAndDelete"));
    }

    @Test
    public void testLocalJavaTimeSingleFieldRowsAreReadInUtcOnEveryReadPath() {
        final MongoCollectionExecutor dayExec = new MongoCollectionExecutor(mockCollectionReturning(dayDoc()), mockAsyncExecutor);
        final Bson filter = new Document();
        final List<Document> pipeline = Arrays.asList(new Document("$project", new Document("day", 1)));

        assertAll(() -> assertEquals(Arrays.asList(LOCAL_DAY), dayExec.list(filter, LocalDate.class), "list"),
                () -> assertEquals(LOCAL_DAY, dayExec.findFirst(filter, LocalDate.class).get(), "findFirst"),
                () -> assertEquals(LOCAL_DAY, firstOf(dayExec.stream(filter, LocalDate.class)), "stream"),
                () -> assertEquals(LOCAL_DAY, firstOf(dayExec.aggregate(pipeline, LocalDate.class)), "aggregate"),
                () -> assertEquals(LOCAL_DAY, dayExec.findOneAndDelete(filter, LocalDate.class), "findOneAndDelete"));
    }

    @Test
    public void testLocalJavaTimeSingleValuesAreReadInUtcOnEveryReadPath() {
        final MongoCollectionExecutor exec = new MongoCollectionExecutor(mockCollectionReturning(entityDoc()), mockAsyncExecutor);
        final Bson filter = new Document();
        final List<String> day = Arrays.asList("day");

        assertAll(() -> assertEquals(LOCAL_DAY, exec.queryForSingleValue("day", filter, LocalDate.class).get(), "queryForSingleValue LocalDate"),
                () -> assertEquals(LOCAL_AT, exec.queryForSingleValue("at", filter, LocalDateTime.class).get(), "queryForSingleValue LocalDateTime"),
                () -> assertEquals(LOCAL_TIME, exec.queryForSingleValue("time", filter, LocalTime.class).get(), "queryForSingleValue LocalTime"),
                () -> assertEquals(LOCAL_DAY, exec.queryForSingleNonNull("day", filter, LocalDate.class).get(), "queryForSingleNonNull"),
                () -> assertEquals(LOCAL_DAY, exec.findFirst(day, filter, LocalDate.class).get(), "findFirst(Collection)"),
                () -> assertEquals(Arrays.asList(LOCAL_DAY), exec.list(day, filter, LocalDate.class), "list(Collection)"),
                () -> assertEquals(LOCAL_DAY, firstOf(exec.stream(day, filter, LocalDate.class)), "stream(Collection)"),
                () -> assertEquals(DAY, exec.queryForSingleValue("day", filter, Date.class).get(), "Date"),
                () -> assertEquals(DAY.toInstant(), exec.queryForSingleValue("day", filter, Instant.class).get(), "Instant"));
    }

    @Test
    public void testRecordRowsOnEveryReadPath() {
        final MongoCollectionExecutor recordExec = new MongoCollectionExecutor(mockCollectionReturning(recordDoc()), mockAsyncExecutor);
        final Bson filter = new Document();
        final List<Document> pipeline = Arrays.asList(new Document("$match", new Document()));
        final Class<MappedRecord> recordType = MappedRecord.class;
        final MappedRecord expected = expectedRecord();

        assertAll(() -> assertEquals(expected, recordExec.list(filter, recordType).get(0), "list"),
                () -> assertEquals(expected, recordExec.findFirst(filter, recordType).get(), "findFirst"),
                () -> assertEquals(expected, recordExec.get(OID_HEX, recordType).get(), "get(String)"),
                () -> assertEquals(expected, firstOf(recordExec.stream(filter, recordType)), "stream"),
                () -> assertEquals(expected, firstOf(recordExec.aggregate(pipeline, recordType)), "aggregate"),
                () -> assertEquals(expected, recordExec.findOneAndDelete(filter, recordType), "findOneAndDelete"),
                () -> assertEquals(Arrays.asList(4L), recordExec.query(filter, recordType).getColumn("nums").get(0), "query Dataset"));
    }

    @Test
    public void testTypedFindAndModifyWithDocumentAssignableRowTypeReturnsRawDocument() {
        final Document filter = new Document("id", 1);
        final Document update = new Document("$set", new Document("a", 1));
        final Document returnedDoc = new Document("_id", new ObjectId()).append("a", 1).append("b", 2);

        when(mockCollection.findOneAndUpdate(any(Bson.class), any(Bson.class))).thenReturn(returnedDoc);
        when(mockCollection.findOneAndUpdate(any(Bson.class), anyList())).thenReturn(returnedDoc);
        when(mockCollection.findOneAndReplace(any(Bson.class), any(Document.class))).thenReturn(returnedDoc);
        when(mockCollection.findOneAndDelete(any(Bson.class))).thenReturn(returnedDoc);

        assertSame(returnedDoc, executor.findOneAndUpdate(filter, update, Object.class));
        assertSame(returnedDoc, executor.findOneAndUpdate(filter, Arrays.asList(update), Object.class));
        assertSame(returnedDoc, executor.findOneAndReplace(filter, new Document("a", 1), Bson.class));
        assertSame(returnedDoc, executor.findOneAndDelete(filter, Map.class));
        assertSame(returnedDoc, executor.findOneAndDelete(filter, Document.class));
    }

    @Test
    public void testSingleValueRoutingMatchesTheReadRowRule() throws Exception {
        final Method isBeanRowType = MongoDBBase.class.getDeclaredMethod("isBeanRowType", Class.class);
        isBeanRowType.setAccessible(true);
        final Method isSingleValueType = MongoCollectionExecutor.class.getDeclaredMethod("isSingleValueType", Class.class);
        isSingleValueType.setAccessible(true);

        for (final Class<?> type : ROUTING_TYPES) {
            final Type<?> t = N.typeOf(type);
            final boolean oneValue = !(t.isObjectArray() || t.isCollection() || t.isMap() || (Boolean) isBeanRowType.invoke(null, type));

            assertEquals(oneValue, isSingleValueType.invoke(null, type), type::getName);
            assertEquals(!type.isAssignableFrom(Document.class) && oneValue, MongoCollectionSupport.isSingleValueRowType(type), type::getName);
        }

        assertTrue((Boolean) isSingleValueType.invoke(null, TimeZone.class));
        assertTrue((Boolean) isSingleValueType.invoke(null, SimpleTimeZone.class));
        assertTrue(MongoCollectionSupport.isSingleValueRowType(Code.class));
        assertTrue(MongoCollectionSupport.isSingleValueRowType(BsonString.class));
        assertTrue(MongoCollectionSupport.isSingleValueRowType(TimeZone.class));
        assertTrue(MongoCollectionSupport.isSingleValueRowType(SimpleTimeZone.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(BsonDocument.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(BsonArray.class));
        assertFalse((Boolean) isSingleValueType.invoke(null, Item.class));
        assertFalse(MongoCollectionSupport.isSingleValueRowType(Item.class));
    }

    // ---- Fixtures ----

    public static class Item {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }
}
