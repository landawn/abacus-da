package com.landawn.abacus.da.mongodb.reactivestreams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;

import com.landawn.abacus.da.MockitoTestBase;
import com.mongodb.reactivestreams.client.MongoCollection;
import com.mongodb.reactivestreams.client.MongoDatabase;

public class MongoDBTest extends MockitoTestBase {

    @Mock
    private MongoDatabase mockDatabase;

    @Mock
    private MongoCollection<Document> mockCollection;

    private MongoDB mongoDB;

    @BeforeEach
    public void setUp() {
        when(mockDatabase.withCodecRegistry(any(CodecRegistry.class))).thenReturn(mockDatabase);
        mongoDB = new MongoDB(mockDatabase);
    }

    // Constructor & db()

    @Test
    public void testConstructorRejectsNullDatabase() {
        assertThrows(IllegalArgumentException.class, () -> new MongoDB(null));
    }

    @Test
    public void testDb() {
        final MongoDatabase result = mongoDB.db();
        assertEquals(mockDatabase, result);
    }

    // collection(...)

    @Test
    public void testCollectionWithName() {
        final String collectionName = "testCollection";
        when(mockDatabase.getCollection(collectionName)).thenReturn(mockCollection);

        final MongoCollection<Document> result = mongoDB.collection(collectionName);

        assertEquals(mockCollection, result);
        verify(mockDatabase).getCollection(collectionName);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCollectionWithNameAndRowType() {
        final String collectionName = "userCollection";
        final Class<User> rowType = User.class;
        final MongoCollection<User> mockUserCollection = mock(MongoCollection.class);

        when(mockDatabase.getCollection(collectionName, rowType)).thenReturn(mockUserCollection);

        final MongoCollection<User> result = mongoDB.collection(collectionName, rowType);

        assertEquals(mockUserCollection, result);
        verify(mockDatabase).getCollection(collectionName, rowType);
    }

    @Test
    public void testValidatesEmptyCollectionNameBeforeResultType() {
        final IllegalArgumentException collEx = assertThrows(IllegalArgumentException.class, () -> mongoDB.collection("", null));
        assertTrue(collEx.getMessage().contains("collectionName"), collEx.getMessage());

        final IllegalArgumentException mapperEx = assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionMapper("", null));
        assertTrue(mapperEx.getMessage().contains("collectionName"), mapperEx.getMessage());
    }

    // collectionExecutor(...)

    @Test
    public void testCollExecutorWithCollectionName() {
        final String collectionName = "executorTest";
        when(mockDatabase.getCollection(collectionName)).thenReturn(mockCollection);

        final MongoCollectionExecutor executor = mongoDB.collectionExecutor(collectionName);

        assertNotNull(executor);
        assertEquals(mockCollection, executor.coll());
        verify(mockDatabase).getCollection(collectionName);
    }

    @Test
    public void testCollExecutorWithNullCollectionName() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionExecutor((String) null));
    }

    @Test
    public void testMultipleCollExecutorCallsReturnNewInstances() {
        final String collectionName = "testCollection";
        when(mockDatabase.getCollection(collectionName)).thenReturn(mockCollection);

        final MongoCollectionExecutor executor1 = mongoDB.collectionExecutor(collectionName);
        final MongoCollectionExecutor executor2 = mongoDB.collectionExecutor(collectionName);

        assertNotNull(executor1);
        assertNotNull(executor2);
        assertNotSame(executor1, executor2, "Each call should return a new executor instance");
    }

    @Test
    public void testCollExecutorWithMongoCollection() {
        final MongoCollectionExecutor executor = mongoDB.collectionExecutor(mockCollection);

        assertNotNull(executor);
        assertEquals(mockCollection, executor.coll());
    }

    @Test
    public void testCollExecutorWithNullMongoCollection() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionExecutor((MongoCollection<Document>) null));
    }

    @Test
    public void testSuppliedCollectionIsUsedAsIsWithItsOwnCodecRegistry() {
        // The supplied collection is wrapped as-is and does not receive this instance's framework codec registry.
        assertSame(mockCollection, mongoDB.collectionExecutor(mockCollection).coll());
        assertSame(mockCollection, mongoDB.collectionMapper(mockCollection, TestEntity.class).collectionExecutor().coll());
        verify(mockCollection, never()).withCodecRegistry(any());
    }

    // collectionMapper(...)

    @Test
    public void testCollMapperWithRowType() {
        final Class<TestEntity> rowType = TestEntity.class;
        final String expectedCollectionName = "TestEntity";

        when(mockDatabase.getCollection(expectedCollectionName)).thenReturn(mockCollection);

        final MongoCollectionMapper<TestEntity> mapper = mongoDB.collectionMapper(rowType);

        assertNotNull(mapper);
        assertNotNull(mapper.collectionExecutor());
        verify(mockDatabase).getCollection(expectedCollectionName);
    }

    @Test
    public void testCollectionNamesForDifferentTypes() {
        when(mockDatabase.getCollection(anyString())).thenReturn(mockCollection);

        final MongoCollectionMapper<TestEntity> firstMapper = mongoDB.collectionMapper(TestEntity.class);
        final MongoCollectionMapper<AnotherEntity> secondMapper = mongoDB.collectionMapper(AnotherEntity.class);

        assertNotNull(firstMapper);
        assertNotNull(secondMapper);

        verify(mockDatabase).getCollection("TestEntity");
        verify(mockDatabase).getCollection("AnotherEntity");
    }

    @Test
    public void testCollMapperWithCollectionNameAndRowType() {
        final String collectionName = "customCollection";
        final Class<TestEntity> rowType = TestEntity.class;

        when(mockDatabase.getCollection(collectionName)).thenReturn(mockCollection);

        final MongoCollectionMapper<TestEntity> mapper = mongoDB.collectionMapper(collectionName, rowType);

        assertNotNull(mapper);
        assertNotNull(mapper.collectionExecutor());
        verify(mockDatabase).getCollection(collectionName);
    }

    @Test
    public void testCollMapperWithNullCollectionName() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionMapper((String) null, TestEntity.class));
    }

    @Test
    public void testCollMapperWithNullRowType() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionMapper("collection", null));
    }

    @Test
    public void testMultipleCollMapperCallsReturnNewInstances() {
        final String collectionName = "testCollection";
        final Class<TestEntity> rowType = TestEntity.class;

        when(mockDatabase.getCollection(collectionName)).thenReturn(mockCollection);

        final MongoCollectionMapper<TestEntity> firstMapper = mongoDB.collectionMapper(collectionName, rowType);
        final MongoCollectionMapper<TestEntity> secondMapper = mongoDB.collectionMapper(collectionName, rowType);

        assertNotNull(firstMapper);
        assertNotNull(secondMapper);
        assertNotSame(firstMapper, secondMapper, "Each call should return a new mapper instance");
    }

    @Test
    public void testCollMapperWithMongoCollectionAndRowType() {
        final Class<TestEntity> rowType = TestEntity.class;

        final MongoCollectionMapper<TestEntity> mapper = mongoDB.collectionMapper(mockCollection, rowType);

        assertNotNull(mapper);
        assertNotNull(mapper.collectionExecutor());
        assertEquals(mockCollection, mapper.collectionExecutor().coll());
    }

    @Test
    public void testCollMapperWithNullMongoCollection() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionMapper((MongoCollection<Document>) null, TestEntity.class));
    }

    @Test
    public void testCollMapperWithMongoCollectionAndNullRowType() {
        assertThrows(IllegalArgumentException.class, () -> mongoDB.collectionMapper(mockCollection, null));
    }

    // Row and entity mapping

    @Test
    public void testReadRow() {
        final Document doc = new Document("id", "1").append("value", "test");
        final TestEntity entity = MongoDB.readRow(doc, TestEntity.class);

        assertEquals("1", entity.getId());
        assertEquals("test", entity.getValue());
    }

    // Helper classes for testing

    static class User {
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

    static class TestEntity {
        private String id;
        private String value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    static class AnotherEntity {
        private String id;
        private int count;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }
    }
}
