package com.landawn.abacus.da.aws.dynamodb;

import org.junit.jupiter.api.BeforeEach;
import org.mockito.Mock;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;

abstract class DynamoDBExecutorTestSupport extends MockitoTestBase {

    @Mock
    protected AmazonDynamoDBClient mockDynamoDBClient;

    protected DynamoDBExecutor executor;

    @BeforeEach
    public void setUp() {
        executor = new DynamoDBExecutor(mockDynamoDBClient);
    }

    @Table(name = "TestTable")
    public static class ObjectArrayPropsEntity {
        @Id
        private String id;
        private String[] tags;
        private Object[] values;
        private Integer[] nums;
        private String[] emptyTags;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String[] getTags() {
            return tags;
        }

        public void setTags(final String[] tags) {
            this.tags = tags;
        }

        public Object[] getValues() {
            return values;
        }

        public void setValues(final Object[] values) {
            this.values = values;
        }

        public Integer[] getNums() {
            return nums;
        }

        public void setNums(final Integer[] nums) {
            this.nums = nums;
        }

        public String[] getEmptyTags() {
            return emptyTags;
        }

        public void setEmptyTags(final String[] emptyTags) {
            this.emptyTags = emptyTags;
        }
    }

    @Table(name = "TestTable")
    protected static class TestEntity {
        @Id
        private String id;
        private String name;
        private String firstName;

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

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }
    }

    @Entity
    public static class ReadOnlyPropBaseEntity {
        @Id
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getComputed() {
            return "computed:" + id;
        }
    }

    @Table(name = "TestTable")
    public static class ReadOnlyPropSubEntity extends ReadOnlyPropBaseEntity {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    /** A value type whose string form is empty, so it converts to an empty {@code S} key attribute. */
    public static final class BlankKeyValue {
        @Override
        public String toString() {
            return "";
        }
    }
}
