package com.landawn.abacus.da.aws.dynamodb.v2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verifyNoInteractions;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.Mock;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.util.NamingPolicy;

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.AttributeValueUpdate;

/**
 * Mapper key-attribute rules of the SDK v2 sync and async mappers: a non-ID property that maps to a key attribute name is
 * refused (a put wrote its value over the validated key, an update dropped it), and the same-class fast paths of
 * {@code encodeEntityItem}/{@code createUpdateItem} produce exactly what the generic {@code toItem}/{@code toUpdateItem} path
 * (taken for subclass instances) produces.
 */
public class DynamoDBV2MapperKeyAttributeTest extends DynamoDBExecutorTestSupport {

    private static final NamingPolicy[] POLICIES = { NamingPolicy.CAMEL_CASE, NamingPolicy.NO_CHANGE, NamingPolicy.SNAKE_CASE,
            NamingPolicy.SCREAMING_SNAKE_CASE };

    @Mock
    private DynamoDbAsyncClient mockAsyncClient;

    /** The second {@code @Column("PK")} collides with the partition key's attribute. */
    @Table(name = "ShadowTable")
    public static class ShadowedKeyEntity {
        @Id
        @Column("PK")
        private String userId;
        @Id
        private String sortKey;
        private String firstName;
        @Column("PK")
        private String shadow;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getSortKey() {
            return sortKey;
        }

        public void setSortKey(final String sortKey) {
            this.sortKey = sortKey;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getShadow() {
            return shadow;
        }

        public void setShadow(final String shadow) {
            this.shadow = shadow;
        }
    }

    /** Collides only under a naming policy: SNAKE_CASE turns {@code userId} into the key attribute {@code user_id}. */
    @Table(name = "PolicyTable")
    public static class PolicyAliasEntity {
        @Id
        @Column("user_id")
        private String id;
        private String userId;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    /** A subclass of a valid mapper class whose extra property maps to the key attribute {@code id}. */
    @Table(name = "TestTable")
    public static class KeyAliasSubEntity extends TestEntity {
        @Column("id")
        private String legacyId;

        public String getLegacyId() {
            return legacyId;
        }

        public void setLegacyId(final String legacyId) {
            this.legacyId = legacyId;
        }
    }

    /** Composite key declared after a non-key property, plus scalar, binary, container, {@code @Column} and null properties. */
    @Table(name = "ParityTable")
    public static class ParityEntity {
        private String note;
        @Id
        @Column("PK")
        private String userId;
        private Integer count;
        private Boolean active;
        @Id
        private Long sortKey;
        @Column("display")
        private String displayName;
        private byte[] blob;
        private List<String> tags;
        private Map<String, Object> attrs;
        private String missing;

        public String getNote() {
            return note;
        }

        public void setNote(final String note) {
            this.note = note;
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public Integer getCount() {
            return count;
        }

        public void setCount(final Integer count) {
            this.count = count;
        }

        public Boolean getActive() {
            return active;
        }

        public void setActive(final Boolean active) {
            this.active = active;
        }

        public Long getSortKey() {
            return sortKey;
        }

        public void setSortKey(final Long sortKey) {
            this.sortKey = sortKey;
        }

        public String getDisplayName() {
            return displayName;
        }

        public void setDisplayName(final String displayName) {
            this.displayName = displayName;
        }

        public byte[] getBlob() {
            return blob;
        }

        public void setBlob(final byte[] blob) {
            this.blob = blob;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }

        public Map<String, Object> getAttrs() {
            return attrs;
        }

        public void setAttrs(final Map<String, Object> attrs) {
            this.attrs = attrs;
        }

        public String getMissing() {
            return missing;
        }

        public void setMissing(final String missing) {
            this.missing = missing;
        }
    }

    /** Declares no property of its own, so its items must be exactly those of a {@link ParityEntity} with the same values. */
    @Table(name = "ParityTable")
    public static class ParitySubEntity extends ParityEntity {
    }

    private static <E extends ParityEntity> E fill(final E e) {
        e.setNote("n");
        e.setUserId("u1");
        e.setCount(7);
        e.setActive(Boolean.TRUE);
        e.setSortKey(42L);
        e.setDisplayName("Ada");
        e.setBlob(new byte[] { 1, 2, 3 });
        e.setTags(List.of("a", "b"));
        final Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("k", 1);
        attrs.put("s", "v");
        e.setAttrs(attrs);
        return e;
    }

    @Test
    public void testMapper_RejectsNonKeyPropertyWithKeyColumnName_SyncAndAsync() {
        final AsyncDynamoDBExecutor asyncExecutor = new AsyncDynamoDBExecutor(mockAsyncClient);

        for (final NamingPolicy np : POLICIES) {
            final IllegalArgumentException syncEx = assertThrows(IllegalArgumentException.class,
                    () -> executor.mapper(ShadowedKeyEntity.class, "ShadowTable", np));
            assertTrue(syncEx.getMessage().contains("'shadow'") && syncEx.getMessage().contains("'PK'") && syncEx.getMessage().contains("'userId'"),
                    syncEx.getMessage());

            final IllegalArgumentException asyncEx = assertThrows(IllegalArgumentException.class,
                    () -> asyncExecutor.mapper(ShadowedKeyEntity.class, "ShadowTable", np));
            assertTrue(asyncEx.getMessage().contains("'shadow'") && asyncEx.getMessage().contains("'PK'"), asyncEx.getMessage());
        }

        assertThrows(IllegalArgumentException.class, () -> executor.mapper(ShadowedKeyEntity.class));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(ShadowedKeyEntity.class));
    }

    @Test
    public void testMapper_RejectsNamingPolicyAliasOfKeyAttribute_OnlyUnderThatPolicy() {
        final AsyncDynamoDBExecutor asyncExecutor = new AsyncDynamoDBExecutor(mockAsyncClient);

        assertThrows(IllegalArgumentException.class, () -> executor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.SNAKE_CASE));
        assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.SNAKE_CASE));

        // Under CAMEL_CASE the property keeps the attribute name userId, which is not the key attribute user_id.
        assertNotNull(executor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.CAMEL_CASE));
        assertNotNull(asyncExecutor.mapper(PolicyAliasEntity.class, "PolicyTable", NamingPolicy.CAMEL_CASE));
    }

    /**
     * A subclass instance whose extra property maps to the key attribute is refused by put, batch put and update before any
     * request is sent; before, the put item carried {@code id = legacyId} (the unvalidated value) while the update dropped it.
     */
    @Test
    public void testMapper_SubclassWithKeyAttributeAliasIsRefusedByPutAndUpdate_SyncAndAsync() {
        final KeyAliasSubEntity sub = new KeyAliasSubEntity();
        sub.setId("real-key");
        sub.setName("Alice");
        sub.setLegacyId("legacy-key");

        final DynamoDBExecutor.Mapper<TestEntity> syncMapper = executor.mapper(TestEntity.class);
        assertThrows(IllegalArgumentException.class, () -> syncMapper.putItem(sub));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.putItem(sub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.batchPutItem(List.of(sub)));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.updateItem(sub));
        verifyNoInteractions(mockDynamoDbClient);

        final AsyncDynamoDBExecutor.Mapper<TestEntity> asyncMapper = new AsyncDynamoDBExecutor(mockAsyncClient).mapper(TestEntity.class);
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(sub));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(sub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.batchPutItem(List.of(sub)));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.updateItem(sub));
        verifyNoInteractions(mockAsyncClient);
    }

    /**
     * The per-mapper subclass check is cached only for a subclass that passed: a refused subclass is refused again on every
     * later put and update call (a failure is never remembered as checked), and a passing subclass is remembered.
     */
    @Test
    public void testMapper_RefusedSubclassIsRefusedOnEveryCall_PassingSubclassIsCached_SyncAndAsync() throws Exception {
        final KeyAliasSubEntity sub = new KeyAliasSubEntity();
        sub.setId("real-key");
        sub.setName("Alice");
        sub.setLegacyId("legacy-key");
        final ParitySubEntity passing = fill(new ParitySubEntity());

        for (final Object mapper : new Object[] { executor.mapper(TestEntity.class), new AsyncDynamoDBExecutor(mockAsyncClient).mapper(TestEntity.class) }) {
            for (int i = 0; i < 2; i++) {
                assertThrows(IllegalArgumentException.class, () -> invoke(mapper, "encodeEntityItem", sub));
                assertThrows(IllegalArgumentException.class, () -> invoke(mapper, "createUpdateItem", sub));
                assertFalse(checkedSubclasses(mapper).contains(KeyAliasSubEntity.class));
            }
        }

        for (final Object mapper : new Object[] { executor.mapper(ParityEntity.class, "ParityTable", NamingPolicy.CAMEL_CASE),
                new AsyncDynamoDBExecutor(mockAsyncClient).mapper(ParityEntity.class, "ParityTable", NamingPolicy.CAMEL_CASE) }) {
            assertFalse(checkedSubclasses(mapper).contains(ParitySubEntity.class));
            invoke(mapper, "encodeEntityItem", passing);
            assertTrue(checkedSubclasses(mapper).contains(ParitySubEntity.class));
            assertEquals((Object) invoke(mapper, "encodeEntityItem", fill(new ParityEntity())), invoke(mapper, "encodeEntityItem", passing));
        }

        verifyNoInteractions(mockDynamoDbClient, mockAsyncClient);
    }

    private static java.util.Set<?> checkedSubclasses(final Object mapper) throws Exception {
        final java.lang.reflect.Field field = mapper.getClass().getDeclaredField("checkedSubclasses");
        field.setAccessible(true);
        return (java.util.Set<?>) field.get(mapper);
    }

    /**
     * Consistency guard: for a same-class entity, the sync and
     * async mappers' {@code encodeEntityItem}/{@code createUpdateItem} fast paths return the same attributes, in the same order,
     * as the generic {@code toItem}/{@code toUpdateItem} conversion and as the subclass path for an instance of a subclass that
     * adds no property; the update omits exactly the key attributes. Fails if the hand-copied loops drift from the generic one.
     */
    @Test
    public void testMapperFastPaths_MatchGenericAndSubclassPath_SyncAndAsync() throws Exception {
        final AsyncDynamoDBExecutor asyncExecutor = new AsyncDynamoDBExecutor(mockAsyncClient);

        for (final NamingPolicy np : POLICIES) {
            final ParityEntity same = fill(new ParityEntity());
            final ParitySubEntity sub = fill(new ParitySubEntity());

            final Map<String, AttributeValue> genericItem = DynamoDBExecutor.toItem(same, np);
            final Map<String, AttributeValueUpdate> genericUpdate = DynamoDBExecutor.toUpdateItem(same, np);
            final String pk = "PK";
            final String sk = np.convert("sortKey");
            assertEquals(AttributeValue.fromS("u1"), genericItem.get(pk), np.name());
            assertEquals(AttributeValue.fromN("42"), genericItem.get(sk), np.name());
            assertFalse(genericItem.containsKey(np.convert("missing")), np.name());
            genericUpdate.remove(pk);
            genericUpdate.remove(sk);

            for (final Object mapper : new Object[] { executor.mapper(ParityEntity.class, "ParityTable", np),
                    asyncExecutor.mapper(ParityEntity.class, "ParityTable", np) }) {
                final String label = mapper.getClass().getName() + " " + np;

                final Map<String, AttributeValue> fastItem = invoke(mapper, "encodeEntityItem", same);
                final Map<String, AttributeValue> subItem = invoke(mapper, "encodeEntityItem", sub);
                assertOrderedEquals(genericItem, fastItem, label + " put fast vs generic");
                assertOrderedEquals(genericItem, subItem, label + " put subclass vs generic");

                final Map<String, AttributeValueUpdate> fastUpdate = invoke(mapper, "createUpdateItem", same);
                final Map<String, AttributeValueUpdate> subUpdate = invoke(mapper, "createUpdateItem", sub);
                assertOrderedEquals(genericUpdate, fastUpdate, label + " update fast vs generic");
                assertOrderedEquals(genericUpdate, subUpdate, label + " update subclass vs generic");
            }
        }
    }

    /** A valid composite-key class whose sort key has its own {@code @Column} name. */
    @Table(name = "SortTable")
    public static class SortKeyEntity {
        @Id
        @Column("PK")
        private String userId;
        @Id
        @Column("SK")
        private String sortKey;
        private String name;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getSortKey() {
            return sortKey;
        }

        public void setSortKey(final String sortKey) {
            this.sortKey = sortKey;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    /** Its extra {@code @Column("SK")} property collides with the sort key's attribute (the second ID property). */
    @Table(name = "SortTable")
    public static class SortKeyAliasSubEntity extends SortKeyEntity {
        @Column("SK")
        private String legacySort;

        public String getLegacySort() {
            return legacySort;
        }

        public void setLegacySort(final String legacySort) {
            this.legacySort = legacySort;
        }
    }

    /** Collides with the sort key only under a naming policy: SNAKE_CASE turns {@code sortKey} into the key attribute {@code sort_key}. */
    @Table(name = "SortPolicyTable")
    public static class SortKeyPolicyAliasEntity {
        @Id
        private String userId;
        @Id
        @Column("sort_key")
        private String sk;
        private String sortKey;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getSk() {
            return sk;
        }

        public void setSk(final String sk) {
            this.sk = sk;
        }

        public String getSortKey() {
            return sortKey;
        }

        public void setSortKey(final String sortKey) {
            this.sortKey = sortKey;
        }
    }

    /**
     * Guard for the key-alias check on the sort key: a non-ID property that maps to the
     * SORT key's attribute (the second ID property, key index 1) is refused like one that maps to the partition key, by the sync
     * and async mapper constructors under every naming policy (an {@code @Column} alias), under the one policy that converts a
     * property name into the attribute, and by put, batch put and update of a subclass instance before any request is sent. The
     * message names the sort key's attribute and ID property, not the partition key's.
     */
    @Test
    public void testMapper_RejectsAliasOfSortKeyAttribute_SyncAndAsync() {
        final AsyncDynamoDBExecutor asyncExecutor = new AsyncDynamoDBExecutor(mockAsyncClient);

        for (final NamingPolicy np : POLICIES) {
            for (final IllegalArgumentException ex : List.of(
                    assertThrows(IllegalArgumentException.class, () -> executor.mapper(SortKeyAliasSubEntity.class, "SortTable", np)),
                    assertThrows(IllegalArgumentException.class, () -> asyncExecutor.mapper(SortKeyAliasSubEntity.class, "SortTable", np)))) {
                assertTrue(ex.getMessage().contains("'legacySort'") && ex.getMessage().contains("'SK'") && ex.getMessage().contains("'sortKey'")
                        && !ex.getMessage().contains("'userId'"), np + ": " + ex.getMessage());
            }
            assertNotNull(executor.mapper(SortKeyEntity.class, "SortTable", np));
            assertNotNull(asyncExecutor.mapper(SortKeyEntity.class, "SortTable", np));
        }

        for (final IllegalArgumentException policyEx : List.of(
                assertThrows(IllegalArgumentException.class, () -> executor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.SNAKE_CASE)),
                assertThrows(IllegalArgumentException.class,
                        () -> asyncExecutor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.SNAKE_CASE)))) {
            assertTrue(policyEx.getMessage().contains("'sortKey'") && policyEx.getMessage().contains("'sort_key'") && policyEx.getMessage().contains("'sk'"),
                    policyEx.getMessage());
        }
        assertNotNull(executor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.CAMEL_CASE));
        assertNotNull(asyncExecutor.mapper(SortKeyPolicyAliasEntity.class, "SortPolicyTable", NamingPolicy.CAMEL_CASE));

        final SortKeyAliasSubEntity sub = new SortKeyAliasSubEntity();
        sub.setUserId("u1");
        sub.setSortKey("real-sort");
        sub.setName("Alice");
        sub.setLegacySort("legacy-sort");

        final DynamoDBExecutor.Mapper<SortKeyEntity> syncMapper = executor.mapper(SortKeyEntity.class);
        assertThrows(IllegalArgumentException.class, () -> syncMapper.putItem(sub));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.putItem(sub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.batchPutItem(List.of(sub)));
        assertThrows(IllegalArgumentException.class, () -> syncMapper.updateItem(sub));
        verifyNoInteractions(mockDynamoDbClient);

        final AsyncDynamoDBExecutor.Mapper<SortKeyEntity> asyncMapper = asyncExecutor.mapper(SortKeyEntity.class);
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(sub));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.putItem(sub, "ALL_OLD"));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.batchPutItem(List.of(sub)));
        assertThrows(IllegalArgumentException.class, () -> asyncMapper.updateItem(sub));
        verifyNoInteractions(mockAsyncClient);
    }

    private static void assertOrderedEquals(final Map<String, ?> expected, final Map<String, ?> actual, final String label) {
        assertEquals(expected, actual, label);
        assertEquals(new ArrayList<>(expected.keySet()), new ArrayList<>(actual.keySet()), label);
    }

    @SuppressWarnings("unchecked")
    private static <R> R invoke(final Object mapper, final String methodName, final Object entity) throws Exception {
        // createUpdateItem takes the key createKey read for the same request (the key properties are read once per update).
        final boolean withKey = "createUpdateItem".equals(methodName);
        final Method method = withKey ? mapper.getClass().getDeclaredMethod(methodName, Object.class, Map.class)
                : mapper.getClass().getDeclaredMethod(methodName, Object.class);
        method.setAccessible(true);

        try {
            return (R) (withKey ? method.invoke(mapper, entity, invoke(mapper, "createKey", entity)) : method.invoke(mapper, entity));
        } catch (final InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }
}
