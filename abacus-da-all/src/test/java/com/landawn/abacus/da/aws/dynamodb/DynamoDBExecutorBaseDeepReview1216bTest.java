package com.landawn.abacus.da.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.amazonaws.services.dynamodbv2.AmazonDynamoDBClient;
import com.amazonaws.services.dynamodbv2.model.DeleteItemResult;
import com.amazonaws.services.dynamodbv2.model.GetItemResult;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Deep review 2026-12-16b of {@link DynamoDBExecutorBase}.
 */
public class DynamoDBExecutorBaseDeepReview1216bTest {

    /** Composite key whose attribute names a hash map orders differently from their declaration order. */
    @Table("Events")
    public static class Event {
        @Id
        private String pk;
        @Id
        private String sk;
        private String body;

        public String getPk() {
            return pk;
        }

        public void setPk(final String pk) {
            this.pk = pk;
        }

        public String getSk() {
            return sk;
        }

        public void setSk(final String sk) {
            this.sk = sk;
        }

        public String getBody() {
            return body;
        }

        public void setBody(final String body) {
            this.body = body;
        }
    }

    private static Event event() {
        final Event e = new Event();
        e.setPk("z1");
        e.setSk("2026-12-16");
        e.setBody("b");
        return e;
    }

    /**
     * {@code EntityMapping.key} documents the key "in declaration order" (partition key, then sort key), as {@code item} builds
     * the item; it used a hash map, so a composite key came back in hash order.
     */
    @Test
    public void testEntityMappingKeyKeepsDeclarationOrder() {
        final DynamoDBExecutorBase.EntityMapping<Event> mapping = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.CAMEL_CASE,
                ConcurrentHashMap.newKeySet());

        final Map<String, Object> key = mapping.key(event(), (name, value) -> value);

        assertEquals(List.of("pk", "sk"), new ArrayList<>(key.keySet()));
        assertEquals(List.of("z1", "2026-12-16"), new ArrayList<>(key.values()));
    }

    /** The same order through the naming policy (the attribute names are converted, the order is still the declaration's). */
    @Test
    public void testEntityMappingKeyKeepsDeclarationOrderWithNamingPolicy() {
        final DynamoDBExecutorBase.EntityMapping<Event> mapping = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.SCREAMING_SNAKE_CASE,
                ConcurrentHashMap.newKeySet());

        final Map<String, Object> key = mapping.key(event(), (name, value) -> value);

        assertEquals(List.of("PK", "SK"), new ArrayList<>(key.keySet()));
    }

    /** The key's order matches the key attributes' order in the full item. */
    @Test
    public void testEntityMappingKeyOrderMatchesItemOrder() {
        final DynamoDBExecutorBase.EntityMapping<Event> mapping = new DynamoDBExecutorBase.EntityMapping<>(Event.class, NamingPolicy.CAMEL_CASE,
                ConcurrentHashMap.newKeySet());

        final Map<String, Object> item = mapping.item(event(), (name, value) -> value, value -> value);
        final Map<String, Object> key = mapping.key(event(), (name, value) -> value);

        assertEquals(new ArrayList<>(item.keySet()).subList(0, 2), new ArrayList<>(key.keySet()));
    }

    /** Through the SDK v1 mapper: the key a getItem or deleteItem request carries lists the partition key first. */
    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testV1MapperRequestKeyKeepsDeclarationOrder() {
        final AmazonDynamoDBClient client = mock(AmazonDynamoDBClient.class);
        when(client.getItem(any(String.class), any(Map.class))).thenReturn(new GetItemResult());
        when(client.deleteItem(any(String.class), any(Map.class))).thenReturn(new DeleteItemResult());
        final DynamoDBExecutor.Mapper<Event> mapper = new DynamoDBExecutor(client).mapper(Event.class);

        mapper.getItem(event());
        mapper.deleteItem(event());

        final ArgumentCaptor<Map> get = ArgumentCaptor.forClass(Map.class);
        verify(client).getItem(eq("Events"), get.capture());
        assertEquals(List.of("pk", "sk"), new ArrayList<>(get.getValue().keySet()));

        final ArgumentCaptor<Map> delete = ArgumentCaptor.forClass(Map.class);
        verify(client).deleteItem(eq("Events"), delete.capture());
        assertEquals(List.of("pk", "sk"), new ArrayList<>(delete.getValue().keySet()));
    }
}
