package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

class MongoDottedAliasTest {
    @Test
    void resolvedCollectionPathWinsOverAnAliasOnTheNestedOwner() {
        final Account account = MongoDBBase.toEntity(new Document("customer.orders.name", "new"), Account.class);

        assertEquals(List.of(new Order("new")), account.customer.orders);
        assertNull(account.customer.orderSummary);
    }

    @Test
    void aNewParentWithAnExistingSetUsesTheResolvedPath() {
        final Account account = MongoDBBase.toEntity(new Document("customer.history.name", "updated"), Account.class);
        assertUpdatedHistory(account.customer);
    }

    @Test
    void anExistingParentWithAnExistingSetUsesTheResolvedPath() {
        final ExistingAccount account = MongoDBBase.toEntity(new Document("customer.history.name", "updated"), ExistingAccount.class);
        assertUpdatedHistory(account.customer);
    }

    private static void assertUpdatedHistory(final Customer customer) {
        final Set<Order> history = customer.history;

        assertEquals(2, history.size());
        // Order hashes include its name, so merely seeing the updated value during iteration is insufficient.
        assertTrue(history.contains(new Order("updated")));
        assertTrue(history.contains(new Order("untouched")));
        assertNull(customer.historySummary);
    }

    @Data
    public static class Account {
        private Customer customer;
    }

    @Data
    public static class ExistingAccount {
        private Customer customer = new Customer();
    }

    @Data
    public static class Customer {
        private List<Order> orders;
        private Set<Order> history = new LinkedHashSet<>(List.of(new Order("old"), new Order("untouched")));

        @Column(name = "orders.name")
        private String orderSummary;

        @Column(name = "history.name")
        private String historySummary;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Order {
        private String name;
    }
}
