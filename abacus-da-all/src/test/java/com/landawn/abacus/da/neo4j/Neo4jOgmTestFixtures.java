package com.landawn.abacus.da.neo4j;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.neo4j.ogm.annotation.EndNode;
import org.neo4j.ogm.annotation.GeneratedValue;
import org.neo4j.ogm.annotation.Id;
import org.neo4j.ogm.annotation.NodeEntity;
import org.neo4j.ogm.annotation.Property;
import org.neo4j.ogm.annotation.Relationship;
import org.neo4j.ogm.annotation.RelationshipEntity;
import org.neo4j.ogm.annotation.StartNode;
import org.neo4j.ogm.annotation.typeconversion.Convert;
import org.neo4j.ogm.cypher.BooleanOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.model.GraphModel;
import org.neo4j.ogm.model.RowModel;
import org.neo4j.ogm.response.Response;
import org.neo4j.ogm.response.model.DefaultGraphModel;
import org.neo4j.ogm.response.model.DefaultRowModel;
import org.neo4j.ogm.response.model.NodeModel;
import org.neo4j.ogm.transaction.AbstractTransaction;
import org.neo4j.ogm.typeconversion.AttributeConverter;

/**
 * Shared Neo4j-OGM domain entities, attribute converters, and mocked driver/response helpers
 * used across the Neo4j unit test suites.
 */
final class Neo4jOgmTestFixtures {

    private Neo4jOgmTestFixtures() {
    }

    /** Sentinel exception thrown by mocked driver requests after capturing generated Cypher. */
    static final class StopException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        StopException(final String message) {
            super(message);
        }
    }

    @NodeEntity
    public static class NativeIdNode {
        @Id
        @GeneratedValue
        Long id;
        Integer age;

        public NativeIdNode() {
        }

        NativeIdNode(final Long id) {
            this.id = id;
        }
    }

    @NodeEntity
    public static class Owner {
        @Id
        @GeneratedValue
        Long id;
        Integer age;
        String name;
        @Property(name = "owner_title")
        String title;
        String status;
        @Relationship(type = "OWNS")
        List<Pet> pets;
        @Relationship(type = "FOSTERS")
        List<Pet> fosterPets;
    }

    @NodeEntity
    public static class Pet {
        @Id
        @GeneratedValue
        Long id;
        Integer age;
        String name;
        @Property(name = "pet_title")
        String title;
        @Convert(PetValueConverter.class)
        String status;
        @Convert(PetValueConverter.class)
        @Property(name = "stored_tag")
        String tag;
        @Property(name = "rate%")
        Integer rate;
        @Property(name = "pet`name")
        @Convert(PetValueConverter.class)
        String nickname;
        @Property(name = "pet`labels")
        List<String> labels;
        @Property(name = "$distanceValue")
        String alternatePoint;
        @Property(name = "pet\\tag")
        String pathWithEscape;
        @Property(name = "票\\路径%🦋")
        String filePath;
        byte[] photo;
        @Convert(TagConverter.class)
        List<String> tags;
        List<PetState> states;
        PetState[] history;
        @Relationship(type = "TREATED_BY")
        Vet vet;
    }

    @NodeEntity
    public static class Vet {
        @Id
        @GeneratedValue
        Long id;
        Integer age;
        @Property(name = "vet_title")
        String title;
    }

    @RelationshipEntity(type = "ADOPTED")
    public static class Adoption {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        Owner owner;
        @EndNode
        Pet pet;
        @Property(name = "adoption_title")
        String title;
        String status;
        Integer years;
    }

    public enum PetState {
        AVAILABLE, ADOPTED
    }

    public static class PetValueConverter implements AttributeConverter<String, String> {
        @Override
        public String toGraphProperty(final String value) {
            return value == null ? null : "db-" + value;
        }

        @Override
        public String toEntityAttribute(final String value) {
            return value == null ? null : value.substring(3);
        }
    }

    public static class TagConverter implements AttributeConverter<List<String>, String> {
        @Override
        public String toGraphProperty(final List<String> value) {
            return String.join("+", value);
        }

        @Override
        public List<String> toEntityAttribute(final String value) {
            return Arrays.asList(value.split("\\+"));
        }
    }

    /** Returns the default Neo4j-OGM label derived from the given entity class name. */
    static String labelOf(final Class<?> entityClass) {
        final String name = entityClass.getName();
        return name.substring(name.lastIndexOf('.') + 1);
    }

    static Driver mockDriver() {
        return mockDriver(null, null);
    }

    static Driver mockDriver(final AtomicInteger commits, final AtomicInteger rollbacks) {
        final Driver driver = mock(Driver.class);
        when(driver.getTypeSystem()).thenCallRealMethod();
        when(driver.requiresTransaction()).thenReturn(true);
        when(driver.getTransactionFactorySupplier()).thenReturn(manager -> (type, bookmarks) -> new AbstractTransaction(manager) {
            @Override
            protected void rollback0() {
                if (rollbacks != null) {
                    rollbacks.incrementAndGet();
                }
            }

            @Override
            protected void commit0() {
                if (commits != null) {
                    commits.incrementAndGet();
                }
            }
        });
        when(driver.getExceptionTranslator()).thenReturn(e -> e instanceof RuntimeException ? (RuntimeException) e : new RuntimeException(e));
        return driver;
    }

    static Filter joined(final BooleanOperator booleanOperator, final Filter filter) {
        filter.setBooleanOperator(booleanOperator);
        return filter;
    }

    static Filter nested(final String nestedPropertyName, final Class<?> nestedPropertyType, final Filter filter) {
        filter.setNestedPropertyName(nestedPropertyName);
        filter.setNestedPropertyType(nestedPropertyType);
        return filter;
    }

    static NodeModel nodeModel(final long id, final Map<String, Object> properties, final String... labels) {
        final NodeModel node = new NodeModel(id);
        node.setLabels(labels);
        node.setProperties(properties);
        return node;
    }

    /** One result row as the driver hands it to Neo4j-OGM for an entity query: the nodes the row returns. */
    static GraphModel graphRow(final NodeModel... nodes) {
        final DefaultGraphModel row = new DefaultGraphModel();
        for (final NodeModel node : nodes) {
            row.addNode(node);
        }
        return row;
    }

    /** One single-column result row as the driver hands it to Neo4j-OGM for a scalar query. */
    static RowModel scalarRow(final Object value) {
        return new DefaultRowModel(new Object[] { value }, new String[] { "x" });
    }

    @SafeVarargs
    static <T> Response<T> responseOf(final T... rows) {
        final Deque<T> remaining = new ArrayDeque<>(Arrays.asList(rows));
        return new Response<>() {
            @Override
            public T next() {
                return remaining.poll();
            }

            @Override
            public void close() {
            }

            @Override
            public String[] columns() {
                return new String[] { "x" };
            }
        };
    }
}
