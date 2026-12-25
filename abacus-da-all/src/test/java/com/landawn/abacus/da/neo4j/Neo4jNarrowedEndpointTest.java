package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.ogm.annotation.EndNode;
import org.neo4j.ogm.annotation.GeneratedValue;
import org.neo4j.ogm.annotation.Id;
import org.neo4j.ogm.annotation.NodeEntity;
import org.neo4j.ogm.annotation.Relationship;
import org.neo4j.ogm.annotation.RelationshipEntity;
import org.neo4j.ogm.annotation.StartNode;
import org.neo4j.ogm.cypher.ComparisonOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.request.GraphRowListModelRequest;
import org.neo4j.ogm.request.Request;
import org.neo4j.ogm.request.RestModelRequest;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.transaction.AbstractTransaction;

/**
 * A multi-hop path from an endpoint of a relationship entity, where the first step names a subclass of the endpoint
 * field's type. Neo4j-OGM renders no label for that step, so the restriction to the subclass must not be lost silently.
 * Runs against a real OGM {@link SessionFactory} with a mocked {@link Driver}.
 */
public class Neo4jNarrowedEndpointTest {

    @NodeEntity(label = "Company")
    public static class Company {
        @Id
        @GeneratedValue
        Long id;
        String name;
    }

    @NodeEntity(label = "Person")
    public static class Person {
        @Id
        @GeneratedValue
        Long id;
        String name;
        @Relationship(type = "OWNS")
        Company owned;
    }

    @NodeEntity(label = "Employee")
    public static class Employee extends Person {
        @Relationship(type = "WORKS_FOR")
        Company company;
    }

    /** Another person who can work for a company, so that the relationship alone does not imply an employee. */
    @NodeEntity(label = "Contractor")
    public static class Contractor extends Person {
        @Relationship(type = "WORKS_FOR")
        Company client;
    }

    /** Declares the relationship from its other end. */
    @NodeEntity(label = "Firm")
    public static class Firm extends Company {
        @Relationship(type = "WORKS_FOR", direction = Relationship.Direction.INCOMING)
        List<Person> staff;
    }

    @NodeEntity(label = "Shop")
    public static class Shop extends Company {
        @Relationship(type = "WORKS_FOR", direction = Relationship.Direction.INCOMING)
        List<Employee> staff;
        @Relationship(type = "VISITS", direction = Relationship.Direction.INCOMING)
        List<Person> visitors;
    }

    @RelationshipEntity(type = "WORKS_FOR")
    public static class Job {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        Person worker;
        @EndNode
        Company employer;
    }

    /** Shares the label of its superclass, so that no label could tell the two apart. */
    @NodeEntity(label = "Person")
    public static class Vip extends Person {
        @Relationship(type = "SPONSORS")
        Company sponsored;
    }

    @NodeEntity(label = "Party")
    public interface Party {
    }

    @NodeEntity(label = "Club")
    public static class Club implements Party {
        @Id
        @GeneratedValue
        Long id;
        String name;
        @Relationship(type = "MEETS_AT")
        Company venue;
    }

    @NodeEntity(label = "Team")
    public static class Team implements Party {
        @Id
        @GeneratedValue
        Long id;
        String name;
        @Relationship(type = "MEETS_AT")
        Company office;
    }

    /** An abstract class without a label of its own. */
    public abstract static class Society implements Party {
        @Id
        @GeneratedValue
        Long id;
        String name;
        @Relationship(type = "FOUNDED_IN")
        Company founder;
    }

    @NodeEntity(label = "Guild")
    public static class Guild extends Society {
    }

    @NodeEntity(label = "Union")
    public static class Union implements Party {
        @Id
        @GeneratedValue
        Long id;
        String name;
        @Relationship(type = "FOUNDED_IN")
        Company founder;
    }

    /** The two ends of one relationship are different subclasses of the same endpoint type. */
    @NodeEntity(label = "Client")
    public static class Client extends Person {
        @Relationship(type = "ADVISED_BY")
        Advisor advisor;
        @Relationship(type = "TALKS_TO", direction = Relationship.Direction.UNDIRECTED)
        Advisor contact;
        @Relationship(type = "USES")
        Company supplier;
        @Relationship(type = "PAYS")
        Company creditor;
    }

    @NodeEntity(label = "Advisor")
    public static class Advisor extends Person {
        @Relationship(type = "ADVISED_BY", direction = Relationship.Direction.INCOMING)
        List<Client> clients;
        @Relationship(type = "USES")
        Tool tool;
    }

    /** Has the relationships of a client without its label. */
    @NodeEntity(label = "Boss")
    public static class Boss extends Person {
        @Relationship(type = "ADVISED_BY")
        Advisor advisor;
        @Relationship(type = "TALKS_TO")
        List<Advisor> contacts;
        @Relationship(type = "USES")
        Company supplier;
    }

    @NodeEntity(label = "Tool")
    public static class Tool {
        @Id
        @GeneratedValue
        Long id;
        String name;
    }

    @RelationshipEntity(type = "INVITES")
    public static class Invites {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        Party from;
        @EndNode
        Party to;
    }

    @RelationshipEntity(type = "KNOWS")
    public static class Knows {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        Person from;
        @EndNode
        Person to;
    }

    private static final class Captured extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    private final List<String> statements = new ArrayList<>();
    private Neo4jExecutor executor;

    @BeforeEach
    public void setUp() {
        executor = executor(Company.class, Person.class, Employee.class, Contractor.class, Knows.class);
    }

    private Neo4jExecutor executor(final Class<?>... domain) {
        final Driver driver = mock(Driver.class);
        when(driver.getTypeSystem()).thenCallRealMethod();
        when(driver.requiresTransaction()).thenReturn(true);
        when(driver.getTransactionFactorySupplier()).thenReturn(manager -> (type, bookmarks) -> new AbstractTransaction(manager) {
            @Override
            protected void rollback0() {
            }

            @Override
            protected void commit0() {
            }
        });
        when(driver.getExceptionTranslator()).thenReturn(e -> e instanceof RuntimeException ? (RuntimeException) e : new RuntimeException(e));
        final Request request = mock(Request.class);
        when(driver.request(any())).thenReturn(request);
        when(request.execute(any(RestModelRequest.class))).thenAnswer(invocation -> {
            statements.add(invocation.<RestModelRequest> getArgument(0).getStatement());
            throw new Captured();
        });
        when(request.execute(any(GraphRowListModelRequest.class))).thenAnswer(invocation -> {
            statements.add(invocation.<GraphRowListModelRequest> getArgument(0).getStatement());
            throw new Captured();
        });

        return new Neo4jExecutor(new SessionFactory(driver, Stream.of(domain).map(Class::getName).toArray(String[]::new)));
    }

    private static Filter path(final String endpoint, final Class<?> type, final String field) {
        return path(endpoint, type, field, Company.class);
    }

    private static Filter path(final String endpoint, final Class<?> type, final String field, final Class<?> target) {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "x");
        filter.setNestedPath(new Filter.NestedPathSegment(endpoint, type), new Filter.NestedPathSegment(field, target));
        return filter;
    }

    private static Filter direct(final String endpoint, final Class<?> type) {
        final Filter filter = new Filter("name", ComparisonOperator.EQUALS, "y");
        filter.setNestedPropertyName(endpoint);
        filter.setNestedPropertyType(type);
        return filter;
    }

    @Test
    public void narrowerEndpointTypeOfAMultiHopPathIsNotDroppedSilently() {
        for (final String endpoint : List.of("from", "to")) {
            final String other = endpoint.equals("from") ? "to" : "from";
            final Filter single = path(endpoint, Employee.class, "company");
            assertThrows(UnsupportedOperationException.class, () -> executor.loadAll(Knows.class, single));
            assertThrows(UnsupportedOperationException.class, () -> executor.loadAll(Knows.class, new Filters(single)));
            assertThrows(UnsupportedOperationException.class, () -> executor.count(Knows.class, List.of(single)));
            // A label on the other endpoint does not help.
            assertThrows(UnsupportedOperationException.class,
                    () -> executor.count(Knows.class, new Filters(path(endpoint, Employee.class, "company")).and(direct(other, Person.class))));
        }

        assertTrue(statements.isEmpty(), statements::toString);
    }

    @Test
    public void aFilterOnTheEndpointItselfSuppliesTheLabel() {
        for (final String endpoint : List.of("from", "to")) {
            assertThrows(Captured.class,
                    () -> executor.count(Knows.class, new Filters(path(endpoint, Employee.class, "company")).and(direct(endpoint, Employee.class))));
            assertTrue(statements.getLast().contains("MATCH (n:`Employee`) WHERE n.`name` = $`name_1`"), statements::toString);
            assertTrue(statements.getLast().contains("MATCH (n)-[:`WORKS_FOR`]->(m0)"), statements::toString);
        }
    }

    /** The declared type needs no label: the relationship already implies it. */
    @Test
    public void declaredEndpointTypeOfAMultiHopPathIsAccepted() {
        for (final String endpoint : List.of("from", "to")) {
            assertThrows(Captured.class, () -> executor.count(Knows.class, List.of(path(endpoint, Person.class, "owned"))));
            assertTrue(statements.getLast().contains("MATCH (n)-[:`OWNS`]->(m0)"), statements::toString);
        }
    }

    /** The label adds nothing if the mapping gives the relationship of the second step to no other type of the endpoint. */
    @Test
    public void aRelationshipThatOnlyTheSubclassCanHaveIsAccepted() {
        for (final Class<?> other : List.of(Company.class, Shop.class, Vip.class)) {
            executor = executor(Company.class, Person.class, Employee.class, Knows.class, other);
            for (final String endpoint : List.of("from", "to")) {
                assertThrows(Captured.class, () -> executor.count(Knows.class, List.of(path(endpoint, Employee.class, "company"))));
                assertTrue(statements.getLast().contains("MATCH (n)-[:`WORKS_FOR`]->(m0)"), statements::toString);
                assertThrows(Captured.class, () -> executor.loadAll(Knows.class, path(endpoint, Employee.class, "company")));
            }
        }

        // A field of the superclass belongs to every person.
        assertThrows(UnsupportedOperationException.class, () -> executor.count(Knows.class, List.of(path("from", Employee.class, "owned"))));
    }

    @Test
    public void aRelationshipDeclaredAtItsOtherEndOrAsAnEntityIsConsidered() {
        for (final Class<?> other : List.of(Firm.class, Job.class)) {
            executor = executor(Company.class, Person.class, Employee.class, Knows.class, other);
            assertThrows(UnsupportedOperationException.class, () -> executor.count(Knows.class, List.of(path("from", Employee.class, "company"))));
        }
        assertTrue(statements.isEmpty(), statements::toString);
    }

    /** A person at the other end of the relationship, or with the same relationship to another label, cannot match. */
    @Test
    public void directionAndTargetOfTheSecondStepAreConsidered() {
        executor = executor(Company.class, Person.class, Client.class, Advisor.class, Tool.class, Knows.class);
        final Filter[] accepted = { path("from", Client.class, "advisor", Advisor.class), path("from", Advisor.class, "clients", Client.class),
                path("from", Client.class, "supplier", Company.class), path("from", Advisor.class, "tool", Tool.class) };
        final String[] steps = { "(n)-[:`ADVISED_BY`]->(m0)", "(n)<-[:`ADVISED_BY`]-(m0)", "(n)-[:`USES`]->(m0)", "(n)-[:`USES`]->(m0)" };
        for (int i = 0; i < accepted.length; i++) {
            final Filter filter = accepted[i];
            assertThrows(Captured.class, () -> executor.count(Knows.class, List.of(filter)));
            assertTrue(statements.getLast().contains("MATCH " + steps[i]), statements::toString);
        }
        assertTrue(statements.get(2).startsWith("MATCH (m0:`Company`)"), statements::toString);

        // An advisor can be at either end of an undirected relationship, but not have a client at the other one.
        assertThrows(Captured.class, () -> executor.count(Knows.class, List.of(path("from", Client.class, "contact", Advisor.class))));

        statements.clear();
        executor = executor(Company.class, Person.class, Client.class, Advisor.class, Tool.class, Boss.class, Knows.class);
        for (final Filter filter : List.of(path("from", Client.class, "advisor", Advisor.class), path("from", Client.class, "contact", Advisor.class),
                path("from", Client.class, "supplier", Company.class))) {
            assertThrows(UnsupportedOperationException.class, () -> executor.count(Knows.class, List.of(filter)));
        }
        assertTrue(statements.isEmpty(), statements::toString);
    }

    /** A second long path binds the endpoint to the label if only types with that label can have it. */
    @Test
    public void anotherLongPathCanSupplyTheLabel() {
        executor = executor(Company.class, Person.class, Client.class, Advisor.class, Tool.class, Boss.class, Knows.class);
        final Filter shared = path("to", Client.class, "supplier");
        assertThrows(UnsupportedOperationException.class, () -> executor.count(Knows.class, List.of(shared)));
        assertThrows(Captured.class, () -> executor.count(Knows.class, new Filters(shared).and(path("to", Client.class, "creditor"))));
        assertTrue(statements.getLast().contains("MATCH (n)-[:`USES`]->(m0) MATCH (n)-[:`PAYS`]->(m1)"), statements::toString);

        // The other endpoint is another node.
        assertThrows(UnsupportedOperationException.class, () -> executor.count(Knows.class, new Filters(shared).and(path("from", Client.class, "creditor"))));
    }

    /** No label can restrict the endpoint to an unannotated abstract class. */
    @Test
    public void anUnlabelledAbstractStepIsAcceptedOnlyWithoutOtherTypes() {
        executor = executor(Company.class, Party.class, Society.class, Guild.class, Club.class, Invites.class);
        assertThrows(Captured.class, () -> executor.count(Invites.class, List.of(path("from", Society.class, "founder"))));
        assertTrue(statements.getLast().contains("MATCH (n)-[:`FOUNDED_IN`]->(m0)"), statements::toString);

        executor = executor(Company.class, Party.class, Society.class, Guild.class, Union.class, Invites.class);
        final UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class,
                () -> executor.count(Invites.class, List.of(path("from", Society.class, "founder"))));
        assertTrue(e.getMessage().contains("an unlabelled type"), e::getMessage);
        // The label of another filter is not that of the step.
        assertThrows(UnsupportedOperationException.class,
                () -> executor.count(Invites.class, new Filters(path("from", Society.class, "founder")).and(direct("from", Party.class))));
    }

    @Test
    public void aMissingEndpointLabelConflictsWithAnExplicitLabelInEitherOrder() {
        executor = executor(Company.class, Party.class, Society.class, Guild.class, Union.class, Invites.class);
        for (final String endpoint : List.of("from", "to")) {
            for (final boolean unlabelledFirst : List.of(true, false)) {
                final Filter first = direct(endpoint, unlabelledFirst ? Society.class : Union.class);
                final Filter second = direct(endpoint, unlabelledFirst ? Union.class : Society.class);
                final Filters alternatives = new Filters(first).or(second);
                assertThrows(UnsupportedOperationException.class, () -> executor.count(Invites.class, alternatives));
                assertThrows(UnsupportedOperationException.class, () -> executor.loadAll(Invites.class, alternatives));
            }
        }
        assertTrue(statements.isEmpty(), statements::toString);
    }

    /** No restriction is lost if every type the endpoint field can hold has the label of the first step. */
    @Test
    public void aSubclassThatItsLabelCannotTellApartIsAccepted() {
        executor = executor(Company.class, Person.class, Vip.class, Knows.class);
        assertThrows(Captured.class, () -> executor.count(Knows.class, List.of(path("from", Vip.class, "sponsored"))));
        assertTrue(statements.getLast().contains("MATCH (n)-[:`SPONSORS`]->(m0)"), statements::toString);

        // Employee is a Person too, and has the label of its superclass.
        executor = executor(Company.class, Person.class, Employee.class, Vip.class, Knows.class);
        assertThrows(Captured.class, () -> executor.count(Knows.class, List.of(path("to", Vip.class, "sponsored"))));
        assertTrue(statements.getLast().contains("MATCH (n)-[:`SPONSORS`]->(m0)"), statements::toString);
    }

    @Test
    public void theOnlyImplementationOfAnEndpointInterfaceIsAccepted() {
        executor = executor(Company.class, Party.class, Club.class, Invites.class);
        assertThrows(Captured.class, () -> executor.count(Invites.class, List.of(path("from", Club.class, "venue"))));
        assertTrue(statements.getLast().contains("MATCH (n)-[:`MEETS_AT`]->(m0)"), statements::toString);

        executor = executor(Company.class, Party.class, Club.class, Team.class, Invites.class);
        assertThrows(UnsupportedOperationException.class, () -> executor.count(Invites.class, List.of(path("from", Club.class, "venue"))));
    }

    /** OGM looks up the type of a step by name, so the caller's class may come from another class loader. */
    @Test
    public void stepTypeOfAnotherClassLoaderIsComparedByItsMapping() throws Exception {
        final ClassLoader copies = new ClassLoader(getClass().getClassLoader()) {
            @Override
            protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
                if (!name.equals(Person.class.getName())) {
                    return super.loadClass(name, resolve);
                }
                try (InputStream in = getResourceAsStream(name.replace('.', '/') + ".class")) {
                    final byte[] bytes = in.readAllBytes();
                    return defineClass(name, bytes, 0, bytes.length);
                } catch (final IOException e) {
                    throw new ClassNotFoundException(name, e);
                }
            }
        };
        final Class<?> person = copies.loadClass(Person.class.getName());
        assertNotSame(Person.class, person);

        assertThrows(Captured.class, () -> executor.count(Knows.class, List.of(path("from", person, "owned"))));
        assertTrue(statements.getLast().contains("MATCH (n)-[:`OWNS`]->(m0)"), statements::toString);
    }
}
