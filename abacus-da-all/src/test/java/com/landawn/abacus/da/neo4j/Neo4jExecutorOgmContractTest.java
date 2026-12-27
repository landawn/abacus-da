package com.landawn.abacus.da.neo4j;

import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.graphRow;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.labelOf;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.mockDriver;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.nested;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.nodeModel;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.responseOf;
import static com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.scalarRow;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.neo4j.ogm.annotation.EndNode;
import org.neo4j.ogm.annotation.GeneratedValue;
import org.neo4j.ogm.annotation.Id;
import org.neo4j.ogm.annotation.Labels;
import org.neo4j.ogm.annotation.NodeEntity;
import org.neo4j.ogm.annotation.Property;
import org.neo4j.ogm.annotation.RelationshipEntity;
import org.neo4j.ogm.annotation.StartNode;
import org.neo4j.ogm.annotation.typeconversion.Convert;
import org.neo4j.ogm.context.MappedRelationship;
import org.neo4j.ogm.context.MappingContext;
import org.neo4j.ogm.cypher.BooleanOperator;
import org.neo4j.ogm.cypher.ComparisonOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.cypher.query.Pagination;
import org.neo4j.ogm.cypher.query.SortOrder;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.exception.core.InvalidDepthException;
import org.neo4j.ogm.exception.core.MappingException;
import org.neo4j.ogm.metadata.MetaData;
import org.neo4j.ogm.model.GraphModel;
import org.neo4j.ogm.request.DefaultRequest;
import org.neo4j.ogm.request.GraphModelRequest;
import org.neo4j.ogm.request.GraphRowListModelRequest;
import org.neo4j.ogm.request.Request;
import org.neo4j.ogm.request.RestModelRequest;
import org.neo4j.ogm.request.RowModelRequest;
import org.neo4j.ogm.request.Statement;
import org.neo4j.ogm.response.model.NodeModel;
import org.neo4j.ogm.session.Neo4jSession;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.session.event.Event;
import org.neo4j.ogm.session.event.EventListener;
import org.neo4j.ogm.session.event.EventListenerAdapter;
import org.neo4j.ogm.typeconversion.UuidStringConverter;

import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.Adoption;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.NativeIdNode;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.Owner;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.Pet;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.StopException;
import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.Vet;

/**
 * Contract tests verifying how {@link Neo4jExecutor} interacts with a real Neo4j-OGM
 * {@link SessionFactory} and {@link Neo4jSession} over a mocked {@link Driver}:
 * session pooling and mapping-context hygiene, load/save/delete semantics, entity vs scalar
 * query mapping, metadata resolution for filters, and graph ID resolution.
 */
public class Neo4jExecutorOgmContractTest {

    private static final String NATIVE_ID_NODE_LABEL = labelOf(NativeIdNode.class);
    private static final String KEYED_NODE_LABEL = labelOf(KeyedNode.class);
    private static final String TAGGED_KEYED_LABEL = labelOf(TaggedKeyedNode.class);
    private static final String TAGGED_NATIVE_LABEL = labelOf(TaggedNativeNode.class);
    private static final String DUAL_ID_LABEL = labelOf(DualIdNode.class);
    private static final Map<String, Object> NO_PARAMETERS = Collections.emptyMap();

    private final AtomicInteger commits = new AtomicInteger();
    private final AtomicInteger rollbacks = new AtomicInteger();
    private final List<Statement> savedStatements = new ArrayList<>();
    private final List<String> countStatements = new ArrayList<>();
    private final List<String> loadStatements = new ArrayList<>();
    private final List<Map<String, Object>> loadParameters = new ArrayList<>();
    private Driver driver;
    private Request request;

    @BeforeEach
    public void setUp() {
        driver = mockDriver(commits, rollbacks);
        request = mock(Request.class);
        when(driver.request(any())).thenReturn(request);
    }

    // ---- Session pooling, factory configuration, and mapping-context hygiene ----

    @Test
    public void pooledSessionKeepsFactoryConfigurationFromCreationTime() {
        final SessionFactory factory = new SessionFactory(driver, NativeIdNode.class.getName());
        final AtomicInteger preDeletes = new AtomicInteger();
        final EventListener listener = new EventListenerAdapter() {
            @Override
            public void onPreDelete(final Event event) {
                preDeletes.incrementAndGet();
            }
        };

        final Neo4jExecutor usedBefore = new Neo4jExecutor(factory);
        usedBefore.deleteAll(NativeIdNode.class);
        factory.register(listener);
        usedBefore.deleteAll(NativeIdNode.class);
        final int afterPooledSessionBeforeRegistration = preDeletes.get();

        final Neo4jExecutor usedAfter = new Neo4jExecutor(factory);
        usedAfter.deleteAll(NativeIdNode.class);
        final int afterNewSession = preDeletes.get();
        factory.deregister(listener);
        usedAfter.deleteAll(NativeIdNode.class);
        final int afterDeregistration = preDeletes.get();

        assertAll(() -> assertEquals(0, afterPooledSessionBeforeRegistration), () -> assertEquals(1, afterNewSession),
                () -> assertEquals(2, afterDeregistration));
    }

    @Test
    public void pooledNeo4jSessionHasEmptyPrimaryIndexCache() throws Exception {
        final Neo4jExecutor keyed = keyedExecutor();
        loadU1AsGraphId42(keyed);

        final Session first = keyed.call(session -> session);
        final Session second = keyed.call(session -> session);

        assertSame(first, second);
        assertTrue(primaryIdToNativeId(first).isEmpty());
    }

    @Test
    public void ogmSessionClearKeepsPrimaryIndexCache() throws Exception {
        // Documents the OGM behavior compensated for by Neo4jExecutor's ContextMaps cleanup.
        final Session session = keyedExecutor().sessionFactory().openSession();
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> responseOf(graphRow(keyedNodeModel(42L, "u-1", "old"))));

        session.load(KeyedNode.class, "u-1");
        session.clear();

        assertEquals(List.of(42L), new ArrayList<>(primaryIdToNativeId(session).values()));
    }

    @Test
    public void sessionWhoseContextCannotBeClearedIsNotPooled() {
        final SessionFactory sessionFactory = mock(SessionFactory.class);
        final Neo4jSession first = mock(Neo4jSession.class);
        final Neo4jSession second = mock(Neo4jSession.class);
        when(first.context()).thenThrow(new IllegalStateException("no context"));
        when(second.context()).thenThrow(new IllegalStateException("no context"));
        when(sessionFactory.openSession()).thenReturn(first, second);
        final Neo4jExecutor unpooled = new Neo4jExecutor(sessionFactory);

        assertSame(first, unpooled.call(session -> session));
        assertSame(second, unpooled.call(session -> session));
        verify(sessionFactory, times(2)).openSession();
        verify(first).clear();
    }

    @Test
    public void sessionHoldingLargeGraphIsNotPooled() {
        final Neo4jExecutor keyed = keyedExecutor();
        final Session first = loadKeyedNodes(keyed, 1024);
        assertSame(first, loadKeyedNodes(keyed, 1025));
        assertNotSame(first, keyed.call(session -> session));
        assertTrue(((Neo4jSession) first).context().getRelationships().isEmpty());
        assertNull(((Neo4jSession) first).context().getNodeEntity(1L));
    }

    @Test
    public void sessionHoldingManyRelationshipsIsNotPooled() {
        final Neo4jExecutor keyed = keyedExecutor();
        final Session first = keyed.call(session -> {
            for (long i = 0; i < 1025; i++) {
                ((Neo4jSession) session).context().addRelationship(new MappedRelationship(i, "KNOWS", i + 1, null, KeyedNode.class, KeyedNode.class));
            }
            return session;
        });

        assertNotSame(first, keyed.call(session -> session));
    }

    @Test
    public void contextMapsLookupRejectsMissingAndNonMapRegisters() throws Exception {
        final Class<?> maps = Class.forName(Neo4jExecutor.class.getName() + "$ContextMaps");
        final var lookup = maps.getDeclaredMethod("mapField", String.class, String.class);
        lookup.setAccessible(true);
        assertNull(lookup.invoke(null, "absentRegister", "cannot inspect this OGM version"));
        assertNull(lookup.invoke(null, "relationshipRegister", "relationships are stored in a set"));
        assertEquals(MappingContext.class.getDeclaredField("primaryIdToNativeId"), lookup.invoke(null, "primaryIdToNativeId", "sessions are not pooled"));
    }

    @Test
    public void contextMapsWarningsAreSkippedWhenWarnLoggingIsDisabled() throws Exception {
        final java.util.logging.Logger julLogger = java.util.logging.Logger.getLogger(Neo4jExecutor.class.getName());
        final java.util.logging.Level previous = julLogger.getLevel();
        julLogger.setLevel(java.util.logging.Level.SEVERE);
        try {
            assertFalse(com.landawn.abacus.logging.LoggerFactory.getLogger(Neo4jExecutor.class).isWarnEnabled());

            final SessionFactory sessionFactory = mock(SessionFactory.class);
            final Neo4jSession failing = mock(Neo4jSession.class);
            when(failing.context()).thenThrow(new IllegalStateException("no context"));
            when(sessionFactory.openSession()).thenReturn(failing);
            final Neo4jExecutor unpooled = new Neo4jExecutor(sessionFactory);
            assertSame(failing, unpooled.call(session -> session));

            final Class<?> maps = Class.forName(Neo4jExecutor.class.getName() + "$ContextMaps");
            final var lookup = maps.getDeclaredMethod("mapField", String.class, String.class);
            lookup.setAccessible(true);
            assertNull(lookup.invoke(null, "absentRegister", "cannot inspect this OGM version"));
            assertNull(lookup.invoke(null, "relationshipRegister", "relationships are stored in a set"));
        } finally {
            julLogger.setLevel(previous);
        }
    }

    // ---- load and loadAll ----

    @Test
    public void negativeDepthIsRejectedForRelationshipEntityBeforeAnyQuery() {
        final Neo4jExecutor executor = nativeExecutor();
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.load(Link.class, 1L, -1)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Link.class, -1)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.loadAll(Link.class, List.of(1L), -1)), () -> verifyNoInteractions(request));
    }

    @Test
    public void loadAllByIdsSilentlyMissesIdsOfAnotherJavaType() {
        final Neo4jExecutor executor = nativeExecutor();
        when(request.execute(any(GraphModelRequest.class)))
                .thenAnswer(invocation -> responseOf(graphRow(nativeIdNodeModel(1, 30)), graphRow(nativeIdNodeModel(2, 40))));

        final Collection<NativeIdNode> byIntegers = executor.loadAll(NativeIdNode.class, Arrays.asList(1, 2));
        final Collection<NativeIdNode> byIntegersSorted = executor.loadAll(NativeIdNode.class, Arrays.asList(1, 2), new SortOrder().add("age"));
        final Collection<NativeIdNode> byLongs = executor.loadAll(NativeIdNode.class, Arrays.asList(2L, 1L));

        assertAll(() -> assertTrue(byIntegers.isEmpty(), byIntegers::toString), () -> assertTrue(byIntegersSorted.isEmpty(), byIntegersSorted::toString),
                () -> assertEquals(List.of(2L, 1L), idsOf(byLongs)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.load(NativeIdNode.class, 1)));
    }

    @Test
    public void loadAllByIdsWithEmptySortOrderKeepsInputOrder() {
        final Neo4jExecutor tagged = taggedExecutor();
        when(request.execute(any(GraphModelRequest.class)))
                .thenAnswer(invocation -> responseOf(graphRow(nodeModel(7L, Map.of("name", "seven"), TAGGED_NATIVE_LABEL)),
                        graphRow(nodeModel(9L, Map.of("name", "nine"), TAGGED_NATIVE_LABEL))));

        final List<Long> loadedIds = tagged.loadAll(TaggedNativeNode.class, List.of(9L, 7L), new SortOrder()).stream().map(n -> n.id).toList();

        assertEquals(List.of(9L, 7L), loadedIds);
    }

    @Test
    public void sortNamesOfLoadsByIdsAndObjectsAreResolvedAndQuoted() {
        captureLoadStatements();
        final Neo4jExecutor executor = new Neo4jExecutor(petFactory());
        final List<Long> ids = List.of(1L, 2L);
        final List<Owner> owners = List.of(withId(new Owner(), 1L), withId(new Owner(), 2L));
        final SortOrder byTitle = new SortOrder().add("title");
        final Pagination page = new Pagination(0, 2);

        for (final Executable sorted : List.<Executable> of(() -> executor.loadAll(Owner.class, ids, byTitle),
                () -> executor.loadAll(Owner.class, ids, byTitle, 0), () -> executor.loadAll(owners, byTitle), () -> executor.loadAll(owners, byTitle, 0))) {
            assertEquals("ORDER BY n.`owner_title`", orderByOf(sorted));
        }
        for (final Executable paged : List.<Executable> of(() -> executor.loadAll(Owner.class, ids, byTitle, page),
                () -> executor.loadAll(Owner.class, ids, byTitle, page, 0), () -> executor.loadAll(owners, byTitle, page),
                () -> executor.loadAll(owners, byTitle, page, 0))) {
            assertEquals("ORDER BY n.`owner_title` SKIP 0 LIMIT 2", orderByOf(paged));
        }
        assertEquals("ORDER BY r0.`adoption_title`", orderByOf(() -> executor.loadAll(Adoption.class, ids, byTitle)));
        assertEquals("ORDER BY r0.`adoption_title`", orderByOf(() -> executor.loadAll(List.of(withId(new Adoption(), 1L)), byTitle)));

        assertEquals("title", byTitle.sortClauses().getFirst().getProperties()[0], "the caller's sort order must not be modified");
    }

    @Test
    public void loadsByIdsAndObjectsSortLikeClassBasedLoads() {
        captureLoadStatements();
        final Neo4jExecutor executor = new Neo4jExecutor(petFactory());
        final List<SortOrder> orders = new ArrayList<>();
        for (final String name : List.of("age", "title", "TITLE", "NAME", "pet_title", "first name", "`first name`", "nickname", "a`b", "location.x")) {
            orders.add(new SortOrder().add(name));
        }
        orders.add(new SortOrder(SortOrder.Direction.DESC, "title", "age").add("name", true).add(SortOrder.Direction.DESC, true, "nickname"));

        for (final SortOrder order : orders) {
            final String expected = orderByOf(() -> executor.loadAll(Pet.class, order));

            assertEquals(expected, orderByOf(() -> executor.loadAll(Pet.class, List.of(1L), order)));
            assertEquals(expected, orderByOf(() -> executor.loadAll(List.of(withId(new Pet(), 1L)), order)));
        }
        assertTrue(loadStatements.getLast().contains(" ORDER BY n.`pet_title` DESC,n.`age` DESC,toLower(n.`name`),toLower(n.`pet``name`) DESC "),
                loadStatements::getLast);
    }

    @Test
    public void sortNameCannotLeaveItsQuotes() {
        captureLoadStatements();
        final Neo4jExecutor executor = new Neo4jExecutor(petFactory());
        final Map<String, String> quoted = new LinkedHashMap<>();
        quoted.put("x` DESC LIMIT 0 //", "`x`` DESC LIMIT 0 //`");
        quoted.put("\\` x", "`\\`` x`");
        // Neo4j decodes Unicode escapes before it looks for quotes, so the backslash of an escaped backtick must be encoded itself.
        quoted.put("x\\u0060 DESC", "`x\\u005Cu0060 DESC`");
        quoted.put("x\\\\uu0060 DESC", "`x\\u005C\\u005Cuu0060 DESC`");

        quoted.forEach((name, expected) -> {
            final SortOrder order = new SortOrder().add(name);
            assertEquals("ORDER BY n." + expected, orderByOf(() -> executor.loadAll(Owner.class, List.of(1L), order)));
            assertEquals("ORDER BY n." + expected, orderByOf(() -> executor.loadAll(List.of(withId(new Owner(), 1L)), order)));
        });
    }

    // ---- loadAll by objects below a superclass that Neo4j-OGM cannot load them by ----

    @Test
    public void objectsBelowAnUnlabelledSuperclassAreLoadedLikeTheirIds() {
        captureLoadStatements();
        final Neo4jExecutor executor = reloadExecutor();
        final List<Author> authors = List.of(withId(new Author(), 2L), withId(new Author(), 1L));
        final List<Long> ids = List.of(2L, 1L);
        final SortOrder byName = new SortOrder().add("name");
        final Pagination page = new Pagination(1, 2);
        final Map<Executable, Executable> loads = new LinkedHashMap<>();
        loads.put(() -> executor.loadAll(authors), () -> executor.loadAll(Author.class, ids));
        loads.put(() -> executor.loadAll(authors, 0), () -> executor.loadAll(Author.class, ids, 0));
        loads.put(() -> executor.loadAll(authors, byName), () -> executor.loadAll(Author.class, ids, byName));
        loads.put(() -> executor.loadAll(authors, byName, 0), () -> executor.loadAll(Author.class, ids, byName, 0));
        loads.put(() -> executor.loadAll(authors, page), () -> executor.loadAll(Author.class, ids, page));
        loads.put(() -> executor.loadAll(authors, page, 0), () -> executor.loadAll(Author.class, ids, page, 0));
        loads.put(() -> executor.loadAll(authors, byName, page), () -> executor.loadAll(Author.class, ids, byName, page));
        loads.put(() -> executor.loadAll(authors, byName, page, 0), () -> executor.loadAll(Author.class, ids, byName, page, 0));

        loads.forEach((byObjects, byIds) -> assertEquals(queryOf(byIds), queryOf(byObjects)));

        assertTrue(queryOf(() -> executor.loadAll(authors, byName, page, 0)).contains("ORDER BY n.`author_name` SKIP 2 LIMIT 2"), loadStatements::getLast);
        assertEquals(queryOf(() -> executor.loadAll(KeyedAuthor.class, List.of("a", "b"))),
                queryOf(() -> executor.loadAll(List.of(new KeyedAuthor("a"), new KeyedAuthor(null), new KeyedAuthor("b")))));
    }

    @Test
    public void objectsBelowAnUnlabelledSuperclassAreReturnedInTheirOrder() {
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> responseOf(graphRow(nodeModel(1L, Map.of("author_name", "one"), "Author")),
                graphRow(nodeModel(2L, Map.of("author_name", "two"), "Author"))));
        final Author stale = withId(new Author(), 2L);

        final Collection<Author> loaded = reloadExecutor().loadAll(List.of(stale, withId(new Author(), 1L)));

        assertEquals(List.of("two", "one"), loaded.stream().map(it -> it.name).toList());
        assertNull(stale.name, "the given object must not be modified");
    }

    @Test
    public void objectsOfSeveralClassesAreLoadedByTheirNearestLabelledSuperclass() {
        captureLoadStatements();
        final Neo4jExecutor executor = reloadExecutor();
        final List<Identified> publications = List.of(withId(new Book(), 1L), withId(new Article(), 2L));

        assertEquals(queryOf(() -> executor.loadAll(Publication.class, List.of(1L, 2L))), queryOf(() -> executor.loadAll(publications)));
        assertEquals(queryOf(() -> executor.loadAll(Book.class, List.of(1L, 2L))),
                queryOf(() -> executor.loadAll(List.of(withId(new Novel(), 1L), withId(new Book(), 2L)))));

        // Without strict querying, Neo4j-OGM looks labels up in another way.
        final Neo4jExecutor lenientExecutor = new Neo4jExecutor(
                new SessionFactory(driver, false, Publication.class.getName(), Book.class.getName(), Article.class.getName()));
        assertEquals(queryOf(() -> lenientExecutor.loadAll(Publication.class, List.of(1L, 2L))), queryOf(() -> lenientExecutor.loadAll(publications)));
    }

    @Test
    public void objectsWhoseSuperclassesHaveNoIdAreLoadedByTheClassThatDeclaresIt() {
        captureLoadStatements();
        final Neo4jExecutor executor = reloadExecutor();
        final OwnId ownId = new OwnId();
        ownId.id = 1L;
        final LabelledOwnId labelled = new LabelledOwnId();
        labelled.id = 1L;

        assertEquals(queryOf(() -> executor.loadAll(OwnId.class, List.of(1L))), queryOf(() -> executor.loadAll(List.of(ownId))));
        assertEquals(queryOf(() -> executor.loadAll(LabelledOwnId.class, List.of(1L))), queryOf(() -> executor.loadAll(List.of(labelled))));
    }

    @Test
    public void convertedIdsOfReloadedObjectsAreSentConverted() {
        captureLoadStatements();
        final Neo4jExecutor executor = reloadExecutor();
        final UUID id = new UUID(1, 2);
        final Token token = new Token();
        token.id = id;

        final String query = queryOf(() -> executor.loadAll(List.of(token)));

        assertEquals(queryOf(() -> executor.loadAll(Token.class, List.of(id))), query);
        assertEquals("{ids=[" + id + "]}", loadParameters.getFirst().toString());
        assertInstanceOf(String.class, ((Collection<?>) loadParameters.getFirst().get("ids")).iterator().next());
    }

    @Test
    public void reloadedRelationshipsNeedAPositiveDepth() {
        final Neo4jExecutor executor = reloadExecutor();
        final List<Wrote> wrote = List.of(withId(new Wrote(), 1L));

        assertThrows(InvalidDepthException.class, () -> executor.loadAll(wrote, 0));
        assertThrows(IllegalArgumentException.class, () -> executor.loadAll(wrote, -1));
        verifyNoInteractions(request);
    }

    @Test
    public void anUnannotatedSubclassOfARelationshipEntityIsNotLoadedAsARelationship() {
        final Neo4jExecutor executor = reloadExecutor();
        final Related relationship = new Related();
        relationship.id = 1L;
        final RelatedNode node = new RelatedNode();
        node.id = 1L;

        assertThrows(MappingException.class, () -> executor.loadAll(List.of(withId(new Wrote(), 1L), withId(new Rewrote(), 2L))));
        // Even when the root has both a type and an ID, its relationship query cannot load a node with the same ID.
        assertThrows(MappingException.class, () -> executor.loadAll(List.of(relationship, node)));
        assertThrows(MappingException.class, () -> executor.loadAll(List.of(node, relationship)));
        verifyNoInteractions(request);
    }

    @Test
    public void nodeBelowARelationshipRootIsReloadedByItsNodeLabels() {
        captureLoadStatements();
        final Neo4jExecutor executor = reloadExecutor();
        final RelatedNode node = new RelatedNode();
        node.id = 1L;

        assertEquals(queryOf(() -> executor.loadAll(RelatedNode.class, List.of(1L))), queryOf(() -> executor.loadAll(List.of(node))));
        // A node can be reloaded at depth zero, which a relationship query would reject.
        assertEquals(queryOf(() -> executor.loadAll(RelatedNode.class, List.of(1L), 0)), queryOf(() -> executor.loadAll(List.of(node), 0)));
    }

    @Test
    public void objectsWithoutACommonLabelAreRejectedInsteadOfNotFound() {
        final Neo4jExecutor executor = reloadExecutor();
        final List<Identified> mixed = List.of(withId(new Author(), 1L), withId(new Book(), 2L));

        for (final Executable load : List.<Executable> of(() -> executor.loadAll(mixed), () -> executor.loadAll(mixed, new SortOrder().add("name")))) {
            assertTrue(assertThrows(MappingException.class, load).getMessage().contains(Author.class.getName() + ", " + Book.class.getName()));
        }
        verifyNoInteractions(request);
    }

    @Test
    public void relationshipsBelowASuperclassOfAnotherTypeAreLoadedByTheirOwnType() {
        captureLoadStatements();
        final Neo4jExecutor executor = reloadExecutor();
        final List<Long> ids = List.of(1L, 2L);

        // The topmost superclass has no type.
        assertEquals(queryOf(() -> executor.loadAll(Wrote.class, ids)),
                queryOf(() -> executor.loadAll(List.of(withId(new Wrote(), 1L), withId(new Wrote(), 2L)))));
        // The topmost superclass has the type RELATED.
        assertEquals(queryOf(() -> executor.loadAll(Cites.class, ids)), queryOf(() -> executor.loadAll(List.of(cites(1L), cites(2L)))));
        assertTrue(loadStatements.getLast().contains(":`CITES`"), loadStatements::getLast);
        // Neo4j-OGM finds the object of type RELATED, so its own query is kept.
        final Related related = new Related();
        related.id = 1L;
        assertEquals(queryOf(() -> executor.loadAll(Related.class, ids)), queryOf(() -> executor.loadAll(List.of(related, cites(2L)))));
    }

    @Test
    public void objectsThatNeo4jOgmRejectsAreStillRejectedByIt() {
        final Neo4jExecutor executor = reloadExecutor();

        assertTrue(assertThrows(MappingException.class, () -> executor.loadAll(List.<Object> of(withId(new Author(), 1L), new KeyedAuthor("a")))).getMessage()
                .startsWith("Can't find single supertype"));
        assertThrows(NullPointerException.class, () -> executor.loadAll(Arrays.asList(withId(new Author(), 1L), null)));
        verifyNoInteractions(request);
    }

    @Test
    public void sortNameOfLoadByObjectsIsLookedUpInClassesOfObjects() {
        captureLoadStatements();
        final Neo4jExecutor executor = new Neo4jExecutor(new SessionFactory(driver, Ranked.class.getName(), RankedByTitle.class.getName()));
        final List<Ranked> ranked = List.of(withId(new Ranked(), 1L), withId(new RankedByTitle(), 2L));

        assertEquals("ORDER BY n.`ranked_title`", orderByOf(() -> executor.loadAll(ranked, new SortOrder().add("title"))));
        // The class the load is given has no such field, so the name is taken as stored.
        assertEquals("ORDER BY n.`title`", orderByOf(() -> executor.loadAll(Ranked.class, List.of(1L), new SortOrder().add("title"))));
    }

    @Test
    public void sortOrderThatCannotBeResolvedIsPassedOnAsItIs() {
        final Neo4jExecutor executor = new Neo4jExecutor(petFactory());
        final SortOrder byTitle = new SortOrder().add("title");
        final List<Long> ids = List.of(1L);
        final List<Owner> none = List.of();
        assertAll(() -> assertThrows(NullPointerException.class, () -> executor.loadAll(Owner.class, ids, (SortOrder) null)),
                () -> assertThrows(NullPointerException.class, () -> executor.loadAll(List.of(withId(new Owner(), 1L)), (SortOrder) null)),
                () -> assertTrue(executor.loadAll(Object.class, ids, byTitle).isEmpty()), () -> assertSame(none, executor.loadAll(none, byTitle)),
                () -> assertNull(executor.loadAll((Collection<Owner>) null, byTitle)), () -> verifyNoInteractions(request));

        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(factory.openSession()).thenReturn(session);
        final List<Owner> owners = List.of(new Owner());
        final Neo4jExecutor custom = new Neo4jExecutor(factory);
        custom.loadAll(Owner.class, ids, byTitle);
        custom.loadAll(owners, byTitle);
        verify(session).loadAll(eq(Owner.class), same(ids), same(byTitle));
        verify(session).loadAll(same(owners), same(byTitle));
    }

    // ---- save ----

    @Test
    public void saveRejectsUnmappedSingleObjectSkipsUnmappedElementAndFailsOnNullElement() {
        final Neo4jExecutor executor = nativeExecutor();
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.save(new Object())),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.save(new Object(), 0)), () -> {
                    executor.save(List.of(new Object()));
                    verify(request, never()).execute(any(RowModelRequest.class));
                }, () -> assertThrows(NullPointerException.class, () -> executor.save(Arrays.asList(new NativeIdNode(), null))));
    }

    @Test
    public void saveAfterEarlierLoadMergesInsteadOfUpdatingCachedGraphId() {
        final Neo4jExecutor keyed = keyedExecutor();
        loadU1AsGraphId42(keyed);
        captureSavedStatements();

        keyed.save(new KeyedNode("u-1", "new"));

        final String cypher = onlySavedStatement().getStatement();
        assertFalse(cypher.contains("WHERE ID(n)=row.nodeId"), cypher);
        assertTrue(cypher.contains("MERGE (n:"), cypher);
    }

    @Test
    public void crossCallSaveOfPrimaryIndexEntityWithAddedLabelMergesOnAllLabels() {
        final Neo4jExecutor tagged = taggedExecutor();
        captureSavedStatements();
        answerLoadsWith(nodeModel(42L, Map.of("uuid", "u-1", "name", "old"), TAGGED_KEYED_LABEL));

        final TaggedKeyedNode loaded = tagged.load(TaggedKeyedNode.class, "u-1");
        assertNotNull(loaded);
        loaded.labels.add("Vip");

        tagged.save(loaded);

        final String cypher = onlySavedStatement().getStatement();
        assertAll(() -> assertTrue(mergesOnUuid(cypher, "`" + TAGGED_KEYED_LABEL + "`:`Vip`"), cypher),
                () -> assertFalse(cypher.contains("ID(n)=row.nodeId"), cypher));
    }

    @Test
    public void sameSessionSaveOfPrimaryIndexEntityWithAddedLabelUpdatesByGraphId() {
        final Neo4jExecutor tagged = taggedExecutor();
        captureSavedStatements();
        answerLoadsWith(nodeModel(42L, Map.of("uuid", "u-1", "name", "old"), TAGGED_KEYED_LABEL));

        tagged.run(session -> {
            final TaggedKeyedNode loaded = session.load(TaggedKeyedNode.class, "u-1");
            loaded.labels.add("Vip");
            session.save(loaded);
        });

        final Statement statement = onlySavedStatement();
        assertAll(() -> assertTrue(statement.getStatement().startsWith("UNWIND $rows as row MATCH (n) WHERE ID(n)=row.nodeId "), statement.getStatement()),
                () -> assertTrue(statement.getStatement().contains("SET n:`" + TAGGED_KEYED_LABEL + "`:`Vip`"), statement.getStatement()),
                () -> assertEquals(42L, firstRow(statement).get("nodeId")));
    }

    @Test
    public void crossCallSaveNeverRemovesLabelRemovedSinceLoad() {
        final Neo4jExecutor tagged = taggedExecutor();
        captureSavedStatements();
        answerLoadsWith(nodeModel(7L, Map.of("name", "old"), TAGGED_NATIVE_LABEL, "Vip"));

        final TaggedNativeNode loadedNative = tagged.load(TaggedNativeNode.class, 7L);
        assertEquals(List.of("Vip"), loadedNative.labels);
        loadedNative.labels.remove("Vip");
        tagged.save(loadedNative);
        final String nativeCrossCall = onlySavedStatement().getStatement();
        savedStatements.clear();

        tagged.run(session -> {
            final TaggedNativeNode loaded = session.load(TaggedNativeNode.class, 7L);
            loaded.labels.remove("Vip");
            session.save(loaded);
        });
        final String nativeSameSession = onlySavedStatement().getStatement();
        savedStatements.clear();

        answerLoadsWith(nodeModel(42L, Map.of("uuid", "u-1", "name", "old"), TAGGED_KEYED_LABEL, "Vip"));
        final TaggedKeyedNode loadedKeyed = tagged.load(TaggedKeyedNode.class, "u-1");
        assertEquals(List.of("Vip"), loadedKeyed.labels);
        loadedKeyed.labels.remove("Vip");
        tagged.save(loadedKeyed);
        final String keyedCrossCall = onlySavedStatement().getStatement();

        assertAll(() -> assertTrue(nativeCrossCall.contains("WHERE ID(n)=row.nodeId"), nativeCrossCall),
                () -> assertFalse(nativeCrossCall.contains("REMOVE n:`Vip`"), nativeCrossCall),
                () -> assertTrue(keyedCrossCall.contains("MERGE (n:`" + TAGGED_KEYED_LABEL + "`{"), keyedCrossCall),
                () -> assertFalse(keyedCrossCall.contains("REMOVE"), keyedCrossCall),
                () -> assertTrue(nativeSameSession.contains("REMOVE n:`Vip`"), nativeSameSession));
    }

    @Test
    public void crossCallMergeReplacesAllPropertiesIncludingReadOnly() {
        final Neo4jExecutor tagged = taggedExecutor();
        captureSavedStatements();
        answerLoadsWith(nodeModel(42L, Map.of("uuid", "u-1", "name", "old", "computed", "kept by the database"), TAGGED_KEYED_LABEL));

        final TaggedKeyedNode loaded = tagged.load(TaggedKeyedNode.class, "u-1");
        assertEquals("kept by the database", loaded.computed);
        loaded.name = "new";

        tagged.save(loaded);

        final Statement statement = onlySavedStatement();
        final Map<?, ?> props = (Map<?, ?>) firstRow(statement).get("props");
        assertAll(() -> assertTrue(statement.getStatement().contains("SET n=row.props"), statement.getStatement()),
                () -> assertEquals(Map.of("uuid", "u-1", "name", "new"), new LinkedHashMap<>(props)));
    }

    // ---- delete ----

    @Test
    public void deleteOfIterableUsesOneTransactionPerEntity() {
        final Neo4jExecutor executor = nativeExecutor();
        final List<String> statements = new ArrayList<>();
        final StopException secondDeleteFailure = new StopException("second DELETE failed");
        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> {
            statements.add(invocation.<RowModelRequest> getArgument(0).getStatement());
            if (statements.size() == 2) {
                throw secondDeleteFailure;
            }
            return null;
        });

        final StopException thrown = assertThrows(StopException.class,
                () -> executor.delete(List.of(new NativeIdNode(10L), new NativeIdNode(11L), new NativeIdNode(12L))));

        assertAll(() -> assertSame(secondDeleteFailure, thrown), () -> assertEquals(2, statements.size()), () -> assertEquals(1, commits.get()),
                () -> assertEquals(1, rollbacks.get()));
    }

    @Test
    public void deleteRejectsNullOrUnmappedElementBeforeDeletingAnything() {
        final Neo4jExecutor executor = nativeExecutor();
        final NativeIdNode saved = new NativeIdNode(5L);

        assertAll(() -> assertThrows(NullPointerException.class, () -> executor.delete(Arrays.asList(saved, null))),
                () -> assertThrows(NullPointerException.class, () -> executor.delete(new Object[] { saved, null })),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.delete(Arrays.asList(saved, new Object()))),
                () -> verifyNoInteractions(request));
    }

    @Test
    public void deletePrimitiveArrayThrowsClassCastExceptionBeforeAnyQuery() {
        final Neo4jExecutor executor = nativeExecutor();
        assertAll(() -> assertThrows(ClassCastException.class, () -> executor.delete(new long[] { 1L, 2L })), () -> verifyNoInteractions(request));
    }

    @Test
    public void deleteAfterEarlierLoadReloadsInsteadOfDeletingCachedGraphId() {
        final Neo4jExecutor keyed = keyedExecutor();
        loadU1AsGraphId42(keyed);

        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> responseOf());
        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf());

        keyed.delete(new KeyedNode("u-1", "any"));

        verify(request, times(2)).execute(any(GraphModelRequest.class));
        verify(request, never()).execute(any(RowModelRequest.class));
    }

    @Test
    public void deleteOfEntityWithNullGraphIdAndPrimaryIndexReloadsAndDeletes() {
        final Neo4jExecutor tagged = taggedExecutor();
        answerLoadsWith(nodeModel(42L, Map.of("uuid", "u-1"), DUAL_ID_LABEL));
        final List<Map<String, Object>> deletes = new ArrayList<>();
        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> {
            deletes.add(new LinkedHashMap<>(invocation.<RowModelRequest> getArgument(0).getParameters()));
            return responseOf();
        });

        final DualIdNode neverLoaded = new DualIdNode();
        neverLoaded.uuid = "u-1";

        tagged.delete(neverLoaded);

        assertAll(() -> verify(request).execute(any(GraphModelRequest.class)), () -> assertEquals(1, deletes.size()),
                () -> assertEquals(42L, deletes.get(0).get("id")));
    }

    @Test
    public void deleteThenSaveOfSamePrimaryIndexCreatesNodeOnlyAcrossCalls() {
        final Neo4jExecutor tagged = taggedExecutor();
        captureSavedStatements();
        answerLoadsWith(nodeModel(42L, Map.of("uuid", "u-1", "name", "old"), TAGGED_KEYED_LABEL));
        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf());

        tagged.run(session -> {
            final TaggedKeyedNode loaded = session.load(TaggedKeyedNode.class, "u-1");
            session.delete(loaded);
            session.save(taggedKeyed("u-1", "new"));
        });
        final Statement sameSession = onlySavedStatement();
        savedStatements.clear();

        tagged.delete(tagged.load(TaggedKeyedNode.class, "u-1"));
        tagged.save(taggedKeyed("u-1", "new"));
        final String acrossCalls = onlySavedStatement().getStatement();

        assertAll(() -> assertTrue(sameSession.getStatement().contains("MATCH (n) WHERE ID(n)=row.nodeId"), sameSession.getStatement()),
                () -> assertEquals(42L, firstRow(sameSession).get("nodeId")),
                () -> assertTrue(mergesOnUuid(acrossCalls, "`" + TAGGED_KEYED_LABEL + "`"), acrossCalls));
    }

    // ---- findOnly and stream ----

    @Test
    public void entityQueryResultsAreDistinctEntitiesNotRows() {
        final Neo4jExecutor executor = nativeExecutor();
        final String cypher = "MATCH (p:NativeIdNode) RETURN p";

        // Same node repeated across two rows
        when(request.execute(any(GraphModelRequest.class)))
                .thenAnswer(invocation -> responseOf(graphRow(nativeIdNodeModel(1, 30)), graphRow(nativeIdNodeModel(1, 30))));
        final List<Long> repeatedNode = idsOf(executor.stream(NativeIdNode.class, cypher, NO_PARAMETERS).toList());
        final NativeIdNode onlyOfRepeatedNode = executor.findOnly(NativeIdNode.class, cypher, NO_PARAMETERS).get();

        // Single row returning two nodes
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> responseOf(graphRow(nativeIdNodeModel(1, 30), nativeIdNodeModel(2, 40))));
        final List<Long> oneRowTwoNodes = idsOf(executor.stream(NativeIdNode.class, cypher, NO_PARAMETERS).toList());
        final RuntimeException twoResults = assertThrows(RuntimeException.class, () -> executor.findOnly(NativeIdNode.class, cypher, NO_PARAMETERS));

        // Rows b, a, b: deduplicated in order of first appearance
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(
                invocation -> responseOf(graphRow(nativeIdNodeModel(2, 40)), graphRow(nativeIdNodeModel(1, 30)), graphRow(nativeIdNodeModel(2, 40))));
        final List<Long> firstAppearanceOrder = idsOf(executor.stream(NativeIdNode.class, cypher, NO_PARAMETERS).toList());

        assertAll(() -> assertEquals(List.of(1L), repeatedNode), () -> assertEquals(Long.valueOf(1L), onlyOfRepeatedNode.id),
                () -> assertEquals(List.of(1L, 2L), oneRowTwoNodes), () -> assertTrue(twoResults.getMessage().contains("found 2"), twoResults.getMessage()),
                () -> assertEquals(List.of(2L, 1L), firstAppearanceOrder));
    }

    @Test
    public void scalarQueryMapsRowByRowAndFindOnlyRejectsPrimitiveTargetClass() {
        final Neo4jExecutor executor = nativeExecutor();
        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf(scalarRow(5L), scalarRow(5L)));
        final List<Long> twoEqualRows = executor.stream(Long.class, "UNWIND [5, 5] AS x RETURN x", NO_PARAMETERS).toList();
        final RuntimeException twoResults = assertThrows(RuntimeException.class,
                () -> executor.findOnly(Long.class, "UNWIND [5, 5] AS x RETURN x", NO_PARAMETERS));

        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf(scalarRow(5L)));
        final Long wrapper = executor.findOnly(Long.class, "RETURN 5", NO_PARAMETERS).get();
        final List<Long> primitiveStream = executor.stream(long.class, "RETURN 5", NO_PARAMETERS).toList();
        final MappingException primitive = assertThrows(MappingException.class, () -> executor.findOnly(long.class, "RETURN 5", NO_PARAMETERS));

        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf(scalarRow(null)));
        final boolean wrapperNullIsEmpty = executor.findOnly(Long.class, "RETURN null", NO_PARAMETERS).isEmpty();
        assertThrows(MappingException.class, () -> executor.findOnly(long.class, "RETURN null", NO_PARAMETERS));
        final List<Long> wrapperNullStream = executor.stream(Long.class, "RETURN null", NO_PARAMETERS).toList();
        final List<Long> primitiveNullStream = executor.stream(long.class, "RETURN null", NO_PARAMETERS).toList();
        final boolean booleanNullIsEmpty = executor.findOnly(boolean.class, "RETURN null", NO_PARAMETERS).isEmpty();

        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf(scalarRow(true)));
        assertThrows(MappingException.class, () -> executor.findOnly(boolean.class, "RETURN true", NO_PARAMETERS));

        when(request.execute(any(RowModelRequest.class))).thenAnswer(invocation -> responseOf());
        final boolean primitiveNoRowIsEmpty = executor.findOnly(long.class, "MATCH (n:None) RETURN count(n)", NO_PARAMETERS).isEmpty();

        assertAll(() -> assertEquals(List.of(5L, 5L), twoEqualRows), () -> assertTrue(twoResults.getMessage().contains("found 2"), twoResults.getMessage()),
                () -> assertEquals(Long.valueOf(5L), wrapper), () -> assertEquals(List.of(5L), primitiveStream),
                () -> assertTrue(primitive.getMessage().contains("to long"), primitive.getMessage()), () -> assertTrue(wrapperNullIsEmpty),
                () -> assertEquals(Collections.singletonList(null), wrapperNullStream), () -> assertEquals(List.of(0L), primitiveNullStream),
                () -> assertTrue(booleanNullIsEmpty), () -> assertTrue(primitiveNoRowIsEmpty));
    }

    // ---- count and filter metadata resolution ----

    @Test
    public void countOfUnmappedClass() {
        final Neo4jExecutor executor = nativeExecutor();
        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.count(Object.class, Collections.emptyList()));

        assertAll(() -> assertEquals(RuntimeException.class, thrown.getClass()), () -> assertTrue(thrown.getMessage().contains("is not a persistable class")),
                () -> assertEquals(0L, executor.count(Object.class)));
    }

    @Test
    public void readableMetadataResetsFirstNodeFilterOperators() {
        captureRelationshipStatements();
        countAndLoadAdoption(new Neo4jExecutor(petFactory()));
        assertAdoptionNormalized();
    }

    @Test
    public void activeSessionNormalizesWhenFactoryMetadataIsUnavailable() {
        captureRelationshipStatements();
        final SessionFactory factory = spy(petFactory());
        doThrow(new IllegalStateException("metadata unavailable")).when(factory).metaData();

        countAndLoadAdoption(new Neo4jExecutor(factory));

        verify(factory, never()).metaData();
        assertAdoptionNormalized();
    }

    @Test
    public void customSessionUsesFactoryMetadata() {
        captureRelationshipStatements();
        final SessionFactory real = petFactory();
        final SessionFactory factory = mock(SessionFactory.class);
        final Session decorated = mock(Session.class, delegatesTo(real.openSession()));
        when(factory.openSession()).thenReturn(decorated);
        when(factory.metaData()).thenReturn(real.metaData());

        countAndLoadAdoption(new Neo4jExecutor(factory));
        assertAdoptionNormalized();
    }

    @Test
    public void customSessionHandlesFiltersWhenFactoryCannotClassifyTarget() {
        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        final MetaData metadata = mock(MetaData.class);
        when(factory.openSession()).thenReturn(session);
        when(factory.metaData()).thenReturn(metadata);
        when(metadata.classInfo(Adoption.class.getName())).thenThrow(new IllegalStateException("unsupported metadata lookup"));

        final Filter original = new Filter("years", ComparisonOperator.EQUALS, 7);
        when(session.count(eq(Adoption.class), any())).thenAnswer(call -> {
            assertNotSame(original, call.<Iterable<Filter>> getArgument(1).iterator().next());
            return 1L;
        });
        when(session.loadAll(eq(Adoption.class), any(Filter.class))).thenAnswer(call -> {
            assertNotSame(original, call.getArgument(1));
            return List.of();
        });
        final Neo4jExecutor executor = new Neo4jExecutor(factory);
        assertEquals(1L, executor.count(Adoption.class, List.of(original)));
        assertTrue(executor.loadAll(Adoption.class, original).isEmpty());
        verify(session, times(2)).clear();
        verify(factory).openSession();
    }

    @Test
    public void customSessionWithoutMetadataStillReceivesFilterCopies() {
        final SessionFactory factory = mock(SessionFactory.class);
        final Session session = mock(Session.class);
        when(factory.openSession()).thenReturn(session);
        when(factory.metaData()).thenThrow(new IllegalStateException("custom mapping"));

        final Filter original = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        when(session.count(eq(Adoption.class), any())).thenAnswer(call -> {
            final Filter copy = call.<Iterable<Filter>> getArgument(1).iterator().next();
            assertNotSame(original, copy);
            assertEquals("owner", copy.getNestedPropertyName());
            assertEquals(BooleanOperator.NONE, copy.getBooleanOperator());
            return 1L;
        });

        assertEquals(1L, new Neo4jExecutor(factory).count(Adoption.class, List.of(original)));
        assertNull(original.getOwnerEntityType());
    }

    // ---- getGraphId ----

    @Test
    public void getGraphIdOfEntityWithoutNativeIdFieldIsAlwaysNull() {
        final Neo4jExecutor executor = nativeExecutor();
        final NativeIdNode saved = new NativeIdNode(7L);
        final NativeIdNode transientNode = new NativeIdNode();

        assertAll(() -> assertNull(executor.getGraphId(new PrimaryIndexNode("u-1"))), () -> assertEquals(Long.valueOf(7L), executor.getGraphId(saved)),
                () -> assertNull(executor.getGraphId(transientNode)),
                // Documented side effect: OGM writes a temporary negative placeholder into the native-ID field.
                () -> assertTrue(transientNode.id != null && transientNode.id < 0, "placeholder id: " + transientNode.id));
    }

    // ---- Helpers and local fixtures ----

    private Neo4jExecutor nativeExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, NativeIdNode.class.getName(), PrimaryIndexNode.class.getName(), Link.class.getName()));
    }

    private Neo4jExecutor keyedExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, KeyedNode.class.getName()));
    }

    private Neo4jExecutor taggedExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, TaggedKeyedNode.class.getName(), TaggedNativeNode.class.getName(), DualIdNode.class.getName()));
    }

    private SessionFactory petFactory() {
        return new SessionFactory(driver, Owner.class.getName(), Pet.class.getName(), Vet.class.getName(), Adoption.class.getName());
    }

    private void captureSavedStatements() {
        when(request.execute(any(DefaultRequest.class))).thenAnswer(invocation -> {
            savedStatements.addAll(invocation.<DefaultRequest> getArgument(0).getStatements());
            return responseOf();
        });
    }

    private void captureRelationshipStatements() {
        when(request.execute(any(RestModelRequest.class))).thenAnswer(invocation -> {
            countStatements.add(((RestModelRequest) invocation.getArgument(0)).getStatement());
            throw new StopException("captured");
        });
        when(request.execute(any(GraphRowListModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(((GraphRowListModelRequest) invocation.getArgument(0)).getStatement());
            throw new StopException("captured");
        });
    }

    private void captureLoadStatements() {
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(invocation.<GraphModelRequest> getArgument(0).getStatement());
            loadParameters.add(invocation.<GraphModelRequest> getArgument(0).getParameters());
            throw new StopException("captured");
        });
        when(request.execute(any(GraphRowListModelRequest.class))).thenAnswer(invocation -> {
            loadStatements.add(invocation.<GraphRowListModelRequest> getArgument(0).getStatement());
            loadParameters.add(invocation.<GraphRowListModelRequest> getArgument(0).getParameters());
            throw new StopException("captured");
        });
    }

    private Neo4jExecutor reloadExecutor() {
        return new Neo4jExecutor(new SessionFactory(driver, Author.class.getName(), KeyedAuthor.class.getName(), Publication.class.getName(),
                Book.class.getName(), Novel.class.getName(), Article.class.getName(), Wrote.class.getName(), Related.class.getName(), Cites.class.getName(),
                RelatedNode.class.getName(), Rewrote.class.getName(), OwnId.class.getName(), LabelledOwnId.class.getName(), Token.class.getName()));
    }

    /** The query that the load sends, with its parameters. */
    private String queryOf(final Executable load) {
        final int sent = loadStatements.size();
        assertThrows(StopException.class, load);
        assertEquals(sent + 1, loadStatements.size());
        return loadStatements.getLast() + loadParameters.getLast();
    }

    /** The ORDER BY clause that the load sends, with the paging behind it. */
    private String orderByOf(final Executable load) {
        assertThrows(StopException.class, load);
        final String statement = loadStatements.getLast();
        final int start = statement.indexOf("ORDER BY ");
        return statement.substring(start, statement.indexOf(" RETURN ", start));
    }

    private void answerLoadsWith(final NodeModel node) {
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> responseOf(graphRow(node)));
    }

    private void loadU1AsGraphId42(final Neo4jExecutor keyed) {
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> responseOf(graphRow(keyedNodeModel(42L, "u-1", "old"))));
        final KeyedNode loaded = keyed.load(KeyedNode.class, "u-1");
        assertNotNull(loaded);
        assertEquals("old", loaded.name);
    }

    private Session loadKeyedNodes(final Neo4jExecutor keyed, final int count) {
        final GraphModel[] rows = new GraphModel[count];
        for (int i = 0; i < count; i++) {
            rows[i] = graphRow(keyedNodeModel(i, "u-" + i, "n"));
        }
        when(request.execute(any(GraphModelRequest.class))).thenAnswer(invocation -> responseOf(rows));

        return keyed.call(session -> {
            session.query(KeyedNode.class, "MATCH (n) RETURN n", Map.of()).forEach(node -> assertNotNull(node.uuid));
            return session;
        });
    }

    private Statement onlySavedStatement() {
        assertEquals(1, savedStatements.size(), () -> savedStatements.stream().map(Statement::getStatement).toList().toString());
        return savedStatements.get(0);
    }

    private void countAndLoadAdoption(final Neo4jExecutor executor) {
        final Filter years = new Filter("years", ComparisonOperator.GREATER_THAN, 1);
        final Filter ownerName = nested("owner", Owner.class, new Filter("name", ComparisonOperator.EQUALS, "bob"));
        final Filters callers = new Filters().add(years).and(ownerName);

        assertThrows(StopException.class, () -> executor.count(Adoption.class, callers));
        assertThrows(StopException.class, () -> executor.loadAll(Adoption.class, callers, 1));
        final Filter petName = nested("pet", Pet.class, new Filter("name", ComparisonOperator.EQUALS, "rex"));
        petName.setBooleanOperator(BooleanOperator.AND);
        assertThrows(StopException.class, () -> executor.count(Adoption.class, List.of(new Filter("years", ComparisonOperator.GREATER_THAN, 1), petName)));

        assertAll(() -> assertEquals(BooleanOperator.NONE, years.getBooleanOperator()), () -> assertEquals(BooleanOperator.AND, ownerName.getBooleanOperator()),
                () -> assertNull(ownerName.getOwnerEntityType()), () -> assertNull(years.getOwnerEntityType()));
    }

    private void assertAdoptionNormalized() {
        assertAll(() -> assertEquals(2, countStatements.size()), () -> assertEquals(1, loadStatements.size()),
                () -> assertTrue(countStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), countStatements.get(0)),
                () -> assertTrue(loadStatements.get(0).contains("WHERE ( n.`name` = $`owner_name_1` ) AND r0.`years` > $`years_0`"), loadStatements.get(0)),
                () -> assertTrue(
                        countStatements.get(1).contains("$Pet`) WHERE n.`name` = $`name_1` WITH n MATCH (n)<-[r0:`ADOPTED`]-(m) WHERE r0.`years` > $`years_0`"),
                        countStatements.get(1)));
    }

    private static boolean mergesOnUuid(final String cypher, final String labels) {
        final String prefix = "UNWIND $rows as row MERGE (n:" + labels + "{";
        return cypher.startsWith(prefix + "`uuid`: row.props.`uuid`})") || cypher.startsWith(prefix + "uuid: row.props.uuid})");
    }

    private static Map<?, ?> firstRow(final Statement statement) {
        return (Map<?, ?>) ((List<?>) statement.getParameters().get("rows")).get(0);
    }

    private static Map<?, ?> primaryIdToNativeId(final Session session) throws Exception {
        final MappingContext context = ((Neo4jSession) session).context();
        final Field field = MappingContext.class.getDeclaredField("primaryIdToNativeId");
        field.setAccessible(true);
        return (Map<?, ?>) field.get(context);
    }

    private static NodeModel nativeIdNodeModel(final long id, final int age) {
        return nodeModel(id, Map.of("age", age), NATIVE_ID_NODE_LABEL);
    }

    private static NodeModel keyedNodeModel(final long id, final String uuid, final String name) {
        return nodeModel(id, Map.of("uuid", uuid, "name", name), KEYED_NODE_LABEL);
    }

    private static List<Long> idsOf(final Iterable<NativeIdNode> nodes) {
        final List<Long> ids = new ArrayList<>();
        nodes.forEach(node -> ids.add(node.id));
        return ids;
    }

    private static Owner withId(final Owner owner, final Long id) {
        owner.id = id;
        return owner;
    }

    private static Pet withId(final Pet pet, final Long id) {
        pet.id = id;
        return pet;
    }

    private static Adoption withId(final Adoption adoption, final Long id) {
        adoption.id = id;
        return adoption;
    }

    private static Ranked withId(final Ranked ranked, final Long id) {
        ranked.id = id;
        return ranked;
    }

    private static <T extends Identified> T withId(final T entity, final Long id) {
        entity.id = id;
        return entity;
    }

    private static Cites cites(final Long id) {
        final Cites cites = new Cites();
        cites.id = id;
        return cites;
    }

    private static TaggedKeyedNode taggedKeyed(final String uuid, final String name) {
        final TaggedKeyedNode node = new TaggedKeyedNode();
        node.uuid = uuid;
        node.name = name;
        return node;
    }

    @NodeEntity
    public static class PrimaryIndexNode {
        @Id
        String uuid;

        public PrimaryIndexNode() {
        }

        PrimaryIndexNode(final String uuid) {
            this.uuid = uuid;
        }
    }

    @RelationshipEntity(type = "LINKS")
    public static class Link {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        NativeIdNode from;
        @EndNode
        NativeIdNode to;
    }

    @NodeEntity
    public static class KeyedNode {
        @Id
        String uuid;
        String name;

        public KeyedNode() {
        }

        KeyedNode(final String uuid, final String name) {
            this.uuid = uuid;
            this.name = name;
        }
    }

    @NodeEntity
    public static class TaggedKeyedNode {
        @Id
        String uuid;
        String name;
        @Property(readOnly = true)
        String computed;
        @Labels
        List<String> labels = new ArrayList<>();

        public TaggedKeyedNode() {
        }
    }

    @NodeEntity
    public static class TaggedNativeNode {
        @Id
        @GeneratedValue
        Long id;
        String name;
        @Labels
        List<String> labels = new ArrayList<>();

        public TaggedNativeNode() {
        }
    }

    @NodeEntity
    public static class Ranked {
        @Id
        @GeneratedValue
        Long id;
    }

    @NodeEntity
    public static class RankedByTitle extends Ranked {
        @Property(name = "ranked_title")
        String title;
    }

    /** A base class that only holds the ID. It has no label or relationship type. */
    public abstract static class Identified {
        @Id
        @GeneratedValue
        Long id;
    }

    @NodeEntity(label = "Author")
    public static class Author extends Identified {
        @Property(name = "author_name")
        String name;
    }

    public abstract static class Keyed {
        @Id
        String uuid;
    }

    @NodeEntity
    public static class KeyedAuthor extends Keyed {
        public KeyedAuthor() {
        }

        KeyedAuthor(final String uuid) {
            this.uuid = uuid;
        }
    }

    @NodeEntity
    public abstract static class Publication extends Identified {
    }

    @NodeEntity
    public static class Book extends Publication {
    }

    @NodeEntity
    public static class Novel extends Book {
    }

    @NodeEntity
    public static class Article extends Publication {
    }

    @RelationshipEntity(type = "WROTE")
    public static class Wrote extends Identified {
        @StartNode
        Author author;
        @EndNode
        Book book;
    }

    public static class Rewrote extends Wrote {
    }

    public abstract static class WithoutId {
        String note;
    }

    @NodeEntity
    public static class OwnId extends WithoutId {
        @Id
        @GeneratedValue
        Long id;
    }

    @NodeEntity
    public abstract static class LabelledWithoutId {
        String note;
    }

    @NodeEntity
    public static class LabelledOwnId extends LabelledWithoutId {
        @Id
        @GeneratedValue
        Long id;
    }

    public abstract static class TokenBase {
        @Id
        @Convert(UuidStringConverter.class)
        UUID id;
    }

    @NodeEntity
    public static class Token extends TokenBase {
    }

    @RelationshipEntity(type = "RELATED")
    public static class Related {
        @Id
        @GeneratedValue
        Long id;
        @StartNode
        Book from;
        @EndNode
        Book to;
    }

    @RelationshipEntity(type = "CITES")
    public static class Cites extends Related {
    }

    public static class RelatedNode extends Related {
    }

    /** A native graph-ID field (by OGM's {@code Long id} naming rule) paired with a primary index. */
    @NodeEntity
    public static class DualIdNode {
        Long id;
        @Id
        String uuid;

        public DualIdNode() {
        }
    }
}
