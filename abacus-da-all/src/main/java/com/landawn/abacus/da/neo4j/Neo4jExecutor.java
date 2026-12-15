/*
 * Copyright (C) 2016 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.neo4j;

import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;
import java.util.function.Function;

import org.neo4j.ogm.annotation.EndNode;
import org.neo4j.ogm.annotation.Relationship;
import org.neo4j.ogm.annotation.StartNode;
import org.neo4j.ogm.context.MappingContext;
import org.neo4j.ogm.cypher.BooleanOperator;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.cypher.function.FilterFunction;
import org.neo4j.ogm.cypher.query.Pagination;
import org.neo4j.ogm.cypher.query.SortOrder;
import org.neo4j.ogm.metadata.AnnotationInfo;
import org.neo4j.ogm.metadata.ClassInfo;
import org.neo4j.ogm.metadata.FieldInfo;
import org.neo4j.ogm.metadata.MetaData;
import org.neo4j.ogm.metadata.ObjectAnnotations;
import org.neo4j.ogm.model.Result;
import org.neo4j.ogm.session.Neo4jSession;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.transaction.AbstractTransaction;
import org.neo4j.ogm.transaction.Transaction;
import org.neo4j.ogm.transaction.TransactionManager;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;

/**
 * A thin executor that wraps the <a href="https://neo4j.com/docs/ogm-manual/current/">Neo4j OGM</a>
 * {@link Session} API, adding lightweight session pooling and {@link Stream}-based result handling
 * on top of it. Each public operation borrows a {@link Session} from an internal pool, delegates to
 * the equivalent method on the OGM session, and returns the cleared session to the pool before the
 * operation returns. The OGM query methods used by the {@code stream} overloads materialize their
 * results eagerly, so the returned {@link Stream} does not retain a session.
 *
 * <h2>Session and Transaction Semantics</h2>
 * <ul>
 *   <li><b>Pool:</b> Sessions are held in a bounded {@link LinkedBlockingQueue} (capacity 8192).
 *       Each operation polls the queue without blocking and opens a fresh OGM session via
 *       {@link SessionFactory#openSession()} (a cheap in-memory operation) when the queue is
 *       empty. A session keeps the factory configuration it was opened with (event listeners, load
 *       strategy, entity instantiator, transaction manager factory): an event listener registered on or
 *       deregistered from the {@link SessionFactory}, or one of those settings changed on it, after the
 *       executor has pooled sessions reaches only sessions opened later, while the pooled ones keep the
 *       old configuration. Configure the factory before the executor's first operation.</li>
 *   <li><b>Release:</b> Any transaction left open on the session is rolled back, then
 *       {@link Session#clear()} and {@code session.withBookmark(null)} are invoked and Neo4j-OGM's cache of graph IDs
 *       by primary-index value, which
 *       {@code clear()} keeps, is emptied before the session is offered back to the queue, so that no entity
 *       or causal-bookmark state carries over to the next operation (a session on which {@code clear()} or the bookmark reset
 *       fails, or whose cache cannot be emptied, is discarded instead of pooled). An
 *       operation therefore knows nothing of the state an entity was loaded with by an earlier operation; see
 *       {@link #save(Object)} for what a save of such an entity writes.
 *       If the queue is full the session is silently dropped
 *       (no {@code close()} call is made; the OGM {@link Session} has no {@code close} operation).
 *       A runtime failure while inspecting, rolling back, clearing, or resetting the bookmark of a returned session is logged
 *       and the session is discarded. A session is also discarded, without a further rollback attempt, when its
 *       leftover transaction stays attached in a terminal state ({@code CLOSED}, {@code ROLLEDBACK} or
 *       {@code COMMITTED}), or when a transaction that is not Neo4j-OGM's own
 *       {@link org.neo4j.ogm.transaction.AbstractTransaction} is still attached after 4096 rollback/close unwinds (an unwind
 *       counts toward that limit also when the session reports a different {@code AbstractTransaction} instance than in the
 *       previous unwind). The nested levels of one Neo4j-OGM transaction, opened by calling {@code beginTransaction()}
 *       repeatedly, are unwound completely, so that its root level is rolled back, unless there are more than
 *       2<sup>24</sup> (16,777,216): after that many unwinds of any transaction the session is discarded the same way (this stops
 *       a custom {@code TransactionManager} that re-extends the transaction it is closing, which would otherwise make the
 *       session return loop forever).
 *       The session return has try-with-resources semantics: once the
 *       database operation itself has thrown, nothing raised while returning its session &mdash; an
 *       {@link Error} included &mdash; can replace that exception; it is attached to the operation's
 *       exception as a suppressed exception instead. An {@code Error} raised by the session return
 *       propagates only when the operation completed normally.
 *       A session discarded because its leftover transaction could not be rolled back is still cleared
 *       (best effort), and for a {@link Neo4jSession} the stale transaction is detached from the
 *       session's transaction manager without committing it, so the discarded session is not kept
 *       reachable by the manager's thread-local state.
 *       Other session-level state mutated by callers of {@link #run(Consumer)}/{@link #call(Function)}
 *       — registered event listeners, load strategy, and for a {@link org.neo4j.ogm.session.Neo4jSession} its write
 *       protection ({@code addWriteProtection}/{@code setWriteProtectionStrategy}) — is <i>not</i> reset and would leak
 *       into subsequent borrowers; do not mutate such configuration on a pooled session.</li>
 *   <li><b>Transactions:</b> Each operation uses Neo4j-OGM's per-call transaction handling unless
 *       callers use {@link #run(Consumer)} or {@link #call(Function)} to open a multi-statement
 *       transaction explicitly via {@link Session#beginTransaction()}. Read/write routing is the OGM/driver's
 *       responsibility; the {@code readOnly} flag accepted by
 *       {@link #stream(String, Map, boolean)} is forwarded to the underlying driver as a routing
 *       hint.</li>
 *   <li><b>Threading:</b> All methods are blocking and synchronous. The executor itself is
 *       thread-safe (the session pool is concurrent), but individual {@link Session} instances
 *       borrowed from the pool are <i>not</i> safe for concurrent use across threads; do not share
 *       a session obtained via {@link #openSession()} between threads.</li>
 * </ul>
 *
 * <h2>Cypher Parameter Binding</h2>
 * <p>Cypher parameters are passed as a {@code Map<String, ?>} of named parameters. Use the
 * {@code $name} placeholder syntax in your Cypher (e.g. {@code MATCH (p:Person {name:$name})}).
 * Parameter values are forwarded verbatim to the OGM session, which converts them through the
 * standard OGM type system.</p>
 *
 * <h2>Result Streaming</h2>
 * <p>The {@link #stream(String, Map)}, {@link #stream(String, Map, boolean)}, and
 * {@link #stream(Class, String, Map)} overloads execute the Cypher immediately and fully fetch the
 * result rows. The borrowed session is cleared and returned to the pool before the method returns;
 * the returned {@link Stream} lazily iterates only the already-materialized rows. Because the session
 * is already released, these streams hold no resource — closing them is optional and merely
 * conventional.</p>
 *
 * <h2>Load Depth</h2>
 * <p>For a node-entity class the {@code load}/{@code loadAll} overloads accept any {@code depth}: {@code 0} loads the
 * node only, a positive value that many hops, and any negative value (e.g. {@code -1}) is unlimited. A relationship-entity
 * class is always loaded together with its start and end nodes and needs a positive {@code depth}: Neo4j-OGM rejects a
 * negative {@code depth} with an {@link IllegalArgumentException} and a {@code depth} of {@code 0} with an
 * {@link org.neo4j.ogm.exception.core.InvalidDepthException}, both before querying the database (the
 * {@code loadAll(Collection, ...)} overloads return a {@code null} or empty {@code objects} collection as it is, before either
 * check).
 * {@link #save(Object, int)} accepts any {@code depth} for both kinds of class.</p>
 *
 * <h2>Filter Arguments</h2>
 * <p>Neo4j-OGM resolves the {@link Filter}s it is given in place, against the class it loads or counts: it records
 * that class as a filter's owner type unless one is set, replaces the property name by the mapped name (an
 * {@code @Property} name, for example), and sets the converter and relationship details. It also re-indexes a single
 * {@code Filter} to {@code 0}, because it wraps it in a new {@link Filters} object. So that this never reaches the
 * caller's objects, the {@code loadAll} overloads that take a {@code Filter} or {@code Filters} and
 * {@link #count(Class, Iterable)} hand Neo4j-OGM copies: a single {@code Filter} as one copy, the filters of a
 * {@code Filters} object or any other iterable as copies in a new {@code Filters} object, each indexed by its position.
 * The caller's {@code Filter} and {@code Filters} objects are therefore neither resolved nor re-indexed: a filter can
 * be reused for another class, and a {@code Filters} object still sends each of its filters under a parameter of its
 * own after one of them was passed to a single-{@code Filter} overload. Each copy is resolved exactly as its original
 * would be, except for its operator: the {@link org.neo4j.ogm.cypher.BooleanOperator} of a standalone copy (a single
 * {@code Filter}) or of the leading copy (the first filter of a {@code Filters} object or iterable) is reset to
 * {@code NONE}, since nothing precedes it. A filter still carrying {@code OR} from an earlier {@code .or(...)} chain is
 * therefore accepted with {@code AND} semantics when it is used on its own or as the leading filter. Without the reset,
 * Neo4j-OGM would ignore the operator of a leading filter on a property of the class itself (no nested property name and
 * no nested path), of a leading filter with a nested path, and of a leading nested filter on a node entity whose filters
 * are all nested to the same entity, but it would reject a leftover {@code OR} with an
 * {@link UnsupportedOperationException} when nested filters (a nested property name or a nested path) are combined with
 * other filters (one with neither, or one nested to another entity), and for a relationship entity it would write a
 * leftover {@code AND} or {@code OR} of a leading filter with a nested property name and no nested path verbatim, as
 * invalid Cypher ({@code WHERE ( OR ...}); filters with a nested path are built into a separate node query, which ignores
 * the leading operator. For a relationship-entity class, an {@code AND} is also reset to {@code NONE} on the
 * first copy that filters on the start node and on the first copy that filters on the end node (filters with a nested
 * property name and no nested path, grouped as Neo4j-OGM groups them: the name is matched to a relationship field of the
 * class ignoring case, and the field's resolved direction decides the group &mdash; an {@code @EndNode} field is in the
 * end-node group, otherwise an {@code @StartNode} field or a field whose {@code @Relationship} direction is
 * {@code OUTGOING} is in the start-node group, and any other field is in the end-node group): Neo4j-OGM moves those filters
 * into a start-node and an end-node group and writes each
 * group's first operator verbatim, so an ordinary chain such as {@code [years > 1, AND owner.name = 'bob']} became the
 * invalid {@code WHERE ( AND n.name = ... ) AND r0.years > ...}. Every condition stays conjunctive (Neo4j-OGM itself joins
 * the end-node group to the start-node group with {@code AND}). An {@code OR} there is left as it is: Neo4j-OGM rejects it
 * with an {@link UnsupportedOperationException} when nested filters are combined with a filter without a nested path or
 * with filters nested to another label; otherwise it writes the {@code OR} verbatim, which for a relationship entity
 * whose start and end nodes share a label is invalid Cypher when it lands first in a group (for example
 * {@code [since > 1, AND to.name, OR from.name]} renders {@code WHERE ( OR n.name = ... AND m.name = ... )}). The caller's
 * filter keeps its operator, and an argument passed as it is (see below) is sent with its operator unchanged.</p>
 * <p><b>Known Neo4j-OGM limitation</b> (5.0.7 through 5.0.11, not corrected here): for a relationship-entity class, the
 * direction of the relationship in the generated {@code MATCH} follows the first filter with a nested property name or
 * nested path. When that filter has a nested property name and is in the end-node group described above (on the
 * {@code @EndNode} field or on any other field that does not resolve to {@code OUTGOING}), Neo4j-OGM writes
 * {@code MATCH (n)<-[r0:TYPE]-(m:End)} (the start node gets its label only when a start-node filter is also given:
 * {@code MATCH (n:Start)<-[r0:TYPE]-(m:End)}), the reverse of the stored {@code (start)-[:TYPE]->(end)}, so
 * {@code count} and {@code loadAll} find only relationships that run the other way (typically none). Put a start-node
 * filter before such end-node filters, or use a Cypher query when filtering on the end node by nested property names
 * only. A nested path that starts at the end node is matched in the right direction on its own (Neo4j-OGM binds the end
 * node to {@code n}: {@code ... WITH n MATCH (n)<-[r0:TYPE]-(m)}), but placed before start-node filters it gives a
 * reversed {@code MATCH} (followed by a start-node nested path) or a contradictory one (followed by a start-node nested
 * property name, {@code n} then carries both node labels); put the start-node filters first there too.</p>
 * <p>An argument is passed to Neo4j-OGM as it is, and so still modified in place, when one of its filters cannot be
 * copied faithfully: an instance of a {@code Filter} subclass, a filter whose nested path holds an instance of a
 * {@code Filter.NestedPathSegment} subclass, or a {@code null} element (Neo4j-OGM then throws a
 * {@code NullPointerException}). Every argument is passed as it is (with a warning logged once) if the Neo4j-OGM
 * {@code Filter} and {@code Filter.NestedPathSegment} classes on the classpath do not declare exactly the fields of
 * Neo4j-OGM 5.0.7 through 5.0.11, or if the filter's private comparison function, which a copy reads reflectively and shares, cannot
 * be accessed. A filter passed as it is keeps the resolution of the first class it is used with, and a {@code Filters}
 * object it belongs to can then send two of its filters under one parameter name, the last value winning.
 * For {@link #count(Class, Iterable)}, an iterable other than a {@link Collection} or {@link Filters} is first
 * materialized once, so falling back to the original filter objects also works with a single-use iterable.</p>
 *
 * <h2>Null Arguments</h2>
 * <p>A {@code null} argument that Neo4j-OGM can never accept is rejected up front with an
 * {@link IllegalArgumentException}, before a session is borrowed: the {@link SessionFactory} handed to
 * the constructor, the {@code action} callback of {@link #run(Consumer)} / {@link #call(Function)},
 * every {@code targetClass} (entity or query target class), the {@code id} of a {@code load} overload,
 * a single {@link Filter}, the saved/deleted {@code object}, the {@code filters} argument of
 * {@link #count(Class, Iterable)}, and the {@code cypher} and {@code parameters} of the query methods.
 * The remaining arguments are forwarded unvalidated to the OGM {@link Session}. With Neo4j-OGM 5.x a
 * {@code null} there is:</p>
 * <ul>
 *   <li>silently accepted, with the meaning documented on that parameter, for a {@code null}
 *       {@link Filters} (no filtering, so <i>every</i> entity of the type is loaded),
 *       {@link Pagination} (no paging), {@link SortOrder} of a class-based {@code loadAll} overload (no
 *       ordering), {@code objects} collection (returned as-is) or {@code possibleEntity} in
 *       {@link #getGraphId(Object)} ({@code null} is returned);</li>
 *   <li>not rejected by this executor for the {@code ids} collection or the {@link SortOrder} of an
 *       {@code ids}/{@code objects} overload, because OGM tolerates it on some paths (an unmapped
 *       {@code targetClass} returns an empty collection before either is read, and a {@code null} or empty
 *       {@code objects} collection is returned before {@code sortOrder} is read); otherwise OGM typically
 *       fails with a {@link NullPointerException}.</li>
 * </ul>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * // Initialize executor (the Bolt driver must also be present at runtime)
 * Configuration configuration = new Configuration.Builder()
 *         .uri("bolt://localhost")
 *         .credentials("neo4j", "password")
 *         .build();
 * SessionFactory sessionFactory = new SessionFactory(configuration, "com.example.model");
 * Neo4jExecutor executor = new Neo4jExecutor(sessionFactory);
 *
 * // Node operations
 * Person person = new Person("John Doe", 30);
 * executor.save(person);
 *
 * Person loaded = executor.load(Person.class, person.getId());
 * Collection<Person> people = executor.loadAll(Person.class);
 *
 * // Relationship operations
 * Company company = new Company("Tech Corp");
 * person.worksFor(company);
 * executor.save(person, 1);   // Save with depth 1 to include relationships
 *
 * // Cypher queries
 * Map<String, Object> params = Map.of("age", 25);
 * try (Stream<Person> adults = executor.stream(Person.class,
 *         "MATCH (p:Person) WHERE p.age > $age RETURN p", params)) {
 *     adults.forEach(System.out::println);
 * }
 *
 * // Filtering and pagination
 * Filter ageFilter = new Filter("age", ComparisonOperator.GREATER_THAN, 25);
 * Pagination pagination = new Pagination(0, 10);
 * Collection<Person> pagedResults = executor.loadAll(Person.class, ageFilter, pagination);
 * }</pre>
 *
 * <p><b>Naming convention:</b> this executor stays close to the Neo4j OGM vocabulary ({@code load}/{@code loadAll},
 * {@code save}, {@code delete}/{@code deleteAll}, {@code count}) so it reads
 * naturally to Neo4j-OGM users, rather than wholesale adopting the abacus "house" CRUD vocabulary
 * ({@code list}/{@code insert}/{@code update}/{@code delete}) used by the
 * {@code Condition}-based executors such as Cassandra and BigQuery. It does, however, apply a few
 * abacus conventions where they improve the API: the single-result reader is exposed as
 * {@code findOnly(Class, String, Map)}, which returns a {@link com.landawn.abacus.util.u.Optional}
 * instead of OGM's {@code queryForObject} raw {@code null}; the OGM {@code countEntitiesOfType(Class)} is exposed as a {@code count(Class)}
 * overload; and OGM's {@code resolveGraphIdFor(Object)} is surfaced as the more conventional
 * {@code getGraphId(Object)}.</p>
 *
 * @see org.neo4j.ogm.session.SessionFactory
 * @see org.neo4j.ogm.session.Session
 * @see <a href="https://neo4j.com/docs/ogm-manual/current/">Neo4j OGM Documentation</a>
 */
public final class Neo4jExecutor {

    private static final Logger logger = LoggerFactory.getLogger(Neo4jExecutor.class);

    /**
     * How many rollback/close unwinds the session return attempts on a leftover transaction that stays attached, counting
     * only unwinds of a transaction that is not Neo4j-OGM's {@link AbstractTransaction}, or of one that is a different instance
     * than in the previous unwind; the nesting levels of one {@code AbstractTransaction} are unwound up to
     * {@link #MAX_TX_UNWIND_PASSES}.
     */
    private static final int MAX_TX_UNWIND_DEPTH = 4096;

    /**
     * Absolute limit on the rollback/close unwinds (of any transaction, counted or not by {@link #MAX_TX_UNWIND_DEPTH}) the
     * session return attempts before it discards the session without a further rollback: 2<sup>24</sup> (16,777,216). Each
     * unwind of one Neo4j-OGM {@link AbstractTransaction} pops one nesting level (one per {@code beginTransaction()} call),
     * so a transaction nested fewer levels deep than this is always unwound completely and rolled back. The limit exists to
     * stop a custom {@code TransactionManager} that re-extends the transaction it is closing, which would otherwise keep the
     * session return looping forever; such a session is discarded after a few seconds of unwinding.
     */
    private static final int MAX_TX_UNWIND_PASSES = 1 << 24;

    private final LinkedBlockingQueue<Session> sessionPool = new LinkedBlockingQueue<>(8192);

    private final SessionFactory sessionFactory;

    /** {@link #MAX_TX_UNWIND_PASSES}, or a lower limit set by a test through the package-private constructor. */
    private final int maxTxUnwindPasses;

    /**
     * Constructs a {@code Neo4jExecutor} that borrows sessions from the supplied
     * {@link SessionFactory}.
     * <p>
     * The factory owns the connection to the Neo4j database and the OGM mapping configuration; this
     * executor only manages a bounded internal queue (capacity 8192) of {@link Session} instances
     * that are reused across calls. The session pool is populated lazily on first use; no sessions
     * are opened by this constructor.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Configuration configuration = new Configuration.Builder()
     *         .uri("bolt://localhost")
     *         .credentials("neo4j", "password")
     *         .build();
     * SessionFactory factory = new SessionFactory(configuration, "com.example.model");
     * Neo4jExecutor executor = new Neo4jExecutor(factory);   // ready to use; no session opened yet
     * assert executor.sessionFactory() == factory;           // factory is retained
     *
     * // A pre-built factory can be shared by many executors
     * Neo4jExecutor reader = new Neo4jExecutor(factory);
     *
     * // Passing null is rejected immediately
     * Neo4jExecutor bad = new Neo4jExecutor(null);           // throws IllegalArgumentException
     * }</pre>
     *
     * @param sessionFactory the Neo4j {@link SessionFactory} used to open new sessions on demand
     * @throws IllegalArgumentException if {@code sessionFactory} is {@code null}
     */
    public Neo4jExecutor(final SessionFactory sessionFactory) throws IllegalArgumentException {
        this(sessionFactory, MAX_TX_UNWIND_PASSES);
    }

    /**
     * Test hook: like {@link #Neo4jExecutor(SessionFactory)}, with a lower absolute unwind limit than
     * {@link #MAX_TX_UNWIND_PASSES}, so that a test can reach it quickly.
     *
     * @param sessionFactory the Neo4j {@link SessionFactory} used to open new sessions on demand
     * @param maxTxUnwindPasses the absolute limit on rollback/close unwinds of a leftover transaction (see {@link #MAX_TX_UNWIND_PASSES})
     * @throws IllegalArgumentException if {@code sessionFactory} is {@code null}
     */
    Neo4jExecutor(final SessionFactory sessionFactory, final int maxTxUnwindPasses) throws IllegalArgumentException {
        if (sessionFactory == null) {
            throw new IllegalArgumentException("sessionFactory cannot be null");
        }
        this.sessionFactory = sessionFactory;
        this.maxTxUnwindPasses = maxTxUnwindPasses;
    }

    /**
     * Returns the {@link SessionFactory} this executor was constructed with.
     * <p>
     * Use this to access OGM features not surfaced by the executor (for example, direct
     * configuration introspection or opening sessions that are not pooled by this executor).
     * Changing the factory's configuration (such as registering an event listener) after the executor's
     * first operation does not reach the sessions already pooled; see the class documentation.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Configuration configuration = new Configuration.Builder()
     *         .uri("bolt://localhost")
     *         .credentials("neo4j", "password")
     *         .build();
     * SessionFactory factory = new SessionFactory(configuration, "com.example.model");
     * Neo4jExecutor executor = new Neo4jExecutor(factory);
     *
     * SessionFactory same = executor.sessionFactory();   // returns the exact instance passed in
     * assert same == factory;                            // true
     *
     * // Open an unpooled session straight from the factory for OGM-only features
     * Session adHoc = executor.sessionFactory().openSession();   // never null
     * }</pre>
     *
     * @return the {@link SessionFactory} supplied at construction time; never {@code null}
     * @see org.neo4j.ogm.session.SessionFactory
     */
    public SessionFactory sessionFactory() {
        return sessionFactory;
    }

    /**
     * Opens a new {@link Session} directly via the underlying {@link SessionFactory}.
     * <p>
     * Sessions returned by this method are <i>not</i> placed into the executor's pool. The OGM
     * {@link Session} does not expose a {@code close()} method; {@link Session#clear()} releases the
     * session's mapping context (the accumulated identity map of loaded entities) when the session is kept,
     * except Neo4j-OGM's cache of graph IDs by primary-index value, so prefer short-lived sessions.
     * Close every transaction begun on the session: a transaction left open stays registered with the
     * session's transaction manager for the current thread and keeps the session, mapping context included,
     * reachable for the thread's lifetime. Prefer {@link #run(Consumer)} or
     * {@link #call(Function)}, which acquire a pooled session, roll back a transaction left open on it,
     * clear it on the way back to the pool, and propagate the result automatically.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Open a session for manual management
     * Session session = executor.openSession();
     * try {
     *     Person person = session.load(Person.class, 123L);
     *     if (person != null) {
     *         person.setName("Updated Name");
     *         session.save(person);
     *     }
     * } finally {
     *     // Release the session's mapping context (no close() to call)
     *     session.clear();
     * }
     *
     * // Prefer using run() or call() for automatic session management
     * executor.run(s -> {
     *     Person person = s.load(Person.class, 123L);
     *     if (person != null) {
     *         person.setName("Updated Name");
     *         s.save(person);
     *     }
     * });
     * }</pre>
     *
     * @return a fresh, unpooled OGM {@link Session}
     * @see org.neo4j.ogm.session.Session
     * @see #run(Consumer)
     * @see #call(Function)
     */
    public Session openSession() {
        return sessionFactory.openSession();
    }

    /**
     * Borrows a pooled {@link Session}, hands it to {@code action}, and returns it to the pool when
     * {@code action} completes (whether normally or exceptionally).
     * <p>
     * Use this for multi-statement work that needs to share a single session (for example, when
     * opening an explicit transaction via {@link Session#beginTransaction()} so that several saves
     * commit atomically). For operations that return a value, use {@link #call(Function)} instead.
     * <p>
     * Do all such work through the supplied session: another method of this executor called from inside
     * {@code action} borrows a different pooled session, so it runs in a transaction of its own, which is not
     * rolled back with {@code action}'s transaction, does not see its uncommitted changes, and can block on locks
     * that transaction holds (it can only be finished later on the same thread, so it cannot release them while the call
     * waits). The server sees no lock cycle
     * (the blocked caller is the holder's own thread), so its deadlock detection does not end the wait: it lasts until a
     * configured lock-acquisition or transaction timeout ends it, and indefinitely when none is configured (Neo4j's default).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Execute operations without return value
     * executor.run(session -> {
     *     Person person = session.load(Person.class, 123L);
     *     if (person != null) {
     *         person.setName("John Doe");
     *         session.save(person);
     *     }
     * });
     *
     * // Multi-statement transaction
     * Person personA = new Person("Alice", 30);
     * Person personB = new Person("Bob", 32);
     * executor.run(session -> {
     *     try (org.neo4j.ogm.transaction.Transaction tx = session.beginTransaction()) {
     *         session.save(personA);
     *         session.save(personB);
     *         tx.commit();
     *     }
     * });
     * }</pre>
     *
     * @param action the callback invoked with the pooled session; must not be {@code null}
     * @throws IllegalArgumentException if {@code action} is {@code null}
     * @throws RuntimeException if {@code action} throws while using the borrowed session
     * @see #call(Function)
     */
    @Beta
    public void run(final Consumer<? super Session> action) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(action, cs.action);

        runWithSession(action);
    }

    /**
     * Borrows a pooled {@link Session}, applies {@code action} to it, returns the result, and
     * releases the session back to the pool when {@code action} completes (whether normally or
     * exceptionally).
     * <p>
     * <b>Important:</b> {@code action} must not return or otherwise retain the {@link Session}
     * itself because it is cleared (see {@link Session#clear()}) and returned to the pool when this
     * method completes. Entity objects may be returned, but they are detached from that cleared
     * session and subsequent persistence work must use another executor operation or session.
     * Inside {@code action}, use the supplied session rather than this executor's other methods, which borrow a
     * different session and so run outside its transaction (see {@link #run(Consumer)}).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Execute and return a result
     * Person person = executor.call(session -> session.load(Person.class, 123L));
     *
     * // Load and transform data inside the callback so nothing escapes the session
     * List<String> names = executor.call(session ->
     *     session.loadAll(Person.class).stream()
     *         .map(Person::getName)
     *         .toList());
     * }</pre>
     *
     * @param <T> the type returned by {@code action}
     * @param action the function invoked with the pooled session; must not be {@code null}
     * @return the value produced by {@code action}
     * @throws IllegalArgumentException if {@code action} is {@code null}
     * @throws RuntimeException if {@code action} throws while using the borrowed session
     * @see #run(Consumer)
     */
    @Beta
    public <T> T call(final Function<? super Session, ? extends T> action) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(action, cs.action);

        return withSession(action);
    }

    /**
     * Loads a single mapped entity by its OGM identifier using the default load depth.
     * <p>
     * Delegates to {@link Session#load(Class, java.io.Serializable)}. The session's default load
     * depth is&nbsp;1, so immediate relationships are typically also loaded; use
     * {@link #load(Class, Serializable, int)} to control the depth explicitly.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Person person = executor.load(Person.class, 123L);
     * if (person != null) {
     *     System.out.println("Person: " + person.getName());
     * }
     * }</pre>
     *
     * @param <T> the entity type mapped by OGM
     * @param targetClass the OGM-mapped class to load
     * @param id the configured primary-index value, or a native graph ID for an entity class
     *           without a primary index
     * @return the loaded entity, or {@code null} if no entity with that ID exists
     * @throws IllegalArgumentException if {@code targetClass} or {@code id} is {@code null}; also thrown by Neo4j-OGM if
     *         {@code targetClass} is not a managed entity class, or if the type of {@code id} does not match the class's
     *         primary index (or is not a {@code Long} native graph ID for a class without a primary index)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #load(Class, Serializable, int)
     * @see #loadAll(Class, Collection)
     */
    public <T> T load(final Class<T> targetClass, final Serializable id) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(id, cs.id);

        return withSession(session -> session.load(targetClass, id));
    }

    /**
     * Loads a single mapped entity by its OGM identifier, populating related entities to the given
     * depth.
     * <p>
     * Delegates to {@link Session#load(Class, java.io.Serializable, int)}. {@code depth == 0}
     * loads only the node's scalar properties; {@code depth == 1} loads it together with
     * immediate relationships; larger depths recurse further; {@code -1} loads the entire connected
     * sub-graph reachable from this node and should be used with care on large graphs.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Person personOnly = executor.load(Person.class, 123L, 0);   // properties only
     * Person withCompany = executor.load(Person.class, 123L, 1);  // immediate relationships
     * Person fullGraph = executor.load(Person.class, 123L, -1);   // full reachable sub-graph
     * }</pre>
     *
     * @param <T> the entity type mapped by OGM
     * @param targetClass the OGM-mapped class to load
     * @param id the configured primary-index value, or a native graph ID for an entity class
     *           without a primary index
     * @param depth the depth of relationships to traverse: for a node-entity class {@code 0} for the node only, a positive
     *              integer for that many hops, or any negative value (e.g. {@code -1}) for unlimited; a relationship-entity class,
     *              which is always loaded with its start and end nodes, needs a positive value (see "Load Depth" in the class
     *              documentation)
     * @return the loaded entity, or {@code null} if no entity with that ID exists
     * @throws IllegalArgumentException if {@code targetClass} or {@code id} is {@code null}; also thrown by Neo4j-OGM if
     *         {@code targetClass} is not a managed entity class, if the type of {@code id} does not match the class's
     *         primary index (or is not a {@code Long} native graph ID for a class without a primary index), or if
     *         {@code depth} is negative for a relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #load(Class, Serializable)
     * @see #loadAll(Class, Collection, int)
     */
    public <T> T load(final Class<T> targetClass, final Serializable id, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(id, cs.id);

        return withSession(session -> session.load(targetClass, id, depth));
    }

    /**
     * Loads multiple mapped entities from Neo4j by their identifiers.
     * <p>
     * This method efficiently retrieves multiple entities in a single database operation.
     * Uses the OGM default load depth of 1, so immediate relationships are loaded along with entity
     * properties; use {@link #loadAll(Class, Collection, int)} with depth 0 to load a node entity's properties only.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> people = executor.loadAll(Person.class, Arrays.asList(1L, 2L, 3L));
     * // returns the matching Person nodes; IDs with no node are simply absent from the result
     *
     * for (Person p : executor.loadAll(Person.class, List.of(42L))) {
     *     System.out.println(p.getName());   // single-ID convenience
     * }
     *
     * // Empty id collection -> empty result
     * Collection<Person> none = executor.loadAll(Person.class, Collections.emptyList()); // returns empty collection
     *
     * // An unregistered/unmapped type yields an (immutable) empty collection rather than throwing
     * Collection<Object> unmapped = executor.loadAll(Object.class, List.of(1L));          // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class
     * @param ids primary-index values, or native graph IDs for a class without a primary index, each of the ID field's
     *            Java type: an ID of another type (such as an {@code Integer} for a {@code Long} ID) never matches, so its
     *            entity is silently missing from the result ({@link #load(Class, Serializable)} rejects such an ID instead)
     * @return collection of loaded entities, or an empty collection if no entities are found
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, int)
     * @see #load(Class, Serializable)
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids));
    }

    /**
     * Loads multiple mapped entities from Neo4j by their identifiers with a specified relationship
     * depth.
     * <p>
     * This method efficiently retrieves multiple entities and their relationships in a single
     * database operation. The depth parameter controls how deeply connected nodes are loaded.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Long> ids = Arrays.asList(1L, 2L);
     * Collection<Person> flat = executor.loadAll(Person.class, ids, 0);     // properties only, no relationships
     * Collection<Person> withRels = executor.loadAll(Person.class, ids, 1); // each node plus immediate relationships
     *
     * // depth -1 pulls the entire reachable sub-graph for each node (use with care on large graphs)
     * Collection<Person> deep = executor.loadAll(Person.class, ids, -1);
     *
     * // No matches -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, Collections.emptyList(), 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class
     * @param ids primary-index values, or native graph IDs for a class without a primary index, each of the ID field's
     *            Java type: an ID of another type (such as an {@code Integer} for a {@code Long} ID) never matches, so its
     *            entity is silently missing from the result ({@link #load(Class, Serializable)} rejects such an ID instead)
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of loaded entities with relationships, may be empty if no entities are found
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection)
     * @see #load(Class, Serializable, int)
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, depth));
    }

    /**
     * Loads multiple mapped entities from Neo4j by their identifiers with a specified sort order.
     * <p>
     * This method retrieves multiple entities and applies the specified sorting to the results.
     * The OGM default load depth of 1 applies: immediate relationships are loaded along with entity properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Long> ids = Arrays.asList(1L, 2L, 3L);
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sorted = executor.loadAll(Person.class, ids, byName); // ordered by name ascending
     *
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Collection<Person> oldestFirst = executor.loadAll(Person.class, ids, byAgeDesc);
     *
     * // An empty SortOrder returns the matches in the iteration order of ids
     * Collection<Person> inIdsOrder = executor.loadAll(Person.class, ids, new SortOrder());
     *
     * // No matching ids -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, Collections.emptyList(), byName); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class
     * @param ids primary-index values, or native graph IDs for a class without a primary index, each of the ID field's
     *            Java type: an ID of another type (such as an {@code Integer} for a {@code Long} ID) never matches, so its
     *            entity is silently missing from the result ({@link #load(Class, Serializable)} rejects such an ID instead)
     * @param sortOrder the sort order specification for results; must not be {@code null}
     * @return collection of loaded entities sorted as specified, may be empty if no entities are found
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, SortOrder, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final SortOrder sortOrder)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, sortOrder));
    }

    /**
     * Loads multiple mapped entities from Neo4j by their identifiers with a specified sort order
     * and relationship depth.
     * <p>
     * This method retrieves multiple entities and their relationships, applying the specified sorting
     * to the results. The depth parameter controls how deeply connected nodes are loaded.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Long> ids = Arrays.asList(1L, 2L);
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sorted = executor.loadAll(Person.class, ids, byName, 1); // sorted, with immediate relationships
     *
     * // Sorted nodes, properties only
     * Collection<Person> flat = executor.loadAll(Person.class, ids, byName, 0);
     *
     * // No matches -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, Collections.emptyList(), byName, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class
     * @param ids primary-index values, or native graph IDs for a class without a primary index, each of the ID field's
     *            Java type: an ID of another type (such as an {@code Integer} for a {@code Long} ID) never matches, so its
     *            entity is silently missing from the result ({@link #load(Class, Serializable)} rejects such an ID instead)
     * @param sortOrder the sort order specification for results; must not be {@code null}
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of loaded entities with relationships, sorted as specified
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, SortOrder)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final SortOrder sortOrder, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, sortOrder, depth));
    }

    /**
     * Loads multiple mapped entities from Neo4j by their identifiers with pagination.
     * <p>
     * This method retrieves a subset of entities based on pagination settings, allowing
     * efficient handling of large result sets. The OGM default load depth of 1 applies (immediate relationships are loaded too).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Long> ids = Arrays.asList(1L, 2L, 3L, 4L, 5L);
     * Pagination firstPage = new Pagination(0, 2);                               // page index 0, size 2
     * Collection<Person> page0 = executor.loadAll(Person.class, ids, firstPage); // at most 2 nodes
     *
     * Pagination secondPage = new Pagination(1, 2);    // page index 1, size 2
     * Collection<Person> page1 = executor.loadAll(Person.class, ids, secondPage);
     *
     * // A page beyond the available data -> empty collection
     * Pagination farPage = new Pagination(99, 2);
     * Collection<Person> none = executor.loadAll(Person.class, ids, farPage);     // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class
     * @param ids primary-index values, or native graph IDs for a class without a primary index, each of the ID field's
     *            Java type: an ID of another type (such as an {@code Integer} for a {@code Long} ID) never matches, so its
     *            entity is silently missing from the result ({@link #load(Class, Serializable)} rejects such an ID instead)
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return collection of loaded entities for the specified page, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, pagination));
    }

    /**
     * Loads multiple mapped entities from Neo4j by their identifiers with pagination and
     * relationship depth.
     * <p>
     * This method retrieves a subset of entities and their relationships based on pagination settings,
     * allowing efficient handling of large result sets with related data.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Long> ids = Arrays.asList(1L, 2L, 3L, 4L);
     * Pagination page = new Pagination(0, 2);
     * Collection<Person> withRels = executor.loadAll(Person.class, ids, page, 1); // <=2 nodes, each with relationships
     *
     * // Same page, properties only
     * Collection<Person> flat = executor.loadAll(Person.class, ids, page, 0);
     *
     * // No matching ids -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, Collections.emptyList(), page, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class
     * @param ids primary-index values, or native graph IDs for a class without a primary index, each of the ID field's
     *            Java type: an ID of another type (such as an {@code Integer} for a {@code Long} ID) never matches, so its
     *            entity is silently missing from the result ({@link #load(Class, Serializable)} rejects such an ID instead)
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of loaded entities with relationships for the specified page
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, Pagination)
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, pagination, depth));
    }

    /**
     * Loads multiple mapped entities from Neo4j by their identifiers with sort order and
     * pagination.
     * <p>
     * This method retrieves a subset of sorted entities based on pagination settings.
     * The combination of sorting and pagination provides efficient navigation through
     * large, ordered result sets.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Long> ids = Arrays.asList(1L, 2L, 3L, 4L, 5L);
     * SortOrder byName = new SortOrder().add("name");
     * Pagination firstPage = new Pagination(0, 2);
     * Collection<Person> page0 = executor.loadAll(Person.class, ids, byName, firstPage); // first 2 by name
     *
     * Collection<Person> page1 = executor.loadAll(Person.class, ids, byName, new Pagination(1, 2)); // next 2 by name
     *
     * // Page past the end -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, ids, byName, new Pagination(99, 2)); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class
     * @param ids primary-index values, or native graph IDs for a class without a primary index, each of the ID field's
     *            Java type: an ID of another type (such as an {@code Integer} for a {@code Long} ID) never matches, so its
     *            entity is silently missing from the result ({@link #load(Class, Serializable)} rejects such an ID instead)
     * @param sortOrder the sort order specification for results; must not be {@code null}
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return collection of loaded, sorted entities for the specified page
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final SortOrder sortOrder,
            final Pagination pagination) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, sortOrder, pagination));
    }

    /**
     * Loads multiple mapped entities from Neo4j by their identifiers with sort order, pagination,
     * and relationship depth.
     * <p>
     * This is the most comprehensive loadAll method, providing full control over sorting,
     * pagination, and relationship loading. Ideal for building complex data views with
     * navigation and detailed relationship information.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Long> ids = Arrays.asList(1L, 2L, 3L, 4L);
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Pagination page = new Pagination(0, 2);
     * Collection<Person> top2 = executor.loadAll(Person.class, ids, byAgeDesc, page, 1); // 2 oldest, with relationships
     *
     * // Properties only, sorted and paged
     * Collection<Person> flat = executor.loadAll(Person.class, ids, byAgeDesc, page, 0);
     *
     * // No matches -> empty collection
     * Collection<Person> none =
     *     executor.loadAll(Person.class, Collections.emptyList(), byAgeDesc, page, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class
     * @param ids primary-index values, or native graph IDs for a class without a primary index, each of the ID field's
     *            Java type: an ID of another type (such as an {@code Integer} for a {@code Long} ID) never matches, so its
     *            entity is silently missing from the result ({@link #load(Class, Serializable)} rejects such an ID instead)
     * @param sortOrder the sort order specification for results; must not be {@code null}
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of loaded, sorted entities with relationships for the specified page
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final SortOrder sortOrder,
            final Pagination pagination, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, sortOrder, pagination, depth));
    }

    /**
     * Reloads a collection of existing entities from Neo4j.
     * <p>
     * This method extracts the identifiers from the provided entities and returns entities loaded
     * in the borrowed session; it does not mutate the supplied instances or collection. The
     * entities must already have identifiers: an entity whose primary-index value (or native graph ID,
     * for a class without a primary index) is {@code null} is skipped and is absent from the result.
     * The OGM default load depth of 1 applies.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> stale = executor.loadAll(Person.class, Arrays.asList(1L, 2L));
     * Collection<Person> fresh = executor.loadAll(stale);   // newly loaded results; stale is unchanged
     *
     * // A null collection is passed straight through and returned as-is
     * Collection<Person> nil = executor.loadAll((Collection<Person>) null); // returns null
     *
     * // An empty collection is returned unchanged (the same empty instance, no DB round-trip)
     * Collection<Person> empty = executor.loadAll(Collections.<Person> emptyList()); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param objects collection of mapped entities to reload; may be {@code null} or empty, in which
     *                case it is returned unchanged without a database round-trip
     * @return collection of reloaded entities with current database state
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, int)
     */
    public <T> Collection<T> loadAll(final Collection<T> objects) throws RuntimeException {
        return withSession(session -> session.loadAll(objects));
    }

    /**
     * Reloads a collection of existing entities from Neo4j with specified relationship depth.
     * <p>
     * This method reloads the provided entities from the database by identifier and loads their
     * relationships up to the specified depth. As with {@link #loadAll(Collection)}, the result holds
     * newly loaded instances; the supplied instances are not modified.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> people = executor.loadAll(Person.class, Arrays.asList(1L, 2L));
     * Collection<Person> withRels = executor.loadAll(people, 1);  // refreshed, with immediate relationships
     * Collection<Person> deep = executor.loadAll(people, -1);     // refreshed, whole reachable sub-graph
     *
     * // null in, null out
     * Collection<Person> nil = executor.loadAll((Collection<Person>) null, 1); // returns null
     *
     * // Empty in, same empty collection out
     * Collection<Person> empty = executor.loadAll(Collections.<Person> emptyList(), 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param objects collection of mapped entities to reload; may be {@code null} or empty, in which
     *                case it is returned unchanged without a database round-trip
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of reloaded entities with relationships and current database state
     * @throws IllegalArgumentException thrown by Neo4j-OGM if {@code depth} is negative and {@code objects} is a non-empty collection of
     *         relationship entities
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} and
     *         {@code objects} is a non-empty collection of relationship entities
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection)
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final int depth) throws RuntimeException {
        return withSession(session -> session.loadAll(objects, depth));
    }

    /**
     * Reloads a collection of existing entities from Neo4j with specified sort order.
     * <p>
     * This method reloads the provided entities from the database by identifier and returns the
     * newly loaded instances sorted according to the specified order; the supplied instances are
     * not modified.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> people = executor.loadAll(Person.class, Arrays.asList(1L, 2L, 3L));
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sorted = executor.loadAll(people, byName);   // refreshed and ordered by name
     *
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Collection<Person> oldestFirst = executor.loadAll(people, byAgeDesc);
     *
     * // null in, null out
     * Collection<Person> nil = executor.loadAll((Collection<Person>) null, byName); // returns null
     *
     * // Empty in, same empty collection out
     * Collection<Person> empty = executor.loadAll(Collections.<Person> emptyList(), byName); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param objects collection of mapped entities to reload; may be {@code null} or empty, in which
     *                case it is returned unchanged without a database round-trip
     * @param sortOrder the sort order specification for results; must not be {@code null}
     * @return collection of reloaded, sorted entities with current database state
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, SortOrder, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final SortOrder sortOrder) throws RuntimeException {
        return withSession(session -> session.loadAll(objects, sortOrder));
    }

    /**
     * Reloads a collection of existing entities from Neo4j with sort order and relationship depth.
     * <p>
     * This method reloads the provided entities by identifier, loads their relationships to the
     * specified depth, and returns the newly loaded instances sorted according to the specified
     * order; the supplied instances are not modified.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> people = executor.loadAll(Person.class, Arrays.asList(1L, 2L));
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sortedWithRels = executor.loadAll(people, byName, 1); // ordered, with relationships
     * Collection<Person> sortedFlat = executor.loadAll(people, byName, 0);     // ordered, properties only
     *
     * // null in, null out
     * Collection<Person> nil = executor.loadAll((Collection<Person>) null, byName, 1); // returns null
     *
     * // Empty in, same empty collection out
     * Collection<Person> empty = executor.loadAll(Collections.<Person> emptyList(), byName, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param objects collection of mapped entities to reload; may be {@code null} or empty, in which
     *                case it is returned unchanged without a database round-trip
     * @param sortOrder the sort order specification for results; must not be {@code null}
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of reloaded, sorted entities with relationships
     * @throws IllegalArgumentException thrown by Neo4j-OGM if {@code depth} is negative and {@code objects} is a non-empty collection of
     *         relationship entities
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} and
     *         {@code objects} is a non-empty collection of relationship entities
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, SortOrder)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final SortOrder sortOrder, final int depth) throws RuntimeException {
        return withSession(session -> session.loadAll(objects, sortOrder, depth));
    }

    /**
     * Reloads a collection of existing entities from Neo4j with pagination.
     * <p>
     * This method reloads the provided entities by identifier and returns a paginated subset of
     * the newly loaded instances; the supplied instances are not modified.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> people = executor.loadAll(Person.class, Arrays.asList(1L, 2L, 3L, 4L));
     * Pagination page = new Pagination(0, 2);
     * Collection<Person> firstTwo = executor.loadAll(people, page);   // at most 2 refreshed entities
     *
     * Collection<Person> nextTwo = executor.loadAll(people, new Pagination(1, 2));
     *
     * // null in, null out
     * Collection<Person> nil = executor.loadAll((Collection<Person>) null, page); // returns null
     *
     * // Empty in, same empty collection out
     * Collection<Person> empty = executor.loadAll(Collections.<Person> emptyList(), page); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param objects collection of mapped entities to reload; may be {@code null} or empty, in which
     *                case it is returned unchanged without a database round-trip
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of reloaded entities with current database state
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final Pagination pagination) throws RuntimeException {
        return withSession(session -> session.loadAll(objects, pagination));
    }

    /**
     * Reloads a collection of existing entities from Neo4j with pagination and relationship depth.
     * <p>
     * This method reloads the provided entities by identifier together with their relationships
     * and returns a paginated subset of the newly loaded instances; the supplied instances are not
     * modified.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> people = executor.loadAll(Person.class, Arrays.asList(1L, 2L, 3L, 4L));
     * Pagination page = new Pagination(0, 2);
     * Collection<Person> withRels = executor.loadAll(people, page, 1); // <=2 refreshed entities, with relationships
     * Collection<Person> flat = executor.loadAll(people, page, 0);     // <=2 refreshed entities, properties only
     *
     * // null in, null out
     * Collection<Person> nil = executor.loadAll((Collection<Person>) null, page, 1); // returns null
     *
     * // Empty in, same empty collection out
     * Collection<Person> empty = executor.loadAll(Collections.<Person> emptyList(), page, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param objects collection of mapped entities to reload; may be {@code null} or empty, in which
     *                case it is returned unchanged without a database round-trip
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of reloaded entities with relationships
     * @throws IllegalArgumentException thrown by Neo4j-OGM if {@code depth} is negative and {@code objects} is a non-empty collection of
     *         relationship entities
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} and
     *         {@code objects} is a non-empty collection of relationship entities
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, Pagination)
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final Pagination pagination, final int depth) throws RuntimeException {
        return withSession(session -> session.loadAll(objects, pagination, depth));
    }

    /**
     * Reloads a collection of existing entities from Neo4j with sort order and pagination.
     * <p>
     * This method reloads the provided entities by identifier, sorts the newly loaded instances
     * according to the specified order, and returns a paginated subset; the supplied instances are
     * not modified.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> people = executor.loadAll(Person.class, Arrays.asList(1L, 2L, 3L, 4L));
     * SortOrder byName = new SortOrder().add("name");
     * Pagination page = new Pagination(0, 2);
     * Collection<Person> firstTwoByName = executor.loadAll(people, byName, page); // first 2 refreshed, by name
     *
     * Collection<Person> nextTwoByName = executor.loadAll(people, byName, new Pagination(1, 2));
     *
     * // null in, null out
     * Collection<Person> nil = executor.loadAll((Collection<Person>) null, byName, page); // returns null
     *
     * // Empty in, same empty collection out
     * Collection<Person> empty = executor.loadAll(Collections.<Person> emptyList(), byName, page); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param objects collection of mapped entities to reload; may be {@code null} or empty, in which
     *                case it is returned unchanged without a database round-trip
     * @param sortOrder the sort order specification for results; must not be {@code null}
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of reloaded, sorted entities
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final SortOrder sortOrder, final Pagination pagination) throws RuntimeException {
        return withSession(session -> session.loadAll(objects, sortOrder, pagination));
    }

    /**
     * Reloads a collection of existing entities from Neo4j with sort order, pagination, and relationship depth.
     * <p>
     * This is the most comprehensive reload method for existing entities, providing full control
     * over sorting, pagination, and relationship loading. Perfect for building complex data views
     * that require refreshed entity data with complete relationship information.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> people = executor.loadAll(Person.class, Arrays.asList(1L, 2L, 3L, 4L));
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Pagination page = new Pagination(0, 2);
     * Collection<Person> top2WithRels = executor.loadAll(people, byAgeDesc, page, 1); // 2 oldest, with relationships
     * Collection<Person> top2Flat = executor.loadAll(people, byAgeDesc, page, 0);     // 2 oldest, properties only
     *
     * // null in, null out
     * Collection<Person> nil = executor.loadAll((Collection<Person>) null, byAgeDesc, page, 1); // returns null
     *
     * // Empty in, same empty collection out
     * Collection<Person> empty =
     *     executor.loadAll(Collections.<Person> emptyList(), byAgeDesc, page, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param objects collection of mapped entities to reload; may be {@code null} or empty, in which
     *                case it is returned unchanged without a database round-trip
     * @param sortOrder the sort order specification for results; must not be {@code null}
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of reloaded, sorted entities with relationships
     * @throws IllegalArgumentException thrown by Neo4j-OGM if {@code depth} is negative and {@code objects} is a non-empty collection of
     *         relationship entities
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} and
     *         {@code objects} is a non-empty collection of relationship entities
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final SortOrder sortOrder, final Pagination pagination, final int depth)
            throws RuntimeException {
        return withSession(session -> session.loadAll(objects, sortOrder, pagination, depth));
    }

    /**
     * Loads all entities of the specified type from Neo4j.
     * <p>
     * This method retrieves all entities of the given type from the database.
     * The OGM default load depth of 1 applies: immediate relationships are loaded along with entity properties.
     * Use with caution on large datasets as it loads all matching entities.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> everyone = executor.loadAll(Person.class);
     * System.out.println("Total persons: " + everyone.size());
     *
     * for (Person p : executor.loadAll(Person.class)) {
     *     System.out.println(p.getName());
     * }
     *
     * // A type with no stored nodes -> empty collection
     * Collection<Company> noneYet = executor.loadAll(Company.class); // returns empty collection when none exist
     *
     * // An unregistered/unmapped type returns an (immutable) empty collection rather than throwing
     * Collection<Object> unmapped = executor.loadAll(Object.class);  // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @return collection of all entities of the specified type, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, int)
     * @see #loadAll(Class, Pagination)
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass));
    }

    /**
     * Loads all entities of the specified type from Neo4j with relationship depth.
     * <p>
     * This method retrieves all entities of the given type and their relationships
     * up to the specified depth. Use with caution on large datasets as it loads
     * all matching entities and their relationships.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<Person> flat = executor.loadAll(Person.class, 0);     // every Person, properties only
     * Collection<Person> withRels = executor.loadAll(Person.class, 1); // every Person plus immediate relationships
     * Collection<Person> deep = executor.loadAll(Person.class, -1);    // entire reachable graph (use with care)
     *
     * // Unmapped type -> empty collection (no exception)
     * Collection<Object> unmapped = executor.loadAll(Object.class, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of all entities of the specified type with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class)
     * @see #loadAll(Class, Pagination, int)
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, depth));
    }

    /**
     * Loads all entities of the specified type from Neo4j with sort order.
     * <p>
     * This method retrieves all entities of the given type and sorts them according
     * to the specified order. The OGM default load depth of 1 applies (immediate relationships are loaded too). Use with caution
     * on large datasets as it loads and sorts all matching entities.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> byNameAsc = executor.loadAll(Person.class, byName); // all Persons, name ascending
     *
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Collection<Person> oldestFirst = executor.loadAll(Person.class, byAgeDesc);
     *
     * // Unmapped type -> empty collection (no exception)
     * Collection<Object> unmapped = executor.loadAll(Object.class, byName); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @return collection of all sorted entities of the specified type, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, SortOrder, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final SortOrder sortOrder) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, sortOrder));
    }

    /**
     * Loads all entities of the specified type from Neo4j with sort order and relationship depth.
     * <p>
     * This method retrieves all entities of the given type, loads their relationships to
     * the specified depth, and sorts the results. Use with caution on large datasets
     * as it loads all matching entities with their relationships.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sortedWithRels = executor.loadAll(Person.class, byName, 1); // all Persons, sorted, with relationships
     * Collection<Person> sortedFlat = executor.loadAll(Person.class, byName, 0);     // all Persons, sorted, properties only
     *
     * // Unmapped type -> empty collection (no exception)
     * Collection<Object> unmapped = executor.loadAll(Object.class, byName, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of all sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, SortOrder)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final SortOrder sortOrder, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, sortOrder, depth));
    }

    /**
     * Loads a paginated subset of entities of the specified type from Neo4j.
     * <p>
     * This method retrieves a specific page of entities of the given type, allowing
     * efficient navigation through large datasets. The OGM default load depth of 1 applies (immediate relationships are loaded too).
     * Recommended approach for handling large entity collections.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Pagination firstPage = new Pagination(0, 20);                         // page index 0, size 20
     * Collection<Person> page0 = executor.loadAll(Person.class, firstPage); // up to 20 Persons
     *
     * Pagination secondPage = new Pagination(1, 20);
     * Collection<Person> page1 = executor.loadAll(Person.class, secondPage);
     *
     * // A page beyond the stored data -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, new Pagination(9999, 20)); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of entities of the specified type, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Pagination pagination) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, pagination));
    }

    /**
     * Loads a paginated subset of entities of the specified type from Neo4j with relationship depth.
     * <p>
     * This method retrieves a specific page of entities and their relationships, providing
     * efficient navigation through large datasets with related data. Combines pagination
     * with relationship loading for optimal memory usage.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Pagination page = new Pagination(0, 20);
     * Collection<Person> withRels = executor.loadAll(Person.class, page, 1); // up to 20 Persons, with relationships
     * Collection<Person> flat = executor.loadAll(Person.class, page, 0);     // up to 20 Persons, properties only
     *
     * // A page beyond the stored data -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, new Pagination(9999, 20), 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Pagination)
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, pagination, depth));
    }

    /**
     * Loads a paginated, sorted subset of entities of the specified type from Neo4j.
     * <p>
     * This method retrieves a specific page of entities, sorted according to the specified
     * order. Ideal for building paginated, sorted views of large entity collections.
     * The OGM default load depth of 1 applies (immediate relationships are loaded too).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * SortOrder byName = new SortOrder().add("name");
     * Pagination firstPage = new Pagination(0, 20);
     * Collection<Person> page0 = executor.loadAll(Person.class, byName, firstPage); // first 20 by name
     *
     * Collection<Person> page1 = executor.loadAll(Person.class, byName, new Pagination(1, 20)); // next 20 by name
     *
     * // A page beyond the stored data -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, byName, new Pagination(9999, 20)); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of sorted entities of the specified type, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final SortOrder sortOrder, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, sortOrder, pagination));
    }

    /**
     * Loads a paginated, sorted subset of entities of the specified type from Neo4j with relationship depth.
     * <p>
     * This is the most comprehensive loadAll method for class-based loading, providing full control
     * over sorting, pagination, and relationship loading. Perfect for building complex, navigable
     * data views with complete relationship information.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Pagination page = new Pagination(0, 20);
     * Collection<Person> oldest20WithRels = executor.loadAll(Person.class, byAgeDesc, page, 1); // 20 oldest, with relationships
     * Collection<Person> oldest20Flat = executor.loadAll(Person.class, byAgeDesc, page, 0);     // 20 oldest, properties only
     *
     * // A page beyond the stored data -> empty collection
     * Collection<Person> none =
     *     executor.loadAll(Person.class, byAgeDesc, new Pagination(9999, 20), 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final SortOrder sortOrder, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, sortOrder, pagination, depth));
    }

    /**
     * Loads entities of the specified type from Neo4j that match the given filter criteria.
     * <p>
     * This method retrieves entities that satisfy the specified filter conditions.
     * The OGM default load depth of 1 applies: immediate relationships are loaded along with entity properties.
     * This is the primary method for filtered entity retrieval.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter nameIsJohn = new Filter("name", ComparisonOperator.EQUALS, "John");
     * Collection<Person> johns = executor.loadAll(Person.class, nameIsJohn); // every Person named "John"
     *
     * Filter adult = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * Collection<Person> adults = executor.loadAll(Person.class, adult);
     *
     * // A filter that matches nothing -> empty collection
     * Filter impossible = new Filter("name", ComparisonOperator.EQUALS, " no-such-name");
     * Collection<Person> none = executor.loadAll(Person.class, impossible); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter the filter criteria to apply; must not be {@code null}. A copy of it is sent, so
     *               it is not modified, unless it cannot be copied faithfully (see "Filter Arguments" in the class documentation).
     *               The copy's {@code BooleanOperator} is reset to {@code NONE}, so an {@code AND}/{@code OR} left from an earlier chain is ignored
     * @return collection of entities matching the filter criteria, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Filter, int)
     * @see org.neo4j.ogm.cypher.Filter
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        final Filter filterCopy = FilterCopier.copyOrSelf(filter);

        return withSession(session -> session.loadAll(targetClass, filterCopy));
    }

    /**
     * Loads entities of the specified type from Neo4j that match the filter criteria with relationship depth.
     * <p>
     * This method retrieves entities that satisfy the filter conditions and loads their
     * relationships up to the specified depth. Combines filtering with relationship
     * loading for comprehensive data retrieval.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter adult = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * Collection<Person> withRels = executor.loadAll(Person.class, adult, 1); // matching Persons, with relationships
     * Collection<Person> flat = executor.loadAll(Person.class, adult, 0);     // matching Persons, properties only
     *
     * // A filter that matches nothing -> empty collection
     * Filter impossible = new Filter("name", ComparisonOperator.EQUALS, " no-such-name");
     * Collection<Person> none = executor.loadAll(Person.class, impossible, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter the filter criteria to apply; must not be {@code null}. A copy of it is sent, so
     *               it is not modified, unless it cannot be copied faithfully (see "Filter Arguments" in the class documentation).
     *               The copy's {@code BooleanOperator} is reset to {@code NONE}, so an {@code AND}/{@code OR} left from an earlier chain is ignored
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of filtered entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is
     *         negative for a relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Filter)
     * @see org.neo4j.ogm.cypher.Filter
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        final Filter filterCopy = FilterCopier.copyOrSelf(filter);

        return withSession(session -> session.loadAll(targetClass, filterCopy, depth));
    }

    /**
     * Loads entities of the specified type that match the filter criteria with sort order.
     * <p>
     * This method retrieves entities that satisfy the filter conditions and sorts them
     * according to the specified order. Combines filtering with sorting for organized
     * data retrieval. The OGM default load depth of 1 applies (immediate relationships are loaded too).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter adult = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sorted = executor.loadAll(Person.class, adult, byName); // matching Persons, ordered by name
     *
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Collection<Person> oldestFirst = executor.loadAll(Person.class, adult, byAgeDesc);
     *
     * // A filter that matches nothing -> empty collection
     * Filter impossible = new Filter("name", ComparisonOperator.EQUALS, " no-such-name");
     * Collection<Person> none = executor.loadAll(Person.class, impossible, byName); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter the filter criteria to apply; must not be {@code null}. A copy of it is sent, so
     *               it is not modified, unless it cannot be copied faithfully (see "Filter Arguments" in the class documentation).
     *               The copy's {@code BooleanOperator} is reset to {@code NONE}, so an {@code AND}/{@code OR} left from an earlier chain is ignored
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @return collection of filtered, sorted entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Filter, SortOrder, int)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final SortOrder sortOrder)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        final Filter filterCopy = FilterCopier.copyOrSelf(filter);

        return withSession(session -> session.loadAll(targetClass, filterCopy, sortOrder));
    }

    /**
     * Loads entities of the specified type that match the filter criteria with sort order and relationship depth.
     * <p>
     * This method retrieves entities that satisfy the filter conditions, loads their relationships
     * to the specified depth, and sorts the results. Provides comprehensive filtered data
     * retrieval with complete relationship information.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter adult = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sortedWithRels = executor.loadAll(Person.class, adult, byName, 1); // filtered, sorted, with relationships
     * Collection<Person> sortedFlat = executor.loadAll(Person.class, adult, byName, 0);     // filtered, sorted, properties only
     *
     * // A filter that matches nothing -> empty collection
     * Filter impossible = new Filter("name", ComparisonOperator.EQUALS, " no-such-name");
     * Collection<Person> none = executor.loadAll(Person.class, impossible, byName, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter the filter criteria to apply; must not be {@code null}. A copy of it is sent, so
     *               it is not modified, unless it cannot be copied faithfully (see "Filter Arguments" in the class documentation).
     *               The copy's {@code BooleanOperator} is reset to {@code NONE}, so an {@code AND}/{@code OR} left from an earlier chain is ignored
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of filtered, sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is
     *         negative for a relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Filter, SortOrder)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final SortOrder sortOrder, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        final Filter filterCopy = FilterCopier.copyOrSelf(filter);

        return withSession(session -> session.loadAll(targetClass, filterCopy, sortOrder, depth));
    }

    /**
     * Loads a paginated subset of entities that match the filter criteria.
     * <p>
     * This method retrieves a specific page of entities that satisfy the filter conditions.
     * Combines filtering with pagination for efficient handling of large filtered datasets.
     * The OGM default load depth of 1 applies (immediate relationships are loaded too).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter adult = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * Pagination firstPage = new Pagination(0, 20);
     * Collection<Person> page0 = executor.loadAll(Person.class, adult, firstPage); // up to 20 matching Persons
     *
     * Collection<Person> page1 = executor.loadAll(Person.class, adult, new Pagination(1, 20)); // next page
     *
     * // A page beyond the matches -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, adult, new Pagination(9999, 20)); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter the filter criteria to apply; must not be {@code null}. A copy of it is sent, so
     *               it is not modified, unless it cannot be copied faithfully (see "Filter Arguments" in the class documentation).
     *               The copy's {@code BooleanOperator} is reset to {@code NONE}, so an {@code AND}/{@code OR} left from an earlier chain is ignored
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of filtered entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Filter, Pagination, int)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        final Filter filterCopy = FilterCopier.copyOrSelf(filter);

        return withSession(session -> session.loadAll(targetClass, filterCopy, pagination));
    }

    /**
     * Loads a paginated subset of entities that match the filter criteria with relationship depth.
     * <p>
     * This method retrieves a specific page of entities that satisfy the filter conditions
     * and loads their relationships to the specified depth. Combines filtering, pagination,
     * and relationship loading for comprehensive data management.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter adult = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * Pagination page = new Pagination(0, 20);
     * Collection<Person> withRels = executor.loadAll(Person.class, adult, page, 1); // up to 20 matches, with relationships
     * Collection<Person> flat = executor.loadAll(Person.class, adult, page, 0);     // up to 20 matches, properties only
     *
     * // A page beyond the matches -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, adult, new Pagination(9999, 20), 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter the filter criteria to apply; must not be {@code null}. A copy of it is sent, so
     *               it is not modified, unless it cannot be copied faithfully (see "Filter Arguments" in the class documentation).
     *               The copy's {@code BooleanOperator} is reset to {@code NONE}, so an {@code AND}/{@code OR} left from an earlier chain is ignored
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of filtered entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is
     *         negative for a relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Filter, Pagination)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        final Filter filterCopy = FilterCopier.copyOrSelf(filter);

        return withSession(session -> session.loadAll(targetClass, filterCopy, pagination, depth));
    }

    /**
     * Loads a paginated, sorted subset of entities that match the filter criteria.
     * <p>
     * This method retrieves a specific page of entities that satisfy the filter conditions
     * and sorts them according to the specified order. Combines filtering, sorting,
     * and pagination for building organized, navigable data views.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter adult = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * SortOrder byName = new SortOrder().add("name");
     * Pagination firstPage = new Pagination(0, 20);
     * Collection<Person> page0 = executor.loadAll(Person.class, adult, byName, firstPage); // first 20 matches, by name
     *
     * Collection<Person> page1 = executor.loadAll(Person.class, adult, byName, new Pagination(1, 20));
     *
     * // A page beyond the matches -> empty collection
     * Collection<Person> none =
     *     executor.loadAll(Person.class, adult, byName, new Pagination(9999, 20)); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter the filter criteria to apply; must not be {@code null}. A copy of it is sent, so
     *               it is not modified, unless it cannot be copied faithfully (see "Filter Arguments" in the class documentation).
     *               The copy's {@code BooleanOperator} is reset to {@code NONE}, so an {@code AND}/{@code OR} left from an earlier chain is ignored
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of filtered, sorted entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Filter, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final SortOrder sortOrder, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        final Filter filterCopy = FilterCopier.copyOrSelf(filter);

        return withSession(session -> session.loadAll(targetClass, filterCopy, sortOrder, pagination));
    }

    /**
     * Loads a paginated, sorted subset of entities that match the filter criteria with relationship depth.
     * <p>
     * This is the most comprehensive filtered loadAll method, providing full control over
     * filtering, sorting, pagination, and relationship loading. Perfect for building
     * complex, navigable, filtered data views with complete relationship information.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter adult = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Pagination page = new Pagination(0, 20);
     * Collection<Person> withRels = executor.loadAll(Person.class, adult, byAgeDesc, page, 1); // filtered/sorted/paged, with relationships
     * Collection<Person> flat = executor.loadAll(Person.class, adult, byAgeDesc, page, 0);     // filtered/sorted/paged, properties only
     *
     * // A page beyond the matches -> empty collection
     * Collection<Person> none =
     *     executor.loadAll(Person.class, adult, byAgeDesc, new Pagination(9999, 20), 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter the filter criteria to apply; must not be {@code null}. A copy of it is sent, so
     *               it is not modified, unless it cannot be copied faithfully (see "Filter Arguments" in the class documentation).
     *               The copy's {@code BooleanOperator} is reset to {@code NONE}, so an {@code AND}/{@code OR} left from an earlier chain is ignored
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of filtered, sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is
     *         negative for a relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Filter, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final SortOrder sortOrder, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        final Filter filterCopy = FilterCopier.copyOrSelf(filter);

        return withSession(session -> session.loadAll(targetClass, filterCopy, sortOrder, pagination, depth));
    }

    /**
     * Loads entities of the specified type from Neo4j that match the given multiple filter criteria.
     * <p>
     * This method retrieves entities that satisfy the logical expression encoded by the
     * {@link Filters} object. Use {@link Filters#and(Filter)} and {@link Filters#or(Filter)} to
     * specify how each filter after the first is joined to the preceding expression.
     * The OGM default load depth of 1 applies: immediate relationships are loaded along with entity properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filters filters = new Filters()
     *         .add(new Filter("status", ComparisonOperator.EQUALS, "active"))
     *         .and(new Filter("age", ComparisonOperator.GREATER_THAN, 18));
     * Collection<Person> activeAdults = executor.loadAll(Person.class, filters); // matches every supplied condition
     *
     * // An empty Filters object matches everything (equivalent to loadAll(Person.class))
     * Collection<Person> everyone = executor.loadAll(Person.class, new Filters());
     *
     * // Filters that match nothing -> empty collection
     * Filters impossible = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, " none"));
     * Collection<Person> none = executor.loadAll(Person.class, impossible); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters the multiple filter criteria to apply; may be {@code null}
     *                or empty, in which case every entity of {@code targetClass} is loaded. Copies of its filters are
     *                sent, so they are not modified, unless one of them cannot be copied faithfully (see "Filter Arguments" in the class
     *                documentation). The leading copy's {@code BooleanOperator} is reset to {@code NONE}; the others keep theirs,
     *                except that for a relationship-entity class an {@code AND} on the first start-node and the first end-node
     *                filter is reset to {@code NONE} as well (see "Filter Arguments", which also describes Neo4j-OGM's
     *                reversed direction when the first nested filter is on the end node)
     * @return collection of entities matching the combined filter expression, possibly empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query. Neo4j-OGM also throws, before querying, a {@code MissingOperatorException} for a filter after the first
     *         without a {@link org.neo4j.ogm.cypher.BooleanOperator} (for a relationship-entity class only for one that is not the first
     *         of its group: Neo4j-OGM keeps relationship-property filters, start-node filters, end-node filters, nested paths from the
     *         start node and nested paths from the end node in separate groups, which it joins with {@code AND}), and an
     *         {@code UnsupportedOperationException} for an {@code OR} on a filter that is not nested or on the first filter nested to an
     *         entity when nested filters (a nested property name or a nested path) are combined with filters that are not nested or are
     *         nested to another entity (see "Filter Arguments" in the class documentation)
     * @see #loadAll(Class, Filters, int)
     * @see #loadAll(Class, Filter)
     * @see org.neo4j.ogm.cypher.Filters
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Filters filtersCopy = FilterCopier.copiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.loadAll(targetClass, filtersCopy));
    }

    /**
     * Loads entities of the specified type that match the multiple filter criteria with relationship depth.
     * <p>
     * This method retrieves entities that satisfy the combined filter expression and loads their
     * relationships up to the specified depth. Combines complex filtering with relationship
     * loading for comprehensive data retrieval with multiple criteria.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filters filters = new Filters()
     *         .add(new Filter("status", ComparisonOperator.EQUALS, "active"))
     *         .and(new Filter("age", ComparisonOperator.GREATER_THAN, 18));
     * Collection<Person> withRels = executor.loadAll(Person.class, filters, 1); // matches, with immediate relationships
     * Collection<Person> flat = executor.loadAll(Person.class, filters, 0);     // matches, properties only
     *
     * // Filters that match nothing -> empty collection
     * Filters impossible = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, " none"));
     * Collection<Person> none = executor.loadAll(Person.class, impossible, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters the multiple filter criteria to apply; may be {@code null}
     *                or empty, in which case every entity of {@code targetClass} is loaded. Copies of its filters are
     *                sent, so they are not modified, unless one of them cannot be copied faithfully (see "Filter Arguments" in the class
     *                documentation). The leading copy's {@code BooleanOperator} is reset to {@code NONE}; the others keep theirs,
     *                except that for a relationship-entity class an {@code AND} on the first start-node and the first end-node
     *                filter is reset to {@code NONE} as well (see "Filter Arguments", which also describes Neo4j-OGM's
     *                reversed direction when the first nested filter is on the end node)
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of filtered entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query. Neo4j-OGM also throws, before querying, a {@code MissingOperatorException} for a filter after the first
     *         without a {@link org.neo4j.ogm.cypher.BooleanOperator} (for a relationship-entity class only for one that is not the first
     *         of its group: Neo4j-OGM keeps relationship-property filters, start-node filters, end-node filters, nested paths from the
     *         start node and nested paths from the end node in separate groups, which it joins with {@code AND}), and an
     *         {@code UnsupportedOperationException} for an {@code OR} on a filter that is not nested or on the first filter nested to an
     *         entity when nested filters (a nested property name or a nested path) are combined with filters that are not nested or are
     *         nested to another entity (see "Filter Arguments" in the class documentation)
     * @see #loadAll(Class, Filters)
     * @see org.neo4j.ogm.cypher.Filters
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Filters filtersCopy = FilterCopier.copiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.loadAll(targetClass, filtersCopy, depth));
    }

    /**
     * Loads entities of the specified type that match multiple filter criteria with sort order.
     * <p>
     * This method retrieves entities that satisfy the combined filter expression and sorts them
     * according to the specified order. Combines complex filtering with sorting for
     * organized data retrieval with multiple criteria. The OGM default load depth of 1 applies (immediate relationships are loaded too).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filters filters = new Filters()
     *         .add(new Filter("status", ComparisonOperator.EQUALS, "active"))
     *         .and(new Filter("age", ComparisonOperator.GREATER_THAN, 18));
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sorted = executor.loadAll(Person.class, filters, byName); // matches, ordered by name
     *
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Collection<Person> oldestFirst = executor.loadAll(Person.class, filters, byAgeDesc);
     *
     * // Filters that match nothing -> empty collection
     * Filters impossible = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, " none"));
     * Collection<Person> none = executor.loadAll(Person.class, impossible, byName); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters the multiple filter criteria to apply; may be {@code null}
     *                or empty, in which case every entity of {@code targetClass} is loaded. Copies of its filters are
     *                sent, so they are not modified, unless one of them cannot be copied faithfully (see "Filter Arguments" in the class
     *                documentation). The leading copy's {@code BooleanOperator} is reset to {@code NONE}; the others keep theirs,
     *                except that for a relationship-entity class an {@code AND} on the first start-node and the first end-node
     *                filter is reset to {@code NONE} as well (see "Filter Arguments", which also describes Neo4j-OGM's
     *                reversed direction when the first nested filter is on the end node)
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @return collection of filtered, sorted entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query. Neo4j-OGM also throws, before querying, a {@code MissingOperatorException} for a filter after the first
     *         without a {@link org.neo4j.ogm.cypher.BooleanOperator} (for a relationship-entity class only for one that is not the first
     *         of its group: Neo4j-OGM keeps relationship-property filters, start-node filters, end-node filters, nested paths from the
     *         start node and nested paths from the end node in separate groups, which it joins with {@code AND}), and an
     *         {@code UnsupportedOperationException} for an {@code OR} on a filter that is not nested or on the first filter nested to an
     *         entity when nested filters (a nested property name or a nested path) are combined with filters that are not nested or are
     *         nested to another entity (see "Filter Arguments" in the class documentation)
     * @see #loadAll(Class, Filters, SortOrder, int)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final SortOrder sortOrder)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Filters filtersCopy = FilterCopier.copiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.loadAll(targetClass, filtersCopy, sortOrder));
    }

    /**
     * Loads entities of the specified type that match multiple filter criteria with sort order and relationship depth.
     * <p>
     * This method retrieves entities that satisfy the combined filter expression, loads their
     * relationships to the specified depth, and sorts the results. Provides comprehensive
     * filtered data retrieval with complete relationship information and multiple criteria.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filters filters = new Filters()
     *         .add(new Filter("status", ComparisonOperator.EQUALS, "active"))
     *         .and(new Filter("age", ComparisonOperator.GREATER_THAN, 18));
     * SortOrder byName = new SortOrder().add("name");
     * Collection<Person> sortedWithRels = executor.loadAll(Person.class, filters, byName, 1); // filtered, sorted, with relationships
     * Collection<Person> sortedFlat = executor.loadAll(Person.class, filters, byName, 0);     // filtered, sorted, properties only
     *
     * // Filters that match nothing -> empty collection
     * Filters impossible = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, " none"));
     * Collection<Person> none = executor.loadAll(Person.class, impossible, byName, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters the multiple filter criteria to apply; may be {@code null}
     *                or empty, in which case every entity of {@code targetClass} is loaded. Copies of its filters are
     *                sent, so they are not modified, unless one of them cannot be copied faithfully (see "Filter Arguments" in the class
     *                documentation). The leading copy's {@code BooleanOperator} is reset to {@code NONE}; the others keep theirs,
     *                except that for a relationship-entity class an {@code AND} on the first start-node and the first end-node
     *                filter is reset to {@code NONE} as well (see "Filter Arguments", which also describes Neo4j-OGM's
     *                reversed direction when the first nested filter is on the end node)
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of filtered, sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query. Neo4j-OGM also throws, before querying, a {@code MissingOperatorException} for a filter after the first
     *         without a {@link org.neo4j.ogm.cypher.BooleanOperator} (for a relationship-entity class only for one that is not the first
     *         of its group: Neo4j-OGM keeps relationship-property filters, start-node filters, end-node filters, nested paths from the
     *         start node and nested paths from the end node in separate groups, which it joins with {@code AND}), and an
     *         {@code UnsupportedOperationException} for an {@code OR} on a filter that is not nested or on the first filter nested to an
     *         entity when nested filters (a nested property name or a nested path) are combined with filters that are not nested or are
     *         nested to another entity (see "Filter Arguments" in the class documentation)
     * @see #loadAll(Class, Filters, SortOrder)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final SortOrder sortOrder, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Filters filtersCopy = FilterCopier.copiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.loadAll(targetClass, filtersCopy, sortOrder, depth));
    }

    /**
     * Loads a paginated subset of entities that match multiple filter criteria.
     * <p>
     * This method retrieves a specific page of entities that satisfy the combined filter expression.
     * Combines complex filtering with pagination for efficient handling of large filtered
     * datasets with multiple criteria. The OGM default load depth of 1 applies (immediate relationships are loaded too).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filters filters = new Filters()
     *         .add(new Filter("status", ComparisonOperator.EQUALS, "active"));
     * Pagination firstPage = new Pagination(0, 20);
     * Collection<Person> page0 = executor.loadAll(Person.class, filters, firstPage); // up to 20 matches
     *
     * Collection<Person> page1 = executor.loadAll(Person.class, filters, new Pagination(1, 20));
     *
     * // A page beyond the matches -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, filters, new Pagination(9999, 20)); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters the multiple filter criteria to apply; may be {@code null}
     *                or empty, in which case every entity of {@code targetClass} is loaded. Copies of its filters are
     *                sent, so they are not modified, unless one of them cannot be copied faithfully (see "Filter Arguments" in the class
     *                documentation). The leading copy's {@code BooleanOperator} is reset to {@code NONE}; the others keep theirs,
     *                except that for a relationship-entity class an {@code AND} on the first start-node and the first end-node
     *                filter is reset to {@code NONE} as well (see "Filter Arguments", which also describes Neo4j-OGM's
     *                reversed direction when the first nested filter is on the end node)
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of filtered entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query. Neo4j-OGM also throws, before querying, a {@code MissingOperatorException} for a filter after the first
     *         without a {@link org.neo4j.ogm.cypher.BooleanOperator} (for a relationship-entity class only for one that is not the first
     *         of its group: Neo4j-OGM keeps relationship-property filters, start-node filters, end-node filters, nested paths from the
     *         start node and nested paths from the end node in separate groups, which it joins with {@code AND}), and an
     *         {@code UnsupportedOperationException} for an {@code OR} on a filter that is not nested or on the first filter nested to an
     *         entity when nested filters (a nested property name or a nested path) are combined with filters that are not nested or are
     *         nested to another entity (see "Filter Arguments" in the class documentation)
     * @see #loadAll(Class, Filters, Pagination, int)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Filters filtersCopy = FilterCopier.copiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.loadAll(targetClass, filtersCopy, pagination));
    }

    /**
     * Loads a paginated subset of entities that match multiple filter criteria with relationship depth.
     * <p>
     * This method retrieves a specific page of entities that satisfy the combined filter expression
     * and loads their relationships to the specified depth. Combines complex filtering,
     * pagination, and relationship loading for comprehensive data management.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filters filters = new Filters()
     *         .add(new Filter("status", ComparisonOperator.EQUALS, "active"));
     * Pagination page = new Pagination(0, 20);
     * Collection<Person> withRels = executor.loadAll(Person.class, filters, page, 1); // up to 20 matches, with relationships
     * Collection<Person> flat = executor.loadAll(Person.class, filters, page, 0);     // up to 20 matches, properties only
     *
     * // A page beyond the matches -> empty collection
     * Collection<Person> none = executor.loadAll(Person.class, filters, new Pagination(9999, 20), 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters the multiple filter criteria to apply; may be {@code null}
     *                or empty, in which case every entity of {@code targetClass} is loaded. Copies of its filters are
     *                sent, so they are not modified, unless one of them cannot be copied faithfully (see "Filter Arguments" in the class
     *                documentation). The leading copy's {@code BooleanOperator} is reset to {@code NONE}; the others keep theirs,
     *                except that for a relationship-entity class an {@code AND} on the first start-node and the first end-node
     *                filter is reset to {@code NONE} as well (see "Filter Arguments", which also describes Neo4j-OGM's
     *                reversed direction when the first nested filter is on the end node)
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of filtered entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query. Neo4j-OGM also throws, before querying, a {@code MissingOperatorException} for a filter after the first
     *         without a {@link org.neo4j.ogm.cypher.BooleanOperator} (for a relationship-entity class only for one that is not the first
     *         of its group: Neo4j-OGM keeps relationship-property filters, start-node filters, end-node filters, nested paths from the
     *         start node and nested paths from the end node in separate groups, which it joins with {@code AND}), and an
     *         {@code UnsupportedOperationException} for an {@code OR} on a filter that is not nested or on the first filter nested to an
     *         entity when nested filters (a nested property name or a nested path) are combined with filters that are not nested or are
     *         nested to another entity (see "Filter Arguments" in the class documentation)
     * @see #loadAll(Class, Filters, Pagination)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Filters filtersCopy = FilterCopier.copiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.loadAll(targetClass, filtersCopy, pagination, depth));
    }

    /**
     * Loads a paginated, sorted subset of entities that match multiple filter criteria.
     * <p>
     * This method retrieves a specific page of entities that satisfy the combined filter expression
     * and sorts them according to the specified order. Combines complex filtering, sorting,
     * and pagination for building sophisticated, navigable data views with multiple criteria.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filters filters = new Filters()
     *         .add(new Filter("status", ComparisonOperator.EQUALS, "active"));
     * SortOrder byName = new SortOrder().add("name");
     * Pagination firstPage = new Pagination(0, 20);
     * Collection<Person> page0 = executor.loadAll(Person.class, filters, byName, firstPage); // first 20 matches, by name
     *
     * Collection<Person> page1 = executor.loadAll(Person.class, filters, byName, new Pagination(1, 20));
     *
     * // A page beyond the matches -> empty collection
     * Collection<Person> none =
     *     executor.loadAll(Person.class, filters, byName, new Pagination(9999, 20)); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters the multiple filter criteria to apply; may be {@code null}
     *                or empty, in which case every entity of {@code targetClass} is loaded. Copies of its filters are
     *                sent, so they are not modified, unless one of them cannot be copied faithfully (see "Filter Arguments" in the class
     *                documentation). The leading copy's {@code BooleanOperator} is reset to {@code NONE}; the others keep theirs,
     *                except that for a relationship-entity class an {@code AND} on the first start-node and the first end-node
     *                filter is reset to {@code NONE} as well (see "Filter Arguments", which also describes Neo4j-OGM's
     *                reversed direction when the first nested filter is on the end node)
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of filtered, sorted entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query. Neo4j-OGM also throws, before querying, a {@code MissingOperatorException} for a filter after the first
     *         without a {@link org.neo4j.ogm.cypher.BooleanOperator} (for a relationship-entity class only for one that is not the first
     *         of its group: Neo4j-OGM keeps relationship-property filters, start-node filters, end-node filters, nested paths from the
     *         start node and nested paths from the end node in separate groups, which it joins with {@code AND}), and an
     *         {@code UnsupportedOperationException} for an {@code OR} on a filter that is not nested or on the first filter nested to an
     *         entity when nested filters (a nested property name or a nested path) are combined with filters that are not nested or are
     *         nested to another entity (see "Filter Arguments" in the class documentation)
     * @see #loadAll(Class, Filters, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final SortOrder sortOrder, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Filters filtersCopy = FilterCopier.copiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.loadAll(targetClass, filtersCopy, sortOrder, pagination));
    }

    /**
     * Loads a paginated, sorted subset of entities that match multiple filter criteria with relationship depth.
     * <p>
     * This is the most comprehensive filtered loadAll method using Filters, providing complete control
     * over complex filtering, sorting, pagination, and relationship loading. Perfect for building
     * sophisticated, navigable data views with multiple filter criteria and full relationship information.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filters filters = new Filters()
     *         .add(new Filter("status", ComparisonOperator.EQUALS, "active"))
     *         .and(new Filter("age", ComparisonOperator.GREATER_THAN, 18));
     * SortOrder byAgeDesc = new SortOrder(SortOrder.Direction.DESC, "age");
     * Pagination page = new Pagination(0, 20);
     * Collection<Person> withRels = executor.loadAll(Person.class, filters, byAgeDesc, page, 1); // filtered/sorted/paged, with relationships
     * Collection<Person> flat = executor.loadAll(Person.class, filters, byAgeDesc, page, 0);     // filtered/sorted/paged, properties only
     *
     * // A page beyond the matches -> empty collection
     * Collection<Person> none =
     *     executor.loadAll(Person.class, filters, byAgeDesc, new Pagination(9999, 20), 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters the multiple filter criteria to apply; may be {@code null}
     *                or empty, in which case every entity of {@code targetClass} is loaded. Copies of its filters are
     *                sent, so they are not modified, unless one of them cannot be copied faithfully (see "Filter Arguments" in the class
     *                documentation). The leading copy's {@code BooleanOperator} is reset to {@code NONE}; the others keep theirs,
     *                except that for a relationship-entity class an {@code AND} on the first start-node and the first end-node
     *                filter is reset to {@code NONE} as well (see "Filter Arguments", which also describes Neo4j-OGM's
     *                reversed direction when the first nested filter is on the end node)
     * @param sortOrder the sort order specification for results; may be {@code null} for no ordering
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of filtered, sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query. Neo4j-OGM also throws, before querying, a {@code MissingOperatorException} for a filter after the first
     *         without a {@link org.neo4j.ogm.cypher.BooleanOperator} (for a relationship-entity class only for one that is not the first
     *         of its group: Neo4j-OGM keeps relationship-property filters, start-node filters, end-node filters, nested paths from the
     *         start node and nested paths from the end node in separate groups, which it joins with {@code AND}), and an
     *         {@code UnsupportedOperationException} for an {@code OR} on a filter that is not nested or on the first filter nested to an
     *         entity when nested filters (a nested property name or a nested path) are combined with filters that are not nested or are
     *         nested to another entity (see "Filter Arguments" in the class documentation)
     * @see #loadAll(Class, Filters, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final SortOrder sortOrder, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Filters filtersCopy = FilterCopier.copiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.loadAll(targetClass, filtersCopy, sortOrder, pagination, depth));
    }

    /**
     * Persists an OGM-mapped entity, entity array, or entity {@link Iterable} to Neo4j using the
     * session's default save depth.
     * <p>
     * Delegates to {@link Session#save(Object)}, which by default traverses the object graph at
     * unlimited depth ({@code -1}), saving the supplied entity together with every reachable
     * related entity. New nodes are created and assigned a generated ID (written back onto the
     * entity); existing nodes (those with an ID) are updated in place. Use {@link #save(Object, int)}
     * to bound the traversal explicitly.
     * <p>
     * Each call runs on a pooled session whose mapping context has been cleared, so OGM does not know the
     * relationships an entity had when it was loaded by an earlier call: a relationship removed from such an
     * entity (e.g. {@code person.setCompany(null)}) is <i>not</i> deleted by this method. Load, modify and
     * save within one {@link #run(Consumer)}/{@link #call(Function)} session, or delete the relationship with Cypher.
     * Nor does OGM know the labels such an entity was loaded with: a label removed from its {@code @Labels} field since
     * then stays on the node.
     * For the same reason, an entity of a class without a native graph-ID field (primary index only) is always
     * written with a {@code MERGE} on its primary-index value, which sets the node's properties to the entity's (a
     * property the class does not map, or maps as read-only, is removed). The {@code MERGE} pattern names every label of the entity, so after a
     * label was added to its {@code @Labels} field the existing node, which lacks that label, does not match: a second node
     * with the same primary-index value is created (or the save fails on a uniqueness constraint). Load, change the labels and
     * save within one {@link #run(Consumer)}/{@link #call(Function)} session, where OGM updates the loaded node by its graph ID.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create and save a new node
     * Person person = new Person("John Doe", 30);
     * executor.save(person);   // post-state: node persisted; person.getId() is now populated
     * System.out.println("Saved with ID: " + person.getId());
     *
     * // Update an existing node together with its (potentially deep) relationships
     * Person existing = executor.load(Person.class, 123L, 1);
     * existing.setAge(31);
     * executor.save(existing); // post-state: the matching node is updated in place
     * }</pre>
     *
     * @param object a mapped entity, an array of mapped entities, or an {@link Iterable} of mapped
     *               entities; must not be {@code null}. An element of an array or {@code Iterable} whose class is not
     *               mapped is not saved: it is skipped silently, or rejected with an {@link IllegalArgumentException}
     *               when event listeners are registered with the {@link SessionFactory}. A {@code null} element fails
     *               with a {@link NullPointerException}
     * @throws IllegalArgumentException if {@code object} is {@code null}; also thrown by Neo4j-OGM if {@code object} is
     *         neither an array nor an {@code Iterable} and is not an instance of a mapped entity class
     * @throws RuntimeException if OGM cannot map the supplied object, the database cannot be reached, or Neo4j rejects a write or constraint
     * @see #save(Object, int)
     */
    public void save(final Object object) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(object, cs.object);

        runWithSession(session -> session.save(object));
    }

    /**
     * Persists an OGM-mapped entity, entity array, or entity {@link Iterable} to Neo4j, traversing
     * related entities to the given depth.
     * <p>
     * Delegates to {@link Session#save(Object, int)}. {@code depth == 0} saves only the
     * node's scalar properties (no relationships are written); a positive integer recursively
     * saves related entities to that many hops; {@code -1} saves the entire reachable sub-graph.
     * As with {@link #save(Object)}, a relationship or {@code @Labels} label removed from an entity loaded by an earlier
     * call is not deleted, and an entity of a class without a native graph-ID field is written with a {@code MERGE} on its
     * primary-index value and all its labels (see {@link #save(Object)} for a label added since the entity was loaded),
     * because the session's mapping context does not carry over between calls.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Person person = new Person("John Doe");
     * executor.save(person, 0);   // node only - no relationships written
     *
     * Person alice = new Person("Alice");
     * Company company = new Company("Tech Corp");
     * alice.worksFor(company);
     * executor.save(alice, 1);    // alice and the WORKS_FOR -> company edge
     *
     * executor.save(alice, -1);    // entire reachable sub-graph (use with care)
     * }</pre>
     *
     * @param object a mapped entity, an array of mapped entities, or an {@link Iterable} of mapped
     *               entities; must not be {@code null}. An element of an array or {@code Iterable} whose class is not
     *               mapped is not saved: it is skipped silently, or rejected with an {@link IllegalArgumentException}
     *               when event listeners are registered with the {@link SessionFactory}. A {@code null} element fails
     *               with a {@link NullPointerException}
     * @param depth the depth of related entities to traverse and persist: {@code 0} for the node
     *              only, a positive integer for that many hops, or any negative value (e.g. {@code -1}) for unlimited. A
     *              relationship entity is always written together with its start and end nodes, also for {@code 0} and for a
     *              negative value; {@code depth} then counts from each of those two nodes
     * @throws IllegalArgumentException if {@code object} is {@code null}; also thrown by Neo4j-OGM if {@code object} is
     *         neither an array nor an {@code Iterable} and is not an instance of a mapped entity class
     * @throws RuntimeException if OGM cannot map the supplied object, the database cannot be reached, or Neo4j rejects a write or constraint
     * @see #save(Object)
     */
    public void save(final Object object, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(object, cs.object);

        runWithSession(session -> session.save(object, depth));
    }

    /**
     * Deletes one or more OGM-managed entities from Neo4j. The argument may be a single entity, an
     * entity array, or an {@link Iterable}; deleting a node entity also deletes its incident
     * relationships.
     * <p>
     * Delegates to {@link Session#delete(Object)}. The entity must carry a populated graph ID
     * (i.e. it has previously been loaded or saved) or a primary-index value; otherwise OGM has nothing to delete.
     * When the cleared pooled session cannot resolve the graph ID &mdash; for every entity of a class without a native
     * graph-ID field (primary index only), and for an entity whose native graph-ID field is {@code null} but whose class
     * also has a primary index &mdash; OGM first reloads the entity by its primary-index value (and logs a warning) before
     * deleting it. The delete is irreversible.
     * <p>
     * The deletes of an array or {@code Iterable} are not atomic: Neo4j-OGM deletes each entity in a transaction of
     * its own, so when one of them fails, the entities before it stay deleted and those after it are not attempted.
     * To delete several entities all-or-nothing, call {@link Session#delete(Object)} inside an explicit transaction
     * through {@link #run(Consumer)}. Deleting an entity of a class without a native graph-ID field and then saving a new
     * entity with the same primary-index value works across executor calls, but not inside one such session: Neo4j-OGM
     * keeps the deleted node's graph ID for that value, so the session sends the save as an update of the deleted node,
     * which writes nothing (or, if Neo4j has meanwhile reused that graph ID for another node, overwrites that node).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Person person = executor.load(Person.class, 123L);
     * if (person != null) {
     *     executor.delete(person);   // post-state: the node and its relationships are removed
     * }
     *
     * Collection<Person> inactive = executor.loadAll(Person.class,
     *     new Filter("status", ComparisonOperator.EQUALS, "inactive"));
     * executor.delete(inactive);   // every inactive Person node is removed (OGM sends one DELETE statement per entity)
     * }</pre>
     *
     * @param object a mapped entity, an object array ({@code Object[]}) of mapped entities, or an {@link Iterable}
     *               of mapped entities to delete; must not be {@code null}. A {@code null} element of an array or
     *               {@code Iterable} fails with a {@link NullPointerException}, and a primitive array fails with a
     *               {@link ClassCastException}, before anything is deleted
     * @throws IllegalArgumentException if {@code object} is {@code null}; also thrown by Neo4j-OGM, before anything is
     *         deleted, if {@code object} (other than a primitive array, which throws {@link ClassCastException}) or one
     *         of its elements is not an instance of a mapped entity class
     * @throws RuntimeException if OGM cannot resolve the objects to delete, the database cannot be reached, or Neo4j rejects the delete query
     * @see #deleteAll(Class)
     */
    public void delete(final Object object) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(object, cs.object);

        runWithSession(session -> session.delete(object));
    }

    /**
     * Deletes every entity of the supplied OGM-mapped class. For a node-entity class, incident
     * relationships are deleted as well; for a relationship-entity class, the mapped relationships
     * are deleted.
     * <p>
     * Delegates to {@link Session#deleteAll(Class)}. <strong>WARNING:</strong> this is a destructive
     * bulk operation that cannot be undone; verify the target class before invoking it.
     * If {@code targetClass} is not a mapped entity class (or no label can be determined for it),
     * Neo4j-OGM logs a warning and deletes nothing; no exception is thrown.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Remove every Person node (and its relationships) from the graph
     * executor.deleteAll(Person.class);
     * assert executor.count(Person.class) == 0; // post-state: no Person nodes remain
     *
     * // Typical teardown after a test run
     * executor.deleteAll(Company.class);
     * executor.deleteAll(Person.class);
     *
     * // Re-running on an already-empty type is harmless (still no-op deletes)
     * executor.deleteAll(Person.class); // nothing left to delete
     * }</pre>
     *
     * @param targetClass the OGM-mapped entity class to delete
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot resolve the objects to delete, the database cannot be reached, or Neo4j rejects the delete query
     * @see #delete(Object)
     */
    public void deleteAll(final Class<?> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        runWithSession(session -> session.deleteAll(targetClass));

    }

    /**
     * Executes a Cypher query and returns its single result mapped to {@code targetClass}, wrapped
     * in an {@link Optional}.
     * <p>
     * Delegates to {@link Session#queryForObject(Class, String, Map)}. The query must produce
     * zero or one result; if it produces more, the underlying OGM session raises a
     * {@link RuntimeException}. The method name reflects this cardinality requirement: it does not
     * silently select the first result. Neo4j-OGM counts the results that {@link #stream(Class, String, Map)}
     * would return: for a basic value type every row is one result, but for a mapped entity class the results
     * are the distinct entities of that class in the whole result, not its rows. Rows that repeat the same
     * node therefore count once, while a single row that returns two such nodes ({@code RETURN p, friend})
     * counts twice. Add a {@code LIMIT 1} clause or a uniqueness constraint to the Cypher when the query
     * could otherwise produce several results.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Query for a single person by name
     * Map<String, Object> params = Map.of("name", "John Doe");
     * Optional<Person> person = executor.findOnly(Person.class,
     *     "MATCH (p:Person {name: $name}) RETURN p", params);
     *
     * // Query for single aggregation result
     * Optional<Long> count = executor.findOnly(Long.class,
     *     "MATCH (p:Person) WHERE p.age > $minAge RETURN count(p) as count",
     *     Map.of("minAge", 25));
     *
     * // Query with LIMIT 1 to guarantee a single row
     * Optional<Person> oldest = executor.findOnly(Person.class,
     *     "MATCH (p:Person) RETURN p ORDER BY p.age DESC LIMIT 1",
     *     Collections.emptyMap());
     * }</pre>
     *
     * @param <T> the result type
     * @param targetClass the target class &mdash; either a mapped OGM entity class or a basic value
     *                   type (e.g. {@code Long.class} for an aggregate result); pass the wrapper class, not a
     *                   primitive class such as {@code long.class}, with which every non-{@code null} result fails (and,
     *                   for a numeric primitive class, a {@code null} value too, because it is read as zero)
     * @param cypher the Cypher query string with {@code $name} parameter placeholders; must not be
     *               {@code null} or empty
     * @param parameters named parameters bound by the OGM session; may be empty but must not be
     *                   {@code null}
     * @return an {@link Optional} describing the single mapped result, or an empty {@code Optional} if
     *         there is no result (no rows or, for an entity class, no entity of that class in the result) or the
     *         single value is {@code null} (for example {@code RETURN null})
     * @throws IllegalArgumentException if {@code targetClass}, {@code cypher}, or {@code parameters} is {@code null}
     * @throws RuntimeException if {@code cypher} is empty or {@code targetClass} is a void type (Neo4j-OGM rejects these
     *         with a plain {@code RuntimeException}); if the database cannot be reached or Neo4j rejects the query; if the
     *         query produces more than one result (counted as described above); or if the result cannot be mapped to
     *         {@code targetClass} (Neo4j-OGM throws a {@code MappingException}, also for a result of a primitive
     *         {@code targetClass} as described above, because the value it maps is boxed)
     * @see #stream(Class, String, Map)
     * @see #stream(String, Map)
     */
    public <T> Optional<T> findOnly(final Class<T> targetClass, final String cypher, final Map<String, ?> parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(cypher, cs.cypher);
        N.checkArgNotNull(parameters, cs.parameters);

        if (logger.isDebugEnabled()) {
            logger.debug("Executing Cypher: {}", cypher);
        }

        return withSession(session -> Optional.ofNullable(session.queryForObject(targetClass, cypher, parameters)));
    }

    /**
     * Executes a Cypher query and returns each result row as a {@code Map<String, Object>} keyed
     * by the column alias declared in the {@code RETURN} clause.
     * <p>
     * The Cypher executes immediately and the result rows are fully fetched. The borrowed session
     * is cleared and returned to the pool before this method returns, and the returned stream lazily
     * iterates only those materialized rows.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String cypher = "MATCH (p:Person)-[:WORKS_FOR]->(c:Company) " +
     *                 "WHERE c.name = $companyName " +
     *                 "RETURN p.name as personName, c.name as companyName";
     * Map<String, Object> params = Map.of("companyName", "Tech Corp");
     *
     * try (Stream<Map<String, Object>> rows = executor.stream(cypher, params)) {
     *     rows.forEach(row -> System.out.println(
     *             row.get("personName") + " works at " + row.get("companyName")));
     * }
     * }</pre>
     *
     * @param cypher the Cypher query string with {@code $name} parameter placeholders; must not be
     *               {@code null} or empty
     * @param parameters named parameters bound by the OGM session; may be empty but must not be
     *                   {@code null}
     * @return a {@link Stream} over the already-fetched result rows, each row a {@code Map} keyed by
     *         the {@code RETURN}-clause aliases; it does not retain the borrowed session
     * @throws IllegalArgumentException if {@code cypher} or {@code parameters} is {@code null}
     * @throws RuntimeException if {@code cypher} is empty (Neo4j-OGM rejects it with a plain {@code RuntimeException});
     *         if the database cannot be reached or Neo4j rejects the query; or if the result rows cannot be mapped
     * @see #stream(Class, String, Map)
     * @see #stream(String, Map, boolean)
     * @see #findOnly(Class, String, Map)
     */
    public Stream<Map<String, Object>> stream(final String cypher, final Map<String, ?> parameters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(cypher, cs.cypher);
        N.checkArgNotNull(parameters, cs.parameters);

        if (logger.isDebugEnabled()) {
            logger.debug("Executing Cypher: {}", cypher);
        }

        return withSession(session -> toRowStream(session.query(cypher, parameters)));
    }

    /**
     * Executes a Cypher query with an explicit read-only hint and returns each row as a
     * {@code Map<String, Object>}.
     * <p>
     * The {@code readOnly} flag is forwarded to {@link Session#query(String, Map, boolean)} so the
     * Neo4j driver can route the request to a read replica in a clustered deployment or otherwise
     * optimise execution. Pass {@code false} for any query that mutates the graph; passing
     * {@code true} for a write query may fail at the driver/server depending on the deployment
     * (OGM logs a debug-level diagnostic and still submits the query in a read-only transaction).
     * <p>
     * The Cypher executes immediately and the result rows are fully fetched. The borrowed session
     * is cleared and returned to the pool before this method returns; the returned stream iterates
     * only the materialized rows.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Read-only query: eligible for read-replica routing in a cluster
     * Map<String, Object> params = Map.of("minAge", 25);
     * try (Stream<Map<String, Object>> rows =
     *         executor.stream("MATCH (p:Person) WHERE p.age > $minAge RETURN p.name AS name", params, true)) {
     *     rows.forEach(row -> System.out.println(row.get("name")));
     * }
     *
     * // Mutating query MUST pass readOnly = false
     * try (Stream<Map<String, Object>> created =
     *         executor.stream("CREATE (p:Person {name: $name}) RETURN id(p) AS id",
     *                 Map.of("name", "John"), false)) {
     *     created.forEach(row -> System.out.println("new id: " + row.get("id")));
     * }
     *
     * // The session has already been released; try-with-resources is still safe and conventional.
     * }</pre>
     *
     * @param cypher the Cypher query string with {@code $name} parameter placeholders; must not be
     *               {@code null} or empty
     * @param parameters named parameters bound by the OGM session; may be empty but must not be
     *                   {@code null}
     * @param readOnly {@code true} to mark the query as read-only (eligible for read-replica
     *                 routing); must be {@code false} for queries that write to the graph
     * @return a {@link Stream} over the already-fetched result rows; it does not retain the borrowed
     *         session
     * @throws IllegalArgumentException if {@code cypher} or {@code parameters} is {@code null}
     * @throws RuntimeException if {@code cypher} is empty (Neo4j-OGM rejects it with a plain {@code RuntimeException});
     *         if the database cannot be reached or Neo4j rejects the query (depending on the deployment, this includes a
     *         write query submitted with {@code readOnly == true}); or if the result rows cannot be mapped
     * @see #stream(String, Map)
     * @see #stream(Class, String, Map)
     */
    public Stream<Map<String, Object>> stream(final String cypher, final Map<String, ?> parameters, final boolean readOnly)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(cypher, cs.cypher);
        N.checkArgNotNull(parameters, cs.parameters);

        if (logger.isDebugEnabled()) {
            logger.debug("Executing Cypher: {}", cypher);
        }

        return withSession(session -> toRowStream(session.query(cypher, parameters, readOnly)));
    }

    /**
     * Executes a Cypher query and maps its result to instances of {@code targetClass}.
     * <p>
     * Delegates to {@link Session#query(Class, String, Map)}. {@code targetClass} is typically an
     * OGM-mapped entity class for queries that return whole nodes, but may also be a basic value
     * type when the {@code RETURN} clause produces a single scalar per row. The two are mapped differently:
     * <ul>
     *   <li>For a basic value type, every row must have exactly one column, and the stream holds one
     *       converted value per row.</li>
     *   <li>For a mapped entity class, Neo4j-OGM does not map row by row: the stream holds every distinct
     *       entity of {@code targetClass} among the nodes (or, for a relationship-entity class, the relationships)
     *       that the result returns in any column of any row, also inside returned paths and lists, once each, in
     *       the order of first appearance. A node returned by several rows appears once, {@code RETURN p, friend}
     *       yields both nodes, and scalar columns and entities of other classes are ignored, so
     *       {@code RETURN p.name} yields an empty stream.</li>
     * </ul>
     * <p>
     * The Cypher executes immediately and the result rows are fully fetched. The borrowed session
     * is cleared and returned to the pool before this method returns; the returned stream lazily
     * iterates only the materialized rows.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String cypher = "MATCH (p:Person) WHERE p.age > $minAge RETURN p";
     * Map<String, Object> params = Map.of("minAge", 25);
     *
     * try (Stream<Person> adults = executor.stream(Person.class, cypher, params)) {
     *     adults.filter(p -> p.getName().startsWith("A"))
     *           .forEach(p -> System.out.println(p.getName()));
     * }
     * }</pre>
     *
     * @param <T> the result row type
     * @param targetClass the target class &mdash; an OGM-mapped entity class or a basic value type; a numeric primitive
     *                    class such as {@code long.class} turns a {@code null} value into zero, a wrapper class keeps it
     *                    {@code null}
     * @param cypher the Cypher query string with {@code $name} parameter placeholders; must not be
     *               {@code null} or empty
     * @param parameters named parameters bound by the OGM session; may be empty but must not be
     *                   {@code null}
     * @return a {@link Stream} over the already-fetched results mapped to {@code targetClass} as described above;
     *         it does not retain the borrowed session
     * @throws IllegalArgumentException if {@code targetClass}, {@code cypher}, or {@code parameters} is {@code null}
     * @throws RuntimeException if {@code cypher} is empty or {@code targetClass} is a void type (Neo4j-OGM rejects these
     *         with a plain {@code RuntimeException}); if the database cannot be reached or Neo4j rejects the query; or if
     *         a result row cannot be mapped to {@code targetClass} (for example, a scalar query returns more than one column)
     * @see #findOnly(Class, String, Map)
     * @see #stream(String, Map)
     */
    public <T> Stream<T> stream(final Class<T> targetClass, final String cypher, final Map<String, ?> parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(cypher, cs.cypher);
        N.checkArgNotNull(parameters, cs.parameters);

        if (logger.isDebugEnabled()) {
            logger.debug("Executing Cypher: {}", cypher);
        }

        return withSession(session -> Stream.of(session.query(targetClass, cypher, parameters)));
    }

    private static Stream<Map<String, Object>> toRowStream(final Result result) {
        if (result == null) {
            return Stream.empty();
        }

        // Same rows as result.iterator() for OGM's only Result implementation: QueryResultModel.iterator() iterates the
        // very Iterable queryResults() returns (materialized rows). The null branches are defensive, for custom Results.
        final Iterable<Map<String, Object>> rows = result.queryResults();

        return Stream.of(rows != null ? rows : result);
    }

    /**
     * Counts the number of mapped entities of the specified type that match the given filter
     * expression.
     * <p>
     * This method counts node or relationship entities without loading them into memory.
     * Useful for pagination calculations and data analytics.
     * <p>
     * Neo4j-OGM names each filter's Cypher parameter after the filter's property and its index
     * ({@code <property>_<index>}), and only {@link Filters#add(Filter)} assigns that index: a filter never added to a
     * {@code Filters} object has the index {@code 0}. Neo4j-OGM also resolves the filters it is given in place (owner
     * type, property name, converter and relationship details; for a relationship-entity count it also shortens a
     * filter's nested path). The filters of a non-empty iterable &mdash; a {@code Filters} object (as in the second
     * example below) or any other iterable, such as a plain {@code List} &mdash; are therefore sent as copies in a new
     * {@code Filters} object, each copy indexed by its position: two filters on the same property get distinct
     * parameters ({@code age > $age_0 AND age < $age_1}), and the caller's {@code Filter} and {@code Filters} objects are
     * not modified (neither re-indexed nor resolved). Empty iterables remain empty. Original filter objects are passed on
     * when an iterable contains a {@code null} element (Neo4j-OGM then throws a {@code NullPointerException}), an instance of a
     * {@code Filter} subclass, or a filter whose nested path holds an instance of a {@code Filter.NestedPathSegment}
     * subclass: Neo4j-OGM then resolves its filters in place, and two filters of a plain list on the same property share
     * one parameter, the last value wins and the count is silently wrong. All filter objects are passed on without copying (with a
     * warning logged once) if the Neo4j-OGM {@code Filter} and {@code Filter.NestedPathSegment} classes on the classpath
     * do not declare exactly the fields of Neo4j-OGM 5.0.7 through 5.0.11, or if the filter's private comparison function, which the
     * copy reads reflectively, cannot be accessed (see "Filter Arguments" in the class documentation).
     * An iterable other than a {@link Collection} or {@link Filters} is consumed once into a list before copying:
     * if a filter cannot be copied, that list preserves every original filter, including those already inspected.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Count with single filter
     * Filter statusFilter = new Filter("status", ComparisonOperator.EQUALS, "active");
     * long activeCount = executor.count(Person.class, Arrays.asList(statusFilter));
     * System.out.println("Active persons: " + activeCount);
     *
     * // Count with multiple filters
     * Filters filters = new Filters();
     * filters.add(new Filter("status", ComparisonOperator.EQUALS, "active"));
     * filters.and(new Filter("age", ComparisonOperator.GREATER_THAN, 25));
     * long count = executor.count(Person.class, filters);
     *
     * // Filters on the same property in a plain list: each copy is sent with a parameter of its own
     * Filter minAge = new Filter("age", ComparisonOperator.GREATER_THAN, 18);
     * Filter maxAge = new Filter("age", ComparisonOperator.LESS_THAN, 65);
     * maxAge.setBooleanOperator(BooleanOperator.AND);
     * long workingAge = executor.count(Person.class, Arrays.asList(minAge, maxAge));   // age_0 = 18, age_1 = 65
     *
     * // Count for pagination
     * Filter departmentFilter = new Filter("department", ComparisonOperator.EQUALS, "IT");
     * long totalItems = executor.count(Person.class, Arrays.asList(departmentFilter));
     * int pageSize = 10;
     * int totalPages = (int) Math.ceil((double) totalItems / pageSize);
     * }</pre>
     *
     * @param targetClass the OGM-mapped class whose entities are counted
     * @param filters OGM {@link Filter}s whose {@link org.neo4j.ogm.cypher.BooleanOperator}s define
     *                how each filter is joined to the preceding one; pass an empty iterable to
     *                count all entities of {@code targetClass}. The filters of a {@link Filters} object or of
     *                any other iterable are copied as described above, the leading copy's
     *                {@code BooleanOperator} being reset to {@code NONE} (for a relationship-entity class, also an
     *                {@code AND} on the first start-node and the first end-node filter; see "Filter Arguments" in the
     *                class documentation, which also describes Neo4j-OGM's reversed direction when the first nested
     *                filter is on the end node). Unlike the
     *                {@link Filters} overloads of {@code loadAll}, a {@code null} iterable is <i>not</i>
     *                accepted here
     * @return the number of entities of {@code targetClass} that satisfy the supplied filter
     *         expression
     * @throws IllegalArgumentException if {@code targetClass} or {@code filters} is {@code null}
     * @throws RuntimeException if {@code targetClass} is not a mapped entity class (Neo4j-OGM rejects it with a plain
     *         {@code RuntimeException}, whereas {@link #count(Class)} returns {@code 0} for it), if OGM cannot map the filters, the
     *         database cannot be reached, or Neo4j rejects the count query. Neo4j-OGM also throws, before querying, a
     *         {@code MissingOperatorException} for a filter after the first without a {@link org.neo4j.ogm.cypher.BooleanOperator}
     *         (for a relationship-entity class only for one that is not the first of its group: Neo4j-OGM keeps relationship-property
     *         filters, start-node filters, end-node filters, nested paths from the start node and nested paths from the end node in
     *         separate groups, which it joins with {@code AND}), and an {@code UnsupportedOperationException} for an {@code OR} on a
     *         filter that is not nested or on the first filter nested to an entity when nested filters (a nested property name or a
     *         nested path) are combined with filters that are not nested or are nested to another entity (see "Filter Arguments" in
     *         the class documentation)
     * @see #count(Class)
     * @see org.neo4j.ogm.cypher.Filter
     */
    public long count(final Class<?> targetClass, final Iterable<Filter> filters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filters, cs.filters);

        // WHY: OGM resolves the filters it is given in place, and only Filters.add indexes them (the filters of a plain list
        // share one parameter name); copies indexed by position avoid both without touching the caller's objects (FilterCopier)
        final Iterable<Filter> indexedFilters = FilterCopier.indexedCopiesOf(filters, relationshipEntityInfoOrNull(targetClass));

        return withSession(session -> session.count(targetClass, indexedFilters));
    }

    /**
     * Returns the metadata of {@code targetClass} if the session factory maps it as a relationship entity, otherwise
     * {@code null} (also when the metadata is unavailable or cannot classify it; Neo4j-OGM then reports any problem itself).
     */
    private ClassInfo relationshipEntityInfoOrNull(final Class<?> targetClass) {
        try {
            final MetaData metaData = sessionFactory.metaData();
            final ClassInfo classInfo = metaData == null ? null : metaData.classInfo(targetClass.getName());

            return classInfo != null && metaData.isRelationshipEntity(targetClass.getName()) ? classInfo : null;
        } catch (final RuntimeException e) {
            return null;
        }
    }

    /**
     * Counts all node or relationship entities mapped by the specified type.
     * <p>
     * This method counts the mapped entities without loading them into memory. For an unmapped
     * class, Neo4j-OGM returns {@code 0}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Count all persons in the database
     * long totalPersons = executor.count(Person.class);
     * System.out.println("Total persons: " + totalPersons);
     *
     * // Count all companies
     * long totalCompanies = executor.count(Company.class);
     *
     * // Use for database statistics
     * Map<String, Long> stats = new HashMap<>();
     * stats.put("persons", executor.count(Person.class));
     * stats.put("companies", executor.count(Company.class));
     * stats.put("projects", executor.count(Project.class));
     *
     * // Initialize a type when it has no data
     * if (executor.count(Person.class) == 0) {
     *     executor.save(new Person("First user", 30));
     * }
     * }</pre>
     *
     * @param targetClass the OGM-mapped class whose entities are counted
     * @return the total number of entities mapped by {@code targetClass}, or {@code 0} if the class
     *         is not mapped
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws RuntimeException if OGM cannot map the target class, the database cannot be reached, or Neo4j rejects the count query
     * @see #count(Class, Iterable)
     */
    public long count(final Class<?> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.countEntitiesOfType(targetClass));
    }

    /**
     * Returns the native Neo4j graph ID for {@code possibleEntity}, if it is an OGM-managed
     * entity.
     * <p>
     * Delegates to {@link Session#resolveGraphIdFor(Object)}. Because the executor uses a cleared
     * pooled session for the call, this only returns a non-null ID when the entity carries an ID
     * field that OGM has already populated (either because it was loaded from the database or
     * because a previous {@code save} assigned it). Transient objects that have never been saved
     * or that are not mapped at all return {@code null}. So does every instance of an entity class without a
     * native graph-ID field (one identified only by a primary index, such as an {@code @Id String} property),
     * even after it has been saved or loaded, because Neo4j-OGM resolves the ID only from that field.
     * <p>
     * Side effect: for a mapped entity whose native-ID field is still {@code null}, Neo4j-OGM writes a
     * temporary negative placeholder ID into that field (as {@code save} does for new entities) and this
     * method returns {@code null}; a later {@code save} still creates a new node and replaces the placeholder.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Person person = executor.load(Person.class, 123L);
     * Long graphId = executor.getGraphId(person); // native graph ID; may differ from a primary-index lookup value
     *
     * Person newPerson = new Person("John Doe");
     * executor.getGraphId(newPerson);                // null - not yet saved (newPerson.getId() is now a negative placeholder)
     * executor.save(newPerson);                      // post-state: newPerson now has a generated id
     * Long savedId = executor.getGraphId(newPerson); // assigned by Neo4j
     * }</pre>
     *
     * @param possibleEntity an object that may or may not be an OGM-mapped entity; may be
     *                       {@code null}, in which case {@code null} is returned
     * @return the native Neo4j graph ID for the entity, or {@code null} if {@code possibleEntity}
     *         is not a mapped/managed entity with an assigned ID, or its class has no native graph-ID field
     * @throws RuntimeException if OGM cannot read or convert the mapped graph identifier of {@code possibleEntity}
     * @see #load(Class, Serializable)
     */
    public Long getGraphId(final Object possibleEntity) throws RuntimeException {
        return withSession(session -> session.resolveGraphIdFor(possibleEntity));
    }

    private Session getSession() {
        // Non-blocking: opening an OGM session is a cheap in-memory operation, so there is no point
        // waiting on an empty pool (nothing fills it except returns).
        Session session = sessionPool.poll();

        if (session == null) {
            session = openSession();
        }

        return session;
    }

    /**
     * Borrows a pooled session, applies {@code body} to it and returns the session to the pool with
     * try-with-resources semantics: if {@code body} throws, its exception always wins and whatever the
     * session return throws (an {@link Error} included) is attached to it as a suppressed exception; if
     * {@code body} completes normally, a failure of the session return propagates as it is.
     *
     * @param <T> the type returned by {@code body}
     * @param body the work to do with the borrowed session
     * @return the value produced by {@code body}
     */
    private <T> T withSession(final Function<? super Session, ? extends T> body) {
        final Session session = getSession();
        Throwable primary = null;

        try {
            return body.apply(session);
        } catch (final Throwable e) {
            primary = e;

            throw e;
        } finally {
            closeSession(session, primary);
        }
    }

    /**
     * {@link #withSession(Function)} for a {@code body} that produces no value.
     */
    private void runWithSession(final Consumer<? super Session> body) {
        final Session session = getSession();
        Throwable primary = null;

        try {
            body.accept(session);
        } catch (final Throwable e) {
            primary = e;

            throw e;
        } finally {
            closeSession(session, primary);
        }
    }

    /**
     * Returns a borrowed session to the pool (see {@link #closeSession(Session)}) on behalf of an operation
     * that threw {@code primary}, or that completed normally when {@code primary} is {@code null}.
     */
    private void closeSession(final Session session, final Throwable primary) {
        if (primary == null) {
            closeSession(session);

            return;
        }

        try {
            closeSession(session);
        } catch (final Throwable cleanupFailure) { // NOSONAR
            // WHY: this runs in the finally block of every borrowing operation, where Java's finally semantics would let
            // an Error escaping the session return (releaseDiscardedSession lets Errors through on purpose) replace the
            // operation's own exception; discardSession can only attach the rollback failure to that Error, never the
            // exception the operation threw. Mirror try-with-resources instead: the operation's exception always wins and
            // the clean-up failure survives as its suppressed exception.
            addSuppressedIfDistinct(primary, cleanupFailure);
        }
    }

    @SuppressWarnings("resource")
    private void closeSession(final Session session) {
        if (session != null) {
            // A run/call action may have left a transaction open (e.g. it threw between
            // beginTransaction() and tx.close()). Never pool a session with a live transaction:
            // roll it back, and discard the session entirely if that fails. On a nested
            // ("extended") OGM transaction - beginTransaction() called again on the same session -
            // each rollback()/close() pair only marks ROLLBACK_PENDING and pops one nesting level;
            // only the root-level pair actually rolls back, hence the loop.
            Transaction previousTx = null;
            int unwindCount = 0;
            int passCount = 0;

            for (;;) {
                final Transaction tx;

                try {
                    tx = session.getTransaction();
                } catch (final RuntimeException e) {
                    if (logger.isWarnEnabled()) {
                        logger.warn("Failed to inspect a returned session's transaction; discarding the session", e);
                    }

                    return;
                }

                if (tx == null) {
                    break;
                }

                final Transaction.Status status;

                try {
                    status = tx.status();
                } catch (final RuntimeException e) {
                    discardSession(session, tx,
                            "Failed to read the status of a transaction left on a returned session; discarding the session without a rollback", e);

                    return;
                }

                // WHY: the unwind limit must not cut short the unwinding of Neo4j-OGM's own nested transaction, or the
                // session is discarded with a detach only and the native transaction is never rolled back. For the same
                // AbstractTransaction instance as in the previous pass every pair makes progress: rollback(), close() and
                // status() are final there; below the root, rollback() only marks ROLLBACK_PENDING and close() decrements the
                // private extension counter, calling nothing else; at the root, rollback() hands the close to the
                // TransactionManager, whose close action marks the transaction ROLLEDBACK, and close() ends with status CLOSED,
                // either of which the terminal-state check below catches. Only a TransactionManager that re-extends the
                // transaction it is closing without running that close action can keep it open (a driver alone cannot: its
                // native rollback runs inside the close action); MAX_TX_UNWIND_PASSES bounds that case. Only a pass that this
                // does not cover - a Transaction of another kind, or a different instance than in the previous pass (a manager
                // handing out a new transaction each time) - counts toward MAX_TX_UNWIND_DEPTH.
                final boolean countsTowardUnwindLimit = !(tx instanceof AbstractTransaction) || tx != previousTx;

                // A custom TransactionManager or already-closed Transaction that stays attached instead of clearing
                // getTransaction() must neither receive rollback() in a terminal state nor spin forever in finally.
                if (status == Transaction.Status.CLOSED || status == Transaction.Status.ROLLEDBACK || status == Transaction.Status.COMMITTED
                        || (countsTowardUnwindLimit && unwindCount >= MAX_TX_UNWIND_DEPTH) || passCount >= maxTxUnwindPasses) {
                    discardSession(session, tx,
                            "A transaction left on a returned session stayed attached in a terminal state or past the unwind limit;"
                                    + " discarding the session without a further rollback",
                            new IllegalStateException("Transaction on returned session did not detach during cleanup (status=" + status + ", unwindCount="
                                    + unwindCount + ", passCount=" + passCount + ")"));

                    return;
                }

                try {
                    tx.rollback();
                } catch (final RuntimeException e) {
                    try {
                        // OGM close() commits COMMIT_PENDING; cleanup must never turn a failed rollback into a commit.
                        if (tx.status() != Transaction.Status.COMMIT_PENDING) {
                            tx.close();
                        }
                    } catch (final RuntimeException closeFailure) {
                        if (closeFailure != e) {
                            e.addSuppressed(closeFailure);
                        }
                    }

                    discardSession(session, tx, "Failed to roll back a transaction left open on a returned session; discarding the session", e);

                    return;
                }

                try {
                    tx.close();
                } catch (final RuntimeException e) {
                    discardSession(session, tx, "Failed to close a rolled-back transaction left on a returned session; discarding the session", e);

                    return;
                }

                if (countsTowardUnwindLimit) {
                    unwindCount++;
                }

                passCount++;
                previousTx = tx;
            }

            try {
                session.clear();
            } catch (final RuntimeException e) {
                if (logger.isWarnEnabled()) {
                    logger.warn("Failed to clear a returned session; discarding the session", e);
                }

                return;
            }

            // WHY: a separate try so a failed reset is logged as what it is, not as a failed clear().
            try {
                // WHY: Neo4j-OGM stores the bookmark of the last committed transaction on the session (5.0.x
                // AbstractTransactionManager.bookmark -> withBookmark), and only getLastBookmark() reads it back; neo4j-ogm-core
                // never sends it with a later transaction. Without the reset, a run(...)/call(...) callback that borrows this pooled
                // session would get an unrelated earlier operation's bookmark from getLastBookmark().
                session.withBookmark(null);
            } catch (final RuntimeException e) {
                if (logger.isWarnEnabled()) {
                    logger.warn("Failed to reset the bookmark of a returned session; discarding the session", e);
                }

                return;
            }

            if (!PrimaryIdCache.clear(session)) {
                return;
            }

            sessionPool.offer(session); //NOSONAR
        }
    }

    /**
     * Discards a returned session whose leftover transaction could not be rolled back (or closed), or stayed attached in a
     * terminal state or past {@link #MAX_TX_UNWIND_DEPTH} counted unwinds (only unwinds of a transaction that is not Neo4j-OGM's
     * {@link AbstractTransaction}, or of a different instance than in the previous unwind, count) or past
     * {@link #MAX_TX_UNWIND_PASSES} unwinds in all, or whose status could not be read:
     * releases it through {@link #releaseDiscardedSession} and logs {@code reason} with {@code failure} (every secondary
     * failure attached), whatever the release did. An {@code Error} thrown by the release leaves this method
     * with {@code failure} attached as a suppressed exception; {@link #closeSession(Session, Throwable)} then
     * lets it propagate only when the operation that borrowed the session completed normally, otherwise it
     * becomes a suppressed exception of the operation's own exception.
     *
     * @param reason the warning logged with {@code failure}; each call site states what actually went wrong (only the
     *            failed-{@code rollback()} site says a rollback failed - the status-read and terminal/unwind-limit sites
     *            never attempted one)
     */
    private static void discardSession(final Session session, final Transaction tx, final String reason, final RuntimeException failure) {
        try {
            releaseDiscardedSession(session, tx, failure);
        } catch (final Error releaseError) {
            // WHY: releaseDiscardedSession lets an Error propagate on purpose, but the Error must not erase the
            // clean-up failure it interrupted: attach it as suppressed (it is the reason the release ran at all).
            addSuppressedIfDistinct(releaseError, failure);

            throw releaseError;
        } finally {
            // WHY: in finally, not after the release, so the clean-up failure is still logged when the release
            // throws an Error; otherwise it would only survive as a suppressed exception of that Error.
            if (logger.isWarnEnabled()) {
                logger.warn(reason, failure);
            }
        }
    }

    /**
     * Best-effort release of a session that is being discarded because its leftover transaction
     * could not be cleaned up (see {@link #discardSession}). Never throws a {@code RuntimeException}: secondary runtime failures are
     * attached to {@code failure} (which the caller logs) so they cannot replace the operation's own
     * exception. An {@code Error} is deliberately not caught: it propagates out of the clean-up, past the
     * rest of this release (a failed detach is then not followed by {@code clear()}), and the caller
     * ({@link #discardSession}) attaches {@code failure} to it as a suppressed exception and still logs
     * {@code failure}. Such an {@code Error} reaches the executor's caller only when the operation that
     * borrowed the session completed normally; if the operation itself threw, the {@code Error} is attached
     * to that exception as a suppressed exception instead (see {@link #closeSession(Session, Throwable)}).
     * Nothing in here commits: the detach runs with a no-op callback.
     */
    private static void releaseDiscardedSession(final Session session, final Transaction tx, final RuntimeException failure) {
        // WHY: OGM's DefaultTransactionManager removes a transaction from its per-manager ThreadLocal
        // only after the native rollback/commit succeeded, so after a failed rollback the stale
        // transaction stays registered. Its value chain (tx -> manager -> ThreadLocal key) keeps the
        // weakly-referenced key alive, so the entry is never expunged and would pin this discarded
        // session - mapping context and native transaction included - for the thread's lifetime.
        // 1) Detach it through the public TransactionManager.close(tx, callback) contract: with a
        //    no-op callback nothing is rolled back or committed (no COMMIT_PENDING commit), the
        //    transaction is just unregistered from the current thread. getTransactionManager() is
        //    documented by OGM as safe to use after down-casting to Neo4jSession.
        if (session instanceof final Neo4jSession neo4jSession) {
            try {
                final TransactionManager txManager = neo4jSession.getTransactionManager();

                // Skip if a close() retry already deregistered it (close() would throw "not current").
                if (txManager != null && txManager.getCurrentTransaction() == tx) {
                    txManager.close(tx, listener -> {
                        // intentionally empty: detach only, do not touch the native transaction
                    });
                }
            } catch (final RuntimeException detachFailure) {
                addSuppressedIfDistinct(failure, detachFailure);
            }
        }

        // 2) Release the mapping context even when the session itself stays reachable (e.g. a
        //    non-Neo4jSession implementation, or a failed detach).
        try {
            session.clear();
        } catch (final RuntimeException clearFailure) {
            addSuppressedIfDistinct(failure, clearFailure);
        }
    }

    private static void addSuppressedIfDistinct(final Throwable failure, final Throwable other) {
        if (other != failure) {
            failure.addSuppressed(other);
        }
    }

    /**
     * Empties the primary-index-to-graph-ID cache of a returned {@link Neo4jSession}, which {@link Session#clear()} keeps.
     */
    private static final class PrimaryIdCache {
        // WHY: MappingContext.clear() (Neo4j-OGM 5.0.7-5.0.11) empties every register except primaryIdToNativeId, which maps
        // an entity's label and primary-index value to its native graph ID. On a pooled, never-discarded session it grows with
        // every primary-indexed entity loaded or saved, and it outlives the nodes. For a class without a native-ID field
        // (primary index only) OGM takes the graph ID from it: after such a node was deleted, a save of an entity with the
        // same primary-index value was compiled as an update of the stale ID (MATCH (n) WHERE ID(n) = ..., so nothing was
        // written, or a node that reused the ID was overwritten) instead of a MERGE, and a delete deleted by the stale ID
        // without reloading. OGM has no API to clear it, so it is cleared reflectively; a session whose cache cannot be
        // cleared is not pooled, so every operation then runs on a fresh session. Either way a later call behaves like a
        // fresh OGM session: a save of such an entity is a MERGE on its primary-index value and all its labels (documented
        // on save(Object), including the duplicate node after a label was added since the load).
        private static final Field PRIMARY_ID_TO_NATIVE_ID_FIELD = primaryIdToNativeIdField();

        private PrimaryIdCache() {
        }

        /**
         * Returns {@code true} if {@code session} may be pooled: its cache was cleared, or it is not a {@link Neo4jSession}.
         */
        static boolean clear(final Session session) {
            if (!(session instanceof final Neo4jSession neo4jSession)) {
                return true;
            }

            if (PRIMARY_ID_TO_NATIVE_ID_FIELD == null) {
                return false;
            }

            try {
                ((Map<?, ?>) PRIMARY_ID_TO_NATIVE_ID_FIELD.get(neo4jSession.context())).clear();

                return true;
            } catch (final IllegalAccessException | RuntimeException e) {
                if (logger.isWarnEnabled()) {
                    logger.warn("Failed to clear the primary-index cache of a returned session; discarding the session", e);
                }

                return false;
            }
        }

        private static Field primaryIdToNativeIdField() {
            try {
                final Field field = MappingContext.class.getDeclaredField("primaryIdToNativeId");

                if (Map.class.isAssignableFrom(field.getType()) && !Modifier.isStatic(field.getModifiers())) {
                    field.setAccessible(true);

                    return field;
                }
            } catch (final NoSuchFieldException | RuntimeException e) {
                logger.warn("Cannot access the primary-index cache of a Neo4j-OGM MappingContext; sessions are not pooled", e);

                return null;
            }

            logger.warn("Neo4j-OGM's MappingContext.primaryIdToNativeId is not an instance Map; sessions are not pooled");

            return null;
        }
    }

    /**
     * Copies the filter arguments of {@link #count(Class, Iterable)} and of the {@code Filter}/{@code Filters} overloads of
     * {@code loadAll} before they are handed to Neo4j-OGM.
     */
    private static final class FilterCopier {
        // WHY: Neo4j-OGM mutates the filters it is given: it resolves them in place against the loaded/counted class (owner
        // type, @Property name, converter, relationship details; for a relationship entity it also rewrites the first boolean
        // operator and the nested path), and a single Filter passed to loadAll is re-indexed to 0 by Filters.add. A caller's
        // filter then keeps the first class's resolution, and a Filters object it belongs to sends two filters under one
        // <property>_<index> parameter (the last value wins: silently wrong results). Only Filters.add assigns the index, so
        // the filters of a plain list all keep index 0 and collide the same way, and new Filters(filters) would re-index -
        // and so mutate - the caller's filters. Faithful copies are handed to OGM instead. Filter (5.0.7-5.0.11) offers no copy API
        // and no getter for its comparison function, so the function is read reflectively, and only when Filter and
        // NestedPathSegment declare exactly the fields of 5.0.7-5.0.11 (unchanged across them): a copy made under another layout could silently drop state
        // that a different OGM version renders. Sharing the function is faithful for every FilterFunction, OGM's or a custom
        // one: the 5.0.x interface hands it the rendering filter's parameter namer and value transformer on each call.
        private static final Set<String> FILTER_FIELDS = Set.of("index", "propertyName", "booleanOperator", "negated", "ownerEntityType",
                "nestedEntityTypeLabel", "nestedPropertyName", "nestedPropertyType", "relationshipType", "relationshipDirection", "propertyConverter",
                "nestedRelationshipEntity", "function", "nestedPath");

        private static final Set<String> SEGMENT_FIELDS = Set.of("propertyName", "propertyType", "relationshipType", "relationshipDirection",
                "nestedEntityTypeLabel", "nestedRelationshipEntity");

        /** {@code Filter.function}, or {@code null} when filters cannot be copied faithfully (filters are then passed on as they are). */
        private static final Field FUNCTION_FIELD = functionField();

        private FilterCopier() {
        }

        /**
         * Returns a new {@code Filters} object of copies of the filters of {@code filters} (a {@link Filters} object or any
         * other iterable), indexed by position, or the original filter objects when the input is empty or a filter cannot
         * be copied faithfully. General iterables are first snapshotted; collections and {@code Filters} retain their identity
         * on this fallback path.
         *
         * @param relationshipEntity the metadata of the counted/loaded class if it is a relationship entity, otherwise
         *        {@code null} (see {@link #resetFirstNodeFilterOperators(Filters, ClassInfo)})
         */
        static Iterable<Filter> indexedCopiesOf(final Iterable<Filter> filters, final ClassInfo relationshipEntity) {
            final Iterable<Filter> replayable;

            if (filters instanceof Collection<?> || filters instanceof Filters) {
                replayable = filters;
            } else {
                // Copying may stop at an unsupported filter. Preserve a single-use iterable before that
                // inspection so the fallback cannot silently drop the prefix or reuse an exhausted iterator.
                final List<Filter> snapshot = new ArrayList<>();
                filters.forEach(snapshot::add);
                replayable = snapshot;
            }

            final Filters copies = copiesOrNull(replayable, relationshipEntity);

            return copies == null ? replayable : copies;
        }

        /**
         * {@link #indexedCopiesOf(Iterable, ClassInfo)} for the {@code Filters} argument of {@code loadAll}, which may be {@code null}
         * (returned as it is).
         */
        static Filters copiesOf(final Filters filters, final ClassInfo relationshipEntity) {
            if (filters == null) {
                return null;
            }

            final Filters copies = copiesOrNull(filters, relationshipEntity);

            return copies == null ? filters : copies;
        }

        /**
         * Returns a copy of {@code filter}, or {@code filter} itself when it cannot be copied faithfully (Neo4j-OGM then
         * resolves and re-indexes it in place, as it always has).
         */
        static Filter copyOrSelf(final Filter filter) {
            final Filter copy = FUNCTION_FIELD == null ? null : copyOf(filter, false);

            return copy == null ? filter : copy;
        }

        private static Filters copiesOrNull(final Iterable<Filter> filters, final ClassInfo relationshipEntity) {
            if (FUNCTION_FIELD == null || (filters instanceof final Collection<?> c && c.isEmpty()) || (filters instanceof final Filters f && f.isEmpty())) {
                return null;
            }

            final Filters copies = new Filters();

            for (final Filter filter : filters) {
                final Filter copy = copyOf(filter, !copies.isEmpty());

                // All or nothing: adding an uncopyable original to the new Filters object would re-index it.
                if (copy == null) {
                    return null;
                }

                copies.add(copy);
            }

            if (copies.isEmpty()) {
                return null;
            }

            if (relationshipEntity != null) {
                resetFirstNodeFilterOperators(copies, relationshipEntity);
            }

            return copies;
        }

        /**
         * Resets an {@code AND} to {@code NONE} on the first copy that filters on the start node, and on the first copy that
         * filters on the end node, of the relationship entity {@code relationshipEntity} (copies with a nested property name
         * but no nested path).
         *
         * <p>WHY: Neo4j-OGM (5.0.7-5.0.11, {@code FilteredQueryBuilder.constructRelationshipQuery}) moves such filters into a
         * start-node and an end-node group and writes each group's first operator verbatim:
         * {@code ( AND n.name = ... ) AND r0.years > ...} for an ordinary {@code [years > 1, AND owner.name = 'bob']} chain, which
         * Neo4j rejects. With {@code NONE} the start-node group needs no operator, and Neo4j-OGM itself writes the
         * {@code AND} before an end-node group whose first operator is {@code NONE}, so the Cypher is valid and every condition
         * stays conjunctive. Only {@code AND} is reset: an {@code OR} there is rejected by Neo4j-OGM with an
         * {@link UnsupportedOperationException} or written verbatim.</p>
         *
         * <p>The groups are determined as Neo4j-OGM determines them ({@code SessionDelegate.updateRelationship}): the nested
         * property name is resolved case-insensitively ({@code ClassInfo.relationshipFieldByName}), and a filter whose field
         * resolves to the {@code OUTGOING} direction (see {@link #isOutgoing(FieldInfo)}: an {@code @StartNode} field or an
         * {@code OUTGOING} {@code @Relationship} field without {@code @EndNode}) is in the start-node group, any other in the
         * end-node group. Resetting a filter that is not first in its group would make Neo4j-OGM throw a
         * {@code MissingOperatorException}, so nothing is reset when a node filter names an owner type other than the
         * relationship entity, or a name that resolves to no field (Neo4j-OGM then fails or groups the filters itself).</p>
         */
        private static void resetFirstNodeFilterOperators(final Filters copies, final ClassInfo relationshipEntity) {
            final List<Filter> nodeFilters = new ArrayList<>(4);
            final List<Boolean> startNodeGroups = new ArrayList<>(4);

            for (final Filter copy : copies) {
                if (!isNodeFilter(copy)) {
                    continue;
                }

                if (copy.getOwnerEntityType() != null && !relationshipEntity.name().equals(copy.getOwnerEntityType().getName())) {
                    return;
                }

                final FieldInfo field = relationshipEntity.relationshipFieldByName(copy.getNestedPropertyName());

                if (field == null) {
                    return;
                }

                nodeFilters.add(copy);
                startNodeGroups.add(isOutgoing(field));
            }

            boolean startNodeGroupSeen = false;
            boolean endNodeGroupSeen = false;

            for (int i = 0, size = nodeFilters.size(); i < size; i++) {
                final boolean first;

                if (startNodeGroups.get(i)) {
                    first = !startNodeGroupSeen;
                    startNodeGroupSeen = true;
                } else {
                    first = !endNodeGroupSeen;
                    endNodeGroupSeen = true;
                }

                if (first && nodeFilters.get(i).getBooleanOperator() == BooleanOperator.AND) {
                    nodeFilters.get(i).setBooleanOperator(BooleanOperator.NONE);
                }
            }
        }

        /**
         * Returns {@code true} if Neo4j-OGM 5.0.x resolves a nested filter on {@code field} to {@code OUTGOING}, the start-node
         * group of {@code FilteredQueryBuilder}: as in {@code SessionDelegate.updateRelationship}, {@code @EndNode} wins over
         * {@code @StartNode}, which wins over the {@code @Relationship} direction ({@code UNDIRECTED} by default).
         */
        private static boolean isOutgoing(final FieldInfo field) {
            final ObjectAnnotations annotations = field.getAnnotations();

            if (annotations == null || annotations.get(EndNode.class) != null) {
                return false;
            }

            if (annotations.get(StartNode.class) != null) {
                return true;
            }

            final AnnotationInfo relationship = annotations.get(Relationship.class);

            return relationship != null
                    && Relationship.Direction.OUTGOING.name().equals(relationship.get(Relationship.DIRECTION, Relationship.Direction.UNDIRECTED.name()));
        }

        /** Returns {@code true} for a filter on a property of a nested entity that has no deep nested path. */
        private static boolean isNodeFilter(final Filter filter) {
            return filter.isNested() && !filter.isDeepNested();
        }

        /**
         * Copies every field of {@code filter} except its index (and its {@code BooleanOperator} when the copy is a
         * standalone or leading filter, where a leftover {@code AND}/{@code OR} from an earlier {@code Filters} chain
         * would make Neo4j-OGM emit invalid Cypher on nested relationship-entity filters or reject conjunctive nested
         * node filters as {@code OR}), or returns {@code null} for a {@code null} filter (Neo4j-OGM's
         * {@code NullPointerException} is kept) and for a {@code Filter} or {@code NestedPathSegment} subclass, whose
         * additional state or overridden rendering a plain copy would lose.
         */
        private static Filter copyOf(final Filter filter, final boolean keepBooleanOperator) {
            if (filter == null || filter.getClass() != Filter.class) {
                return null;
            }

            final List<Filter.NestedPathSegment> nestedPath = filter.getNestedPath();
            Filter.NestedPathSegment[] nestedPathCopy = null;

            if (nestedPath != null) {
                nestedPathCopy = new Filter.NestedPathSegment[nestedPath.size()];

                for (int i = 0; i < nestedPathCopy.length; i++) {
                    final Filter.NestedPathSegment segment = nestedPath.get(i);

                    if (segment == null || segment.getClass() != Filter.NestedPathSegment.class) {
                        return null;
                    }

                    // WHY: OGM resolves the segments in place (relationship type/direction, entity label), so they are copied too
                    final Filter.NestedPathSegment segmentCopy = new Filter.NestedPathSegment(segment.getPropertyName(), segment.getPropertyType());
                    segmentCopy.setRelationshipType(segment.getRelationshipType());
                    segmentCopy.setRelationshipDirection(segment.getRelationshipDirection());
                    segmentCopy.setNestedEntityTypeLabel(segment.getNestedEntityTypeLabel());
                    segmentCopy.setNestedRelationshipEntity(segment.isNestedRelationshipEntity());
                    nestedPathCopy[i] = segmentCopy;
                }
            }

            final FilterFunction<?> function;

            try {
                function = (FilterFunction<?>) FUNCTION_FIELD.get(filter);
            } catch (final IllegalAccessException e) {
                return null;
            }

            // WHY: the function is shared, not copied: OGM's functions are immutable (ignoreCase() replaces the filter's
            // function) and are handed the rendering filter's own parameter namer, so the copy renders with its own index
            final Filter copy = new Filter(filter.getPropertyName(), function);

            if (keepBooleanOperator) {
                copy.setBooleanOperator(filter.getBooleanOperator());
            }

            copy.setNegated(filter.isNegated());
            copy.setOwnerEntityType(filter.getOwnerEntityType());
            copy.setNestedEntityTypeLabel(filter.getNestedEntityTypeLabel());
            copy.setNestedPropertyName(filter.getNestedPropertyName());
            copy.setNestedPropertyType(filter.getNestedPropertyType());
            copy.setRelationshipType(filter.getRelationshipType());
            copy.setRelationshipDirection(filter.getRelationshipDirection());
            copy.setPropertyConverter(filter.getPropertyConverter());
            copy.setNestedRelationshipEntity(filter.isNestedRelationshipEntity());

            if (nestedPathCopy != null) {
                copy.setNestedPath(nestedPathCopy);
            }

            return copy;
        }

        private static Field functionField() {
            try {
                if (!FILTER_FIELDS.equals(instanceFieldNames(Filter.class)) || !SEGMENT_FIELDS.equals(instanceFieldNames(Filter.NestedPathSegment.class))) {
                    logger.warn("Neo4j-OGM's Filter or Filter.NestedPathSegment class does not have the fields of Neo4j-OGM 5.0.7-5.0.11;"
                            + " loadAll and count pass their filter arguments to Neo4j-OGM as they are, which resolves and re-indexes them in"
                            + " place, and filters on the same property in a plain iterable share one Cypher parameter");

                    return null;
                }

                final Field field = Filter.class.getDeclaredField("function");
                field.setAccessible(true);

                return field;
            } catch (final NoSuchFieldException | RuntimeException e) {
                logger.warn("Cannot read the comparison function of a Neo4j-OGM Filter; loadAll and count pass their filter arguments to"
                        + " Neo4j-OGM as they are, which resolves and re-indexes them in place, and filters on the same property in a plain"
                        + " iterable share one Cypher parameter", e);

                return null;
            }
        }

        private static Set<String> instanceFieldNames(final Class<?> cls) {
            final Field[] declaredFields = cls.getDeclaredFields();
            final Set<String> names = N.newHashSet(declaredFields.length);

            for (final Field field : declaredFields) {
                if (!Modifier.isStatic(field.getModifiers()) && !field.isSynthetic()) {
                    names.add(field.getName());
                }
            }

            return names;
        }
    }

}
