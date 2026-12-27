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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import org.neo4j.ogm.annotation.Property;
import org.neo4j.ogm.context.MappingContext;
import org.neo4j.ogm.cypher.Filter;
import org.neo4j.ogm.cypher.Filters;
import org.neo4j.ogm.cypher.query.Pagination;
import org.neo4j.ogm.cypher.query.SortClause;
import org.neo4j.ogm.cypher.query.SortOrder;
import org.neo4j.ogm.exception.core.MappingException;
import org.neo4j.ogm.exception.core.MissingOperatorException;
import org.neo4j.ogm.metadata.AnnotationInfo;
import org.neo4j.ogm.metadata.ClassInfo;
import org.neo4j.ogm.metadata.FieldInfo;
import org.neo4j.ogm.metadata.MetaData;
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
 *       If the queue is full, or the operation left more than 1024 nodes or more than 1024 relationships in the session's
 *       mapping context, the session is silently dropped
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
 *       reachable by the manager's thread-local state. If inspecting, rolling back or closing that transaction
 *       throws an {@code Error}, the executor attempts this release without retrying the transaction operation.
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
 * <p>An {@code ids} or {@code objects} overload keeps every loaded entity whose ID was requested, even one that Neo4j-OGM
 * loaded only as a relation of another entity. The result can then exceed the page size or depart from the
 * {@link SortOrder}. This can happen for a node-entity class with a negative {@code depth}, or with any {@code depth} but
 * {@code 0} if the session uses {@link org.neo4j.ogm.session.LoadStrategy#PATH_LOAD_STRATEGY}, and for a relationship-entity
 * class with any positive {@code depth}. The class-based overloads return only the entities of the page, in order.</p>
 *
 * <h2>Reloading Objects</h2>
 * <p>A {@code loadAll(Collection, ...)} overload loads all its objects with one query, by the label or relationship type of
 * their topmost superclass. A node and a relationship cannot be reloaded together, even when one class extends the other.
 * In particular, Neo4j-OGM treats an unannotated subclass of a relationship entity as a node and reloads it by its node labels.
 * If none of the objects can have the root label or type, or if that class has no ID, their nearest common class
 * with an ID and a label or type of all of them is used instead. This is the case below an abstract class without
 * {@code @NodeEntity} or {@code @RelationshipEntity}, such as a common base class that only holds the ID, and for
 * relationship entities whose topmost superclass has another type. If there
 * is no such common class, as for a {@code Person} and a {@code Company} below that base class, a {@link MappingException} is
 * thrown: reload the objects of each class separately. Do so too for relationship entities if only some of them have the type
 * of their topmost superclass, since the others are not found.</p>
 *
 * <h2>Sort Order</h2>
 * <p>Each name in a {@link SortOrder} is one property. A Java field name, ignoring case, takes precedence over a stored name
 * and stands for the {@code @Property} name of the field. A name without such a field, or of a field without
 * {@code @Property}, is sent as given, so its case must match the graph. The name is quoted in the Cypher text, so give it
 * without backticks, and use explicit Cypher to sort by an expression such as {@code location.x}. An {@code objects} overload
 * looks a name up in the classes of the objects, in their order, and uses the first field it finds.</p>
 *
 * <h2 id="filter-arguments">Filter arguments</h2>
 * <p>{@code loadAll} and {@link #count(Class, Iterable)} normally send independent copies of
 * {@link Filter} and {@link Filters} arguments. Neo4j-OGM resolves property names, converters,
 * relationship directions and nested paths in place. The copies let a caller reuse the original
 * filters with another class. Each copy has its own parameter index, even for a plain list containing
 * two comparisons on the same property. The built-in point-distance functions use fixed keys
 * such as {@code lat} and {@code ogmPoint}. Repeating the same function in one query adds a prefix
 * ({@code d1_}, {@code d2_}, ...) to each subsequent set of keys. This prefix applies only to
 * parameters. It leaves stored property names and custom sessions' node identifiers intact. A native point comparison
 * requires a nonempty property name. The first or only filter ignores any operator left over
 * from a previous chain. The operators of the other filters combine them as one Cypher expression,
 * in which {@code AND} binds more tightly than {@code OR}: {@code a.or(b).and(c)} means
 * {@code a OR (b AND c)}. A single-use iterable passed to {@code count} is consumed once.</p>
 *
 * <p>Use Java property names or stored {@code @Property} names with the corresponding
 * Java values. An exact Java field name takes precedence over an exact stored name, followed by
 * OGM's case-insensitive Java field lookup. Supply the exact name when more than one field
 * matches ignoring case. An explicit filter converter takes precedence over the mapped converter.
 * A comparison on a converted collection or array passes the entire property to the converter.
 * With {@code IN}, supply a sequence of complete property values. It remains a sequence
 * even when there is only one candidate. With
 * {@link org.neo4j.ogm.cypher.function.ContainsAnyComparison ContainsAnyComparison}, a collection
 * or array converter must produce a collection or array on the graph side. A converter that
 * encodes the entire collection as a string is suitable for equality or {@code IN}.</p>
 * <p>A custom {@link org.neo4j.ogm.cypher.function.FilterFunction FilterFunction} chooses
 * which arguments to pass to its value transformer. For a converted collection or array,
 * an argument assignable to the declared property type goes to the converter as one value.
 * Other arguments use OGM's usual transformation. To compare several candidates, pass each
 * complete property value to the transformer separately.</p>
 * <p>A custom session can apply {@link Filter#ignoreCase()} to a copied comparison using
 * {@code EQUALS}, {@code CONTAINING}, {@code STARTING_WITH} or {@code ENDING_WITH}.
 * The copy keeps its mapped property name and converter. The caller's filter stays unchanged.</p>
 * <p>Use literal stored names, including Unicode characters, percent signs and backticks.
 * A backslash followed by {@code b}, {@code f}, {@code n}, {@code r}, {@code t}, {@code u},
 * a backtick or another backslash has inconsistent meanings across OGM comparisons. Mapped filters
 * reject those sequences with {@link UnsupportedOperationException}. Use explicit Cypher for
 * such names. Other backslashes remain literal.</p>
 *
 * <h3>Nested comparisons</h3>
 * <p>Specify a direct nested property or a path. Providing both is invalid.
 * Supply each relationship field name and target type. The final type determines the
 * stored property name and the value converter. For example, if a pet's {@code title}
 * maps to {@code pet_title}, filtering an owner's pets by {@code title} compares
 * {@code pet_title} even when the owner has its own {@code title} field.</p>
 * <p>When a path ends on a relationship entity, its type must match the last field's
 * relationship type. If the path continues through a relationship entity, follow an
 * outgoing relationship to its {@code @EndNode}, or an incoming relationship to its
 * {@code @StartNode}. OGM uses a single directed edge for the two steps. Use explicit
 * Cypher to return to the source or to traverse an undirected edge through its entity.</p>
 * <p>When matching nodes, the direct form and a path of one step to the same field
 * use the same predicate group. Field lookup ignores case. If any operator is {@code OR},
 * all predicates must belong to one group. OGM conjoins separate {@code MATCH} clauses.
 * Distinct longer paths with the same terminal field and label can also share a
 * single alias in OGM. This can also happen when the label of a node matches a
 * relationship type in another path. The executor rejects combinations that would share
 * an alias with {@link UnsupportedOperationException}. Use explicit Cypher to bind separate aliases.</p>
 *
 * <h3>Relationship entities</h3>
 * <p>The active OGM session supplies the mappings. A custom {@link Session} can use the factory's
 * metadata. When a custom session's factory cannot classify the target, the session receives
 * ordinary filter copies without mapping adjustments. The executor looks up the first relationship
 * field on the filter's explicit owner, or on the target class when the owner is absent.
 * Field names are matched ignoring case.
 * {@code @EndNode} takes precedence over {@code @StartNode}, which takes precedence over
 * {@code @Relationship} direction. An outgoing field belongs to the start node. Other fields
 * belong to the end node.</p>
 * <p>OGM emits the start-node predicates before the end-node predicates and uses the first nested
 * filter to choose the match direction. When only the end node is filtered, a one-step path binds
 * that node before matching the incoming relationship. Direct predicates and explicit paths on
 * each endpoint form separate groups in OGM. The first filter of each group may omit its operator.
 * Subsequent filters in that group require {@code AND} or {@code OR}.</p>
 * <p>For direct endpoints and one-step paths, {@code AND} binds more tightly than {@code OR}.
 * The executor can reorder whole alternatives while keeping each conjunction together.
 * For example, {@code to.name = 'a' OR from.name = 'b' AND to.name = 'c'} can be rendered as
 * {@code (from.name = 'b' AND to.name = 'c') OR to.name = 'a'} when both nodes have the same label.
 * OGM combines the endpoint expression with predicates on the relationship itself using {@code AND}.
 * Mixing these groups in an expression containing {@code OR} requires explicit Cypher.</p>
 * <p>Use explicit Cypher when a filter combination cannot be represented with these rules.
 * Unsupported combinations raise {@link UnsupportedOperationException} before dispatch.</p>
 * <ul>
 *   <li>A nested field that matches multiple relationship fields ignoring case. OGM resolves
 *       these names again without regard to case, so even exact spelling is ambiguous.</li>
 *   <li>Two or more alternatives that each test both endpoints, such as
 *       {@code (from.name = 'a' AND to.name = 'b') OR (from.name = 'c' AND to.name = 'd')}.</li>
 *   <li>A disjunction involving a path of more than one step, or a disjunction between
 *       a relationship property and an endpoint.</li>
 *   <li>A disjunction across labels that Neo4j-OGM rejects, such as a start-node criterion
 *       joined by {@code OR} to an end-node criterion of a different type.</li>
 *   <li>A disjunction across both endpoints with an alternative that has no filter on an endpoint, if another alternative
 *       filters that endpoint by a type narrower than the endpoint field's own type (such as {@code Employee} for a
 *       {@code Person} field) and another mapped type of that field lacks the label. OGM requires the label in every
 *       alternative, which would leave out matches.</li>
 *   <li>A nested filter on, or a path through, an abstract class or interface without {@code @NodeEntity}, which has no
 *       label. Only the first step of a longer path from a relationship entity can name such a type, unless the last item
 *       of this list applies.</li>
 *   <li>Different labels for the same endpoint when OGM needs to bind a path or the
 *       executor needs to reorder alternatives. This includes mixing a type with a label and an
 *       abstract type without one, in either order. With direct conjunctions OGM uses the
 *       label of the first filter for each endpoint.</li>
 *   <li>Distinct paths from one endpoint that OGM groups under the same terminal alias.</li>
 *   <li>A path of more than one step whose first step names a type narrower than the endpoint field's own type (such as
 *       {@code Employee} for a {@code Person} field), if another mapped type of that field lacks the label of the step but
 *       can have the relationship of the second step, in the same direction and to a node with the second step's label. OGM
 *       drops the label of the first step, so these other types would match too. This is accepted when another filter on the
 *       same endpoint, joined by {@code AND}, supplies the label: a direct or one-step filter, or a longer path that only
 *       types with that label can have.</li>
 * </ul>
 *
 * <h3>Copying limits</h3>
 * <p>The executor passes the original filters to OGM when it encounters a {@link Filter} subclass,
 * a {@link Filter.NestedPathSegment} subclass or a {@code null} element. It also uses this fallback and logs
 * a warning if the OGM field layout differs from versions 5.0.7 through 5.0.11 or the private
 * comparison function is inaccessible. In this case OGM may modify the original arguments. Multiple
 * unindexed filters on the same property can share a parameter, leaving only the last value.
 * Use explicit Cypher for custom filters that depend on the copying or mapping rules above.</p>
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

    /** The depth of the Neo4j-OGM overloads that take none. */
    private static final int DEFAULT_LOAD_DEPTH = 1;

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

    /**
     * The most nodes, and the most relationships, a mapping context may hold for its session to be pooled again. Neo4j-OGM keeps
     * these in several hash maps, and {@code HashMap.clear()} keeps a table at the size it has grown to: it stays allocated,
     * and every later {@code clear()} walks all of it (more than a millisecond per operation after one load of 100,000
     * nodes). Above roughly this size opening a new session is cheaper than clearing the old one again and again.
     */
    private static final int MAX_POOLED_CONTEXT_SIZE = 1024;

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
     * @throws IllegalArgumentException if {@code sessionFactory} is {@code null} or {@code maxTxUnwindPasses} is not positive
     */
    Neo4jExecutor(final SessionFactory sessionFactory, final int maxTxUnwindPasses) throws IllegalArgumentException {
        N.checkArgNotNull(sessionFactory, cs.sessionFactory);
        N.checkArgPositive(maxTxUnwindPasses, "maxTxUnwindPasses");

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
     * @param sortOrder the sort order specification for results; must not be {@code null} when {@code targetClass} is mapped
     *                  (see "Sort Order" and "Null Arguments" in the class documentation)
     * @return collection of loaded entities sorted as specified, may be empty if no entities are found
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws NullPointerException thrown by Neo4j-OGM if {@code sortOrder} (or {@code ids}) is {@code null} and {@code targetClass} is a mapped entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, SortOrder, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final SortOrder sortOrder)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, resolveSortOrder(session, targetClass, sortOrder)));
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
     * @param sortOrder the sort order specification for results; must not be {@code null} when {@code targetClass} is mapped
     *                  (see "Sort Order" and "Null Arguments" in the class documentation)
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of loaded entities with relationships, sorted as specified
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; also thrown by Neo4j-OGM if {@code depth} is negative for a
     *         relationship-entity class
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} for a
     *         relationship-entity class
     * @throws NullPointerException thrown by Neo4j-OGM if {@code sortOrder} (or {@code ids}) is {@code null} and {@code targetClass} is a mapped entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, SortOrder)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final SortOrder sortOrder, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, resolveSortOrder(session, targetClass, sortOrder), depth));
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
     * @param sortOrder the sort order specification for results; must not be {@code null} when {@code targetClass} is mapped
     *                  (see "Sort Order" and "Null Arguments" in the class documentation)
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return collection of loaded, sorted entities for the specified page
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}
     * @throws NullPointerException thrown by Neo4j-OGM if {@code sortOrder} (or {@code ids}) is {@code null} and {@code targetClass} is a mapped entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final SortOrder sortOrder,
            final Pagination pagination) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, resolveSortOrder(session, targetClass, sortOrder), pagination));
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
     * @param sortOrder the sort order specification for results; must not be {@code null} when {@code targetClass} is mapped
     *                  (see "Sort Order" and "Null Arguments" in the class documentation)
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
     * @throws NullPointerException thrown by Neo4j-OGM if {@code sortOrder} (or {@code ids}) is {@code null} and {@code targetClass} is a mapped entity class
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Class, Collection, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Collection<? extends Serializable> ids, final SortOrder sortOrder,
            final Pagination pagination, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, ids, resolveSortOrder(session, targetClass, sortOrder), pagination, depth));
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
     * @return collection of reloaded entities with current database state (see "Reloading Objects" in
     *         the class documentation)
     * @throws MappingException if the objects have no common class that all of them can be loaded by (see "Reloading Objects" in
     *         the class documentation)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, int)
     */
    public <T> Collection<T> loadAll(final Collection<T> objects) throws RuntimeException {
        return withSession(session -> reload(session, objects, new SortOrder(), null, DEFAULT_LOAD_DEPTH, () -> session.loadAll(objects)));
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
     * @return collection of reloaded entities with relationships and current database state (see "Reloading Objects" in
     *         the class documentation)
     * @throws IllegalArgumentException thrown by Neo4j-OGM if {@code depth} is negative and {@code objects} is a non-empty collection of
     *         relationship entities
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} and
     *         {@code objects} is a non-empty collection of relationship entities
     * @throws MappingException if the objects have no common class that all of them can be loaded by (see "Reloading Objects" in
     *         the class documentation)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection)
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final int depth) throws IllegalArgumentException, RuntimeException {
        return withSession(session -> reload(session, objects, new SortOrder(), null, depth, () -> session.loadAll(objects, depth)));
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
     * @param sortOrder the sort order specification for results; must not be {@code null} when {@code objects} is non-empty
     *                  (ignored when {@code objects} is {@code null} or empty; see "Sort Order" and "Null Arguments" in the class
     *                  documentation)
     * @return collection of reloaded, sorted entities with current database state (see "Reloading Objects" in
     *         the class documentation)
     * @throws NullPointerException thrown by Neo4j-OGM if {@code sortOrder} is {@code null} and {@code objects} is a non-empty collection of
     *         mapped entities
     * @throws MappingException if the objects have no common class that all of them can be loaded by (see "Reloading Objects" in
     *         the class documentation)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, SortOrder, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final SortOrder sortOrder) throws RuntimeException {
        return withSession(session -> {
            final SortOrder resolved = resolveSortOrder(session, objects, sortOrder);

            return reload(session, objects, resolved, null, DEFAULT_LOAD_DEPTH, () -> session.loadAll(objects, resolved));
        });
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
     * @param sortOrder the sort order specification for results; must not be {@code null} when {@code objects} is non-empty
     *                  (ignored when {@code objects} is {@code null} or empty; see "Sort Order" and "Null Arguments" in the class
     *                  documentation)
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return collection of reloaded, sorted entities with relationships (see "Reloading Objects" in
     *         the class documentation)
     * @throws IllegalArgumentException thrown by Neo4j-OGM if {@code depth} is negative and {@code objects} is a non-empty collection of
     *         relationship entities
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} and
     *         {@code objects} is a non-empty collection of relationship entities
     * @throws NullPointerException thrown by Neo4j-OGM if {@code sortOrder} is {@code null} and {@code objects} is a non-empty collection of
     *         mapped entities
     * @throws MappingException if the objects have no common class that all of them can be loaded by (see "Reloading Objects" in
     *         the class documentation)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, SortOrder)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final SortOrder sortOrder, final int depth)
            throws IllegalArgumentException, RuntimeException {
        return withSession(session -> {
            final SortOrder resolved = resolveSortOrder(session, objects, sortOrder);

            return reload(session, objects, resolved, null, depth, () -> session.loadAll(objects, resolved, depth));
        });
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
     * @return paginated collection of reloaded entities with current database state (see "Reloading Objects" in
     *         the class documentation)
     * @throws MappingException if the objects have no common class that all of them can be loaded by (see "Reloading Objects" in
     *         the class documentation)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final Pagination pagination) throws RuntimeException {
        return withSession(session -> reload(session, objects, new SortOrder(), pagination, DEFAULT_LOAD_DEPTH, () -> session.loadAll(objects, pagination)));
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
     * @return paginated collection of reloaded entities with relationships (see "Reloading Objects" in
     *         the class documentation)
     * @throws IllegalArgumentException thrown by Neo4j-OGM if {@code depth} is negative and {@code objects} is a non-empty collection of
     *         relationship entities
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} and
     *         {@code objects} is a non-empty collection of relationship entities
     * @throws MappingException if the objects have no common class that all of them can be loaded by (see "Reloading Objects" in
     *         the class documentation)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, Pagination)
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        return withSession(session -> reload(session, objects, new SortOrder(), pagination, depth, () -> session.loadAll(objects, pagination, depth)));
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
     * @param sortOrder the sort order specification for results; must not be {@code null} when {@code objects} is non-empty
     *                  (ignored when {@code objects} is {@code null} or empty; see "Sort Order" and "Null Arguments" in the class
     *                  documentation)
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @return paginated collection of reloaded, sorted entities (see "Reloading Objects" in
     *         the class documentation)
     * @throws NullPointerException thrown by Neo4j-OGM if {@code sortOrder} is {@code null} and {@code objects} is a non-empty collection of
     *         mapped entities
     * @throws MappingException if the objects have no common class that all of them can be loaded by (see "Reloading Objects" in
     *         the class documentation)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final SortOrder sortOrder, final Pagination pagination) throws RuntimeException {
        return withSession(session -> {
            final SortOrder resolved = resolveSortOrder(session, objects, sortOrder);

            return reload(session, objects, resolved, pagination, DEFAULT_LOAD_DEPTH, () -> session.loadAll(objects, resolved, pagination));
        });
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
     * @param sortOrder the sort order specification for results; must not be {@code null} when {@code objects} is non-empty
     *                  (ignored when {@code objects} is {@code null} or empty; see "Sort Order" and "Null Arguments" in the class
     *                  documentation)
     * @param pagination pagination settings (page number and size, or an explicit offset); may be
     *                   {@code null} for no pagination
     * @param depth the depth of relationships to load: for a node-entity class {@code 0} = the node only, a positive value = that many
     *              hops, any negative value (e.g. {@code -1}) = unlimited; a relationship-entity class, which is always loaded with its
     *              start and end nodes, needs a positive value (see "Load Depth" in the class documentation)
     * @return paginated collection of reloaded, sorted entities with relationships (see "Reloading Objects" in
     *         the class documentation)
     * @throws IllegalArgumentException thrown by Neo4j-OGM if {@code depth} is negative and {@code objects} is a non-empty collection of
     *         relationship entities
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException thrown by Neo4j-OGM, before querying, if {@code depth} is {@code 0} and
     *         {@code objects} is a non-empty collection of relationship entities
     * @throws NullPointerException thrown by Neo4j-OGM if {@code sortOrder} is {@code null} and {@code objects} is a non-empty collection of
     *         mapped entities
     * @throws MappingException if the objects have no common class that all of them can be loaded by (see "Reloading Objects" in
     *         the class documentation)
     * @throws RuntimeException if OGM cannot map the requested entities or identifiers, the database cannot be reached, or Neo4j rejects the
     *         load query
     * @see #loadAll(Collection, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Collection<T> objects, final SortOrder sortOrder, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        return withSession(session -> {
            final SortOrder resolved = resolveSortOrder(session, objects, sortOrder);

            return reload(session, objects, resolved, pagination, depth, () -> session.loadAll(objects, resolved, pagination, depth));
        });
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
     * Filter impossible = new Filter("name", ComparisonOperator.EQUALS, "no-such-name");
     * Collection<Person> none = executor.loadAll(Person.class, impossible); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter a single criterion. A copied filter ignores a leading {@code AND} or {@code OR}
     *               from an earlier chain. See <a href="#filter-arguments">filter arguments</a> for copying limits.
     * @return collection of entities matching the filter criteria, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}, or if the filter is invalid
     * @throws UnsupportedOperationException if OGM cannot represent the filter name or path unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filter, int)
     * @see org.neo4j.ogm.cypher.Filter
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        return withSession(session -> session.loadAll(targetClass, copyFilter(session, targetClass, filter)));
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
     * Filter impossible = new Filter("name", ComparisonOperator.EQUALS, "no-such-name");
     * Collection<Person> none = executor.loadAll(Person.class, impossible, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter a single criterion. A copied filter ignores a leading {@code AND} or {@code OR}
     *               from an earlier chain. See <a href="#filter-arguments">filter arguments</a> for copying limits.
     * @param depth number of hops to load. For nodes, zero loads the node alone and a negative value
     *              loads all reachable levels. Relationship entities require a positive depth.
     * @return collection of filtered entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}, if a relationship entity has a negative depth,
     *         or if the filter is invalid
     * @throws UnsupportedOperationException if OGM cannot represent the filter name or path unambiguously
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException if a relationship entity is loaded with depth zero
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filter)
     * @see org.neo4j.ogm.cypher.Filter
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        return withSession(session -> session.loadAll(targetClass, copyFilter(session, targetClass, filter), depth));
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
     * Filter impossible = new Filter("name", ComparisonOperator.EQUALS, "no-such-name");
     * Collection<Person> none = executor.loadAll(Person.class, impossible, byName); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter a single criterion. A copied filter ignores a leading {@code AND} or {@code OR}
     *               from an earlier chain. See <a href="#filter-arguments">filter arguments</a> for copying limits.
     * @param sortOrder result order, or {@code null} to omit sorting
     * @return collection of filtered, sorted entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}, or if the filter is invalid
     * @throws UnsupportedOperationException if OGM cannot represent the filter name or path unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filter, SortOrder, int)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final SortOrder sortOrder)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        return withSession(session -> session.loadAll(targetClass, copyFilter(session, targetClass, filter), sortOrder));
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
     * Filter impossible = new Filter("name", ComparisonOperator.EQUALS, "no-such-name");
     * Collection<Person> none = executor.loadAll(Person.class, impossible, byName, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filter a single criterion. A copied filter ignores a leading {@code AND} or {@code OR}
     *               from an earlier chain. See <a href="#filter-arguments">filter arguments</a> for copying limits.
     * @param sortOrder result order, or {@code null} to omit sorting
     * @param depth number of hops to load. For nodes, zero loads the node alone and a negative value
     *              loads all reachable levels. Relationship entities require a positive depth.
     * @return collection of filtered, sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}, if a relationship entity has a negative depth,
     *         or if the filter is invalid
     * @throws UnsupportedOperationException if OGM cannot represent the filter name or path unambiguously
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException if a relationship entity is loaded with depth zero
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filter, SortOrder)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final SortOrder sortOrder, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        return withSession(session -> session.loadAll(targetClass, copyFilter(session, targetClass, filter), sortOrder, depth));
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
     * @param filter a single criterion. A copied filter ignores a leading {@code AND} or {@code OR}
     *               from an earlier chain. See <a href="#filter-arguments">filter arguments</a> for copying limits.
     * @param pagination page or offset and size, or {@code null} to omit pagination
     * @return paginated collection of filtered entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}, or if the filter is invalid
     * @throws UnsupportedOperationException if OGM cannot represent the filter name or path unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filter, Pagination, int)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        return withSession(session -> session.loadAll(targetClass, copyFilter(session, targetClass, filter), pagination));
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
     * @param filter a single criterion. A copied filter ignores a leading {@code AND} or {@code OR}
     *               from an earlier chain. See <a href="#filter-arguments">filter arguments</a> for copying limits.
     * @param pagination page or offset and size, or {@code null} to omit pagination
     * @param depth number of hops to load. For nodes, zero loads the node alone and a negative value
     *              loads all reachable levels. Relationship entities require a positive depth.
     * @return paginated collection of filtered entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}, if a relationship entity has a negative depth,
     *         or if the filter is invalid
     * @throws UnsupportedOperationException if OGM cannot represent the filter name or path unambiguously
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException if a relationship entity is loaded with depth zero
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filter, Pagination)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        return withSession(session -> session.loadAll(targetClass, copyFilter(session, targetClass, filter), pagination, depth));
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
     * @param filter a single criterion. A copied filter ignores a leading {@code AND} or {@code OR}
     *               from an earlier chain. See <a href="#filter-arguments">filter arguments</a> for copying limits.
     * @param sortOrder result order, or {@code null} to omit sorting
     * @param pagination page or offset and size, or {@code null} to omit pagination
     * @return paginated collection of filtered, sorted entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}, or if the filter is invalid
     * @throws UnsupportedOperationException if OGM cannot represent the filter name or path unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filter, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final SortOrder sortOrder, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        return withSession(session -> session.loadAll(targetClass, copyFilter(session, targetClass, filter), sortOrder, pagination));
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
     * @param filter a single criterion. A copied filter ignores a leading {@code AND} or {@code OR}
     *               from an earlier chain. See <a href="#filter-arguments">filter arguments</a> for copying limits.
     * @param sortOrder result order, or {@code null} to omit sorting
     * @param pagination page or offset and size, or {@code null} to omit pagination
     * @param depth number of hops to load. For nodes, zero loads the node alone and a negative value
     *              loads all reachable levels. Relationship entities require a positive depth.
     * @return paginated collection of filtered, sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} or {@code filter} is {@code null}, if a relationship entity has a negative depth,
     *         or if the filter is invalid
     * @throws UnsupportedOperationException if OGM cannot represent the filter name or path unambiguously
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException if a relationship entity is loaded with depth zero
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filter, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.Filter
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filter filter, final SortOrder sortOrder, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filter, cs.filter);

        return withSession(session -> session.loadAll(targetClass, copyFilter(session, targetClass, filter), sortOrder, pagination, depth));
    }

    /**
     * Loads entities of the specified type from Neo4j that match the given multiple filter criteria.
     * <p>
     * This method retrieves entities that satisfy the logical expression encoded by the
     * {@link Filters} object. Use {@link Filters#and(Filter)} and {@link Filters#or(Filter)} to set
     * the operator between each filter after the first and the filter before it. The operators are not
     * applied left to right: as in Cypher, {@code AND} binds more tightly than {@code OR}, so
     * {@code a.or(b).and(c)} matches {@code a OR (b AND c)}, not {@code (a OR b) AND c}.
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
     * Filters impossible = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, "none"));
     * Collection<Person> none = executor.loadAll(Person.class, impossible); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters criteria to combine. A {@code null} or empty set applies no filter.
     *                See <a href="#filter-arguments">filter arguments</a> for copying, ordering and supported combinations.
     * @return collection of entities matching the combined filter expression, possibly empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, or if a filter is invalid
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filters, int)
     * @see #loadAll(Class, Filter)
     * @see org.neo4j.ogm.cypher.Filters
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, copyFilters(session, targetClass, filters)));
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
     * Filters impossible = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, "none"));
     * Collection<Person> none = executor.loadAll(Person.class, impossible, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters criteria to combine. A {@code null} or empty set applies no filter.
     *                See <a href="#filter-arguments">filter arguments</a> for copying, ordering and supported combinations.
     * @param depth number of hops to load. For nodes, zero loads the node alone and a negative value
     *              loads all reachable levels. Relationship entities require a positive depth.
     * @return collection of filtered entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if a relationship entity has a negative depth,
     *         or if a filter is invalid
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException if a relationship entity is loaded with depth zero
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filters)
     * @see org.neo4j.ogm.cypher.Filters
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final int depth) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, copyFilters(session, targetClass, filters), depth));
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
     * Filters impossible = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, "none"));
     * Collection<Person> none = executor.loadAll(Person.class, impossible, byName); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters criteria to combine. A {@code null} or empty set applies no filter.
     *                See <a href="#filter-arguments">filter arguments</a> for copying, ordering and supported combinations.
     * @param sortOrder result order, or {@code null} to omit sorting
     * @return collection of filtered, sorted entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, or if a filter is invalid
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filters, SortOrder, int)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final SortOrder sortOrder)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, copyFilters(session, targetClass, filters), sortOrder));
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
     * Filters impossible = new Filters().add(new Filter("name", ComparisonOperator.EQUALS, "none"));
     * Collection<Person> none = executor.loadAll(Person.class, impossible, byName, 1); // returns empty collection
     * }</pre>
     *
     * @param <T> the mapped entity type
     * @param targetClass the OGM-mapped entity class to load
     * @param filters criteria to combine. A {@code null} or empty set applies no filter.
     *                See <a href="#filter-arguments">filter arguments</a> for copying, ordering and supported combinations.
     * @param sortOrder result order, or {@code null} to omit sorting
     * @param depth number of hops to load. For nodes, zero loads the node alone and a negative value
     *              loads all reachable levels. Relationship entities require a positive depth.
     * @return collection of filtered, sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if a relationship entity has a negative depth,
     *         or if a filter is invalid
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException if a relationship entity is loaded with depth zero
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filters, SortOrder)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.SortOrder
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final SortOrder sortOrder, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, copyFilters(session, targetClass, filters), sortOrder, depth));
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
     * @param filters criteria to combine. A {@code null} or empty set applies no filter.
     *                See <a href="#filter-arguments">filter arguments</a> for copying, ordering and supported combinations.
     * @param pagination page or offset and size, or {@code null} to omit pagination
     * @return paginated collection of filtered entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, or if a filter is invalid
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filters, Pagination, int)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, copyFilters(session, targetClass, filters), pagination));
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
     * @param filters criteria to combine. A {@code null} or empty set applies no filter.
     *                See <a href="#filter-arguments">filter arguments</a> for copying, ordering and supported combinations.
     * @param pagination page or offset and size, or {@code null} to omit pagination
     * @param depth number of hops to load. For nodes, zero loads the node alone and a negative value
     *              loads all reachable levels. Relationship entities require a positive depth.
     * @return paginated collection of filtered entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if a relationship entity has a negative depth,
     *         or if a filter is invalid
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException if a relationship entity is loaded with depth zero
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filters, Pagination)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, copyFilters(session, targetClass, filters), pagination, depth));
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
     * @param filters criteria to combine. A {@code null} or empty set applies no filter.
     *                See <a href="#filter-arguments">filter arguments</a> for copying, ordering and supported combinations.
     * @param sortOrder result order, or {@code null} to omit sorting
     * @param pagination page or offset and size, or {@code null} to omit pagination
     * @return paginated collection of filtered, sorted entities, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, or if a filter is invalid
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filters, SortOrder, Pagination, int)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final SortOrder sortOrder, final Pagination pagination)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, copyFilters(session, targetClass, filters), sortOrder, pagination));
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
     * @param filters criteria to combine. A {@code null} or empty set applies no filter.
     *                See <a href="#filter-arguments">filter arguments</a> for copying, ordering and supported combinations.
     * @param sortOrder result order, or {@code null} to omit sorting
     * @param pagination page or offset and size, or {@code null} to omit pagination
     * @param depth number of hops to load. For nodes, zero loads the node alone and a negative value
     *              loads all reachable levels. Relationship entities require a positive depth.
     * @return paginated collection of filtered, sorted entities with relationships, may be empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if a relationship entity has a negative depth,
     *         or if a filter is invalid
     * @throws org.neo4j.ogm.exception.core.InvalidDepthException if a relationship entity is loaded with depth zero
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if OGM cannot map the request or the database query fails
     * @see #loadAll(Class, Filters, SortOrder, Pagination)
     * @see org.neo4j.ogm.cypher.Filters
     * @see org.neo4j.ogm.cypher.query.SortOrder
     * @see org.neo4j.ogm.cypher.query.Pagination
     */
    public <T> Collection<T> loadAll(final Class<T> targetClass, final Filters filters, final SortOrder sortOrder, final Pagination pagination, final int depth)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return withSession(session -> session.loadAll(targetClass, copyFilters(session, targetClass, filters), sortOrder, pagination, depth));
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
     * Counts matching nodes or relationships without loading the entities.
     *
     * <p>Each copied filter gets its own Cypher parameter index. For example, a list of
     * lower and upper age bounds uses {@code age_0} and {@code age_1}. An iterable other
     * than a {@link Collection} or {@link Filters} is materialized once so a single-use
     * iterator also works when a filter cannot be copied. See
     * <a href="#filter-arguments">filter arguments</a> for nested properties, Boolean
     * operators and cases in which OGM receives the original filters.</p>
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
     * @param filters criteria to combine. Pass an empty iterable to count all entities of this type.
     * @return the number of mapped entities that match the filters
     * @throws IllegalArgumentException if {@code targetClass} or {@code filters} is {@code null}, or a filter is invalid
     * @throws MissingOperatorException if a later filter in a group has no operator
     * @throws UnsupportedOperationException if OGM cannot represent a name, path or combination of filters unambiguously
     * @throws RuntimeException if the type is unmapped, the filters cannot be resolved, or the query fails.
     *         For an unmapped type, the unfiltered {@link #count(Class)} returns zero.
     * @see #count(Class)
     * @see org.neo4j.ogm.cypher.Filter
     */
    public long count(final Class<?> targetClass, final Iterable<Filter> filters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(filters, cs.filters);

        return withSession(session -> session.count(targetClass, copyCountFilters(session, targetClass, filters)));
    }

    private Iterable<Filter> copyCountFilters(final Session session, final Class<?> targetClass, final Iterable<Filter> filters) {
        return (filters instanceof final Collection<?> c && c.isEmpty()) || (filters instanceof final Filters f && f.isEmpty()) ? filters
                : Neo4jFilters.indexedCopiesOf(filters, targetClass, filterMetadata(session));
    }

    private MetaData filterMetadata(final Session session) {
        // Resolve fields against the same mapping that will render the Cypher. A pooled session can
        // still have usable metadata when a custom factory exposes a different view or no view at all.
        if (session instanceof final Neo4jSession neo4j) {
            return neo4j.metaData();
        }

        try {
            return sessionFactory.metaData();
        } catch (final RuntimeException e) {
            // A custom Session need not expose OGM metadata. It can still process the copied filters.
            return null;
        }
    }

    private Filters copyFilters(final Session session, final Class<?> targetClass, final Filters filters) {
        return filters == null || filters.isEmpty() ? filters : Neo4jFilters.copiesOf(filters, targetClass, filterMetadata(session));
    }

    /**
     * Resolves and quotes the names of the sort order of a load by IDs. Neo4j-OGM does so for its other loads, but copies the
     * names of this one to the Cypher text as they are.
     */
    private SortOrder resolveSortOrder(final Session session, final Class<?> targetClass, final SortOrder sortOrder) {
        if (sortOrder == null || !sortOrder.hasSortClauses()) {
            return sortOrder;
        }

        final ClassInfo target = Neo4jFilters.targetInfo(filterMetadata(session), targetClass);

        return target == null ? sortOrder : resolveSortOrder(List.of(target), sortOrder);
    }

    /**
     * Like {@link #resolveSortOrder(Session, Class, SortOrder)}, for the classes of the objects: the class Neo4j-OGM loads them
     * by is the root of their hierarchy, which lacks the fields of its subclasses.
     */
    private SortOrder resolveSortOrder(final Session session, final Collection<?> objects, final SortOrder sortOrder) {
        if (sortOrder == null || !sortOrder.hasSortClauses() || objects == null) {
            return sortOrder;
        }

        final MetaData metadata = filterMetadata(session);
        final List<ClassInfo> types = objects.stream()
                .filter(Objects::nonNull)
                .map(Object::getClass)
                .distinct()
                .map(cls -> Neo4jFilters.targetInfo(metadata, cls))
                .filter(Objects::nonNull)
                .toList();

        return types.isEmpty() ? sortOrder : resolveSortOrder(types, sortOrder);
    }

    /**
     * Loads {@code objects} by {@code ogmLoad}, or by their IDs and a common class if Neo4j-OGM would find none of them.
     *
     * <p><b>WHY:</b> Neo4j-OGM loads objects by the label or relationship type of their topmost superclass. An abstract base class
     * that only holds the ID has none, so the result was empty and no query was sent.</p>
     */
    @SuppressWarnings("unchecked")
    private static <T> Collection<T> reload(final Session session, final Collection<T> objects, final SortOrder sortOrder, final Pagination pagination,
            final int depth, final Supplier<Collection<T>> ogmLoad) {
        final ClassInfo type = session instanceof final Neo4jSession neo4j && N.notEmpty(objects) ? typeToReloadBy(neo4j, objects) : null;

        if (type == null) {
            return ogmLoad.get();
        }

        // An unsorted result follows the order of the IDs, as in LoadByInstancesDelegate, whose steps these are.
        final Function<Object, java.util.Optional<Object>> idReader = type.getPrimaryIndexOrIdReader();
        final Set<Serializable> ids = new LinkedHashSet<>();

        for (final T object : objects) {
            idReader.apply(object).ifPresent(id -> ids.add((Serializable) id));
        }

        return session.loadAll((Class<T>) type.getUnderlyingClass(), ids, sortOrder, pagination, depth);
    }

    /** Returns the class to load {@code objects} by, or {@code null} if Neo4j-OGM finds some of them itself or rejects them. */
    private static ClassInfo typeToReloadBy(final Neo4jSession session, final Collection<?> objects) {
        final MetaData metadata = session.metaData();
        final List<ClassInfo> types = objects.stream()
                .map(it -> it == null ? null : it.getClass().getName())
                .distinct()
                .map(name -> name == null ? null : metadata.classInfo(name))
                .toList();
        final List<ClassInfo> roots = types.stream().map(Neo4jExecutor::topmostSuperclass).distinct().toList();
        final ClassInfo root = roots.getFirst();

        // Even a partial match is unsafe across entity kinds. A node ID can identify an unrelated relationship and vice versa.
        if (roots.size() > 1 || root == null || types.stream().allMatch(type -> type.isRelationshipEntity() == root.isRelationshipEntity())
                && types.stream().anyMatch(type -> isFoundBy(session, root, type))) {
            return null;
        }

        for (ClassInfo type = types.getFirst(); type != null; type = type.directSuperclass()) {
            final ClassInfo common = type;

            if (types.stream().allMatch(it -> common.getUnderlyingClass().isAssignableFrom(it.getUnderlyingClass()) && isFoundBy(session, common, it))) {
                return common;
            }
        }

        throw new MappingException("Cannot reload objects of " + types.stream().map(it -> it.getUnderlyingClass().getName()).toList()
                + " together, because they have no common class with an ID and a label or relationship type of all of them. Reload the objects of each class separately");
    }

    private static ClassInfo topmostSuperclass(final ClassInfo type) {
        ClassInfo result = type;

        while (result != null && result.directSuperclass() != null) {
            result = result.directSuperclass();
        }

        return result;
    }

    /**
     * Tells whether a load by {@code superclass} finds the entities of {@code type}. Both classes must map to the same kind of
     * graph entity. A node has the labels of all its superclasses,
     * but a relationship has only the type of its own class. Neo4j-OGM reads the IDs with {@code superclass}, so that class must
     * have an ID field.
     */
    private static boolean isFoundBy(final Neo4jSession session, final ClassInfo superclass, final ClassInfo type) {
        if (superclass.isRelationshipEntity() != type.isRelationshipEntity()) {
            return false;
        }

        final java.util.Optional<String> labelsOrType = session.determineLabelsOrTypeForLoading(superclass.getUnderlyingClass());

        return labelsOrType.isPresent() && (superclass.hasPrimaryIndexField() || superclass.hasIdentityField())
                && (!type.isRelationshipEntity() || labelsOrType.equals(session.determineLabelsOrTypeForLoading(type.getUnderlyingClass())));
    }

    private static SortOrder resolveSortOrder(final List<ClassInfo> types, final SortOrder sortOrder) {
        final List<SortClause> clauses = new ArrayList<>(sortOrder.sortClauses().size());

        for (final SortClause clause : sortOrder.sortClauses()) {
            final String[] names = clause.getProperties().clone();
            for (int i = 0; i < names.length; i++) {
                names[i] = quote(storedName(types, names[i]));
            }
            clauses.add(clause.fromResolvedProperties(names));
        }

        return SortOrder.fromSortClauses(clauses);
    }

    private static String storedName(final List<ClassInfo> types, final String name) {
        for (final ClassInfo type : types) {
            final FieldInfo field = type.propertyFieldByName(name);
            if (field != null) {
                final AnnotationInfo property = field.getAnnotations().get(Property.class);
                return property == null ? name : property.get(Property.NAME, field.getName());
            }
        }

        return name;
    }

    private static String quote(final String name) {
        // Neo4j decodes Unicode escapes before it looks for quotes: a backslash and "u0060" would end the quoted name like a
        // backtick and turn the rest of the name into Cypher. Encoding the backslash itself keeps such a name literal.
        final String literal = name.contains("\\u") ? name.replace("\\", "\\u005C") : name;

        return "`" + literal.replace("`", "``") + "`";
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
     * pooled session for the call, this only returns a non-{@code null} ID when the entity carries an ID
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

    private Filter copyFilter(final Session session, final Class<?> targetClass, final Filter filter) {
        return Neo4jFilters.copyOf(filter, targetClass, filterMetadata(session));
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
        withSession(session -> {
            body.accept(session);

            return null;
        });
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
                } catch (final Error error) {
                    throw releaseAfterTransactionError(session, tx, error);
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
                } catch (final Error error) {
                    throw releaseAfterTransactionError(session, tx, error);
                } catch (final RuntimeException e) {
                    final String reason = "Failed to roll back a transaction left open on a returned session; discarding the session";

                    try {
                        // OGM close() commits COMMIT_PENDING; cleanup must never turn a failed rollback into a commit.
                        if (tx.status() != Transaction.Status.COMMIT_PENDING) {
                            tx.close();
                        }
                    } catch (final RuntimeException closeFailure) {
                        addSuppressedIfDistinct(e, closeFailure);
                    } catch (final Error closeError) {
                        // Match discardSession's contract: an Error from post-rollback status()/close()
                        // must not lose the rollback failure or skip detaching/clearing the discarded session.
                        addSuppressedIfDistinct(closeError, e);

                        try {
                            releaseDiscardedSession(session, tx, e);
                        } catch (final Error releaseError) {
                            addSuppressedIfDistinct(closeError, releaseError);
                        } finally {
                            if (logger.isWarnEnabled()) {
                                logger.warn(reason, e);
                            }
                        }

                        throw closeError;
                    }

                    discardSession(session, tx, reason, e);

                    return;
                }

                try {
                    tx.close();
                } catch (final Error error) {
                    throw releaseAfterTransactionError(session, tx, error);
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

            // Read before clear(), which empties the context but keeps its grown tables.
            final boolean oversized = ContextMaps.isOversized(session);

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

            if (oversized || !ContextMaps.clearPrimaryIds(session)) {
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
     * @param session the borrowed session being discarded
     * @param tx the leftover transaction still attached to {@code session}
     * @param reason the warning logged with {@code failure}; each call site states what actually went wrong (only the
     *            failed-{@code rollback()} site says a rollback failed - the status-read and terminal/unwind-limit sites
     *            never attempted one)
     * @param failure the runtime failure describing why {@code session} is being discarded; any secondary runtime
     *            clean-up failures are attached to it as suppressed exceptions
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

    // A driver Error can leave the same OGM ThreadLocal as a failed rollback. Detach without a
    // close() retry (which could commit) and keep the original Error primary even if release fails.
    private static Error releaseAfterTransactionError(final Session session, final Transaction tx, final Error error) {
        try {
            releaseDiscardedSession(session, tx, error);
        } catch (final Error releaseError) {
            addSuppressedIfDistinct(error, releaseError);
        }
        return error;
    }

    /**
     * Best-effort release of a session that is being discarded because its leftover transaction
     * could not be cleaned up (see {@link #discardSession}). Never throws a {@code RuntimeException}: secondary runtime failures are
     * attached to {@code failure} so they cannot replace the operation's own
     * exception. An {@code Error} is deliberately not caught: it propagates out of the clean-up, past the
     * rest of this release (a failed detach is then not followed by {@code clear()}). The caller
     * preserves the first {@code Error} and attaches secondary failures as suppressed exceptions.
     * Such an {@code Error} reaches the executor's caller only when the operation that
     * borrowed the session completed normally; if the operation itself threw, the {@code Error} is attached
     * to that exception as a suppressed exception instead (see {@link #closeSession(Session, Throwable)}).
     * Nothing in here commits: the detach runs with a no-op callback.
     */
    private static void releaseDiscardedSession(final Session session, final Transaction tx, final Throwable failure) {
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
     * Reflective access to the maps of a returned {@link Neo4jSession}'s {@link MappingContext} that decide whether the session
     * may be pooled.
     */
    private static final class ContextMaps {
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
        private static final Field PRIMARY_ID_TO_NATIVE_ID_FIELD = mapField("primaryIdToNativeId", "sessions are not pooled");

        // Nodes by graph ID. OGM exposes the relationship register, but not the size of this one.
        private static final Field NODE_REGISTER_FIELD = mapField("nodeEntityRegister", "sessions that loaded many nodes stay pooled");

        private ContextMaps() {
        }

        /**
         * Returns {@code true} if the last operation left more than {@link #MAX_POOLED_CONTEXT_SIZE} nodes or relationships in
         * the mapping context of {@code session}, so that pooling it would cost more than opening a new session.
         */
        static boolean isOversized(final Session session) {
            if (!(session instanceof final Neo4jSession neo4jSession)) {
                return false;
            }

            try {
                final MappingContext context = neo4jSession.context();

                return context.getRelationships().size() > MAX_POOLED_CONTEXT_SIZE
                        || (NODE_REGISTER_FIELD != null && ((Map<?, ?>) NODE_REGISTER_FIELD.get(context)).size() > MAX_POOLED_CONTEXT_SIZE);
            } catch (final IllegalAccessException | RuntimeException e) {
                // Only an optimization: clearPrimaryIds() reports a context that cannot be read.
                return false;
            }
        }

        /**
         * Empties the primary-index-to-graph-ID cache of {@code session}, which {@link Session#clear()} keeps. Returns
         * {@code true} if {@code session} may be pooled: its cache was cleared, or it is not a {@link Neo4jSession}.
         */
        static boolean clearPrimaryIds(final Session session) {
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

        private static Field mapField(final String name, final String consequence) {
            try {
                final Field field = MappingContext.class.getDeclaredField(name);

                if (Map.class.isAssignableFrom(field.getType()) && !Modifier.isStatic(field.getModifiers())) {
                    field.setAccessible(true);

                    return field;
                }
            } catch (final NoSuchFieldException | RuntimeException e) {
                if (logger.isWarnEnabled()) {
                    logger.warn("Cannot access " + name + " of a Neo4j-OGM MappingContext; " + consequence, e);
                }

                return null;
            }

            if (logger.isWarnEnabled()) {
                logger.warn("Neo4j-OGM's MappingContext." + name + " is not an instance Map; " + consequence);
            }

            return null;
        }
    }

}
