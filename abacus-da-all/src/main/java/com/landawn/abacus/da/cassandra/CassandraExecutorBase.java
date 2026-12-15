/*
 * Copyright (C) 2024 HaiYang Li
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

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NAC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NLC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Clazz;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.SK;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.Throwables;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.Tuple.Tuple2;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalByte;
import com.landawn.abacus.util.u.OptionalChar;
import com.landawn.abacus.util.u.OptionalDouble;
import com.landawn.abacus.util.u.OptionalFloat;
import com.landawn.abacus.util.u.OptionalInt;
import com.landawn.abacus.util.u.OptionalLong;
import com.landawn.abacus.util.u.OptionalShort;
import com.landawn.abacus.util.function.ToBooleanFunction;
import com.landawn.abacus.util.function.ToByteFunction;
import com.landawn.abacus.util.function.ToCharFunction;
import com.landawn.abacus.util.function.ToDoubleFunction;
import com.landawn.abacus.util.function.ToFloatFunction;
import com.landawn.abacus.util.function.ToIntFunction;
import com.landawn.abacus.util.function.ToLongFunction;
import com.landawn.abacus.util.function.ToShortFunction;
import com.landawn.abacus.util.stream.Stream;

/**
 * Driver-agnostic base class shared by the synchronous {@link CassandraExecutor} (DataStax 4.x driver)
 * and the legacy {@code com.landawn.abacus.da.cassandra.v3.CassandraExecutor} (DataStax 3.x driver),
 * as well as their {@code Async*} counterparts.
 *
 * <p>The base implements the parts of the contract that do not depend on a particular driver release:
 * entity-to-CQL mapping, {@link CqlBuilder} integration, primary-key extraction, {@link Condition}
 * translation into {@code WHERE} clauses, and the common {@code queryForXxx}/{@code findFirst}/
 * {@code list}/{@code stream}/{@code count}/{@code exists}/{@code insert}/{@code update}/{@code delete}
 * façades. The concrete subclasses are responsible for the driver-specific pieces — opening sessions,
 * executing/preparing/binding statements, registering codecs, and shaping the result set.</p>
 *
 * <h2>Contract Honored By Subclasses</h2>
 * <ul>
 * <li><strong>Prepared statement cache:</strong> subclasses are expected to cache the
 *     {@code PreparedStatement} returned by their {@link #prepare(String)} implementation so that
 *     repeated calls with the same CQL string reuse a single prepared statement. The shipped executors
 *     cache only CQL text of at most {@link #POOLABLE_LENGTH} characters.</li>
 * <li><strong>ParsedCql cache:</strong> {@link #parseCql(String)} consults the optional
 *     {@link CqlMapper} first (allowing pre-registered, named CQL fragments) and falls back to
 *     {@link ParsedCql#parse(String)} for ad-hoc CQL. Subclasses should reuse the
 *     resulting {@link ParsedCql} where possible to avoid re-parsing.</li>
 * <li><strong>Codec registry:</strong> subclasses install the driver's codec registry so that
 *     entity properties and bound parameters round-trip through the configured codecs (including any
 *     custom user codecs).</li>
 * <li><strong>Entity-to-CQL mapping:</strong> entity properties are mapped to columns through the
 *     configured {@link NamingPolicy} (see below). Primary-key columns are discovered through
 *     {@code @Id} annotations or {@link #registerKeys(Class, Collection)}, or else by convention from a
 *     property named {@code id} (see {@link #getKeyNames(Class)}). A property whose type is a bean class, or a
 *     collection of a bean class, is a <i>sub-entity</i> unless it is annotated with {@code @Column}, and the
 *     generated statements leave it out without an error: an entity {@code insert} or {@code update} does not
 *     write it, and a query that selects all properties ({@code get}, {@code findFirst}, {@code list},
 *     {@code query} or {@code stream} with {@code null} {@code selectPropNames}) does not read it. Naming it
 *     explicitly renders the columns of its class under that class's table name (for a property of class
 *     {@code Addr}, {@code addr.street}), not a column of this table. Annotate a bean property that maps to a
 *     UDT (through a {@code UDTCodec}) or to a column of a registered type codec with {@code @Column}.</li>
 * <li><strong>{@code @Entity} Map subclasses:</strong> an {@code @Entity}-annotated {@link Map} subclass is treated as a
 *     Map, not a bean: its entries are its columns. {@code insert}/{@code update} write its entries (an entry key is a
 *     property name, mapped to a column through the naming policy), and a query that selects all properties for it
 *     renders {@code SELECT *}. Its getters are not columns, except that a key accessor (for example {@code getId()})
 *     still identifies the primary key. Reading rows into such a class does not map names back: each row's entries are
 *     keyed by the column names the server returns (under {@code SNAKE_CASE}, {@code first_name}, not the entry key
 *     {@code firstName} that was written), and {@code @Column} on the class's fields is not applied, so a getter that reads
 *     an entry under its property name, such as a key accessor of a renamed column, may return {@code null} after a read.</li>
 * </ul>
 *
 * <h2>Generic Type Parameters</h2>
 * <ul>
 * <li><strong>{@code RW}:</strong> driver row type (for example
 *     {@code com.datastax.oss.driver.api.core.cql.Row}).</li>
 * <li><strong>{@code RS}:</strong> driver result-set type, required to be {@code Iterable<RW>}
 *     (for example {@code com.datastax.oss.driver.api.core.cql.ResultSet}).</li>
 * <li><strong>{@code ST}:</strong> driver statement type (for example
 *     {@code com.datastax.oss.driver.api.core.cql.Statement}).</li>
 * <li><strong>{@code PS}:</strong> driver prepared-statement type.</li>
 * <li><strong>{@code BT}:</strong> driver batch type (for example
 *     {@code com.datastax.oss.driver.api.core.cql.BatchType}, an interface with the constants {@code LOGGED},
 *     {@code UNLOGGED} and {@code COUNTER}, or the 3.x driver's {@code BatchStatement.Type} enum).</li>
 * </ul>
 *
 * <h2>Parameter Binding</h2>
 * <ul>
 * <li><strong>Positional parameters:</strong> {@code SELECT * FROM users WHERE id = ?}</li>
 * <li><strong>Named parameters:</strong> {@code SELECT * FROM users WHERE id = :userId} (or {@code #{userId}}); values
 *     passed as separate arguments bind to the markers in their order, as positional ones do.</li>
 * <li><strong>Mapped queries:</strong> a query string that is the ID of a query in the executor's {@link CqlMapper} runs
 *     that query.</li>
 * <li><strong>Entity binding:</strong> a single bean argument supplies values for named placeholders
 *     by property name.</li>
 * <li><strong>Map binding:</strong> a single {@code Map<String, Object>} supplies values for named
 *     placeholders by key.</li>
 * <li><strong>Array/Collection binding:</strong> a single array or collection is unpacked
 *     positionally.</li>
 * </ul>
 *
 * <h2>Bind Value Conversion</h2>
 * <p>The shipped executors convert a bound value (a query parameter, a {@link Condition} or key value, or an entity
 * property written by {@code insert}/{@code update}) that its column's codec does not accept to the column's type, and reject
 * with {@link IllegalArgumentException} a conversion that would change the value instead of binding it: a number with a
 * fractional part for an integer column (for example {@code 1.5} for an {@code int} column), a finite number beyond the range
 * of a {@code float} or {@code double} column, a number for a {@code timestamp} column that is not a whole number of epoch
 * milliseconds within the {@code long} range (for example {@code 1.5}, {@code NaN} or {@code 1e30}), and text that is not valid
 * base64 for a {@code blob} column. A number out of an
 * integer column's range, or a {@code NaN} or infinite value for it or for a {@code decimal} column, fails with
 * {@link ArithmeticException}. A JDK or abacus value for a {@code blob} column other than a {@code ByteBuffer}, a {@code byte[]}
 * or base64 text (a {@code Boolean} or a number, for example) is not converted: it is bound unchanged, and the driver rejects it
 * unless a registered codec accepts it. A value of an application class is converted by {@code N.convert}, which applies a
 * converter registered for its class with {@code N.registerConverter}; a conversion that yields no blob content (as one without
 * a converter usually does) leaves the value unchanged as well. An empty {@code Optional}-like value ({@code Optional},
 * {@code Nullable}, {@code Holder}, ...) binds {@code NULL} to a scalar column ({@code blob}, {@code int} or {@code text}, for
 * example), and a present one binds its content by these rules. The concrete
 * executors' class documentation has the full rules.</p>
 *
 * <h2>Boolean Conversion</h2>
 * <p>A column read into a {@code Boolean}/{@code boolean} target ({@code queryForBoolean}, {@code queryForSingleValue},
 * {@code findFirst}, {@code list}/{@code stream} of a single-value type, or a {@code boolean} bean property)
 * follows abacus-common's strict rule: only an {@code int}, {@code smallint} or {@code tinyint} value {@code 1} (true),
 * {@code 0} or {@code -1} (both false &mdash; {@code -1} is not true), and the text {@code 1}, {@code 0}, {@code -1},
 * {@code y}, {@code Y}, {@code n}, {@code N}, {@code true} or {@code false} (any case) convert. Text is read without its
 * leading and trailing padding (whitespace and control characters, so {@code " Y "} and {@code " true"} convert), and
 * empty or whitespace-only text converts to {@code false} for both a {@code boolean} and a {@code Boolean} target rather
 * than failing. Any other value, and every {@code bigint}/{@code counter}, {@code varint}, {@code float}, {@code double} or
 * {@code decimal} value (so also a {@code count(*)} result), throws {@link IllegalArgumentException}. A bind value for a
 * {@code boolean} column is converted by the same rule; a value it rejects is bound unchanged, and the driver then fails
 * with a {@code CodecNotFoundException}.</p>
 *
 * <h2>Naming Policy</h2>
 * <p>{@link NamingPolicy} controls the property-to-column mapping used by the embedded
 * {@link CqlBuilder} variants (NSC for snake-case, NAC for screaming-snake-case, NLC for camel-case).
 * The default applied by the constructor when {@code null} is passed in is snake-case:</p>
 * <ul>
 * <li><strong>SNAKE_CASE:</strong> {@code firstName} maps to {@code first_name}</li>
 * <li><strong>SCREAMING_SNAKE_CASE:</strong> {@code firstName} maps to {@code FIRST_NAME}</li>
 * <li><strong>CAMEL_CASE:</strong> {@code firstName} is kept as {@code firstName}</li>
 * </ul>
 *
 * <h2>Row Limits</h2>
 * <p>The {@link Condition}-based {@code get}/{@code gett} ({@code LIMIT 2}, to detect a duplicate), {@code findFirst},
 * {@code exists}, {@code queryForSingleValue}, {@code queryForSingleNonNull} and {@code queryForXxx} methods append their own
 * {@code LIMIT}, so a condition that already carries one (a {@code Limit}, or a {@code Criteria} with a limit) fails with
 * {@link IllegalStateException} before any CQL runs. {@code list}, {@code query}, {@code stream} and {@code count} apply the
 * condition's {@code LIMIT} as given; for {@code count} it limits the one result row, not the rows counted.</p>
 *
 * <h2>Map Rows</h2>
 * <p>A row (or UDT) read as a map class that rejects {@code null} values, such as {@code ConcurrentHashMap},
 * {@code ConcurrentSkipListMap} or {@code Hashtable}, fails on a {@code NULL} column (or field) with {@link IllegalArgumentException} naming the column and the map class, from
 * {@code list}, {@code findFirst}, {@code stream} and the other row-mapping methods alike. So does a row (or UDT) read as a
 * collection class that rejects {@code null} elements, such as {@code ArrayBlockingQueue}, {@code ArrayDeque} or
 * {@code ConcurrentLinkedQueue}, naming the column (or field) and the collection class, and a row read as a sorted collection
 * class ({@code TreeSet}, for example) whose values cannot be compared with each other.</p>
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Basic CRUD operations
 * executor.insert(user);                                  // INSERT based on entity
 * Optional<User> found = executor.get(User.class, id);    // SELECT by primary key
 * executor.update(user);                                  // UPDATE based on entity
 * executor.delete(User.class, id);                        // DELETE by primary key
 *
 * // gett() is the nullable variant — returns null when not found,
 * // throws DuplicateResultException only if multiple rows match.
 * User user = executor.gett(User.class, id);
 *
 * // Batch operations
 * executor.batchInsert(Arrays.asList(user1, user2, user3), BatchType.LOGGED);
 *
 * // Query operations
 * List<User> activeUsers = executor.list(User.class,
 *     "SELECT * FROM users WHERE status = ?", "active");
 * }</pre>
 *
 * <h2>Lifecycle</h2>
 * <p>The concrete subclass exposes a public {@code close()} to release its underlying
 * driver session; the base itself holds no closeable resources.</p>
 *
 * <h2>Thread Safety</h2>
 * <p>Implementations are expected to be thread-safe. The static caches maintained by the base
 * (e.g. {@link #entityKeyNamesMap}) are concurrent. Mutability of {@link Condition} or entity
 * arguments passed in by callers is the caller's responsibility.</p>
 *
 * @param <RW> driver row type
 * @param <RS> driver result-set type ({@code Iterable<RW>})
 * @param <ST> driver statement type
 * @param <PS> driver prepared-statement type
 * @param <BT> driver batch type
 *
 * @see CassandraExecutor
 * @see com.landawn.abacus.da.cassandra.v3.CassandraExecutor
 * @see CqlBuilder
 * @see CqlMapper
 * @see ParsedCql
 * @see com.landawn.abacus.query.Filters
 */
public abstract class CassandraExecutorBase<RW, RS extends Iterable<RW>, ST, PS, BT> {

    /**
     * The CQL literal {@code "NULL"}, used as the textual stand-in for a {@code null} UDT value
     * when a user-defined type is formatted to, or parsed from, its CQL string form.
     *
     * @see com.landawn.abacus.da.cassandra.CassandraExecutor.UDTCodec
     */
    protected static final String NULL_STR = "NULL";

    /** {@link Clazz#PROPS_MAP} as {@code Class<Map<String, Object>>}; runtime class is still {@code LinkedHashMap}. */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    static final Class<Map<String, Object>> PROP_MAP_TYPE = (Class) Clazz.PROPS_MAP;

    /**
     * The single-element select list {@code [count(*)]} used to build the {@code SELECT} issued by
     * the {@code count(...)} family, so a count never materializes entity columns.
     *
     * @see SK#COUNT_ALL
     */
    protected static final ImmutableList<String> COUNT_SELECT_PROP_NAMES = ImmutableList.of(SK.COUNT_ALL);

    /**
     * Maximum CQL text length, in characters, that is eligible for the {@code PreparedStatement}
     * cache. Longer statements are prepared on every call rather than retained, which bounds the
     * cache's memory footprint.
     */
    protected static final int POOLABLE_LENGTH = 1024;

    /**
     * Returns the simple name of the class of {@code value} for an error message, or, for a value of a JDK collection class
     * that is not public ({@code List.of(1, 2)}, {@code Collections.unmodifiableMap(...)}), the name of the public interface it
     * implements: {@code List}, {@code Set}, {@code Map} or {@code Collection}.
     *
     * <p><b>WHY:</b> the bind and UDT-field messages named such a value by its internal class ("Cannot bind List12 value [1, 2]
     * to ..."), which does not tell what was given.</p>
     *
     * @param value the value, not {@code null}
     * @return the class name to show for {@code value}
     */
    protected static String valueClassName(final Object value) {
        final Class<?> cls = value.getClass();

        if (!java.lang.reflect.Modifier.isPublic(cls.getModifiers()) && cls.getName().startsWith("java.")) {
            if (value instanceof List) {
                return "List";
            } else if (value instanceof Set) {
                return "Set";
            } else if (value instanceof Map) {
                return "Map";
            } else if (value instanceof Collection) {
                return "Collection";
            }
        }

        return ClassUtil.getSimpleClassName(cls);
    }

    /**
     * Adapts a single-value {@code Nullable<Boolean>} result to {@link OptionalBoolean}, unboxing a
     * present value (a present {@code null} unboxes to {@code false}) and mapping an absent one to
     * {@link OptionalBoolean#empty()}. Used by the async {@code queryForBoolean} methods in {@link AsyncCassandraExecutorBase}.
     */
    protected static final Throwables.Function<Nullable<Boolean>, OptionalBoolean, RuntimeException> boolean_mapper = t -> t
            .mapToBoolean(ToBooleanFunction.UNBOX);

    /** {@link #boolean_mapper} counterpart for {@code char}; used by {@link AsyncCassandraExecutorBase}'s {@code queryForChar} methods. */
    protected static final Throwables.Function<Nullable<Character>, OptionalChar, RuntimeException> char_mapper = t -> t.mapToChar(ToCharFunction.UNBOX);

    /** {@link #boolean_mapper} counterpart for {@code byte}; used by {@link AsyncCassandraExecutorBase}'s {@code queryForByte} methods. */
    protected static final Throwables.Function<Nullable<Byte>, OptionalByte, RuntimeException> byte_mapper = t -> t.mapToByte(ToByteFunction.UNBOX);

    /** {@link #boolean_mapper} counterpart for {@code short}; used by {@link AsyncCassandraExecutorBase}'s {@code queryForShort} methods. */
    protected static final Throwables.Function<Nullable<Short>, OptionalShort, RuntimeException> short_mapper = t -> t.mapToShort(ToShortFunction.UNBOX);

    /** {@link #boolean_mapper} counterpart for {@code int}; used by {@link AsyncCassandraExecutorBase}'s {@code queryForInt} methods. */
    protected static final Throwables.Function<Nullable<Integer>, OptionalInt, RuntimeException> int_mapper = t -> t.mapToInt(ToIntFunction.UNBOX);

    /** {@link #boolean_mapper} counterpart for {@code long}; used by {@link AsyncCassandraExecutorBase}'s {@code queryForLong} methods. */
    protected static final Throwables.Function<Nullable<Long>, OptionalLong, RuntimeException> long_mapper = t -> t.mapToLong(ToLongFunction.UNBOX);

    /**
     * Maps a single-value {@code Nullable<Long>} result to a plain {@code Long}, substituting
     * {@code 0} when the value is absent or {@code null}. Used by {@link AsyncCassandraExecutorBase}'s {@code count(...)} methods, where
     * "no row" and "zero rows counted" are the same answer — unlike {@link #long_mapper}, which
     * preserves absence.
     */
    protected static final Throwables.Function<Nullable<Long>, Long, RuntimeException> long_secondMapper = t -> t.mapToLong(ToLongFunction.UNBOX).orElse(0);

    /** {@link #boolean_mapper} counterpart for {@code float}; used by {@link AsyncCassandraExecutorBase}'s {@code queryForFloat} methods. */
    protected static final Throwables.Function<Nullable<Float>, OptionalFloat, RuntimeException> float_mapper = t -> t.mapToFloat(ToFloatFunction.UNBOX);

    /** {@link #boolean_mapper} counterpart for {@code double}; used by {@link AsyncCassandraExecutorBase}'s {@code queryForDouble} methods. */
    protected static final Throwables.Function<Nullable<Double>, OptionalDouble, RuntimeException> double_mapper = t -> t.mapToDouble(ToDoubleFunction.UNBOX);

    /**
     * Reports whether a driver result set yielded at least one row, by advancing its iterator once.
     * Used by {@link AsyncCassandraExecutorBase}'s {@code exists(...)} methods.
     */
    protected static final Throwables.Function<Iterable<?>, Boolean, RuntimeException> exists_mapper = resultSet -> resultSet.iterator().hasNext();

    /**
     * Marks a synchronous statement-preparation scope entered from an {@link SP} built by {@link CqlBuilder}, whose
     * {@code cp.parameters()} list already corresponds 1-to-1 to the generated bind markers and must not undergo
     * single-argument container/bean unpacking in {@code prepareStatement(String, Object...)}.
     */
    private static final ThreadLocal<Boolean> POSITIONAL_SP_PARAMETERS = new ThreadLocal<>();

    /**
     * Process-wide cache of entity class to its primary-key property names, held both as an ordered
     * {@link ImmutableList} (for building CQL) and as an {@link ImmutableSet} (for membership
     * tests). Populated on first use per class, or eagerly by {@code registerKeys(...)}. Backed by
     * a {@link ConcurrentHashMap}, so it is safe for concurrent access.
     */
    protected static final Map<Class<?>, Tuple2<ImmutableList<String>, ImmutableSet<String>>> entityKeyNamesMap = new ConcurrentHashMap<>();

    /**
     * Cache of {@link #canonicalKeyPropNames(Class)} per entity class, each entry tagged with the {@link #entityKeyNamesMap}
     * entry it was derived from: an entry whose source is no longer the class's current {@code entityKeyNamesMap} entry (after
     * {@code registerKeys(...)}, or an entry removed and resolved again) is recomputed, so the two caches never disagree.
     */
    private static final Map<Class<?>, CanonicalKeyNames> canonicalKeyNamesPool = new ConcurrentHashMap<>();

    /** The canonical key names of a class, as a list and a set, and the key-name entry they were derived from. */
    private record CanonicalKeyNames(Tuple2<ImmutableList<String>, ImmutableSet<String>> source, ImmutableList<String> list, ImmutableSet<String> set) {
    }

    /**
     * Process-wide cache of entity class to the place of each of its properties in its {@code BeanInfo.propInfoList} (see
     * {@code propPlaces}), tagged with the {@code BeanInfo} it was built from: an entry of another {@code BeanInfo} instance is
     * rebuilt. The map is never modified after it is published.
     */
    private static final Map<Class<?>, PropPlaces> propPlacesPool = new ConcurrentHashMap<>();

    /** The places of a class's properties, and the bean info they were derived from. */
    private record PropPlaces(BeanInfo source, Map<PropInfo, Integer> places) {
    }

    /** Process-wide cache of bean class to the property name of each of its getters (see {@code ownPropNameOf}). */
    private static final Map<Class<?>, Map<Method, String>> getterPropNamesPool = new ConcurrentHashMap<>();

    /**
     * The optional registry of named CQL fragments consulted first when a query string is resolved,
     * or {@code null} when named-CQL lookup is disabled for this executor. Set once at construction.
     *
     * @see #parseCql(String)
     */
    protected final CqlMapper cqlMapper;

    /**
     * The policy that converts entity property names to CQL column names for this executor. Set
     * once at construction; never {@code null} (the constructor substitutes the snake-case default).
     */
    protected final NamingPolicy namingPolicy;

    /**
     * Constructs the base with an optional named-CQL mapper and a property-to-column naming policy.
     *
     * <p>Subclasses should invoke this constructor from their own constructors with the
     * caller-supplied {@link CqlMapper} (or {@code null}) and {@link NamingPolicy} (or {@code null}
     * to accept the snake-case default).</p>
     *
     * @param cqlMapper optional registry of named CQL fragments consulted first by
     *        {@link #parseCql(String)}; pass {@code null} to disable named-CQL lookup
     * @param namingPolicy the policy applied when mapping entity property names to CQL column names;
     *        one of {@link NamingPolicy#SNAKE_CASE}, {@link NamingPolicy#SCREAMING_SNAKE_CASE} or
     *        {@link NamingPolicy#CAMEL_CASE}; when {@code null}, snake-case is used
     * @throws IllegalArgumentException if {@code namingPolicy} is non-null but not one of the three
     *         supported policies
     */
    protected CassandraExecutorBase(final CqlMapper cqlMapper, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        // Fail fast: the prepare* methods support only these three policies; without this check an
        // unsupported policy would surface as a RuntimeException on the first Condition-based operation.
        if (namingPolicy != null && namingPolicy != NamingPolicy.SNAKE_CASE && namingPolicy != NamingPolicy.SCREAMING_SNAKE_CASE
                && namingPolicy != NamingPolicy.CAMEL_CASE) {
            throw new IllegalArgumentException(
                    "Unsupported naming policy: " + namingPolicy + ". Only SNAKE_CASE, SCREAMING_SNAKE_CASE and CAMEL_CASE are supported");
        }

        this.cqlMapper = cqlMapper;
        this.namingPolicy = namingPolicy == null ? NamingPolicy.SNAKE_CASE : namingPolicy;
    }

    /**
     * Returns whether the current thread is inside a {@link #withPositionalSpParameters(Supplier)} scope, i.e. preparing a
     * statement from a {@link CqlBuilder}-generated {@link SP} whose parameter list matches the bind markers 1-to-1.
     *
     * <p>{@code prepareStatement(String, Object...)} consults this flag: when it is set, a single parameter that is a
     * {@code Map}, {@code Collection}, array or bean is bound as the value of the one marker (for example a {@code list<text>}
     * column value) instead of being unpacked as a container of named or positional parameters. It is {@code false} while
     * a {@link #withoutPositionalSpParameters(Supplier)} action (row mapping) runs inside such a scope.</p>
     *
     * @return {@code true} if the calling thread is preparing the parameters of a builder-generated {@code SP}
     */
    protected static boolean isPositionalSpParameters() {
        return Boolean.TRUE.equals(POSITIONAL_SP_PARAMETERS.get());
    }

    /**
     * Runs {@code action} with {@link #isPositionalSpParameters()} set on the calling thread, restoring the previous state
     * afterwards, whether {@code action} returns or throws: a nested scope leaves the flag set for the rest of the outer one,
     * and the outermost scope removes the thread-local value, so neither a failed statement nor a pooled thread leaks the flag
     * into a later caller-supplied query.
     *
     * <p>Only the synchronous part of {@code action} runs in the scope: the asynchronous executors prepare and bind before
     * submitting the statement, so the flag covers their binding as well, while their result mapping runs later, inside
     * {@code get()} on the returned future, outside the scope. The synchronous row mapping that this class runs itself
     * ({@code list(Class, String, Object...)}, {@code query(Class, String, Object...)}) leaves the scope through
     * {@link #withoutPositionalSpParameters(Supplier)}; a stream maps its rows lazily, after the scope has ended.</p>
     *
     * @param <R> the result type
     * @param action the statement preparation and execution to run; must not be {@code null}
     * @return the result of {@code action}
     */
    static <R> R withPositionalSpParameters(final Supplier<R> action) {
        final Boolean previous = POSITIONAL_SP_PARAMETERS.get();
        POSITIONAL_SP_PARAMETERS.set(Boolean.TRUE);

        try {
            return action.get();
        } finally {
            if (Boolean.TRUE.equals(previous)) {
                POSITIONAL_SP_PARAMETERS.set(Boolean.TRUE);
            } else {
                POSITIONAL_SP_PARAMETERS.remove();
            }
        }
    }

    /**
     * Runs {@code action} with {@link #isPositionalSpParameters()} cleared on the calling thread, restoring the previous state
     * afterwards, whether {@code action} returns or throws. Outside a {@link #withPositionalSpParameters(Supplier)} scope it just
     * runs {@code action}.
     *
     * <p>WHY: the positional-{@code SP} scope is meant for preparing and binding the builder-generated statement only. Mapping
     * its result rows runs user code (bean setters, {@code Type} converters, codecs), and a call such code makes to this
     * executor with a single {@code Map}, {@code Collection}, array or bean parameter must unpack that parameter as usual,
     * not bind it as one value because the outer statement happened to come from an {@code SP}. Row mapping that runs inside
     * the scope (for example in a subclass's {@code findFirst(Class, String, Object...)}) is wrapped in this method.</p>
     *
     * @param <R> the result type
     * @param action the work to run outside the positional-{@code SP} scope, typically row mapping; must not be {@code null}
     * @return the result of {@code action}
     */
    protected static <R> R withoutPositionalSpParameters(final Supplier<R> action) {
        if (!Boolean.TRUE.equals(POSITIONAL_SP_PARAMETERS.get())) {
            return action.get();
        }

        POSITIONAL_SP_PARAMETERS.remove();

        try {
            return action.get();
        } finally {
            POSITIONAL_SP_PARAMETERS.set(Boolean.TRUE);
        }
    }

    /**
     * Registers primary key field names for the specified entity class.
     *
     * <p>This method allows manual registration of key fields for entity classes that do not
     * use {@code @Id} annotations. The registered key names are used by CRUD operations to
     * identify primary key columns for WHERE clauses in SELECT, UPDATE, and DELETE operations.</p>
     *
     * <p><b>Important:</b> This method is deprecated. New code should use {@code @Id} annotations
     * on entity fields or {@code javax.persistence.Id} annotations instead of manual registration.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Legacy approach (deprecated)
     * CassandraExecutorBase.registerKeys(User.class, Arrays.asList("userId", "tenantId"));
     * // post-state: getKeyNames(User.class) now returns ["userId", "tenantId"]
     *
     * CassandraExecutorBase.registerKeys(User.class, Arrays.asList("userId"));
     * // post-state: a single-column key; getKeyNames(User.class) returns ["userId"]
     *
     * CassandraExecutorBase.registerKeys(User.class, null);              // throws IllegalArgumentException
     * CassandraExecutorBase.registerKeys(User.class, new ArrayList<>()); // throws IllegalArgumentException (empty)
     * CassandraExecutorBase.registerKeys(null, Arrays.asList("userId")); // throws IllegalArgumentException (null entityClass)
     *
     * // Preferred approach
     * public class User {
     *     @Id
     *     private String userId;
     *
     *     @Id  // Composite key
     *     private String tenantId;
     *
     *     // other fields...
     * }
     * }</pre>
     *
     * @param entityClass the entity class
     * @param keyNames collection of property names that comprise the primary key: a name resolved by the property's getter, or for a
     *         property backed only by a public field, by the entity's bean properties; a name the bean properties resolve to a
     *         field-only property (for example {@code isActive}) is that property even when a getter-backed one answers it only
     *         through a get/set/is/has-prefixed spelling (a getter {@code getActive()}), or, for a name naming it exactly (such as
     *         {@code ID}), only by ignoring case; a getter-backed property is not resolved through an {@code @JsonXmlField} name or
     *         alias. The key name stored (and returned by {@code getKeyNames}) is the resolved property's own name, the name the
     *         entity's bean properties (and so the column lists of its statements) know it by, not necessarily the spelling
     *         passed in: {@code "URL"} for {@code getURL()} over a field {@code URL}, whether {@code "URL"} or {@code "url"} is
     *         passed, and {@code "userID"} for {@code getUserId()} over a field {@code userID}, whether {@code "userID"} or
     *         {@code "userId"} is passed (unless the bean also has a field-only property {@code userId}, which {@code "userId"}
     *         then names). Every statement built from the registered keys therefore names a key column as it names that
     *         property's column everywhere else (its {@code @Column} name, or the naming policy applied to the property name)
     * @throws IllegalArgumentException if {@code entityClass} is {@code null}, or {@code keyNames} is null or empty,
     *         contains a {@code null} name, or contains a name that cannot be resolved to a readable property of
     *         {@code entityClass} (including when {@code entityClass} is not a bean class)
     * @see com.landawn.abacus.annotation.Id
     * @deprecated Define or annotate the key/id field with {@code @Id} instead.
     */
    @Deprecated
    public static void registerKeys(final Class<?> entityClass, final Collection<String> keyNames) throws IllegalArgumentException {
        N.checkArgNotNull(entityClass, cs.entityClass);
        N.checkArgument(N.notEmpty(keyNames), "'keyNames' can't be null or empty");

        final Set<String> keyNameSet = N.newLinkedHashSet(keyNames.size());
        BeanInfo beanInfo = null;

        for (final String keyName : keyNames) {
            final Method getter = Beans.getPropGetter(entityClass, keyName);

            if (getter != null) {
                // WHY: the getter lookup also accepts a get/set/is/has-prefixed spelling, so the getter-backed property "active"
                // took the key name "isActive" of a field-only property isActive (and "children" took "hasChildren"). A field-only
                // property that the BeanInfo resolves the name to is preferred over a getter found only through such an alias.
                final PropInfo fieldOnlyPropInfo = fieldOnlyPropInfoShadowedByGetterAlias(entityClass, keyName, getter);

                if (fieldOnlyPropInfo != null) {
                    keyNameSet.add(fieldOnlyPropInfo.name);
                } else {
                    // WHY: the name derived from the getter method (Beans.getPropNameByMethod) was stored here, which is not the
                    // property's name when the backing field is spelled differently from the method: "userId" for getUserId()
                    // over a field userID (and "url" for getURL() over a field Url), whose property is userID. Every condition
                    // built from the key names then named the column by that other spelling, so a property with
                    // @Column("uid") was selected and inserted as uid but looked up by "WHERE user_id = ..." (and exists()
                    // selected a column user_id), a column the table does not have, or another property's. The property's own
                    // name is what the column lists resolve, so it is the key name.
                    keyNameSet.add(ownPropNameOf(entityClass, getter));
                }

                continue;
            }

            // WHY: a key property backed only by a public field has no getter, so it was rejected here although @Id, insert/update
            // and entityToCondition read it through the BeanInfo. Fall back to the BeanInfo property of that name, but only to one
            // without a getter of its own (withoutOwnGetter): a getter-backed property reached only through a BeanInfo alias (an
            // @JsonXmlField name or alias, say) keeps the getter lookup's name rules, as the v3/v4 named-parameter binding does.
            if (beanInfo == null) {
                beanInfo = ParserUtil.getBeanInfo(entityClass);
            }

            final PropInfo propInfo = withoutOwnGetter(entityClass, beanInfo.getPropInfo(keyName));

            if (propInfo == null) {
                throw new IllegalArgumentException(
                        "No readable property found for key name: " + keyName + " in class: " + ClassUtil.getCanonicalClassName(entityClass));
            }

            keyNameSet.add(propInfo.name);
        }

        entityKeyNamesMap.put(entityClass, Tuple.of(ImmutableList.copyOf(keyNameSet), ImmutableSet.wrap(keyNameSet)));
    }

    /**
     * Returns the property without a getter that {@code name} names in {@code beanClass} when {@code getter} (the result of
     * {@code Beans.getPropGetter(beanClass, name)}) was found only through an alias, otherwise {@code null}.
     *
     * <p>{@code Beans.getPropGetter} sees only getter-backed properties and also accepts a spelling with a get/set/is/has prefix
     * (or underscores) added, so the getter-backed property {@code active} answers the name {@code isActive} even when the bean
     * has a field-only property {@code isActive} (and {@code children} answers {@code haschildren}, the lower-cased column of a
     * field-only {@code hasChildren}). The bean's {@code BeanInfo.getPropInfo} ranks every property by how closely it matches
     * and so resolves such a name to the field-only property. When the getter's own property name (the name
     * {@code Beans.getPropGetters(beanClass)} holds it under, which for {@code getUserId()} of a {@code private Integer userID}
     * is {@code userID}, not the {@code userId} derived from the method name) is not exactly {@code name} and the BeanInfo resolves
     * {@code name} to a property without its own getter (see {@link #withoutOwnGetter(Class, PropInfo)}), that property is
     * returned; a getter whose property {@code name} names exactly, or a name the BeanInfo resolves to a getter-backed property,
     * keeps the getter.</p>
     *
     * <p>A getter found only by ignoring case (the getter-backed {@code id} for the name {@code ID}, or {@code URL} for the name
     * {@code url}) gives way only to a field-only property of exactly that name (a {@code public String ID} beside
     * {@code getId()}, a {@code public String url} beside {@code getURL()}); any other spelling that differs from both only by case
     * keeps the getter, since case alone cannot tell them apart (Cassandra also lower-cases unquoted names, so a column {@code id}
     * names the getter-backed {@code id}).</p>
     *
     * @param beanClass the bean class
     * @param name the property or column name being resolved
     * @param getter the getter {@code Beans.getPropGetter(beanClass, name)} found; may be {@code null}
     * @return the field-only property to use instead of {@code getter}, or {@code null} to keep {@code getter}
     */
    protected static PropInfo fieldOnlyPropInfoShadowedByGetterAlias(final Class<?> beanClass, final String name, final Method getter) {
        if (getter == null) {
            return null;
        }

        // WHY: the name derived from the method (Beans.getPropNameByMethod) is not the getter's property name when the backing
        // field is spelled differently from the method: getUserId() of a private Integer userID derives "userId" (and, with
        // abacus-common before 8.3.5, getURL() of a private Integer URL derived "url"), so beside a field-only public String
        // userId the name "userId" counted as the getter's own and the column/marker userId was typed and bound by getUserId(),
        // while toEntity writes the field-only userId (the exact-name field-only property this method is meant to prefer).
        // Compare against the getter's own property name.
        final String getterPropName = ownPropNameOf(beanClass, getter);

        if (getterPropName.equals(name)) {
            return null;
        }

        final PropInfo propInfo = withoutOwnGetter(beanClass, ParserUtil.getBeanInfo(beanClass).getPropInfo(name));

        // WHY: a case-insensitive getter match used to win outright, so ":ID" bound getId() although the bean's exact property ID is
        // a field-only one. Only an exact-case field-only name may override such a match.
        return propInfo != null && (!getterPropName.equalsIgnoreCase(name) || propInfo.name.equals(name)) ? propInfo : null;
    }

    /**
     * Returns the name of the property {@code getter} is the getter of: the name {@code Beans.getPropGetters(beanClass)} holds it
     * under, or the name derived from the method if it holds it under none.
     *
     * @param beanClass the bean class
     * @param getter a getter of {@code beanClass}
     * @return the getter's property name
     */
    private static String ownPropNameOf(final Class<?> beanClass, final Method getter) {
        // WHY: scanning Beans.getPropGetters(beanClass) for the getter on every call made each bean bind marker (and each typed column)
        // pay O(getters) per value, about 4x the cached getPropNameByMethod lookup it replaced on a 40-getter bean. Look the getter
        // up in a reverse map built once per class instead.
        final String propName = getterPropNamesPool.computeIfAbsent(beanClass, CassandraExecutorBase::getterPropNames).get(getter);

        return propName != null ? propName : Beans.getPropNameByMethod(getter);
    }

    /**
     * Returns the property name of each getter of {@code beanClass}: the name {@code Beans.getPropGetters(beanClass)} holds it
     * under (the first one, in that map's order, should it hold a getter under several).
     *
     * @param beanClass the bean class
     * @return a map from each getter to its property name
     */
    private static Map<Method, String> getterPropNames(final Class<?> beanClass) {
        final Map<String, Method> getters = Beans.getPropGetters(beanClass);
        final Map<Method, String> propNames = new HashMap<>(N.isEmpty(getters) ? 0 : getters.size() * 2);

        if (getters != null) {
            for (final Map.Entry<String, Method> entry : getters.entrySet()) {
                // The first name in iteration order, as a scan of the getters would find it.
                propNames.putIfAbsent(entry.getValue(), entry.getKey());
            }
        }

        return propNames;
    }

    /**
     * Returns {@code propInfo} if it is a property without a getter of its own (backed only by a public field), otherwise
     * {@code null}.
     *
     * <p>A property has a getter of its own when {@code Beans.getPropGetters(beanClass)} holds a getter under that property's
     * name. abacus-common resolves the accessors of a field-only property through the same prefix-tolerant getter lookup, so the
     * field-only {@code isActive} beside a getter-backed {@code active} gets {@code getActive()} as its {@code getMethod} (and
     * {@code setActive} as its {@code setMethod}) while {@code PropInfo.getPropValue}/{@code setPropValue} still read and write the
     * {@code isActive} field; such a property counts as field-only here. Comparing the {@code getMethod}'s derived name instead
     * would misjudge a getter-backed property named after a field that is spelled differently from its getter
     * ({@code private String userID} with {@code getUserId()} is the property {@code userID}, while the getter's derived name is
     * {@code userId}).</p>
     *
     * @param beanClass the bean class {@code propInfo} belongs to
     * @param propInfo the property, may be {@code null}
     * @return {@code propInfo} when it has no getter of its own, otherwise {@code null}
     */
    protected static PropInfo withoutOwnGetter(final Class<?> beanClass, final PropInfo propInfo) {
        // WHY: the derived-name comparison (getPropNameByMethod(getMethod).equals(name)) took every property whose getter derives
        // another spelling for field-only (userID/getUserId(), and with abacus-common before 8.3.5 also URL/getURL(), ID/getID()
        // and Name/getName()), so an @JsonXmlField name/alias of such a property bound its raw field past the getter.
        return propInfo != null && (propInfo.getMethod == null || Beans.getPropGetters(beanClass).get(propInfo.name) == null) ? propInfo : null;
    }

    /**
     * Retrieves the primary key field names for the specified entity class.
     *
     * <p>This method returns the list of property names that comprise the primary key for
     * the given entity class. It first checks for manually registered keys, then falls back
     * to introspecting the class for {@code @Id} annotations ({@code @Id}/{@code @ReadOnlyId}, or a JPA
     * {@code @Id}). When no property is annotated, a property named exactly {@code id} whose type is
     * {@code int}/{@code Integer}, {@code long}/{@code Long}, {@code String}, {@code java.sql.Timestamp} or
     * {@code UUID} is the key by convention.</p>
     *
     * <p>The returned key names are used internally by CRUD operations to construct
     * appropriate WHERE clauses for database operations.</p>
     *
     * @param entityClass the entity class
     * @return an immutable list of property names that form the primary key (empty if no key is
     *         registered, annotated, or found by the {@code id} convention)
     * @throws IllegalArgumentException if {@code entityClass} is {@code null} or is not a bean class
     */
    protected static ImmutableList<String> getKeyNames(final Class<?> entityClass) throws IllegalArgumentException {
        return keyNamesEntry(entityClass)._1;
    }

    /**
     * Returns the {@link #entityKeyNamesMap} entry of {@code entityClass}, resolving and caching its {@code @Id} properties
     * on first use.
     *
     * @throws IllegalArgumentException if {@code entityClass} is {@code null} or is not a bean class
     */
    private static Tuple2<ImmutableList<String>, ImmutableSet<String>> keyNamesEntry(final Class<?> entityClass) throws IllegalArgumentException {
        N.checkArgNotNull(entityClass, cs.entityClass);

        Tuple2<ImmutableList<String>, ImmutableSet<String>> tp = entityKeyNamesMap.get(entityClass);

        if (tp == null) {
            final List<String> idPropNames = QueryUtil.idPropNames(entityClass);
            tp = Tuple.of(ImmutableList.copyOf(idPropNames), ImmutableSet.copyOf(idPropNames));
            final Tuple2<ImmutableList<String>, ImmutableSet<String>> existing = entityKeyNamesMap.putIfAbsent(entityClass, tp);
            if (existing != null) {
                tp = existing;
            }
        }

        return tp;
    }

    /**
     * Retrieves the primary key field names as a Set for the specified entity class.
     *
     * <p>This method returns the same key names as {@link #getKeyNames(Class)} but as a Set
     * for efficient lookup operations. This is particularly useful when checking if a
     * property name is part of the primary key.</p>
     *
     * @param entityClass the entity class
     * @return an immutable set of property names that form the primary key (empty if no key is
     *         registered, annotated, or found by the {@code id} convention)
     * @throws IllegalArgumentException if {@code entityClass} is {@code null} or is not a bean class
     * @see #getKeyNames(Class)
     */
    protected static Set<String> getKeyNameSet(final Class<?> entityClass) throws IllegalArgumentException {
        return keyNamesEntry(entityClass)._2;
    }

    /**
     * Returns the primary-key property names of {@code entityClass} as {@link #getKeyNames(Class)} does, plus, for each key
     * name that the bean's {@code BeanInfo} resolves to a property of a different spelling (a key name {@code "userId"} for
     * the property {@code userID} of a getter {@code getUserId()} over a field {@code userID}), that property name, so
     * SET/column-DELETE exclusion and primary-key checks match both spellings. {@link #registerKeys(Class, Collection)} and the
     * {@code @Id} lookup store property names, so only an entry put into {@link #entityKeyNamesMap} directly can hold such a key
     * name; without one this is {@code getKeyNames(entityClass)} itself.
     *
     * <p>The result is cached per class next to its {@link #entityKeyNamesMap} entry and recomputed when that entry changes
     * (see {@link #registerKeys(Class, Collection)}).</p>
     *
     * @param entityClass the entity class
     * @return an immutable list of the key names followed by any additional canonical property names (empty if the class has
     *         no key)
     * @throws IllegalArgumentException if {@code entityClass} is {@code null} or is not a bean class
     */
    static List<String> canonicalKeyPropNames(final Class<?> entityClass) throws IllegalArgumentException {
        return canonicalKeyNames(entityClass).list();
    }

    /**
     * Returns the names of {@link #canonicalKeyPropNames(Class)} as an immutable set (the {@link #getKeyNameSet(Class)} set
     * itself when no key name has another canonical spelling).
     *
     * @param entityClass the entity class
     * @return the canonical key names as a set
     * @throws IllegalArgumentException if {@code entityClass} is {@code null} or is not a bean class
     */
    static Set<String> canonicalKeyPropNameSet(final Class<?> entityClass) throws IllegalArgumentException {
        return canonicalKeyNames(entityClass).set();
    }

    private static CanonicalKeyNames canonicalKeyNames(final Class<?> entityClass) throws IllegalArgumentException {
        final Tuple2<ImmutableList<String>, ImmutableSet<String>> keyNamesEntry = keyNamesEntry(entityClass);
        final CanonicalKeyNames cached = canonicalKeyNamesPool.get(entityClass);

        // Identity, not equality: registerKeys(...) always installs a new entry, and an entry removed from entityKeyNamesMap is
        // resolved into a new one, so a cached value derived from any earlier entry is never served.
        if (cached != null && cached.source() == keyNamesEntry) {
            return cached;
        }

        final List<String> canonicalKeys = computeCanonicalKeyPropNames(entityClass, keyNamesEntry._1);
        final CanonicalKeyNames result = canonicalKeys == keyNamesEntry._1 ? new CanonicalKeyNames(keyNamesEntry, keyNamesEntry._1, keyNamesEntry._2)
                : new CanonicalKeyNames(keyNamesEntry, ImmutableList.copyOf(canonicalKeys), ImmutableSet.copyOf(canonicalKeys));

        canonicalKeyNamesPool.put(entityClass, result);

        return result;
    }

    private static List<String> computeCanonicalKeyPropNames(final Class<?> entityClass, final ImmutableList<String> keyNames) {
        if (keyNames.isEmpty()) {
            return keyNames;
        }

        BeanInfo beanInfo = null;
        List<String> expanded = null;

        for (int i = 0, size = keyNames.size(); i < size; i++) {
            final String keyName = keyNames.get(i);

            if (beanInfo == null) {
                beanInfo = ParserUtil.getBeanInfo(entityClass);
            }

            final PropInfo propInfo = beanInfo != null ? beanInfo.getPropInfo(keyName) : null;

            // A key name of another spelling than its property ("userId" for the property userID of getUserId() over a field
            // userID; registerKeys stores the property name, so only an entry installed directly holds one) resolves to
            // PropInfo.name "userID"; include both spellings so SET/DELETE exclusion and primary-key checks match canonical
            // bean properties.
            if (propInfo != null && !propInfo.name.equals(keyName)) {
                if (expanded == null) {
                    expanded = new ArrayList<>(size * 2);
                    expanded.addAll(keyNames);
                }

                if (!expanded.contains(propInfo.name)) {
                    expanded.add(propInfo.name);
                }
            }
        }

        return expanded != null ? expanded : keyNames;
    }

    /**
     * Converts primary key ID values into a WHERE condition for database operations.
     *
     * <p>This method creates a {@link Condition} object from the provided ID values,
     * matching them against the primary key fields of the target entity class. For
     * single-key entities, it creates a simple equality condition. For composite keys,
     * it creates an AND condition with all key components.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Single key entity
     * Condition singleKeyCondition = idsToCondition(User.class, "user123");
     * // Result: WHERE user_id = :userId (SNAKE_CASE)
     *
     * // Composite key entity
     * Condition compositeKeyCondition = idsToCondition(UserSession.class, "user123", "session456");
     * // Result: WHERE user_id = :userId AND session_id = :sessionId
     * }</pre>
     *
     * @param targetClass the entity class whose primary-key column names are used
     * @param ids the ID values in the same order as the key fields
     * @return a Condition representing the primary key equality check
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code ids} is null or empty,
     *         {@code targetClass} is not a bean class, {@code ids} contains a {@code null} or empty character-sequence
     *         key value, or its length does not match the number of registered/annotated key columns on
     *         {@code targetClass}
     */
    protected static Condition idsToCondition(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotEmpty(ids, cs.ids);

        final ImmutableList<String> keyNames = getKeyNames(targetClass);

        if (keyNames.size() == 1 && ids.length == 1) {
            checkIdValue(keyNames.get(0), ids[0]);

            return Filters.eq(keyNames.get(0), ids[0]);
        } else if (ids.length == keyNames.size()) {
            final List<Condition> conds = new ArrayList<>(ids.length);

            for (int i = 0; i < ids.length; i++) {
                final Object id = ids[i];
                final String keyName = keyNames.get(i);
                checkIdValue(keyName, id);
                conds.add(Filters.eq(keyName, id));
            }

            return Filters.and(conds);
        } else if (keyNames.isEmpty()) {
            throw new IllegalArgumentException("No key names defined for entity class: " + ClassUtil.getCanonicalClassName(targetClass)
                    + " (annotate the key properties with @Id or register them via registerKeys)");
        } else {
            throw new IllegalArgumentException("The number: " + ids.length + " of input ids doesn't match the (registered) key names: " + N.toString(keyNames)
                    + " in class: " + ClassUtil.getCanonicalClassName(targetClass));
        }
    }

    /**
     * @throws IllegalArgumentException if {@code id} is null or an empty character sequence
     */
    private static void checkIdValue(final String keyName, final Object id) throws IllegalArgumentException {
        if (id == null || id instanceof CharSequence && Strings.isEmpty((CharSequence) id)) {
            throw new IllegalArgumentException("No id value specified for key name: " + keyName);
        }
    }

    /**
     * Extracts primary key values from an entity and converts them into a WHERE condition.
     *
     * <p>This method inspects the provided entity object, extracts the values from its
     * primary key properties, and creates an appropriate {@link Condition} for database
     * operations. This is commonly used in UPDATE and DELETE operations where the entity
     * object contains the key values needed to identify the target row.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User();
     * user.setUserId("user123");
     * user.setTenantId("tenant456");
     *
     * Condition cond = entityToCondition(user);
     * // Result: WHERE user_id = :userId AND tenant_id = :tenantId (SNAKE_CASE)
     * // with values "user123" and "tenant456"
     * }</pre>
     *
     * @param entity the entity object containing primary key values
     * @return a Condition representing the primary key equality check based on entity values
     * @throws IllegalArgumentException if {@code entity} is {@code null}, the entity's class is not a bean class or
     *         defines no key names, or a key property value is null or empty
     * @throws RuntimeException if reading an entity key property invokes a failing getter or cannot access the property
     */
    protected static Condition entityToCondition(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        final Class<?> targetClass = entity.getClass();
        final ImmutableList<String> keyNames = getKeyNames(targetClass);

        if (keyNames.isEmpty()) {
            throw new IllegalArgumentException("No key names defined for entity class: " + targetClass.getSimpleName());
        }

        if (keyNames.size() == 1) {
            final String keyName = keyNames.get(0);
            final Object propVal = Beans.getPropValue(entity, keyName);

            if (propVal == null || (propVal instanceof CharSequence && Strings.isEmpty((CharSequence) propVal))) {
                throw new IllegalArgumentException("No property value specified in entity for key name: " + keyName);
            }

            return Filters.eq(keyName, propVal);
        } else {
            final List<Condition> conds = new ArrayList<>(keyNames.size());

            for (final String keyName : keyNames) {
                final Object propVal = Beans.getPropValue(entity, keyName);

                if (propVal == null || (propVal instanceof CharSequence && Strings.isEmpty((CharSequence) propVal))) {
                    throw new IllegalArgumentException("No property value specified in entity for key name: " + keyName);
                }

                conds.add(Filters.eq(keyName, propVal));
            }

            return Filters.and(conds);
        }
    }

    /**
     * Creates a WHERE condition to match any entity in the provided collection.
     *
     * <p>This method generates a condition that matches any of the entities in the collection
     * by their primary key values. Only single-key entities are supported: it builds an IN
     * condition over the key values. Composite-key entities are rejected with an
     * {@link IllegalArgumentException}, because a batch of composite keys cannot be expressed
     * in a single Cassandra {@code WHERE} clause.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Single key entities
     * List<User> users = Arrays.asList(user1, user2, user3);
     * Condition cond = entityToCondition(User.class, users);
     * // Result: WHERE user_id IN (:userId1, :userId2, :userId3) (SNAKE_CASE)
     *
     * // Composite key entities are not supported
     * List<UserSession> sessions = Arrays.asList(session1, session2);
     * entityToCondition(UserSession.class, sessions); // throws IllegalArgumentException
     * }</pre>
     *
     * @param entityClass the entity class
     * @param entities the collection of entities whose keys should be matched
     * @return a Condition that matches any entity in the collection by primary key
     * @throws IllegalArgumentException if {@code entityClass} is null, if {@code entities} is null or empty,
     *         if {@code entityClass} is not a bean class or declares no key names, if it has a composite
     *         (multi-column) primary key, if any entity in the collection is null or not an instance of
     *         {@code entityClass}, or if any entity has no value for the key property
     * @throws RuntimeException if reading an entity key property invokes a failing getter or cannot access the property
     */
    protected static Condition entityToCondition(final Class<?> entityClass, final Collection<?> entities) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entityClass, cs.entityClass);
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");

        final Set<String> keyNameSet = getKeyNameSet(entityClass);

        if (N.isEmpty(keyNameSet)) {
            throw new IllegalArgumentException("No key names defined for entity class: " + entityClass.getSimpleName());
        }

        Condition cond = null;

        if (keyNameSet.size() == 1) {
            final String keyName = keyNameSet.iterator().next();
            for (final Object it : entities) {
                N.checkArgNotNull(it, "Entity in collection can't be null.");
                N.checkArgument(entityClass.isInstance(it), "Entity in collection must be an instance of {}: {}", entityClass.getName(),
                        it.getClass().getName());
            }

            final BeanInfo beanInfo = ParserUtil.getBeanInfo(entityClass);
            final PropInfo keyPropInfo = beanInfo != null ? beanInfo.getPropInfo(keyName) : null;
            final List<Object> keys = new ArrayList<>(entities.size());

            for (final Object entity : entities) {
                // WHY: Beans.getPropValue(entity, keyName) reads the key through the BeanInfo of entity.getClass(), looking the
                // name up for every entity. For an instance of exactly entityClass that is keyPropInfo, resolved once above, so
                // reading it directly gives the same value without the per-entity lookup. A subclass instance has a BeanInfo of
                // its own, which can resolve keyName to a different property (one the subclass declares or re-declares), so it
                // keeps the per-entity read that entityToCondition(Object) uses, as does a key name the BeanInfo resolves to no
                // property (keyPropInfo == null), which Beans.getPropValue resolves by its own rules (as a nested path, say).
                final Object key = entity.getClass() == entityClass && keyPropInfo != null ? keyPropInfo.getPropValue(entity)
                        : Beans.getPropValue(entity, keyName);

                if (key == null || (key instanceof CharSequence && Strings.isEmpty((CharSequence) key))) {
                    throw new IllegalArgumentException("No property value specified in entity for key name: " + keyName);
                }

                keys.add(key);
            }

            cond = Filters.in(keyName, keys);
        } else {
            throw new IllegalArgumentException("Batch operations with composite primary keys are not supported by a single Cassandra WHERE clause");
        }

        return cond;
    }

    /**
     * Writes {@code value} to the last property of the writable dotted path {@code chain} (from
     * {@link BeanInfo#getPropInfoChain(String)}) on {@code entity}, creating and assigning each missing intermediate bean as
     * {@link BeanInfo#setPropValue(Object, String, Object, boolean)} does (no-argument constructor, then the property's setter).
     * Returns {@code false} without creating anything when an intermediate is a collection: such a path is left to that path
     * setter, which adds the bean it creates to the collection before assigning the collection.
     * <p>
     * The path setter writes the rest of the path into the instance it created, or into whatever the getter returns, so the
     * value was silently lost when an accessor copies: a setter that stores a copy of its argument (PropInfo calls the setter of
     * an {@code @AccessFieldByMethod} bean, for example) kept an empty intermediate ({address.city, address.zip} gave
     * Address(null, zip)), and a getter that returns a copy on every read gave a detached instance to every column after the
     * first one through it. Here an intermediate whose getter returns the same instance twice is written in place; any other is
     * written and then set on its owner again, innermost first, so the owner stores it through its setter (a copying setter
     * stores a copy that holds the value). A getter's copy replaces the stored instance this way, so it must copy every
     * property. A read-only intermediate whose getter copies cannot be set again, and the value is lost there as before. Same
     * rule as the DynamoDB, BigQuery and MongoDB executors.
     * <p>
     * For an immutable bean built through its builder, {@code entity} is the builder, which has none of the bean's getters, so
     * the first intermediate of each path is the one created for an earlier dotted column of the same row, kept in
     * {@code builderIntermediates} (see {@link #newBuilderIntermediates(BeanInfo, Object)}) and set on the builder after each
     * write; a plain column of that property read before the dotted column is replaced by it.
     *
     * @param entity the bean (or {@link BeanInfo#createBeanResult()} result) the path starts at
     * @param chain the properties of the path, at least two, the last one writable
     * @param value the value for the last property, already converted to its type
     * @param builderIntermediates the per-row map from {@link #newBuilderIntermediates(BeanInfo, Object)}, or {@code null}
     * @return {@code true} if the value was written, {@code false} if the path is left to the path setter
     * @throws RuntimeException if reading or writing a property, or creating an intermediate bean, fails (as in the path setter;
     *         an {@link IllegalArgumentException} for a {@code null} intermediate of a class without a no-argument constructor,
     *         such as a record)
     */
    protected static boolean setDottedPathValue(final Object entity, final List<PropInfo> chain, final Object value,
            final Map<PropInfo, Object> builderIntermediates) throws RuntimeException {
        final int last = chain.size() - 1;

        // A collection intermediate leaves the whole path to the path setter before anything is created here: stopping part-way
        // left beans created here for the path setter to walk again through getters, and a getter that returns a copy then
        // lost the value the path setter alone used to keep.
        for (int i = 0; i < last; i++) {
            if (chain.get(i).type.isCollection()) {
                return false;
            }
        }

        // path[i] holds path[i + 1] through chain.get(i); bit i of setAgain marks an intermediate that is not known to be the
        // instance its owner stores, which must be set on its owner again once the value is written into it.
        final Object[] path = new Object[last + 1];
        long setAgain = 0;
        path[0] = entity;

        for (int i = 0; i < last; i++) {
            final PropInfo propInfo = chain.get(i);
            final Object owner = path[i];
            Object intermediate;

            if (i == 0 && builderIntermediates != null) {
                // WHY: the bean's getter invoked on a builder failed the whole row with ClassCastException ("Cannot cast
                // Bean$Builder to Bean"), as did the path setter.
                intermediate = builderIntermediates.get(propInfo);

                if (intermediate == null) {
                    intermediate = N.newInstance(propInfo.clazz);
                    builderIntermediates.put(propInfo, intermediate);
                }

                setAgain |= 1L << i;
            } else {
                intermediate = propInfo.getPropValue(owner);

                if (intermediate == null) {
                    final Object created = N.newInstance(propInfo.clazz);
                    propInfo.setPropValue(owner, created);
                    intermediate = propInfo.getPropValue(owner);

                    // A stable read (the same instance twice) is the stored instance, a copy when the setter copies; otherwise the
                    // getter copies (or returns nothing), and the created instance is written and then set again.
                    if (intermediate != created && (intermediate == null || propInfo.getPropValue(owner) != intermediate)) {
                        intermediate = created;
                        setAgain |= 1L << i;
                    }
                } else if (propInfo.getPropValue(owner) != intermediate) {
                    // A copying getter: the copy read first is written and then set again.
                    setAgain |= 1L << i;
                }
            }

            path[i + 1] = intermediate;
        }

        chain.get(last).setPropValue(path[last], value);

        for (int i = last - 1; setAgain != 0 && i >= 0; i--) {
            if ((setAgain & (1L << i)) != 0 && !chain.get(i).isReadOnlyProperty) {
                chain.get(i).setPropValue(path[i], path[i + 1]);
            }
        }

        return true;
    }

    /**
     * Returns the map in which {@link #setDottedPathValue(Object, List, Object, Map)} keeps the first intermediates of the
     * dotted paths of one row when {@code entity}, the result of {@link BeanInfo#createBeanResult()}, is the builder of an
     * immutable bean, or {@code null} for any other result (a mutable bean, or the constructor arguments of a record).
     *
     * @param entityInfo the bean info of the row's entity class
     * @param entity the result of {@code entityInfo.createBeanResult()} for the row
     * @return a new empty map for a builder, otherwise {@code null}
     */
    protected static Map<PropInfo, Object> newBuilderIntermediates(final BeanInfo entityInfo, final Object entity) {
        return entityInfo.isImmutable && !(entity instanceof Object[]) ? new HashMap<>() : null;
    }

    /**
     * Returns an empty collection to fill with the {@code columnCount} column values of a row read as the collection class
     * {@code rowClass} (an immutable class gets a mutable stand-in, which the executor converts once it is filled).
     *
     * @param rowClass the requested row class, a {@link Collection} class
     * @param columnCount the number of column values the row has
     * @return a new empty collection: an {@code ArrayBlockingQueue} of capacity {@code max(1, columnCount)} for that class,
     *         otherwise what {@code N.newCollection(rowClass)} creates
     * @throws IllegalArgumentException if no collection of {@code rowClass} can be created
     */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    protected static Collection<Object> newRowCollection(final Class<?> rowClass, final int columnCount) throws IllegalArgumentException {
        // WHY: N.newCollection needs a no-argument constructor, which ArrayBlockingQueue lacks, so a row read as one failed with
        // "Not able to create instance" (the DynamoDB row readers size it the same way). Capacity 1 at least: an empty row too.
        return rowClass == ArrayBlockingQueue.class ? new ArrayBlockingQueue<>(Math.max(1, columnCount)) : N.newCollection((Class<Collection>) rowClass);
    }

    /**
     * Adds {@code value}, read from the column (or UDT field, as {@code kind} says) {@code name}, to the row collection {@code c}.
     *
     * @param c the row collection being filled
     * @param kind {@code "Column"} or {@code "Field"}, for the exception message
     * @param name the column (or field) name, for the exception message
     * @param value the value read
     * @throws IllegalArgumentException if {@code c} rejects the value (a {@code NULL} value in an {@code ArrayBlockingQueue},
     *         {@code ArrayDeque} or {@code ConcurrentLinkedQueue}, or a value a {@code TreeSet} cannot compare with its elements, for
     *         example), with the collection's exception as the cause
     * @throws NullPointerException if {@code c} is {@code null}
     */
    protected static void addRowValue(final Collection<Object> c, final String kind, final String name, final Object value)
            throws IllegalArgumentException, NullPointerException {
        try {
            c.add(value);
        } catch (final NullPointerException | ClassCastException e) {
            if (c == null) {
                // As in putRowValue: the NPE of the missing collection itself, not one from building the message below.
                throw e;
            }

            // WHY: as in putRowValue, a bare JDK exception from Collection.add does not say which column the requested row type
            // rejected (a NULL column read as an ArrayBlockingQueue, which newRowCollection now creates, gave a bare NPE).
            throw new IllegalArgumentException(
                    kind + " (" + name + ", " + value + ") is not accepted by the row collection " + ClassUtil.getCanonicalClassName(c.getClass()), e);
        }
    }

    /**
     * Puts {@code value}, read from the column (or UDT field, as {@code kind} says) {@code name}, into the row map {@code map}.
     *
     * @param map the row map being filled
     * @param kind {@code "Column"} or {@code "Field"}, for the exception message
     * @param name the column (or field) name, the entry's key
     * @param value the value read
     * @throws IllegalArgumentException if {@code map} rejects the entry (a {@code NULL} value in a {@code ConcurrentHashMap} or
     *         {@code Hashtable}, for example), with the map's exception as the cause
     * @throws NullPointerException if {@code map} is {@code null}
     */
    protected static void putRowValue(final Map<String, Object> map, final String kind, final String name, final Object value)
            throws IllegalArgumentException, NullPointerException {
        try {
            map.put(name, value);
        } catch (final NullPointerException | ClassCastException e) {
            if (map == null) {
                throw e;
            }

            // A bare JDK exception from Map.put does not say which column the requested row type rejected (as in the DynamoDB
            // executors' fillMapRow).
            throw new IllegalArgumentException(
                    kind + " (" + name + ", " + value + ") is not accepted by the row map " + ClassUtil.getCanonicalClassName(map.getClass()), e);
        }
    }

    /**
     * Retrieves an entity by its primary key values.
     *
     * <p>This method performs a SELECT query based on the provided primary key values
     * and returns the matching entity wrapped in an Optional. Returns Optional.empty()
     * if no entity is found.</p>
     *
     * <p>For the nullable counterpart that returns the entity directly (or {@code null} when no row
     * matches) instead of an {@link Optional}, use {@link #gett(Class, Object...)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // single-key entity
     * Optional<User> user = executor.get(User.class, "user123"); // returns present Optional<User> when one row matches
     * user.ifPresent(u -> System.out.println("Found: " + u.getName()));
     *
     * Optional<User> missing = executor.get(User.class, "nope");  // returns Optional.empty() when no row matches
     *
     * executor.get(User.class);              // throws IllegalArgumentException (ids is empty)
     * executor.get(User.class, "a", "b");    // throws IllegalArgumentException (id count != single key column)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param ids the primary key values
     * @return an Optional containing the entity if found, otherwise empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code ids} is null or empty,
     *         {@code targetClass} is not a bean class, {@code ids} contains a {@code null} or empty
     *         character-sequence key value, its length does not match the registered/annotated key columns of
     *         {@code targetClass}, or an id value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one entity is found
     * @see #gett(Class, Object...)
     */
    public final <T> Optional<T> get(final Class<T> targetClass, final Object... ids)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        return get(targetClass, null, ids);
    }

    /**
     * Retrieves specific properties of an entity by its primary key values.
     *
     * <p>This method performs a SELECT query for only the specified properties
     * based on the provided primary key values. This is useful for optimizing
     * queries when only certain fields are needed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<User> user = executor.get(User.class,
     *     Arrays.asList("name", "email"), "user123"); // returns present Optional with only name/email populated
     *
     * Optional<User> all = executor.get(User.class,
     *     (Collection<String>) null, "user123");      // returns present Optional with all properties populated
     *
     * executor.get(User.class, Arrays.asList("name"));            // throws IllegalArgumentException (ids is empty)
     * executor.get(User.class, Arrays.asList("name"), "a", "b");  // throws IllegalArgumentException (id count mismatch)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param selectPropNames the property names to select (null for all properties)
     * @param ids the primary key values
     * @return an Optional containing the entity if found, otherwise empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code ids} is null or empty,
     *         {@code targetClass} is not a bean class, {@code ids} contains a {@code null} or empty
     *         character-sequence key value, its length does not match the registered/annotated key columns of
     *         {@code targetClass}, or an id value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one entity is found
     * @see #gett(Class, Collection, Object...)
     */
    public final <T> Optional<T> get(final Class<T> targetClass, final Collection<String> selectPropNames, final Object... ids)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        return get(targetClass, selectPropNames, idsToCondition(targetClass, ids));
    }

    /**
     * Retrieves an entity based on a custom WHERE condition.
     *
     * <p>This method performs a SELECT query using the provided condition
     * and returns the matching entity wrapped in an Optional.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition cond = Filters.eq("email", "user@example.com");
     * Optional<User> user = executor.get(User.class, cond);            // returns present Optional when a row matches
     *
     * Optional<User> none = executor.get(User.class,
     *     Filters.eq("email", "missing@example.com"));                 // returns Optional.empty() when no row matches
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param whereClause the WHERE condition
     * @return an Optional containing the entity if found, otherwise empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one entity is found
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #gett(Class, Condition)
     */
    public <T> Optional<T> get(final Class<T> targetClass, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        return get(targetClass, null, whereClause);
    }

    /**
     * Retrieves specific properties of an entity based on a custom WHERE condition.
     *
     * <p>This method performs a SELECT query for only the specified properties
     * using the provided condition. This is useful for optimizing queries when
     * only certain fields are needed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition cond = Filters.and(Filters.eq("status", "active"), Filters.ge("age", 18));
     * Optional<User> user = executor.get(User.class,
     *     Arrays.asList("name", "email"), cond);                       // returns present Optional (name/email only) when a row matches
     *
     * Optional<User> none = executor.get(User.class,
     *     Arrays.asList("name", "email"), Filters.eq("status", "x"));  // returns Optional.empty() when no row matches
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param selectPropNames the property names to select (null for all properties)
     * @param whereClause the WHERE condition
     * @return an Optional containing the entity if found, otherwise empty
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one entity is found
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #gett(Class, Collection, Condition)
     */
    public <T> Optional<T> get(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        return Optional.ofNullable(gett(targetClass, selectPropNames, whereClause));
    }

    /**
     * Retrieves an entity by its primary key values through the nullable {@code gett} variant.
     *
     * <p>This method is the nullable counterpart to {@link #get(Class, Object...)}.
     * It returns the entity directly or {@code null} when no row matches, while still
     * throwing {@link DuplicateResultException} if multiple rows are returned.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = executor.gett(User.class, "user123"); // returns the mapped User, or null when no row matches
     * if (user != null) {
     *     System.out.println("Found: " + user.getName());
     * }
     *
     * executor.gett(User.class);            // throws IllegalArgumentException (ids is empty)
     * executor.gett(User.class, "a", "b");  // throws IllegalArgumentException (id count != single key column)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param ids the primary key values
     * @return the entity if found, otherwise null
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code ids} is null or empty,
     *         {@code targetClass} is not a bean class, {@code ids} contains a {@code null} or empty
     *         character-sequence key value, its length does not match the registered/annotated key columns of
     *         {@code targetClass}, or an id value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one entity is found
     */
    public final <T> T gett(final Class<T> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        return gett(targetClass, null, ids);
    }

    /**
     * Retrieves specific properties of an entity by its primary key values through the nullable {@code gett} variant.
     *
     * <p>This method performs a SELECT query for only the specified properties
     * based on the provided primary key values. It mirrors {@link #get(Class, Collection, Object...)}
     * but returns the mapped entity directly or {@code null} instead of {@link Optional}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = executor.gett(User.class,
     *     Arrays.asList("name", "email"), "user123"); // returns User with only name/email set, or null when no row matches
     *
     * User all = executor.gett(User.class,
     *     (Collection<String>) null, "user123");       // returns User with all properties, or null when no row matches
     *
     * executor.gett(User.class, Arrays.asList("name"));           // throws IllegalArgumentException (ids is empty)
     * executor.gett(User.class, Arrays.asList("name"), "a", "b"); // throws IllegalArgumentException (id count mismatch)
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param selectPropNames the property names to select (null for all properties)
     * @param ids the primary key values
     * @return the entity if found, otherwise null
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code ids} is null or empty,
     *         {@code targetClass} is not a bean class, {@code ids} contains a {@code null} or empty
     *         character-sequence key value, its length does not match the registered/annotated key columns of
     *         {@code targetClass}, or an id value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one entity is found
     */
    public final <T> T gett(final Class<T> targetClass, final Collection<String> selectPropNames, final Object... ids)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        return gett(targetClass, selectPropNames, idsToCondition(targetClass, ids));
    }

    /**
     * Retrieves an entity based on a custom WHERE condition through the nullable {@code gett} variant.
     *
     * <p>This method performs a SELECT query using the provided condition
     * and returns the entity directly or {@code null} instead of {@link Optional}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = executor.gett(User.class,
     *     Filters.eq("email", "user@example.com")); // returns the mapped User, or null when no row matches
     *
     * User none = executor.gett(User.class,
     *     Filters.eq("email", "missing@example.com")); // returns null when no row matches
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param whereClause the WHERE condition
     * @return the entity if found, otherwise null
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one entity is found
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     */
    public <T> T gett(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        return gett(targetClass, null, whereClause);
    }

    /**
     * Retrieves specific properties of an entity based on a custom WHERE condition through the nullable {@code gett} variant.
     *
     * <p>This abstract method must be implemented by concrete subclasses to perform
     * the actual database query and entity mapping. It is the terminal {@code gett} overload all
     * other {@code gett}/{@code get} façades delegate to.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = executor.gett(User.class,
     *     Arrays.asList("name", "email"),
     *     Filters.eq("user_id", "user123")); // returns User with name/email populated, or null when no row matches
     *
     * User all = executor.gett(User.class, null,
     *     Filters.eq("user_id", "user123"));  // returns User with all properties, or null when no row matches
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param selectPropNames the property names to select (null for all properties)
     * @param whereClause the WHERE condition
     * @return the entity if found, otherwise null
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one entity is found
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (the shipped executors append their
     *         own; see <i>Row Limits</i> in the class documentation)
     */
    public abstract <T> T gett(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException;

    /**
     * Inserts an entity into the database.
     *
     * <p>This method generates an INSERT statement based on the entity's properties
     * and executes it. All non-null insertable properties of the entity will be included in
     * the INSERT statement, primary-key properties too, also when a key value is {@code 0}. A bean-typed property that is
     * not annotated with {@code @Column} is a sub-entity and is not written (see <i>Entity-to-CQL mapping</i> in the class
     * documentation).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User();
     * user.setUserId("user123");
     * user.setName("John Doe");
     * user.setEmail("john@example.com");
     *
     * ResultSet result = executor.insert(user); // returns the driver ResultSet for the INSERT
     *
     * executor.insert((Object) null);           // throws IllegalArgumentException (entity is null)
     * }</pre>
     *
     * @param entity the entity to insert
     * @return the result set from the INSERT operation
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not a supported bean, or exposes no
     *         insertable properties, or a property value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS insert(final Object entity) throws IllegalArgumentException, RuntimeException {
        final SP cp = prepareInsert(entity);

        return execute(cp);
    }

    /**
     * Inserts a new record with the specified properties.
     *
     * <p>This method generates an INSERT statement using the provided property map
     * for the specified entity class. This is useful when you don't have a full
     * entity object but just the properties to insert.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Object> props = new HashMap<>();
     * props.put("userId", "user123");
     * props.put("name", "John Doe");
     * props.put("email", "john@example.com");
     *
     * ResultSet result = executor.insert(User.class, props); // returns the driver ResultSet for the INSERT
     *
     * executor.insert(User.class, new HashMap<>());          // throws IllegalArgumentException (props is empty)
     * }</pre>
     *
     * @param targetClass the entity class
     * @param props the properties to insert
     * @return the result set from the INSERT operation
     * @throws IllegalArgumentException if targetClass is null or is not a bean class, props is null or empty, or a value
     *         in props is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class
     *         documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS insert(final Class<?> targetClass, final Map<String, Object> props) throws IllegalArgumentException, RuntimeException {
        final SP cp = prepareInsert(targetClass, props);

        return execute(cp);
    }

    /**
     * Performs a batch insert of multiple entities.
     *
     * <p>This method creates a batch INSERT statement for all provided entities
     * and executes them together for better performance. All entities must be
     * of the same type. The base delegates to the subclass's batch-statement builder, and the
     * shipped executors validate the input there: a {@code null} or empty collection is rejected
     * with an {@code IllegalArgumentException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(user1, user2, user3);
     * ResultSet result = executor.batchInsert(users, BatchType.LOGGED); // returns the driver ResultSet for the batch
     *
     * executor.batchInsert(new ArrayList<>(), BatchType.LOGGED); // throws IllegalArgumentException (entities is empty)
     * }</pre>
     *
     * @param entities the collection of entities to insert
     * @param type the batch type; {@code null} is treated as {@code LOGGED} by the shipped executors
     * @return the result set from the batch INSERT operation
     * @throws IllegalArgumentException if {@code entities} is {@code null} or empty, contains a {@code null} element,
     *         or contains an entity that is not a supported bean or exposes no insertable properties (enforced by the
     *         shipped executors' batch-statement builders), or a property value is rejected when converted to its column's
     *         type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @throws IllegalStateException if {@code entities} has more than 65,535 elements, the driver's per-batch statement
     *         limit (thrown by the shipped executors' batch-statement builders)
     */
    public RS batchInsert(final Collection<?> entities, final BT type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
        final ST stmt = prepareBatchInsertStatement(entities, type);

        return execute(stmt);
    }

    /**
     * Performs a batch insert of multiple records using property maps.
     *
     * <p>This method creates a batch INSERT statement for all provided property maps
     * and executes them together for better performance. As with {@link #batchInsert(Collection, Object)},
     * the base delegates to the subclass's batch-statement builder, and the shipped executors
     * reject a {@code null} or empty {@code propsList} with an {@code IllegalArgumentException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Map<String, Object>> propsList = new ArrayList<>();
     * propsList.add(Map.of("userId", "user1", "name", "Alice"));
     * propsList.add(Map.of("userId", "user2", "name", "Bob"));
     *
     * ResultSet result = executor.batchInsert(User.class, propsList, BatchType.LOGGED); // returns the driver ResultSet for the batch
     *
     * executor.batchInsert(User.class, new ArrayList<>(), BatchType.LOGGED); // throws IllegalArgumentException (propsList is empty)
     * }</pre>
     *
     * @param targetClass the entity class
     * @param propsList the collection of property maps to insert
     * @param type the batch type; {@code null} is treated as {@code LOGGED} by the shipped executors
     * @return the result set from the batch INSERT operation
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, or {@code propsList} is {@code null} or
     *         empty or contains a {@code null} or empty map (enforced by the shipped executors' batch-statement
     *         builders), or a map value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in
     *         the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @throws IllegalStateException if {@code propsList} has more than 65,535 elements, the driver's per-batch
     *         statement limit (thrown by the shipped executors' batch-statement builders)
     */
    public RS batchInsert(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        final ST stmt = prepareBatchInsertStatement(targetClass, propsList, type);

        return execute(stmt);
    }

    /**
     * Updates an entity in the database.
     *
     * <p>This method generates an UPDATE statement based on the entity's non-key properties
     * and executes it. The primary key fields are used in the WHERE clause to identify
     * the record to update. By default, all non-key properties are updated, except a sub-entity (a bean-typed property that is
     * not annotated with {@code @Column}; see <i>Entity-to-CQL mapping</i> in the class documentation). A {@code null} property
     * value is bound as {@code null}, which clears that column (unlike {@link #insert(Object)}, which leaves {@code null}
     * properties out). A {@link Map} entity (an {@code @Entity}-annotated {@code Map} subclass whose class declares the key
     * properties) sets every entry that is not a key.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = executor.gett(User.class, "user123");
     * user.setEmail("newemail@example.com");
     * user.setLastModified(new Date());
     *
     * ResultSet result = executor.update(user); // returns the driver ResultSet for the UPDATE (all non-key props)
     *
     * executor.update((Object) null);           // throws IllegalArgumentException (entity is null)
     * }</pre>
     *
     * @param entity the entity to update
     * @return the result set from the UPDATE operation
     * @throws IllegalArgumentException if entity is null, if the entity's class is not a bean class, declares no
     *         updatable non-key property (for a {@code Map} entity: it has no non-key entry) or declares no key, if a
     *         key value is missing, or if a property or key value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS update(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        return update(entity, defaultUpdatePropNamesOf(entity));
    }

    /**
     * Returns the properties an entity-only update of {@code entity} sets by default: for a {@link Map} entity (an
     * {@code @Entity}-annotated {@code Map} subclass) its entry keys that are not key properties, in entry order; for any
     * other entity {@link #defaultUpdatePropNames(Class)} of its class.
     *
     * @param entity the entity (not {@code null})
     * @return the non-empty default update property names
     * @throws IllegalArgumentException if the entity's class is not a bean class or has no updatable non-key property, or a
     *         {@code Map} entity has a non-{@code String} key or no non-key entry
     */
    static Collection<String> defaultUpdatePropNamesOf(final Object entity) throws IllegalArgumentException {
        if (!(entity instanceof Map)) {
            return defaultUpdatePropNames(entity.getClass());
        }

        // WHY: Beans.isBeanClass accepts an @Entity-annotated Map subclass, so the class-based list is the Map's own getters (a
        // bogus "empty" column from isEmpty(), next to a typed key accessor) and the entries were lost. As for insert, a Map
        // entity's entries are its columns: every entry that is not a key is set.
        // WHY: a key is recognised by the rule update's primary-key check (checkNoPrimaryKeyProperties) applies, as the bean
        // branch does (defaultUpdatePropNames excludes canonicalKeyPropNames): matching only the registered spellings set the entry
        // "URL" of a Map entity with an accessor getURL() and registerKeys(["URL"]) (the key is stored as "url", the accessor's
        // property, which the entry "URL" names in another case), and update(entity) failed with "must not contain primary-key
        // property: URL". So an entry is a key if its name, or the property it resolves to (any case or snake_case, as
        // BeanInfo.getPropInfo resolves it), is one of the canonical key names.
        final Class<?> entityClass = entity.getClass();
        final Set<String> keyNames = canonicalKeyPropNameSet(entityClass);
        final List<String> updatePropNames = new ArrayList<>(((Map<?, ?>) entity).size());
        BeanInfo beanInfo = null;

        for (final Object entryKey : ((Map<?, ?>) entity).keySet()) {
            if (!(entryKey instanceof final String entryName)) {
                throw new IllegalArgumentException("Map entity keys must be property names, but found: " + entryKey + " in Map entity of class: "
                        + ClassUtil.getCanonicalClassName(entityClass));
            }

            if (keyNames.contains(entryName)) {
                continue;
            }

            if (!keyNames.isEmpty()) {
                if (beanInfo == null) {
                    beanInfo = ParserUtil.getBeanInfo(entityClass);
                }

                final PropInfo propInfo = beanInfo.getPropInfo(entryName);

                if (propInfo != null && keyNames.contains(propInfo.name)) {
                    continue;
                }
            }

            updatePropNames.add(entryName);
        }

        if (updatePropNames.isEmpty()) {
            throw new IllegalArgumentException("No non-key entry to update in Map entity of class: " + ClassUtil.getCanonicalClassName(entityClass));
        }

        return updatePropNames;
    }

    /**
     * Returns the properties an entity-only update sets by default: every updatable property that is not a key.
     *
     * @param entityClass the entity class
     * @return the non-empty default update property names
     * @throws IllegalArgumentException if {@code entityClass} is not a bean class or has no updatable non-key property
     */
    static Collection<String> defaultUpdatePropNames(final Class<?> entityClass) throws IllegalArgumentException {
        final Set<String> excludedKeyNames = canonicalKeyPropNameSet(entityClass);
        final Collection<String> updatePropNames = QueryUtil.updatePropNames(entityClass, excludedKeyNames);

        // Report the class here: the (entity, propNamesToUpdate) overloads would otherwise blame a 'propNamesToUpdate'
        // argument that the caller of update(entity) / batchUpdate(entities, type) never passed.
        if (N.isEmpty(updatePropNames)) {
            throw new IllegalArgumentException("No updatable non-key property defined in entity class: " + ClassUtil.getCanonicalClassName(entityClass));
        }

        return updatePropNames;
    }

    /**
     * Updates specific properties of an entity in the database.
     *
     * <p>This method generates an UPDATE statement for only the specified properties
     * and executes it. The primary key fields are used in the WHERE clause to identify
     * the record to update. A listed property whose value is {@code null} is bound as {@code null}, which clears
     * that column. For a {@link Map} entity (an {@code @Entity}-annotated {@code Map} subclass) the values are its
     * entries.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User();
     * user.setUserId("user123");
     * user.setEmail("newemail@example.com");
     * user.setLastModified(new Date());
     *
     * ResultSet result = executor.update(user,
     *     Arrays.asList("email", "lastModified")); // returns the driver ResultSet (only email/lastModified updated)
     *
     * executor.update(user, new ArrayList<>());    // throws IllegalArgumentException (propNamesToUpdate is empty)
     * }</pre>
     *
     * @param entity the entity containing the values to update
     * @param propNamesToUpdate the property names to update
     * @return the result set from the UPDATE operation
     * @throws IllegalArgumentException if entity is null, if propNamesToUpdate is null or empty, if the entity's
     *         class is not a bean class, if a primary-key property is requested for update, if the entity's class
     *         declares no key, if a key value is missing, if a name in propNamesToUpdate is not a property of
     *         the entity's class (for a {@code Map} entity: has no entry), or if a property or key value is rejected when
     *         converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS update(final Object entity, final Collection<String> propNamesToUpdate) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgument(N.notEmpty(propNamesToUpdate), "'propNamesToUpdate' can't be null or empty");

        final SP cp = prepareUpdate(entity, propNamesToUpdate);

        return execute(cp);
    }

    /**
     * Updates records based on a custom WHERE condition.
     *
     * <p>This method generates an UPDATE statement with the specified properties
     * and WHERE condition, then executes it. Cassandra only accepts an UPDATE whose WHERE clause
     * restricts the full primary key (equality, or {@code IN} on the partition key), so several
     * rows can be updated at once by listing their keys.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<String, Object> props = new HashMap<>();
     * props.put("status", "inactive");
     * props.put("lastModified", new Date());
     *
     * Condition where = Filters.in("userId", Arrays.asList("user1", "user2"));
     * ResultSet result = executor.update(User.class, props, where); // returns the driver ResultSet for the UPDATE
     *
     * executor.update(User.class, new HashMap<>(), where);          // throws IllegalArgumentException (props is empty)
     * }</pre>
     *
     * @param targetClass the entity class
     * @param props the properties to update
     * @param whereClause the WHERE condition
     * @return the result set from the UPDATE operation
     * @throws IllegalArgumentException if targetClass is null or is not a bean class, if props is null or empty, if
     *         {@code props} contains a primary-key property, if whereClause is null or contains a relation unsupported by
     *         CQL, or if a value in props or the condition is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS update(final Class<?> targetClass, final Map<String, Object> props, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(N.notEmpty(props), "'props' can't be null or empty.");

        final SP cp = prepareUpdate(targetClass, props, whereClause);

        return execute(cp);
    }

    /**
     * Executes a custom UPDATE query with parameters.
     *
     * <p>This method executes a user-provided UPDATE query with the specified parameters.
     * Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Overload resolution:</b> a call that passes only the query, or the query and a single
     * {@code Collection<String>} of values, compiles to {@link #update(Object)} or {@link #update(Object, Collection)}
     * instead, which treat the query string as an entity and throw {@link IllegalArgumentException} ("Not a bean
     * class"). Pass the values as separate arguments or as an {@code Object[]}, or use {@link #execute(String)} for a
     * statement without parameters.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String query = "UPDATE users SET status = ? WHERE user_id = ?";
     * ResultSet result = executor.update(query, "inactive", "user123"); // returns the driver ResultSet for the UPDATE
     *
     * executor.update("UPDATE users SET status = 'x' WHERE user_id = 'u1'"); // throws IllegalArgumentException (binds to update(Object))
     * executor.update(query, Arrays.asList("inactive", "user123"));         // throws IllegalArgumentException (binds to update(Object, Collection))
     * }</pre>
     *
     * @param query the UPDATE query to execute
     * @param parameters the query parameters
     * @return the result set from the UPDATE operation
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS update(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return execute(query, parameters);
    }

    /**
     * Performs a batch update of multiple entities.
     *
     * <p>This method creates a batch UPDATE statement for all provided entities
     * and executes them together for better performance. By default, all non-key
     * properties are updated; a {@code null} property value is bound as {@code null}, which clears that column. For
     * {@link Map} entities ({@code @Entity}-annotated {@code Map} subclasses) the updated properties are the first
     * entity's non-key entries, and every entity supplies their values from its own entries.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(user1, user2, user3);
     * ResultSet result = executor.batchUpdate(users, BatchType.LOGGED); // returns the driver ResultSet for the batch
     *
     * executor.batchUpdate(new ArrayList<>(), BatchType.LOGGED);        // throws IllegalArgumentException (entities is empty)
     * }</pre>
     *
     * @param entities the collection of entities to update
     * @param type the batch type; {@code null} is treated as {@code LOGGED} by the shipped executors
     * @return the result set from the batch UPDATE operation
     * @throws IllegalArgumentException if entities is null or empty, if any element is null, if the first entity's
     *         class is not a bean class or has no updatable non-key property (for a {@code Map} entity: no non-key
     *         entry), if an entity's class declares no key, if a key value is missing, if a {@code Map} entity lacks
     *         an entry for one of the updated properties, or if a property or key value is rejected when converted to its
     *         column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @throws IllegalStateException if {@code entities} has more than 65,535 elements, the driver's per-batch statement
     *         limit (thrown by the shipped executors' batch-statement builders)
     */
    public RS batchUpdate(final Collection<?> entities, final BT type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");

        final Object firstEntity = N.firstOrNullIfEmpty(entities);
        N.checkArgNotNull(firstEntity, "The first entity in the collection can't be null.");

        return batchUpdate(entities, defaultUpdatePropNamesOf(firstEntity), type);
    }

    /**
     * Performs a batch update of specific properties for multiple entities.
     *
     * <p>This method creates a batch UPDATE statement for all provided entities,
     * updating only the specified properties, and executes them together for better performance. A listed
     * property whose value is {@code null} is bound as {@code null}, which clears that column. A {@link Map} entity
     * ({@code @Entity}-annotated {@code Map} subclass) supplies the values from its entries.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(user1, user2, user3);
     * ResultSet result = executor.batchUpdate(users,
     *     Arrays.asList("status", "lastModified"), BatchType.LOGGED); // returns the driver ResultSet for the batch
     *
     * executor.batchUpdate(new ArrayList<>(),
     *     Arrays.asList("status"), BatchType.LOGGED);                   // throws IllegalArgumentException (entities is empty)
     * executor.batchUpdate(users, new ArrayList<>(), BatchType.LOGGED); // throws IllegalArgumentException (propNamesToUpdate is empty)
     * }</pre>
     *
     * @param entities the collection of entities to update
     * @param propNamesToUpdate the property names to update
     * @param type the batch type; {@code null} is treated as {@code LOGGED} by the shipped executors
     * @return the result set from the batch UPDATE operation
     * @throws IllegalArgumentException if entities or propNamesToUpdate is null or empty, if any element is
     *         null, if an entity's class is not a bean class, if propNamesToUpdate contains a primary-key property,
     *         if an entity's class declares no key, if a key value is missing, if a name in propNamesToUpdate is
     *         not a property of an entity's class (for a {@code Map} entity: has no entry), or if a property or key value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @throws IllegalStateException if {@code entities} has more than 65,535 elements, the driver's per-batch statement
     *         limit (thrown by the shipped executors' batch-statement builders)
     */
    public RS batchUpdate(final Collection<?> entities, final Collection<String> propNamesToUpdate, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");
        N.checkArgument(N.notEmpty(propNamesToUpdate), "'propNamesToUpdate' can't be null or empty");

        final ST stmt = prepareBatchUpdateStatement(entities, propNamesToUpdate, type);

        return execute(stmt);
    }

    /**
     * Performs a batch update using property maps.
     *
     * <p>This method creates a batch UPDATE statement for all provided property maps
     * and executes them together for better performance. Each map must contain the
     * key fields to identify the record and the fields to update. Like the other
     * {@code (Class, propsList, BT)} batch overloads, the base delegates to the subclass's
     * batch-statement builder, and the shipped executors reject a {@code null} or empty
     * {@code propsList} with an {@code IllegalArgumentException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Map<String, Object>> propsList = new ArrayList<>();
     * propsList.add(Map.of("userId", "user1", "status", "active"));
     * propsList.add(Map.of("userId", "user2", "status", "inactive"));
     *
     * ResultSet result = executor.batchUpdate(User.class, propsList, BatchType.LOGGED); // returns the driver ResultSet for the batch
     *
     * executor.batchUpdate(User.class, new ArrayList<>(), BatchType.LOGGED); // throws IllegalArgumentException (propsList is empty)
     * }</pre>
     *
     * @param targetClass the entity class
     * @param propsList the collection of property maps to update
     * @param type the batch type; {@code null} is treated as {@code LOGGED} by the shipped executors
     * @return the result set from the batch UPDATE operation
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propsList} is {@code null} or
     *         empty or contains a {@code null} map, {@code targetClass} declares no key, or a map lacks a non-null,
     *         non-empty value for a key property or has no non-key property (enforced by the shipped executors'
     *         batch-statement builders), or a map value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @throws IllegalStateException if {@code propsList} has more than 65,535 elements, the driver's per-batch
     *         statement limit (thrown by the shipped executors' batch-statement builders)
     */
    public RS batchUpdate(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        final ST stmt = prepareBatchUpdateStatement(targetClass, propsList, type);

        return execute(stmt);
    }

    /**
     * Performs a batch update with a custom query and multiple parameter sets.
     *
     * <p>This method executes the same UPDATE query multiple times with different
     * parameter sets in a single batch for better performance. The base delegates to the
     * subclass's batch-statement builder, and the shipped executors reject a {@code null} or
     * empty {@code parametersList} with an {@code IllegalArgumentException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String query = "UPDATE users SET status = ? WHERE user_id = ?";
     * List<Object[]> params = Arrays.asList(
     *     new Object[] {"active", "user1"},
     *     new Object[] {"inactive", "user2"}
     * );
     *
     * ResultSet result = executor.batchUpdate(query, params, BatchType.LOGGED); // returns the driver ResultSet for the batch
     *
     * executor.batchUpdate(query, new ArrayList<>(), BatchType.LOGGED); // throws IllegalArgumentException (parametersList is empty)
     * }</pre>
     *
     * @param query the UPDATE query to execute
     * @param parametersList the collection of parameter arrays
     * @param type the batch type; {@code null} is treated as {@code LOGGED} by the shipped executors
     * @return the result set from the batch UPDATE operation
     * @throws IllegalArgumentException if {@code query} is {@code null} or {@code parametersList} is {@code null},
     *         empty, or contains a {@code null} element (enforced by the shipped executors' batch-statement
     *         builders), if the CQL contains malformed or mixed parameter markers, if an element's parameter count
     *         or names do not match the prepared statement, or if a parameter value is rejected when converted to its column's
     *         type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @throws IllegalStateException if {@code parametersList} has more than 65,535 elements, the driver's per-batch
     *         statement limit (thrown by the shipped executors' batch-statement builders)
     */
    public RS batchUpdate(final String query, final Collection<?> parametersList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        final ST stmt = prepareBatchUpdateStatement(query, parametersList, type);

        return execute(stmt);
    }

    /**
     * Deletes an entity from the database.
     *
     * <p>This method generates a DELETE statement based on the entity's primary key
     * values and executes it. The entire row will be deleted.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User();
     * user.setUserId("user123");
     *
     * ResultSet result = executor.delete(user); // returns the driver ResultSet for the DELETE (entire row)
     *
     * executor.delete((Object) null);           // throws IllegalArgumentException (entity is null)
     * }</pre>
     *
     * @param entity the entity to delete (must have primary key values set)
     * @return the result set from the DELETE operation
     * @throws IllegalArgumentException if entity is null, if the entity's class is not a bean class or declares
     *         no key, if a key value is missing, or if a key value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS delete(final Object entity) throws IllegalArgumentException, RuntimeException {
        return delete(entity, null);
    }

    /**
     * Deletes specific properties of an entity from the database.
     *
     * <p>In Cassandra, this method can be used to delete specific column values
     * (setting them to null) rather than deleting the entire row. If propNamesToDelete
     * is null, the entire row is deleted; an empty (non-null) collection is rejected.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User();
     * user.setUserId("user123");
     *
     * // Delete only specific columns
     * ResultSet result = executor.delete(user, Arrays.asList("email", "phone")); // returns the driver ResultSet (clears email/phone)
     *
     * // Delete the entire row (null prop names)
     * ResultSet whole = executor.delete(user, (Collection<String>) null);        // returns the driver ResultSet (entire row removed)
     *
     * executor.delete(user, new ArrayList<>()); // throws IllegalArgumentException (propNamesToDelete is empty, not null)
     * }</pre>
     *
     * @param entity the entity identifying the row to delete from
     * @param propNamesToDelete the property names to delete (null for entire row)
     * @return the result set from the DELETE operation
     * @throws IllegalArgumentException if entity is null, if propNamesToDelete is empty (but not null), if the
     *         entity's class is not a bean class or declares no key, if a key value is missing, if a primary-key
     *         property is requested for deletion, or if a key value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS delete(final Object entity, final Collection<String> propNamesToDelete) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgument(propNamesToDelete == null || N.notEmpty(propNamesToDelete), "'propNamesToDelete' can't be empty (pass null to delete the entire row)");

        return delete(entity.getClass(), propNamesToDelete, entityToCondition(entity));
    }

    /**
     * Deletes a record by its primary key values.
     *
     * <p>This method generates a DELETE statement for the specified primary key
     * values and executes it. The entire row will be deleted.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet result = executor.delete(User.class, "user123"); // returns the driver ResultSet for the DELETE
     *
     * executor.delete(User.class, new Object[0]); // throws IllegalArgumentException (ids is empty)
     * executor.delete(User.class, "a", "b");      // throws IllegalArgumentException (id count != single key column)
     * }</pre>
     *
     * @param targetClass the entity class
     * @param ids the primary key values, in the order of the declared key columns
     * @return the result set from the DELETE operation
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code ids} is null or empty,
     *         {@code targetClass} is not a bean class, {@code ids} contains a {@code null} or empty
     *         character-sequence key value, its length does not match the registered/annotated key columns of
     *         {@code targetClass}, or an id value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public final RS delete(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        return delete(targetClass, null, ids);
    }

    /**
     * Deletes specific properties or entire record by primary key values.
     *
     * <p>If propNamesToDelete is specified, only those column values are deleted (set to null).
     * If propNamesToDelete is null, the entire row is deleted; an empty (non-null) collection is rejected.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete specific columns
     * ResultSet result = executor.delete(User.class,
     *     Arrays.asList("email", "phone"), "user123"); // returns the driver ResultSet (clears email/phone)
     *
     * // Delete entire row
     * ResultSet whole = executor.delete(User.class, null, "user123"); // returns the driver ResultSet (entire row removed)
     *
     * executor.delete(User.class, new ArrayList<>(), "user123"); // throws IllegalArgumentException (propNamesToDelete empty, not null)
     * executor.delete(User.class, Arrays.asList("email"), new Object[0]); // throws IllegalArgumentException (ids is empty)
     * }</pre>
     *
     * @param targetClass the entity class
     * @param propNamesToDelete the property names to delete; pass {@code null} to delete the
     *        entire row
     * @param ids the primary key values, in the order of the declared key columns
     * @return the result set from the DELETE operation
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, if {@code propNamesToDelete} is
     *         non-null but empty, if {@code ids} is null or empty, if {@code targetClass} is not a bean class, if
     *         {@code ids} contains a {@code null} or empty character-sequence key value or its length does not match
     *         the registered/annotated key columns of {@code targetClass}, if {@code propNamesToDelete} contains a
     *         primary-key property, or if an id value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public final RS delete(final Class<?> targetClass, final Collection<String> propNamesToDelete, final Object... ids)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(propNamesToDelete == null || N.notEmpty(propNamesToDelete), "'propNamesToDelete' can't be empty (pass null to delete the entire row)");

        return delete(targetClass, propNamesToDelete, idsToCondition(targetClass, ids));
    }

    /**
     * Deletes records based on a custom WHERE condition.
     *
     * <p>This method generates a DELETE statement with the specified WHERE condition
     * and executes it. All matching rows will be deleted. Cassandra only accepts a DELETE whose WHERE
     * clause restricts the primary key (equality, or {@code IN} on the partition key), not arbitrary columns.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition where = Filters.in("userId", Arrays.asList("user1", "user2"));
     * ResultSet result = executor.delete(User.class, where); // returns the driver ResultSet for the DELETE
     * }</pre>
     *
     * @param targetClass the entity class
     * @param whereClause the WHERE condition
     * @return the result set from the DELETE operation
     * @throws IllegalArgumentException if targetClass is null or is not a bean class, whereClause is null or contains a
     *         relation unsupported by CQL, or a condition value is rejected when converted to its column's type (see
     *         <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS delete(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return delete(targetClass, null, whereClause);
    }

    /**
     * Deletes specific properties or entire records based on a WHERE condition.
     *
     * <p>If propNamesToDelete is specified, only those column values are deleted (set to null)
     * in the matching rows. If propNamesToDelete is null, the entire matching rows are deleted; an empty
     * (non-null) collection is rejected.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition where = Filters.in("userId", Arrays.asList("user1", "user2")); // DELETE must restrict the primary key
     *
     * // Delete specific columns in matching rows
     * ResultSet result = executor.delete(User.class,
     *     Arrays.asList("lastLogin", "sessionToken"), where);     // returns the driver ResultSet (clears those columns)
     *
     * // Delete the entire matching rows (null prop names)
     * ResultSet whole = executor.delete(User.class, null, where); // returns the driver ResultSet (entire rows removed)
     *
     * executor.delete(User.class, new ArrayList<>(), where); // throws IllegalArgumentException (propNamesToDelete empty, not null)
     * }</pre>
     *
     * @param targetClass the entity class
     * @param propNamesToDelete the property names to delete (null for entire rows)
     * @param whereClause the WHERE condition
     * @return the result set from the DELETE operation
     * @throws IllegalArgumentException if targetClass is null or is not a bean class, if propNamesToDelete is empty
     *         (but not null) or contains a primary-key property, if whereClause is null or contains a relation
     *         unsupported by CQL, or if a condition value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS delete(final Class<?> targetClass, final Collection<String> propNamesToDelete, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(propNamesToDelete == null || N.notEmpty(propNamesToDelete), "'propNamesToDelete' can't be empty (pass null to delete the entire row)");

        final SP cp = prepareDelete(targetClass, propNamesToDelete, whereClause);

        return execute(cp);
    }

    /**
     * Performs a batch delete of multiple entities.
     *
     * <p>This method deletes all provided entities in a single {@code DELETE} whose {@code WHERE}
     * clause matches every entity's primary key (an {@code IN} over the key). Each entity must have
     * its primary key values set.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> usersToDelete = Arrays.asList(user1, user2, user3);
     * ResultSet result = executor.batchDelete(usersToDelete); // returns the driver ResultSet for the batch DELETE
     *
     * executor.batchDelete(new ArrayList<>());                // throws IllegalArgumentException (entities is empty)
     * }</pre>
     *
     * @param entities the collection of entities to delete
     * @return the result set from the batch DELETE operation
     * @throws IllegalArgumentException if entities is null or empty, if any element is null or is not an
     *         instance of the first entity's class, if the entity's class is not a bean class or has no
     *         single-column key, if a key value is missing, or if a key value is rejected when converted to its column's type
     *         (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS batchDelete(final Collection<?> entities) throws IllegalArgumentException, RuntimeException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");

        final Object firstEntity = N.firstOrNullIfEmpty(entities);
        N.checkArgNotNull(firstEntity, "The first entity in the collection can't be null.");
        final Class<?> entityClass = firstEntity.getClass();
        final Condition cond = entityToCondition(entityClass, entities);

        return delete(entityClass, cond);
    }

    /**
     * Performs a batch delete of specific properties from multiple entities.
     *
     * <p>This method deletes specific column values from all provided entities
     * in a single batch operation. If propNamesToDelete is null, entire rows are deleted.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(user1, user2, user3);
     * ResultSet result = executor.batchDelete(users, Arrays.asList("email", "phone")); // returns the driver ResultSet (clears email/phone)
     *
     * // null prop names -> entire rows removed
     * ResultSet whole = executor.batchDelete(users, (Collection<String>) null);        // returns the driver ResultSet (entire rows removed)
     *
     * executor.batchDelete(new ArrayList<>(), Arrays.asList("email")); // throws IllegalArgumentException (entities is empty)
     * executor.batchDelete(users, new ArrayList<>());                  // throws IllegalArgumentException (propNamesToDelete empty, not null)
     * }</pre>
     *
     * @param entities the collection of entities to delete from
     * @param propNamesToDelete the property names to delete (null for entire rows)
     * @return the result set from the batch DELETE operation
     * @throws IllegalArgumentException if entities is null or empty, if propNamesToDelete is empty (but not null),
     *         if any element of entities is null or is not an instance of the first entity's class, if the entity's
     *         class is not a bean class or has no single-column key, if a key value is missing, if
     *         propNamesToDelete contains a primary-key property, or if a key value is rejected when converted to its column's
     *         type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public RS batchDelete(final Collection<?> entities, final Collection<String> propNamesToDelete) throws IllegalArgumentException, RuntimeException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");
        final Object firstEntity = N.firstOrNullIfEmpty(entities);
        N.checkArgNotNull(firstEntity, "The first entity in the collection can't be null.");
        N.checkArgument(propNamesToDelete == null || N.notEmpty(propNamesToDelete), "'propNamesToDelete' can't be empty (pass null to delete the entire row)");

        final Class<?> entityClass = firstEntity.getClass();
        final Condition cond = entityToCondition(entityClass, entities);

        return delete(entityClass, propNamesToDelete, cond);
    }

    /**
     * Checks if a record exists by its primary key values.
     *
     * <p>This method performs an efficient existence check using the provided
     * primary key values. It's optimized to return only a minimal result set.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * boolean exists = executor.exists(User.class, "user123"); // returns true if a row with that key exists, else false
     * if (exists) {
     *     System.out.println("User exists");
     * }
     *
     * executor.exists(User.class);            // throws IllegalArgumentException (ids is empty)
     * executor.exists(User.class, "a", "b");  // throws IllegalArgumentException (id count != single key column)
     * }</pre>
     *
     * @param targetClass the entity class
     * @param ids the primary key values, in the order of the declared key columns
     * @return {@code true} if a record exists with the given primary key, {@code false} otherwise
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code ids} is null or empty,
     *         {@code targetClass} is not a bean class, {@code ids} contains a {@code null} or empty
     *         character-sequence key value, its length does not match the registered/annotated key columns of
     *         {@code targetClass}, or an id value is rejected when converted to its column's type (see <i>Bind Value
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public final boolean exists(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        return exists(targetClass, idsToCondition(targetClass, ids));
    }

    /**
     * Checks if any records exist matching the specified condition.
     *
     * <p>This method performs an efficient existence check using the provided
     * WHERE condition. It's optimized to return only a minimal result set.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition where = Filters.eq("email", "user@example.com");
     * boolean exists = executor.exists(User.class, where);     // returns true if at least one row matches, else false
     *
     * boolean any = executor.exists(User.class, (Condition) null); // returns true if the table has at least one row
     * }</pre>
     *
     * @param targetClass the entity class whose table is queried
     * @param whereClause the WHERE condition; pass {@code null} to check whether the table has at
     *        least one row
     * @return {@code true} if at least one record matches the condition, {@code false} otherwise
     * @throws IllegalArgumentException if {@code targetClass} is {@code null} or is not a bean class,
     *         {@code whereClause} contains a relation unsupported by CQL, or a condition value is rejected when converted to
     *         its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     */
    public boolean exists(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final ImmutableList<String> keyNames = getKeyNames(targetClass);
        final SP cp = prepareQuery(targetClass, keyNames, whereClause, 1);
        final RS resultSet = execute(cp);

        return resultSet.iterator().hasNext();
    }

    /**
     * Counts the number of records matching the specified condition.
     *
     * <p>This method executes a COUNT query with the provided WHERE condition
     * and returns the count of matching records.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition where = Filters.eq("status", "active");
     * long activeUsers = executor.count(User.class, where);     // returns the matching row count (0 when none match)
     * System.out.println("Active users: " + activeUsers);
     *
     * long total = executor.count(User.class, (Condition) null); // returns the total row count of the table
     * }</pre>
     *
     * @param targetClass the entity class whose table is queried
     * @param whereClause the WHERE condition; pass {@code null} to count all rows in the table
     * @return the count of records matching the condition, or {@code 0} if no rows match
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public long count(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        // Note: no LIMIT is appended to the COUNT(*) query: a count is one row, and Cassandra (5.0) applies LIMIT to the
        // aggregated result rows, not to the rows counted ("SELECT count(*) ... LIMIT 1" over 3 rows returns 3).
        final SP cp = prepareQuery(targetClass, COUNT_SELECT_PROP_NAMES, whereClause, 0);

        return withPositionalSpParameters(() -> queryForSingleValue(long.class, cp.query(), cp.parameters().toArray())).orElse(0L);
    }

    /**
     * Builds a {@code SELECT ... LIMIT 1} CQL query from the given condition and returns the first
     * matching row mapped to an instance of {@code targetClass}.
     *
     * <p>All properties of the entity class are selected. The generated CQL uses named bind markers (such as
     * {@code :email}) bound from the {@link Condition}'s values; only the first row of the {@code ResultSet} is consumed.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is found, the mapped entity is returned as a <i>present</i>
     * {@code Optional}. Because {@code Optional} cannot carry a {@code null} payload, the mapped entity
     * itself must be non-null.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<User> user = executor.findFirst(User.class,
     *     Filters.eq("email", "user@example.com")); // returns present Optional<User> for the first match
     *
     * Optional<User> none = executor.findFirst(User.class,
     *     Filters.eq("email", "missing@example.com")); // returns Optional.empty() when no row matches
     * }</pre>
     *
     * @param <T> the entity type to map the result row to
     * @param targetClass the entity class with getter/setter methods matching column names
     * @param whereClause the WHERE condition used to build the CQL query (may be {@code null})
     * @return a <i>present</i> {@code Optional<T>} holding the first mapped row when at least one row is
     *         returned; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #findFirst(Class, Collection, Condition)
     * @see #findFirst(Class, String, Object...)
     */
    public <T> Optional<T> findFirst(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return findFirst(targetClass, null, whereClause);
    }

    /**
     * Builds a {@code SELECT <selectPropNames> ... LIMIT 1} CQL query from the given condition and
     * returns the first matching row mapped to an instance of {@code targetClass}.
     *
     * <p>The generated CQL projects only the requested properties (or all properties when
     * {@code selectPropNames} is {@code null}). Only the first row of the {@code ResultSet} is consumed.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is found, the mapped entity is returned as a <i>present</i>
     * {@code Optional}. Because {@code Optional} cannot carry a {@code null} payload, the mapped entity
     * itself must be non-null.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<User> user = executor.findFirst(User.class,
     *     Arrays.asList("userId", "name"),
     *     Filters.eq("status", "active")); // returns present Optional<User> (only userId/name set) for the first match
     *
     * Optional<User> all = executor.findFirst(User.class, null,
     *     Filters.eq("status", "active")); // returns present Optional with all properties, or empty when no row matches
     * }</pre>
     *
     * @param <T> the entity type to map the result row to
     * @param targetClass the entity class with getter/setter methods matching column names
     * @param selectPropNames the property names to select, or {@code null} for all properties
     * @param whereClause the WHERE condition used to build the CQL query (may be {@code null})
     * @return a <i>present</i> {@code Optional<T>} holding the first mapped row when at least one row is
     *         returned; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #findFirst(Class, Condition)
     * @see #findFirst(Class, String, Object...)
     */
    public <T> Optional<T> findFirst(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = prepareQuery(targetClass, selectPropNames, whereClause, 1);

        return withPositionalSpParameters(() -> findFirst(targetClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Lists all entities matching the specified condition.
     *
     * <p>This method executes a query and returns all matching entities as a List.
     * Be careful with large result sets as all results are loaded into memory.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition where = Filters.eq("status", "active");
     * List<User> activeUsers = executor.list(User.class, where); // returns a (possibly empty) mutable List of matches
     *
     * List<User> all = executor.list(User.class, (Condition) null); // returns every row in the table as a List
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class with getter/setter methods matching column names
     * @param whereClause the WHERE condition (may be {@code null} to select every row)
     * @return a list of all matching entities; empty if no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     */
    public <T> List<T> list(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return list(targetClass, null, whereClause);
    }

    /**
     * Lists entities with specific properties matching the condition.
     *
     * <p>This method executes a query selecting only specified properties
     * and returns all matching entities as a List.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition where = Filters.ge("age", 18);
     * List<User> adults = executor.list(User.class,
     *     Arrays.asList("userId", "name", "age"), where); // returns a (possibly empty) List with only those 3 props set
     *
     * List<User> allProps = executor.list(User.class, null, where); // returns matches with all properties populated
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class with getter/setter methods matching column names
     * @param selectPropNames the property names to select; pass {@code null} for all properties
     * @param whereClause the WHERE condition (may be {@code null} to select every row)
     * @return a list of all matching entities; empty if no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     */
    public <T> List<T> list(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = prepareQuery(targetClass, selectPropNames, whereClause);

        return withPositionalSpParameters(() -> list(targetClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Queries for a Dataset of entities matching the specified condition.
     *
     * <p>This method executes a query and returns results as a Dataset, which provides
     * additional data manipulation capabilities compared to a simple List.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition where = Filters.and(Filters.ge("age", 25), Filters.le("age", 35));
     * Dataset dataset = executor.query(User.class, where); // returns a (possibly empty) Dataset of matching rows
     * ImmutableList<String> departments = dataset.getColumn("department");
     *
     * Dataset all = executor.query(User.class, (Condition) null); // returns a Dataset of every row in the table
     * }</pre>
     *
     * @param targetClass the entity class with getter/setter methods matching column names
     * @param whereClause the WHERE condition (may be {@code null} to select every row)
     * @return a Dataset containing all matching entities; empty Dataset if no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     */
    public Dataset query(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return query(targetClass, null, whereClause);
    }

    /**
     * Queries for a Dataset of entities with specific properties matching the specified condition.
     *
     * <p>This method allows selecting only specific properties from the entity, which can improve
     * performance by reducing data transfer.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Dataset dataset = executor.query(User.class, Arrays.asList("id", "name", "email"),
     *                                  Filters.eq("status", "active")); // returns a Dataset with only those 3 columns
     *
     * Dataset all = executor.query(User.class, null,
     *                              Filters.eq("status", "active"));     // returns a Dataset with all columns
     * }</pre>
     *
     * @param targetClass the entity class with getter/setter methods matching column names
     * @param selectPropNames the property names to select; pass {@code null} for all properties
     * @param whereClause the WHERE condition (may be {@code null} to select every row)
     * @return a Dataset containing the selected properties of matching entities; empty Dataset
     *         if no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     */
    public Dataset query(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = prepareQuery(targetClass, selectPropNames, whereClause);

        return withPositionalSpParameters(() -> query(targetClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a boolean.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalBoolean.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalBoolean} is <i>present</i> and holds the primitive default {@code false}. Use
     * {@link #queryForSingleValue(Class, Class, String, Condition)} with {@code Boolean.class} if you need
     * to distinguish {@code NULL} from a real {@code false}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalBoolean isActive = executor.queryForBoolean(User.class, "is_active",
     *     Filters.eq("id", userId)); // returns present OptionalBoolean (false when the column is NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code OptionalBoolean} holding the column value (or {@code false} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalBoolean.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation); or
     *         the value read
     *         cannot be converted to {@code boolean} (for example a {@code bigint} or {@code double} value, an
     *         {@code int} other than {@code 1}, {@code 0} or {@code -1}, or text other than {@code 1}/{@code 0}/{@code -1}/
     *         {@code y}/{@code n}/{@code true}/{@code false} once its padding is removed &mdash; blank text converts to
     *         {@code false}; see <i>Boolean Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForBoolean(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public OptionalBoolean queryForBoolean(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Boolean.class, propName, whereClause).mapToBoolean(ToBooleanFunction.UNBOX);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a char.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalChar.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalChar} is <i>present</i> and holds the primitive default {@code (char) 0}. Use
     * {@link #queryForSingleValue(Class, Class, String, Condition)} with {@code Character.class} if you
     * need to distinguish {@code NULL} from a real {@code (char) 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalChar grade = executor.queryForChar(Student.class, "grade",
     *     Filters.eq("student_id", studentId)); // returns present OptionalChar ((char) 0 when NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code OptionalChar} holding the column value (or the default {@code char}
     *         for {@code NULL}) when at least one row is returned; {@code OptionalChar.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForChar(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public OptionalChar queryForChar(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Character.class, propName, whereClause).mapToChar(ToCharFunction.UNBOX);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a byte.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalByte.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalByte} is <i>present</i> and holds the primitive default {@code (byte) 0}. Use
     * {@link #queryForSingleValue(Class, Class, String, Condition)} with {@code Byte.class} if you need
     * to distinguish {@code NULL} from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalByte statusCode = executor.queryForByte(Request.class, "status_code",
     *     Filters.eq("request_id", requestId)); // returns present OptionalByte (0 when NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code OptionalByte} holding the column value (or {@code 0} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalByte.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForByte(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public OptionalByte queryForByte(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Byte.class, propName, whereClause).mapToByte(ToByteFunction.UNBOX);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a short.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalShort.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalShort} is <i>present</i> and holds the primitive default {@code (short) 0}. Use
     * {@link #queryForSingleValue(Class, Class, String, Condition)} with {@code Short.class} if you need
     * to distinguish {@code NULL} from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalShort port = executor.queryForShort(Server.class, "port",
     *     Filters.eq("server_name", "web-01")); // returns present OptionalShort (0 when NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code OptionalShort} holding the column value (or {@code 0} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalShort.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForShort(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public OptionalShort queryForShort(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Short.class, propName, whereClause).mapToShort(ToShortFunction.UNBOX);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as an int.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalInt.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalInt} is <i>present</i> and holds the primitive default {@code 0}. Use
     * {@link #queryForSingleValue(Class, Class, String, Condition)} with {@code Integer.class} if you
     * need to distinguish {@code NULL} from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalInt count = executor.queryForInt(Product.class, "quantity",
     *     Filters.eq("product_id", productId)); // returns present OptionalInt (0 when NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code OptionalInt} holding the column value (or {@code 0} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalInt.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForInt(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public OptionalInt queryForInt(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Integer.class, propName, whereClause).mapToInt(ToIntFunction.UNBOX);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a long.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalLong.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalLong} is <i>present</i> and holds the primitive default {@code 0L}. Use
     * {@link #queryForSingleValue(Class, Class, String, Condition)} with {@code Long.class} if you need
     * to distinguish {@code NULL} from a real {@code 0L}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalLong timestamp = executor.queryForLong(Event.class, "timestamp",
     *     Filters.eq("event_id", eventId)); // returns present OptionalLong (0L when NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code OptionalLong} holding the column value (or {@code 0L} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalLong.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForLong(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public OptionalLong queryForLong(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Long.class, propName, whereClause).mapToLong(ToLongFunction.UNBOX);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a float.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalFloat.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalFloat} is <i>present</i> and holds the primitive default {@code 0.0f}. Use
     * {@link #queryForSingleValue(Class, Class, String, Condition)} with {@code Float.class} if you need
     * to distinguish {@code NULL} from a real {@code 0.0f}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalFloat rating = executor.queryForFloat(Product.class, "rating",
     *     Filters.eq("product_id", productId)); // returns present OptionalFloat (0.0f when NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code OptionalFloat} holding the column value (or {@code 0.0f} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalFloat.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForFloat(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public OptionalFloat queryForFloat(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Float.class, propName, whereClause).mapToFloat(ToFloatFunction.UNBOX);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a double.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalDouble.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalDouble} is <i>present</i> and holds the primitive default {@code 0.0d}. Use
     * {@link #queryForSingleValue(Class, Class, String, Condition)} with {@code Double.class} if you need
     * to distinguish {@code NULL} from a real {@code 0.0d}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalDouble price = executor.queryForDouble(Product.class, "price",
     *     Filters.eq("product_id", productId)); // returns present OptionalDouble (0.0d when NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code OptionalDouble} holding the column value (or {@code 0.0d} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalDouble.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForDouble(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public OptionalDouble queryForDouble(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(targetClass, Double.class, propName, whereClause).mapToDouble(ToDoubleFunction.UNBOX);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a String.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code Nullable} is <i>present-but-null</i> ({@code Nullable.of(null)}), preserving the distinction
     * between "no row matched" and "row matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<String> email = executor.queryForString(User.class, "email",
     *     Filters.eq("username", "john")); // returns present Nullable (may hold null when the column is NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code Nullable<String>} holding the column value (possibly {@code null}
     *         for {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForString(String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public Nullable<String> queryForString(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(targetClass, String.class, propName, whereClause);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as a {@link java.util.Date}.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code Nullable} is <i>present-but-null</i> ({@code Nullable.of(null)}), preserving the distinction
     * between "no row matched" and "row matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Date> created = executor.queryForDate(User.class, "created_at",
     *     Filters.eq("user_id", userId)); // returns present Nullable (may hold null when the column is NULL); empty when no row matches
     * }</pre>
     *
     * @param targetClass the entity class used to derive the table/column mapping
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code Nullable<Date>} holding the column value (possibly {@code null} for
     *         {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when the query
     *         returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propName} is
     *         {@code null} or empty, {@code whereClause} contains a relation unsupported by CQL, or a condition value is
     *         rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForDate(Class, Class, String, Condition)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public Nullable<Date> queryForDate(final Class<?> targetClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(targetClass, Date.class, propName, whereClause);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row as the specified {@link Date} subclass.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code Nullable} is <i>present-but-null</i> ({@code Nullable.of(null)}), preserving the distinction
     * between "no row matched" and "row matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<java.sql.Timestamp> lastLogin = executor.queryForDate(
     *     User.class, java.sql.Timestamp.class, "last_login",
     *     Filters.eq("user_id", userId)); // returns present Nullable (may hold null when the column is NULL); empty when no row matches
     * }</pre>
     *
     * @param <E> the specific {@link Date} subtype to return (for example, {@link java.sql.Timestamp})
     * @param targetClass the entity class used to derive the table/column mapping
     * @param valueClass the specific {@link Date} class the column value is converted to
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code Nullable<E>} holding the column value (possibly {@code null} for
     *         {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when the query
     *         returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code valueClass} is
     *         {@code null}, {@code propName} is {@code null} or empty, {@code whereClause} contains a relation unsupported
     *         by CQL, or a condition value is rejected when converted to its column's type (see <i>Bind Value Conversion</i>
     *         in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForDate(Class, String, Condition)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     */
    @Beta
    public <E extends Date> Nullable<E> queryForDate(final Class<?> targetClass, final Class<E> valueClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(targetClass, valueClass, propName, whereClause);
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row converted to {@code valueClass}.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, a wrapper or other reference
     * {@code valueClass} yields a <i>present-but-null</i> {@code Nullable} ({@code Nullable.of(null)}).
     * Primitive class tokens yield the primitive default (for example, {@code int.class} yields
     * {@code Nullable.of(0)}), and a type whose default is not {@code null}, such as {@code Optional},
     * {@code Nullable} or {@code OptionalInt}, yields its empty value (for example, {@code Optional.class} yields
     * {@code Nullable.of(Optional.empty())}). Use a wrapper class such as {@code Integer.class} to preserve {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<BigDecimal> price = executor.queryForSingleValue(
     *     Product.class, BigDecimal.class, "price",
     *     Filters.eq("id", productId)); // returns present Nullable (may hold null when the column is NULL); empty when no row matches
     * }</pre>
     *
     * @param <V> the value type to return
     * @param targetClass the entity class used to derive the table/column mapping
     * @param valueClass the Java class the column value is converted to
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code Nullable<V>} holding the column value (possibly {@code null} for
     *         {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when the query
     *         returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code valueClass} is
     *         {@code null}, {@code propName} is {@code null} or empty, {@code whereClause} contains a relation unsupported
     *         by CQL, or a condition value is rejected when converted to its column's type (see <i>Bind Value Conversion</i>
     *         in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForSingleNonNull(Class, Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    public <V> Nullable<V> queryForSingleValue(final Class<?> targetClass, final Class<V> valueClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(valueClass, cs.valueClass);
        N.checkArgNotEmpty(propName, cs.propName);

        final SP cp = prepareQuery(targetClass, List.of(propName), whereClause, 1);

        return withPositionalSpParameters(() -> queryForSingleValue(valueClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Builds a {@code SELECT <propName> ... LIMIT 1} CQL query from the given condition and returns the
     * value of {@code propName} from the first row converted to {@code valueClass}, wrapped in an
     * {@link Optional} that is guaranteed to be non-null when present.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query returns no rows. When a row is returned, the column value is wrapped in the
     * {@code Optional} via {@link Optional#of(Object)} after conversion. If the converted value is {@code null},
     * this method throws {@link NullPointerException} rather than returning {@code Optional.empty()}.
     * A {@code NULL} column maps to the default value of {@code valueClass}: the primitive default for a primitive
     * class token (for example, {@code int.class} yields {@code Optional.of(0)}), an empty value for a type whose
     * default is not {@code null} such as {@code Optional}, {@code Nullable} or {@code OptionalInt} (for example,
     * {@code Optional.class} yields {@code Optional.of(Optional.empty())}), and {@code null} for a wrapper or other
     * reference type, which causes the exception.
     * Use {@link #queryForSingleValue(Class, Class, String, Condition)} (which returns
     * {@link Nullable}) with a wrapper or other reference target whose default is {@code null} (not an {@code Optional}-like type) to preserve {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<String> email = executor.queryForSingleNonNull(
     *     User.class, String.class, "email",
     *     Filters.eq("username", "john")); // returns present Optional with the value; empty when no row matches; throws NullPointerException if the matched value is NULL
     * }</pre>
     *
     * @param <V> the value type to return
     * @param targetClass the entity class used to derive the table/column mapping
     * @param valueClass the Java class the column value is converted to
     * @param propName the property name (column) whose value is returned
     * @param whereClause the WHERE condition used to build the CQL query
     * @return a <i>present</i> {@code Optional<V>} holding the converted non-null value when a row is returned;
     *         {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code valueClass} is
     *         {@code null}, {@code propName} is {@code null} or empty, {@code whereClause} contains a relation unsupported
     *         by CQL, or a condition value is rejected when converted to its column's type (see <i>Bind Value Conversion</i>
     *         in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws NullPointerException if a row is returned but the converted column value is
     *         {@code null}, because {@link Optional#of(Object)} rejects a null payload
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (see <i>Row Limits</i> in the class
     *         documentation)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     * @see #queryForSingleNonNull(Class, String, Object...)
     */
    public <V> Optional<V> queryForSingleNonNull(final Class<?> targetClass, final Class<V> valueClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(valueClass, cs.valueClass);
        N.checkArgNotEmpty(propName, cs.propName);

        final SP cp = prepareQuery(targetClass, List.of(propName), whereClause, 1);

        return withPositionalSpParameters(() -> queryForSingleNonNull(valueClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Creates a Stream of entities matching the specified condition.
     *
     * <p>Streams provide lazy evaluation and can be more memory-efficient for large result sets.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long count = executor.stream(User.class, Filters.gt("age", 18)) // returns a lazy Stream<User> of matches
     *                      .filter(u -> u.isActive())
     *                      .count(); // count is the number of active users older than 18
     *
     * Stream<User> all = executor.stream(User.class, (Condition) null); // returns a Stream over every row in the table
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class with getter/setter methods matching column names
     * @param whereClause the WHERE condition (may be {@code null} to stream every row)
     * @return a stream of matching entities (lazily produced; empty if no row matches)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public <T> Stream<T> stream(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return stream(targetClass, null, whereClause);
    }

    /**
     * Creates a Stream of entities with specific properties matching the specified condition.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Stream<User> userStream = executor.stream(User.class,
     *                                           Arrays.asList("id", "name", "email"),
     *                                           Filters.eq("status", "active")); // returns a lazy Stream<User> with only those 3 props set
     *
     * Stream<User> allProps = executor.stream(User.class, null,
     *                                         Filters.eq("status", "active"));   // returns a Stream with all properties populated
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class with getter/setter methods matching column names
     * @param selectPropNames the property names to select; pass {@code null} for all properties
     * @param whereClause the WHERE condition (may be {@code null} to stream every row)
     * @return a stream of matching entities with selected properties (lazily produced; empty if
     *         no row matches)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         the supplied condition contains a relation unsupported by CQL, or a condition value is rejected when converted
     *         to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public <T> Stream<T> stream(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP cp = prepareQuery(targetClass, selectPropNames, whereClause);

        return withPositionalSpParameters(() -> stream(targetClass, cp.query(), cp.parameters().toArray()));
    }

    /**
     * Executes the given CQL query and returns whether it produced at least one row.
     *
     * <p>This method only consults {@code resultSet.iterator().hasNext()}, so adding
     * {@code LIMIT 1} to the CQL is strongly recommended to avoid the server materializing a
     * larger result set than necessary. Parameters may be positional values, a single collection/array
     * parameter bundle, or a single {@code Map}/entity bean for named markers (see the class documentation).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * boolean exists = executor.exists(
     *     "SELECT email FROM users WHERE email = ? LIMIT 1",
     *     "user@example.com"); // returns true if the query yields at least one row, else false
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return {@code true} if the query returned at least one row, {@code false} otherwise
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public final boolean exists(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        final RS resultSet = execute(query, parameters);

        return resultSet.iterator().hasNext();
    }

    /**
     * Executes the given CQL query (assumed to be a {@code SELECT count(*)} / {@code SELECT sum(...)}
     * or similar single-value aggregate) and returns the first column of the first row as a
     * {@code long}.
     *
     * <p>If the query produces no rows (or the aggregate returns {@code NULL}) this method returns {@code 0L}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long active = executor.count(
     *     "SELECT count(*) FROM users WHERE status = ?", "active"); // returns the COUNT(*) value, or 0L if no row/NULL
     * }</pre>
     *
     * @param query the parameterized CQL query to execute (typically a {@code COUNT(*)} aggregate, or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return the aggregate value, or {@code 0L} if no row is returned
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @see #queryForLong(String, Object...)
     * @see #count(Class, Condition)
     * @deprecated prefer {@link #queryForLong(String, Object...)} with a {@code COUNT(*)} query and
     *             {@code .orElse(0L)} for the same behavior. Slated for removal in a future
     *             release.
     */
    @Deprecated
    public final long count(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return queryForSingleValue(long.class, query, parameters).orElse(0L);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a boolean.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalBoolean.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalBoolean} is <i>present</i> and holds the primitive default {@code false}. Use
     * {@link #queryForSingleValue(Class, String, Object...)} with {@code Boolean.class} if you need to
     * distinguish {@code NULL} from a real {@code false}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalBoolean isActive = executor.queryForBoolean(
     *     "SELECT is_active FROM users WHERE id = ?", userId); // returns present OptionalBoolean (false when NULL); empty when no row matches
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code OptionalBoolean} holding the column value (or {@code false} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalBoolean.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation); or the
     *         value read cannot be converted to {@code boolean} (for example a {@code bigint} or {@code double} value, an
     *         {@code int} other than {@code 1}, {@code 0} or {@code -1}, or text other than {@code 1}/{@code 0}/{@code -1}/
     *         {@code y}/{@code n}/{@code true}/{@code false} once its padding is removed &mdash; blank text converts to
     *         {@code false}; see <i>Boolean Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForBoolean(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final OptionalBoolean queryForBoolean(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Boolean.class, query, parameters).mapToBoolean(ToBooleanFunction.UNBOX);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a char.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalChar.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalChar} is <i>present</i> and holds the primitive default {@code (char) 0}. Use
     * {@link #queryForSingleValue(Class, String, Object...)} with {@code Character.class} if you need to
     * distinguish {@code NULL} from a real {@code (char) 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalChar grade = executor.queryForChar(
     *     "SELECT grade FROM students WHERE id = ?", studentId); // returns present OptionalChar ((char) 0 when NULL); empty when no row matches
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code OptionalChar} holding the column value (or the default {@code char}
     *         for {@code NULL}) when at least one row is returned; {@code OptionalChar.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForChar(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final OptionalChar queryForChar(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Character.class, query, parameters).mapToChar(ToCharFunction.UNBOX);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a byte.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalByte.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalByte} is <i>present</i> and holds the primitive default {@code (byte) 0}. Use
     * {@link #queryForSingleValue(Class, String, Object...)} with {@code Byte.class} if you need to
     * distinguish {@code NULL} from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalByte status = executor.queryForByte(
     *     "SELECT status_code FROM records WHERE id = ?", recordId); // returns present OptionalByte (0 when NULL); empty when no row matches
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code OptionalByte} holding the column value (or {@code 0} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalByte.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForByte(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final OptionalByte queryForByte(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Byte.class, query, parameters).mapToByte(ToByteFunction.UNBOX);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a short.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalShort.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalShort} is <i>present</i> and holds the primitive default {@code (short) 0}. Use
     * {@link #queryForSingleValue(Class, String, Object...)} with {@code Short.class} if you need to
     * distinguish {@code NULL} from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalShort year = executor.queryForShort(
     *     "SELECT release_year FROM movies WHERE id = ?", movieId); // returns present OptionalShort (0 when NULL); empty when no row matches
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code OptionalShort} holding the column value (or {@code 0} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalShort.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForShort(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final OptionalShort queryForShort(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Short.class, query, parameters).mapToShort(ToShortFunction.UNBOX);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as an int.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation. Commonly used
     * for {@code COUNT(*)} queries.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalInt.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalInt} is <i>present</i> and holds the primitive default {@code 0}. Use
     * {@link #queryForSingleValue(Class, String, Object...)} with {@code Integer.class} if you need to
     * distinguish {@code NULL} from a real {@code 0}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalInt count = executor.queryForInt(
     *     "SELECT count(*) FROM users WHERE status = ?", "active"); // returns present OptionalInt with the count (an aggregate without GROUP BY always returns one row)
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code OptionalInt} holding the column value (or {@code 0} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalInt.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForInt(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final OptionalInt queryForInt(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Integer.class, query, parameters).mapToInt(ToIntFunction.UNBOX);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a long.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalLong.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalLong} is <i>present</i> and holds the primitive default {@code 0L}. Use
     * {@link #queryForSingleValue(Class, String, Object...)} with {@code Long.class} if you need to
     * distinguish {@code NULL} from a real {@code 0L}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalLong total = executor.queryForLong(
     *     "SELECT sum(amount) FROM sales WHERE year = ?", year); // returns present OptionalLong with the sum, 0L when no row matches (an aggregate without GROUP BY always returns one row)
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code OptionalLong} holding the column value (or {@code 0L} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalLong.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForLong(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final OptionalLong queryForLong(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Long.class, query, parameters).mapToLong(ToLongFunction.UNBOX);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a float.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalFloat.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalFloat} is <i>present</i> and holds the primitive default {@code 0.0f}. Use
     * {@link #queryForSingleValue(Class, String, Object...)} with {@code Float.class} if you need to
     * distinguish {@code NULL} from a real {@code 0.0f}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalFloat rating = executor.queryForFloat(
     *     "SELECT avg_rating FROM products WHERE id = ?", productId); // returns present OptionalFloat (0.0f when NULL); empty when no row matches
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code OptionalFloat} holding the column value (or {@code 0.0f} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalFloat.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForFloat(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final OptionalFloat queryForFloat(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Float.class, query, parameters).mapToFloat(ToFloatFunction.UNBOX);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a double.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code OptionalDouble.empty()} is returned <i>only</i> when
     * the query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code OptionalDouble} is <i>present</i> and holds the primitive default {@code 0.0d}. Use
     * {@link #queryForSingleValue(Class, String, Object...)} with {@code Double.class} if you need to
     * distinguish {@code NULL} from a real {@code 0.0d}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * OptionalDouble avgSalary = executor.queryForDouble(
     *     "SELECT avg(salary) FROM employees WHERE dept = ?", "Engineering"); // returns present OptionalDouble with the average, 0.0d when no row matches (an aggregate without GROUP BY always returns one row)
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code OptionalDouble} holding the column value (or {@code 0.0d} for
     *         {@code NULL}) when at least one row is returned; {@code OptionalDouble.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForDouble(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final OptionalDouble queryForDouble(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Double.class, query, parameters).mapToDouble(ToDoubleFunction.UNBOX);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a String.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code Nullable} is <i>present-but-null</i> ({@code Nullable.of(null)}), preserving the distinction
     * between "no row matched" and "row matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<String> name = executor.queryForString(
     *     "SELECT name FROM users WHERE id = ?", userId); // returns present Nullable (may hold null when the column is NULL); empty when no row matches
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Nullable<String>} holding the column value (possibly {@code null}
     *         for {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForString(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final Nullable<String> queryForString(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(String.class, query, parameters);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row as a {@link Date}.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code Nullable} is <i>present-but-null</i> ({@code Nullable.of(null)}), preserving the distinction
     * between "no row matched" and "row matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Date> createdAt = executor.queryForDate(
     *     "SELECT created_at FROM users WHERE id = ?", userId); // returns present Nullable (may hold null when the column is NULL); empty when no row matches
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Nullable<Date>} holding the column value (possibly {@code null}
     *         for {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForDate(Class, String, Object...)
     * @see #queryForDate(Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final Nullable<Date> queryForDate(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(Date.class, query, parameters);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row converted to the
     * specified {@link Date} subclass (e.g. {@code java.sql.Timestamp}).
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, the returned
     * {@code Nullable} is <i>present-but-null</i> ({@code Nullable.of(null)}), preserving the distinction
     * between "no row matched" and "row matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Timestamp> lastLogin = executor.queryForDate(
     *     Timestamp.class, "SELECT last_login FROM users WHERE id = ?", userId); // returns present Nullable (may hold null when the column is NULL); empty when no row matches
     * }</pre>
     *
     * @param <E> the concrete {@code Date} subtype to be returned
     * @param valueClass the {@code Date} subclass the column value is converted to
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Nullable<E>} holding the column value (possibly {@code null}
     *         for {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when the
     *         query returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForDate(String, Object...)
     * @see #queryForDate(Class, Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Beta
    public final <E extends Date> Nullable<E> queryForDate(final Class<E> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return this.queryForSingleValue(valueClass, query, parameters);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row converted to
     * {@code valueClass}.
     *
     * <p>This method is designed for queries that return a single column and a single row, such as
     * aggregate functions ({@code COUNT}, {@code SUM}, {@code MAX}, ...) or lookup queries that are
     * expected to return at most one value. Parameters bind as described under <i>Parameter Binding</i> in the class documentation;
     * only the first column of the first row of the {@code ResultSet} is consumed.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, a wrapper or other reference
     * {@code valueClass} yields a <i>present-but-null</i> {@code Nullable} ({@code Nullable.of(null)}).
     * Primitive class tokens yield the primitive default (for example, {@code int.class} yields
     * {@code Nullable.of(0)}), and a type whose default is not {@code null}, such as {@code Optional},
     * {@code Nullable} or {@code OptionalInt}, yields its empty value (for example, {@code Optional.class} yields
     * {@code Nullable.of(Optional.empty())}). Use a wrapper class such as {@code Integer.class} to preserve {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Long> userCount = executor.queryForSingleValue(
     *     Long.class, "SELECT count(*) FROM users"); // returns present Nullable holding the count; empty only if there are zero result rows
     *
     * Nullable<String> userName = executor.queryForSingleValue(
     *     String.class, "SELECT name FROM users WHERE id = ?", userId); // returns present Nullable (may hold null when the column is NULL); empty when no row matches
     *
     * Nullable<Instant> maxTimestamp = executor.queryForSingleValue(
     *     Instant.class, "SELECT max(created_at) FROM events WHERE date = ?", today); // returns present Nullable, holding null when no event matches (an aggregate without GROUP BY always returns one row)
     * }</pre>
     *
     * @param <V> the type of the single result value to be returned
     * @param valueClass the Java class the column value is converted to (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Nullable<V>} holding the column value (possibly {@code null} for
     *         {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when the query
     *         returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForSingleNonNull(Class, String, Object...)
     */
    public abstract <V> Nullable<V> queryForSingleValue(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException;

    /**
     * Executes the given CQL query and returns the first column of the first row converted to
     * {@code valueClass}, wrapped in an {@link Optional} that is guaranteed to be non-null when present.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is returned, the column value is wrapped in the
     * {@code Optional} via {@link Optional#of(Object)} after conversion. If the converted value is {@code null},
     * this method throws {@link NullPointerException} rather than returning {@code Optional.empty()}.
     * A {@code NULL} column maps to the default value of {@code valueClass}: the primitive default for a primitive
     * class token (for example, {@code int.class} yields {@code Optional.of(0)}), an empty value for a type whose
     * default is not {@code null} such as {@code Optional}, {@code Nullable} or {@code OptionalInt} (for example,
     * {@code Optional.class} yields {@code Optional.of(Optional.empty())}), and {@code null} for a wrapper or other
     * reference type, which causes the exception.
     * Use {@link #queryForSingleValue(Class, String, Object...)} (which returns {@link Nullable})
     * with a wrapper or other reference target whose default is {@code null} (not an {@code Optional}-like type) to preserve {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Long> activeUsers = executor.queryForSingleNonNull(
     *     Long.class, "SELECT count(*) FROM users WHERE status = 'active'"); // returns present Optional with the count; empty only if zero result rows
     *
     * Optional<String> email = executor.queryForSingleNonNull(
     *     String.class, "SELECT email FROM users WHERE id = ?", userId); // returns present Optional with the email; empty when no row matches; throws NullPointerException if the matched value is NULL
     * }</pre>
     *
     * @param <V> the type of the single result value to be returned
     * @param valueClass the Java class the column value is converted to (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Optional<V>} holding the converted non-null value when a row is returned;
     *         {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws NullPointerException if a row is returned but the converted column value is
     *         {@code null}, because {@link Optional#of(Object)} rejects a null payload
     * @see #queryForSingleValue(Class, String, Object...)
     */
    public abstract <V> Optional<V> queryForSingleNonNull(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, NullPointerException;

    /**
     * Executes the given CQL query and returns the first row as a {@code Map<String, Object>} keyed by
     * column name.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored. Parameters bind as
     * described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is found, the map is returned as a <i>present</i>
     * {@code Optional} — individual column values within the map may themselves be {@code null}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Map<String, Object>> user = executor.findFirst(
     *     "SELECT * FROM users WHERE status = ? LIMIT 1", "active"); // returns present Optional holding the first row as a Map; empty when no row matches
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Optional} holding the first row as a {@code Map<String, Object>}
     *         when at least one row is returned; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #findFirst(Class, String, Object...)
     */
    public final Optional<Map<String, Object>> findFirst(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return findFirst(PROP_MAP_TYPE, query, parameters);
    }

    /**
     * Executes the given CQL query and returns the first row mapped to an instance of {@code targetClass}.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored. Parameters bind as
     * described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p>{@code targetClass} can be:</p>
     * <ul>
     * <li><strong>Entity class:</strong> A POJO with getter/setter methods matching column names</li>
     * <li><strong>{@code Map.class}:</strong> Results mapped to a {@code Map<String, Object>}</li>
     * <li><strong>Collection class:</strong> Results mapped to {@code List}, {@code Set}, ...</li>
     * <li><strong>Array class:</strong> Results mapped to {@code Object[]} or typed object arrays such as {@code String[]},
     *     one element per column; a primitive array class such as {@code long[]} is a single-value type, filled from a
     *     one-column row's value</li>
     * <li><strong>Raw driver row type:</strong> {@code Row.class} (or a supertype), returning the driver row directly</li>
     * </ul>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is found, the mapped value is returned as a <i>present</i>
     * {@code Optional}. Because {@code Optional} cannot carry a {@code null} payload, the mapped value
     * itself must be non-null. For a single-value {@code targetClass}, a {@code NULL} column maps to the default
     * value of that type: the primitive default for a primitive class token (for example, {@code int.class} yields
     * {@code Optional.of(0)}), an empty value for {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar
     * types, and {@code null} for a wrapper or other reference type, which causes the {@link NullPointerException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<User> user = executor.findFirst(User.class,
     *     "SELECT * FROM users WHERE email = ? LIMIT 1", email); // returns present Optional<User>; empty when no row matches
     *
     * Optional<Map> userData = executor.findFirst(Map.class,
     *     "SELECT name, email FROM users WHERE id = ?", userId); // returns present Optional holding a Map; empty when no row matches
     *
     * Optional<Object[]> row = executor.findFirst(Object[].class,
     *     "SELECT count(*), max(created_at) FROM events"); // returns present Optional holding an Object[] of the two aggregates
     * }</pre>
     *
     * @param <T> the type to map the result row to
     * @param targetClass an entity class with getter/setter methods, {@code Map.class}, a collection, an object
     *        array class, the raw driver {@code Row} type, or a single-value type (including a primitive array class)
     *        (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Optional<T>} holding the first mapped row when at least one row is
     *         returned; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed parameter
     *         markers, the supplied parameter count or names do not match the prepared statement, a parameter value is rejected when
     *         converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation), or {@code targetClass} is a
     *         single-value type but the first row does not have exactly one column
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws NullPointerException if the first row maps to a null value, which {@link Optional#of(Object)} cannot contain
     * @see #findFirst(String, Object...)
     * @see #findFirst(Class, Condition)
     */
    public abstract <T> Optional<T> findFirst(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, NullPointerException;

    /**
     * Executes the given CQL query and returns every row as a {@code Map<String, Object>} keyed by
     * column name.
     *
     * <p>Parameters bind as described under <i>Parameter Binding</i> in the class documentation. The returned list is mutable
     * and never {@code null}; an empty list signals "no rows".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Map<String, Object>> rows = executor.list(
     *     "SELECT name, email FROM users WHERE status = ?", "active"); // returns a (possibly empty) mutable List of row maps
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a list of result rows, each as a {@code Map<String, Object>} keyed by column name
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #list(Class, String, Object...)
     */
    public final List<Map<String, Object>> list(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return list(PROP_MAP_TYPE, query, parameters);
    }

    /**
     * Executes the given CQL query and returns every row mapped to an instance of {@code targetClass}.
     *
     * <p>Parameters bind as described under <i>Parameter Binding</i> in the class documentation. The returned list is mutable
     * and never {@code null}; an empty list signals "no rows".</p>
     *
     * <p>For a single-value target, a {@code NULL} column maps to the default value of {@code targetClass}: the
     * primitive default for a primitive class token (for example, {@code 0} for {@code int.class}), an empty value for
     * {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and {@code null} for wrappers and other
     * reference types; use {@code Integer.class} to distinguish NULL from a stored zero.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> activeUsers = executor.list(User.class,
     *     "SELECT * FROM users WHERE status = ?", "active"); // returns a (possibly empty) mutable List<User>
     * }</pre>
     *
     * @param <T> the target type
     * @param targetClass an entity class with getter/setter methods matching column names, {@code Map.class},
     *        a collection, an object array class, the raw driver {@code Row} type, or a single-value type
     *        (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a list of result rows mapped to {@code targetClass}
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed parameter
     *         markers, the supplied parameter count or names do not match the prepared statement, a parameter value is rejected when
     *         converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation), or {@code targetClass} is a
     *         single-value type but the result set does not have exactly one column
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     */
    public final <T> List<T> list(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final RS resultSet = execute(query, parameters);
        // Rows are mapped outside a positional-SP scope (list(Class, Condition)): see withoutPositionalSpParameters.
        final List<T> result = withoutPositionalSpParameters(() -> toList(targetClass, resultSet));

        // WHY: for a raw-row target (Row.class or a supertype) the executors return the driver's ResultSet.all() list, which
        // drivers 3 and 4 return as the immutable Collections.emptyList() when there is no row; this method promises a mutable
        // list. A non-empty all() list is an ArrayList in both drivers.
        return result.isEmpty() ? new ArrayList<>() : result;
    }

    /**
     * Executes the given CQL query and returns the result rows as a {@link Dataset}.
     *
     * <p>Columns and row values are extracted directly into a columnar {@link Dataset}. The returned Dataset
     * is never {@code null}; an empty Dataset signals "no rows".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Dataset ds = executor.query(
     *     "SELECT * FROM users WHERE status = ?", "active"); // returns a non-null Dataset (empty when no rows)
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a Dataset containing all result rows
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #query(Class, String, Object...)
     */
    public final Dataset query(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return query(Map.class, query, parameters);
    }

    /**
     * Executes the given CQL query and returns the result rows as a {@link Dataset} with rows
     * shaped according to {@code targetClass}.
     *
     * <p>Parameters bind as described under <i>Parameter Binding</i> in the class documentation. The returned Dataset is
     * never {@code null}; an empty Dataset signals "no rows".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Dataset userDataset = executor.query(User.class,
     *     "SELECT * FROM users WHERE age > ?", 18); // returns a non-null Dataset shaped by User (empty when no rows)
     * }</pre>
     *
     * @param targetClass an entity class with getter/setter methods matching column names, whose property types the
     *        column values are converted to; {@code Map.class}, another non-bean type or {@code null} keeps the raw driver
     *        column values
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a Dataset containing all result rows shaped according to {@code targetClass}
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     */
    public final Dataset query(final Class<?> targetClass, final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        final RS resultSet = execute(query, parameters);

        // Rows are mapped outside a positional-SP scope (query(Class, Condition)): see withoutPositionalSpParameters.
        return withoutPositionalSpParameters(() -> extractData(targetClass, resultSet));
    }

    /**
     * Executes the given CQL query and returns the result rows as a lazy stream of {@code Object[]}.
     *
     * <p>Each emitted array has one element per selected column, ordered by the column index in the
     * result set. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Stream<Object[]> rows = executor.stream(
     *     "SELECT id, name FROM users WHERE status = ?", "active"); // returns a lazy Stream where each element is {id, name}
     * }</pre>
     *
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a stream of result rows, each as an {@code Object[]} of column values
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @see #stream(Class, String, Object...)
     */
    public final Stream<Object[]> stream(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return stream(Object[].class, query, parameters);
    }

    /**
     * Executes the given CQL query and returns the result rows as a lazy stream of
     * {@code targetClass} instances.
     *
     * <p>Rows are mapped on demand by the row mapper returned from
     * {@link #createRowMapper(Class)}. Parameters bind as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p>For a single-value target, a {@code NULL} column maps to the default value of {@code targetClass}: the
     * primitive default for a primitive class token (for example, {@code 0} for {@code int.class}), an empty value for
     * {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and {@code null} for wrappers and other
     * reference types; use {@code Integer.class} to distinguish NULL from a stored zero.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.stream(User.class, "SELECT * FROM users") // returns a lazy Stream<User>
     *         .filter(u -> u.getAge() > 21)
     *         .forEach(System.out::println);
     * }</pre>
     *
     * @param <T> the target type
     * @param targetClass an entity class with getter/setter methods matching column names, {@code Map.class},
     *        a collection, an object array class, the raw driver {@code Row} type, or a single-value type
     *        (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a stream of result rows mapped to {@code targetClass}; if {@code targetClass} is a single-value type
     *         and the result does not have a single column, consuming a row throws {@link IllegalArgumentException}
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public final <T> Stream<T> stream(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return Stream.of(execute(query, parameters).iterator()).map(createRowMapper(targetClass));
    }

    /**
     * Executes the supplied driver statement and returns the result rows as a lazy stream of
     * {@code targetClass} instances.
     *
     * <p>Rows are mapped on demand by the row mapper returned from
     * {@link #createRowMapper(Class)}. The statement is run via {@link #execute(Object)}.</p>
     *
     * <p>For a single-value target, a {@code NULL} column maps to the default value of {@code targetClass}: the
     * primitive default for a primitive class token (for example, {@code 0} for {@code int.class}), an empty value for
     * {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and {@code null} for wrappers and other
     * reference types; use {@code Integer.class} to distinguish NULL from a stored zero.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // 'boundStatement' is a driver statement (e.g. a BoundStatement) of type ST
     * Stream<User> users = executor.stream(User.class, boundStatement); // returns a lazy Stream<User> over the statement's rows
     * }</pre>
     *
     * @param <T> the target type
     * @param targetClass an entity class with getter/setter methods matching column names, {@code Map.class},
     *        a collection, an object array class, the raw driver {@code Row} type, or a single-value type
     *        (must not be {@code null})
     * @param statement the driver statement to execute (for example a bound or batch statement)
     * @return a stream of result rows mapped to {@code targetClass}; if {@code targetClass} is a single-value type
     *         but a row does not have exactly one column, consuming the stream throws {@link IllegalArgumentException}
     * @throws IllegalArgumentException if {@code targetClass} or {@code statement} is {@code null}; the shipped executors reject a null
     *         statement eagerly
     * @throws RuntimeException if the session is closed or the driver rejects request submission or statement execution
     */
    public <T> Stream<T> stream(final Class<T> targetClass, final ST statement) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return Stream.of(execute(statement).iterator()).map(createRowMapper(targetClass));
    }

    /**
     * Executes a CQL statement without parameters and returns the result set.
     *
     * <p>This method executes the provided CQL statement and returns the result set.
     * This is useful for DDL operations, simple queries without parameters,
     * or when you need direct access to the result set for custom processing.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create table
     * executor.execute("CREATE TABLE IF NOT EXISTS users (id UUID PRIMARY KEY, name TEXT)"); // returns the driver ResultSet (empty for DDL)
     *
     * // Simple query
     * ResultSet results = executor.execute("SELECT * FROM users LIMIT 10"); // returns the driver ResultSet of matching rows
     *
     * // Process results manually
     * for (Row row : results) {
     *     UUID id = row.getUuid("id");
     *     String name = row.getString("name");
     *     // Process row...
     * }
     * }</pre>
     *
     * @param query the CQL statement to execute
     * @return the result set from the query execution
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, or the supplied parameter count or names do not match the prepared statement
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public abstract RS execute(final String query) throws IllegalArgumentException, RuntimeException;

    /**
     * Executes a parameterized CQL statement and returns the result set.
     *
     * <p>This method supports multiple parameter binding styles and automatically prepares
     * and caches statements for optimal performance. The parameters can be provided in
     * various formats to match different use cases.</p>
     *
     * <p>Supported parameter formats:</p>
     * <ul>
     * <li><strong>Individual values:</strong> {@code execute("SELECT * FROM users WHERE id = ?", userId)}</li>
     * <li><strong>Array:</strong> {@code execute(query, new Object[] {val1, val2})}</li>
     * <li><strong>Collection:</strong> {@code execute(query, Arrays.asList(val1, val2))}</li>
     * <li><strong>Map:</strong> {@code execute("SELECT * FROM users WHERE name = :name", N.asMap("name", "John"))}</li>
     * <li><strong>Entity:</strong> {@code execute(query, userEntity)} (uses bean properties)</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Positional parameters
     * ResultSet users = executor.execute(
     *     "SELECT * FROM users WHERE status = ? AND created_at > ?",
     *     "active", yesterday); // returns the driver ResultSet of matching rows
     *
     * // Named parameters with map
     * Map<String, Object> params = new HashMap<>();
     * params.put("email", "john@example.com");
     * params.put("status", "active");
     * ResultSet result = executor.execute(
     *     "SELECT * FROM users WHERE email = :email AND status = :status", params); // returns the driver ResultSet of matching rows
     *
     * // Entity parameters
     * User searchCriteria = new User();
     * searchCriteria.setStatus("active");
     * searchCriteria.setDepartment("engineering");
     * ResultSet engineeringUsers = executor.execute(
     *     "SELECT * FROM users WHERE status = :status AND department = :department",
     *     searchCriteria); // returns the driver ResultSet of matching rows (bean property binding)
     * }</pre>
     *
     * @param query the parameterized CQL statement
     * @param parameters the parameter values (can be individual values, arrays, collections, maps, or entities)
     * @return the result set from the query execution
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public abstract RS execute(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException;

    /**
     * Executes a CQL statement with named parameters provided as a Map.
     *
     * <p>This method allows you to execute parameterized CQL statements using named
     * parameters. The parameter names in the query should match the keys in the
     * provided Map. This approach is more readable and less error-prone than positional
     * parameters, especially for queries with many parameters.</p>
     *
     * <p>Supports both Cassandra native named parameters ({@code :paramName}) and
     * custom parameter placeholders. The method handles parameter binding automatically
     * and performs necessary type conversions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Query with named parameters
     * String query = "SELECT * FROM users WHERE department = :dept AND status = :status AND created_at > :since";
     *
     * Map<String, Object> params = new HashMap<>();
     * params.put("dept", "engineering");
     * params.put("status", "active");
     * params.put("since", Instant.now().minus(Duration.ofDays(30)));
     *
     * ResultSet results = executor.execute(query, params);
     *
     * // Alternative using N.asMap utility
     * ResultSet results2 = executor.execute(
     *     "SELECT * FROM orders WHERE user_id = :userId AND status = :status",
     *     N.asMap("userId", UUID.fromString("123e4567-e89b-12d3-a456-426614174000"),
     *             "status", "pending"));
     * }</pre>
     *
     * @param query the parameterized CQL statement with named parameters
     * @param parameters a Map containing parameter names as keys and parameter values as values
     * @return the result set from the query execution
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value
     *         is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public abstract RS execute(String query, Map<String, Object> parameters) throws IllegalArgumentException, RuntimeException;

    /**
     * Executes a pre-configured CQL Statement and returns the result set.
     *
     * <p>This method executes any type of Cassandra Statement object, including
     * BoundStatement, BatchStatement, or SimpleStatement. This provides maximum
     * flexibility when you need fine-grained control over statement configuration
     * such as consistency levels, timeouts, or retry policies.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Execute a prepared statement with custom settings
     * PreparedStatement preparedStatement = session.prepare(
     *     "INSERT INTO users (id, name, email) VALUES (?, ?, ?)");
     *
     * BoundStatement boundStatement = preparedStatement
     *     .bind(UUID.randomUUID(), "John Doe", "john@example.com")
     *     .setConsistencyLevel(ConsistencyLevel.QUORUM)
     *     .setTimeout(Duration.ofSeconds(10));
     *
     * ResultSet result = executor.execute(boundStatement);
     *
     * // Execute a batch statement
     * BatchStatement batch = BatchStatement.newInstance(BatchType.LOGGED)
     *     .add(statement1)
     *     .add(statement2)
     *     .add(statement3);
     *
     * ResultSet batchResult = executor.execute(batch);
     *
     * // Execute a simple statement with custom settings
     * SimpleStatement simpleStatement = SimpleStatement.builder(
     *         "SELECT * FROM users WHERE token(id) > token(?)")
     *     .addPositionalValue(lastId)
     *     .setPageSize(1000)
     *     .build();
     *
     * ResultSet pagedResults = executor.execute(simpleStatement);
     * }</pre>
     *
     * @param statement the configured CQL Statement to execute
     * @return the result set from the statement execution
     * @throws IllegalArgumentException if {@code statement} is null (enforced by the shipped executors)
     * @throws RuntimeException if the session is closed or the driver rejects request submission or statement execution
     */
    public abstract RS execute(final ST statement) throws IllegalArgumentException, RuntimeException;

    /**
     * Executes the CQL string and bound positional parameters carried by the supplied {@link SP}
     * pair and returns the driver result set.
     *
     * <p>This is a convenience for the common case where {@link CqlBuilder} produces an
     * {@code SP} (statement + parameters) pair; it dispatches to
     * {@link #execute(String, Object...)}.</p>
     *
     * @param cp the parameterized CQL statement to execute
     * @return the driver result set
     * @throws IllegalArgumentException if {@code cp} is {@code null}, the CQL contains malformed or mixed parameter
     *         markers, the carried parameter count does not match the prepared statement, or a carried value is rejected
     *         when converted to its column's type (see <i>Bind Value Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    protected RS execute(final SP cp) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(cp, cs.cp);

        return withPositionalSpParameters(() -> execute(cp.query(), cp.parameters().toArray()));
    }

    /**
     * Completes and builds an executor-owned builder, releasing it if configuration fails before build().
     *
     * <p>Scope boundary: the factory call that produces the builder (e.g. {@code NSC.insert(props)}) runs before
     * this method's try block, so release-on-failure for a factory-time error is the factory's own responsibility.
     * The {@code CqlBuilder.Dsl} factories either validate their arguments before creating the builder or route
     * post-creation set-up through {@code setUpOrRelease}, which builds (and so releases) the unreachable instance
     * before rethrowing; likewise the parent abacus-query factories validate before acquiring the pooled
     * {@code StringBuilder}. This method itself guarantees release for completion-time failures (a throwing
     * {@code complete} consumer) and for a failing {@code build()}.</p>
     *
     * @throws RuntimeException if completing or building the statement fails
     */
    private static SP buildCql(final CqlBuilder builder, final Consumer<CqlBuilder> complete) throws RuntimeException {
        try {
            complete.accept(builder);
            return builder.build();
        } catch (final RuntimeException | Error e) {
            try {
                // The caller never receives this builder. build() releases its buffer/counter in finally even for
                // incomplete statements; if the first build already released it, the closed-state guard prevents
                // another decrement. Preserve the original validation/getter failure over any cleanup failure.
                builder.build();
            } catch (final RuntimeException | Error cleanupFailure) {
                // Expected for an incomplete or already closed builder.
            }

            throw e;
        }
    }

    /**
     * Prepares an INSERT statement for the given entity.
     *
     * <p>Every insertable property with a non-{@code null} value is written, primary-key properties included, also when
     * a key value is {@code 0}. A {@link Map} entity (an {@code @Entity}-annotated {@code Map} subclass) supplies its entries
     * as the columns.</p>
     *
     * @param entity the entity to insert
     * @return the prepared statement with parameters
     * @throws IllegalArgumentException if {@code entity} is {@code null}, is not a supported bean, or exposes no insertable properties
     * @throws RuntimeException if reading an insertable entity property invokes a failing getter or cannot access the property
     */
    protected SP prepareInsert(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        final Class<?> targetClass = entity.getClass();

        if (entity instanceof Map || !Beans.isBeanClass(targetClass)) {
            // WHY: Beans.isBeanClass accepts an @Entity-annotated Map subclass, whose getters insertPropsOf would read (a bogus
            // "empty" column from isEmpty(), the entries lost). The builder's insert(entity) writes a Map's entries and rejects any
            // other non-bean, with its own messages, as before; only bean entities need insertPropsOf's zero-key rule.
            return prepareInsertThroughBuilder(entity, targetClass);
        }

        final Map<String, Object> props = insertPropsOf(entity, targetClass);

        if (props.isEmpty()) {
            throw new IllegalArgumentException("No insertable property value specified in entity of class: " + ClassUtil.getCanonicalClassName(targetClass));
        }

        return prepareInsert(targetClass, props);
    }

    /**
     * Prepares an INSERT statement for a {@link Map} or non-bean {@code entity} through the naming policy's
     * {@code insert(entity)} and {@code into(targetClass)}.
     *
     * @throws IllegalArgumentException if the builder rejects {@code entity} or {@code targetClass}, or no column is staged
     */
    private SP prepareInsertThroughBuilder(final Object entity, final Class<?> targetClass) throws IllegalArgumentException {
        final CqlBuilder cqlBuilder;

        switch (namingPolicy) {
            case SNAKE_CASE:
                cqlBuilder = NSC.insert(entity);
                break;

            case SCREAMING_SNAKE_CASE:
                cqlBuilder = NAC.insert(entity);
                break;

            case CAMEL_CASE:
                cqlBuilder = NLC.insert(entity);
                break;

            default:
                throw new RuntimeException("Unsupported naming policy: " + namingPolicy);
        }

        try {
            return buildCql(cqlBuilder, builder -> builder.into(targetClass));
        } catch (final IllegalStateException e) {
            // A freshly created INSERT builder only fails into() with IllegalStateException when no column was
            // staged: report the documented argument error.
            throw new IllegalArgumentException("No insertable property value specified in entity of class: " + ClassUtil.getCanonicalClassName(targetClass), e);
        }
    }

    /**
     * Returns the non-{@code null} values of the insertable properties of {@code entity}, keyed by property name in
     * declaration order. A key property holding {@code 0} is included too (only a {@code null} value is left out).
     *
     * @throws IllegalArgumentException if {@code entityClass} is not a bean class
     * @throws RuntimeException if reading an insertable entity property invokes a failing getter or cannot access the property
     */
    private static Map<String, Object> insertPropsOf(final Object entity, final Class<?> entityClass) throws IllegalArgumentException, RuntimeException {
        // WHY: the parent abacus-query builder's insert(entity) (parseInsertEntity) leaves the id properties (@Id, or a conventional "id") out when every key
        // value is null or numerically zero, the SQL convention for a database-generated id. Cassandra never generates a key and rejects an INSERT that
        // lacks a primary-key column ("Some partition key parts are missing"), so an entity whose key is a legitimate 0 could
        // not be inserted at all. QueryUtil.insertPropNames(Class, null) lists the insertable properties with the key ones.
        final Collection<String> propNames = QueryUtil.insertPropNames(entityClass, null);
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(entityClass);
        final Map<String, Object> props = N.newLinkedHashMap(propNames.size());
        Object propValue = null;

        for (final String propName : propNames) {
            propValue = beanInfo.getPropValue(entity, propName);

            if (propValue != null) {
                props.put(propName, propValue);
            }
        }

        return props;
    }

    /**
     * Prepares an INSERT statement for the given properties.
     *
     * @param targetClass the entity class
     * @param props map of property names to values
     * @return the prepared statement with parameters
     * @throws IllegalArgumentException if {@code targetClass} is {@code null} or is not a bean class, or {@code props} is null or empty
     */
    protected SP prepareInsert(final Class<?> targetClass, final Map<String, Object> props) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        switch (namingPolicy) {
            case SNAKE_CASE:
                return buildCql(NSC.insert(props), builder -> builder.into(targetClass));

            case SCREAMING_SNAKE_CASE:
                return buildCql(NAC.insert(props), builder -> builder.into(targetClass));

            case CAMEL_CASE:
                return buildCql(NLC.insert(props), builder -> builder.into(targetClass));

            default:
                throw new RuntimeException("Unsupported naming policy: " + namingPolicy);
        }
    }

    /**
     * Prepares a batch statement of the specified type.
     *
     * @param type the batch type
     * @return the prepared batch statement
     * @throws IllegalArgumentException if configured statement settings are rejected by the driver
     */
    protected abstract ST prepareBatchStatement(final BT type) throws IllegalArgumentException;

    /**
     * Prepares a batch INSERT statement for multiple entities.
     *
     * @param entities collection of entities to insert
     * @param type the batch type
     * @return the prepared batch statement
     * @throws IllegalArgumentException if {@code entities} is null, empty, contains a null row, or an entity is not a supported bean or exposes
     *         no insertable properties
     * @throws RuntimeException if configuring, preparing, or binding a batch statement fails
     * @throws IllegalStateException if the batch exceeds the driver's statement-count limit
     */
    protected abstract ST prepareBatchInsertStatement(final Collection<?> entities, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException;

    /**
     * Prepares a batch INSERT statement for multiple property maps.
     *
     * @param targetClass the entity class
     * @param propsList collection of property maps
     * @param type the batch type
     * @return the prepared batch statement
     * @throws IllegalArgumentException if {@code targetClass} is null, {@code propsList} is null, empty, or contains a null or empty map
     * @throws RuntimeException if configuring, preparing, or binding a batch statement fails
     * @throws IllegalStateException if the batch exceeds the driver's statement-count limit
     */
    protected abstract ST prepareBatchInsertStatement(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException;

    /**
     * Prepares an UPDATE statement for the given entity.
     *
     * <p>The values are read from the entity's properties; a {@link Map} entity (an {@code @Entity}-annotated {@code Map}
     * subclass) supplies them from its entries.</p>
     *
     * @param entity the entity containing updated values
     * @param propNamesToUpdate collection of property names to update
     * @return the prepared statement with parameters
     * @throws IllegalArgumentException if {@code entity} is {@code null}, {@code propNamesToUpdate} is null or empty or contains
     *         a key property, the entity has no declared key or a null/empty key value, or a name in
     *         {@code propNamesToUpdate} is not a property of the entity's class (for a {@code Map} entity: has no entry)
     * @throws RuntimeException if reading a key or update property invokes a failing getter or cannot access the property
     */
    protected SP prepareUpdate(final Object entity, final Collection<String> propNamesToUpdate) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgument(N.notEmpty(propNamesToUpdate), "'propNamesToUpdate' can't be null or empty.");

        final Class<?> targetClass = entity.getClass();
        checkNoPrimaryKeyProperties(targetClass, propNamesToUpdate, "propNamesToUpdate");
        final Condition cond = entityToCondition(entity);
        // WHY: Beans.isBeanClass accepts an @Entity-annotated Map subclass, but Beans.beanToMap reads only its getters, so an
        // entry was rejected ("not found in bean class") and the Map's own getters were the only readable values. A Map
        // entity's entries are its columns (as for insert), so the values to set come from the entries.
        final Map<String, Object> mapEntityProps = entity instanceof Map ? mapEntityUpdateProps((Map<?, ?>) entity, propNamesToUpdate, targetClass) : null;

        switch (namingPolicy) {
            case SNAKE_CASE:
                return buildCql(NSC.update(targetClass),
                        builder -> builder.set(mapEntityProps != null ? mapEntityProps : Beans.beanToMap(entity, propNamesToUpdate)).where(cond));

            case SCREAMING_SNAKE_CASE:
                return buildCql(NAC.update(targetClass),
                        builder -> builder.set(mapEntityProps != null ? mapEntityProps : Beans.beanToMap(entity, propNamesToUpdate)).where(cond));

            case CAMEL_CASE:
                return buildCql(NLC.update(targetClass),
                        builder -> builder.set(mapEntityProps != null ? mapEntityProps : Beans.beanToMap(entity, propNamesToUpdate)).where(cond));

            default:
                throw new RuntimeException("Unsupported naming policy: " + namingPolicy);
        }
    }

    /**
     * Returns the entries of {@link Map} entity {@code entity} named by {@code propNamesToUpdate}, in that order.
     *
     * @throws IllegalArgumentException if {@code entity} has no entry for one of the names
     */
    private static Map<String, Object> mapEntityUpdateProps(final Map<?, ?> entity, final Collection<String> propNamesToUpdate, final Class<?> entityClass)
            throws IllegalArgumentException {
        final Map<String, Object> props = N.newLinkedHashMap(propNamesToUpdate.size());

        for (final String propName : propNamesToUpdate) {
            // A missing entry is rejected like an unknown bean property rather than bound as null, which would clear the column.
            if (!entity.containsKey(propName)) {
                throw new IllegalArgumentException(
                        "No entry for property: " + propName + " in Map entity of class: " + ClassUtil.getCanonicalClassName(entityClass));
            }

            props.put(propName, entity.get(propName));
        }

        return props;
    }

    /**
     * @throws IllegalArgumentException if {@code targetClass} is null or is not a bean class, or {@code propNames} contains a primary-key
     *         property
     */
    private static void checkNoPrimaryKeyProperties(final Class<?> targetClass, final Collection<String> propNames, final String argumentName)
            throws IllegalArgumentException {
        final Set<String> keyNames = canonicalKeyPropNameSet(targetClass);

        if (keyNames.isEmpty()) {
            return;
        }

        BeanInfo beanInfo = null;

        for (final String propName : propNames) {
            if (keyNames.contains(propName)) {
                throw new IllegalArgumentException("'" + argumentName + "' must not contain primary-key property: " + propName);
            }

            if (propName == null) {
                continue;
            }

            // WHY: the builder resolves a name to its property as BeanInfo.getPropInfo does (any case, snake_case: "ID" or
            // "account_id" for "accountId"), so an exact-match-only check let a key column into SET or DELETE (UPDATE t SET id = :id
            // WHERE id = :id_2), which the server rejects only after a round trip, failing a whole batch.
            if (beanInfo == null) {
                beanInfo = ParserUtil.getBeanInfo(targetClass);
            }

            final PropInfo propInfo = beanInfo.getPropInfo(propName);

            if (propInfo != null && keyNames.contains(propInfo.name)) {
                throw new IllegalArgumentException("'" + argumentName + "' must not contain primary-key property: " + propName);
            }
        }
    }

    /**
     * Prepares an UPDATE statement with a WHERE clause.
     *
     * @param targetClass the entity class
     * @param props map of property names to new values
     * @param whereClause the WHERE condition
     * @return the prepared statement with parameters
     * @throws IllegalArgumentException if {@code targetClass} or {@code whereClause} is {@code null}, {@code props} is null or empty
     *         or contains a key property, or the condition uses a relation unsupported by CQL
     */
    protected SP prepareUpdate(final Class<?> targetClass, final Map<String, Object> props, final Condition whereClause) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(N.notEmpty(props), "'props' can't be null or empty.");
        checkNoPrimaryKeyProperties(targetClass, props.keySet(), "props");
        N.checkArgNotNull(whereClause, cs.whereClause);

        switch (namingPolicy) {
            case SNAKE_CASE:
                return buildCql(NSC.update(targetClass), builder -> builder.set(props).where(whereClause));

            case SCREAMING_SNAKE_CASE:
                return buildCql(NAC.update(targetClass), builder -> builder.set(props).where(whereClause));

            case CAMEL_CASE:
                return buildCql(NLC.update(targetClass), builder -> builder.set(props).where(whereClause));

            default:
                throw new RuntimeException("Unsupported naming policy: " + namingPolicy);
        }
    }

    /**
     * Splits a map-based batch-update row into non-key assignments and a validated primary-key condition.
     * Every registered/annotated key must be present and non-null; otherwise generating the statement could
     * update an unintended row or produce an invalid CQL predicate.
     *
     * @param targetClass entity class defining the table and primary-key properties
     * @param props key and update properties for one batch row
     * @return a parameterized UPDATE statement for this row; its SET clause lists the non-key properties in a canonical order
     *         (entity property order, then the other names sorted), whatever the order of {@code props}, so rows with the same
     *         keys share one CQL text
     * @throws IllegalArgumentException if {@code targetClass} or {@code props} is null, the class is not a bean or has no key, a key is
     *         absent/null/empty, or no update property remains
     */
    protected SP prepareBatchMapUpdate(final Class<?> targetClass, final Map<String, Object> props) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(props, cs.props);

        final Set<String> primaryKeyNames = getKeyNameSet(targetClass);

        if (primaryKeyNames.isEmpty()) {
            throw new IllegalArgumentException("No key names defined for entity class: " + targetClass.getSimpleName());
        }

        // WHY a LinkedHashMap: removeKeyPropValue takes the first entry naming a key in the copy's iteration order, so that order
        // must be the caller's (deterministic), not a hash order. The SET order is made canonical separately (canonicalSetOrder).
        final Map<String, Object> updateProps = new LinkedHashMap<>(props);
        final BeanInfo beanInfo = ParserUtil.getBeanInfo(targetClass);
        final Condition whereCondition;

        if (primaryKeyNames.size() == 1) {
            final String keyName = primaryKeyNames.iterator().next();
            final Object keyValue = removeKeyPropValue(updateProps, keyName, beanInfo);

            if (keyValue == null || (keyValue instanceof CharSequence && Strings.isEmpty((CharSequence) keyValue))) {
                throw new IllegalArgumentException("No property value specified for key name: " + keyName);
            }

            whereCondition = Filters.eq(keyName, keyValue);
        } else {
            final List<Condition> conditions = new ArrayList<>(primaryKeyNames.size());

            for (final String keyName : primaryKeyNames) {
                final Object keyValue = removeKeyPropValue(updateProps, keyName, beanInfo);

                if (keyValue == null || (keyValue instanceof CharSequence && Strings.isEmpty((CharSequence) keyValue))) {
                    throw new IllegalArgumentException("No property value specified for key name: " + keyName);
                }

                conditions.add(Filters.eq(keyName, keyValue));
            }

            whereCondition = Filters.and(conditions);
        }

        if (updateProps.isEmpty()) {
            throw new IllegalArgumentException("No non-key properties specified for batch update");
        }

        return prepareUpdate(targetClass, canonicalSetOrder(targetClass, updateProps, beanInfo), whereCondition);
    }

    /**
     * Returns the non-key assignments of one batch row in a canonical order: entity properties in {@code BeanInfo} order
     * (a name {@code BeanInfo.getPropInfo} resolves to a property of the entity takes that property's place), then the
     * remaining names in natural order; names that share a place are ordered by name.
     *
     * <p>WHY: the row's copy keeps the caller's order, so that the key lookup in {@link #removeKeyPropValue} is deterministic.
     * Rendering the SET clause in that order would give rows with the same keys in another order different CQL texts, each
     * missing the cached template and prepared statement of the others; the canonical order yields one CQL text, and one
     * prepared statement, per set of keys.</p>
     */
    private static Map<String, Object> canonicalSetOrder(final Class<?> targetClass, final Map<String, Object> updateProps, final BeanInfo beanInfo) {
        if (updateProps.size() <= 1) {
            return updateProps;
        }

        // WHY: the place of a property was found with beanInfo.propInfoList.indexOf(propInfo) for every assignment of every batch
        // row, a linear scan of PropInfo.equals each: quadratic work per row for a bean with many updated properties. The places
        // are looked up in a per-class map built once (propPlaces), and a row already in canonical order (the usual case: rows
        // built in property order) is returned as is, without sorting or copying.
        final Map<PropInfo, Integer> propPlaces = propPlaces(targetClass, beanInfo);
        final Map<String, Integer> ranks = N.newHashMap(updateProps.size());
        boolean canonical = true;
        boolean first = true;
        String prevName = null;
        int prevRank = 0;

        for (final String name : updateProps.keySet()) {
            final PropInfo propInfo = name == null ? null : beanInfo.getPropInfo(name);
            final Integer index = propInfo == null ? null : propPlaces.get(propInfo);
            final int rank = index == null ? Integer.MAX_VALUE : index;

            if (!first && (prevRank > rank || (prevRank == rank && N.compare(prevName, name) > 0))) {
                canonical = false;
            }

            ranks.put(name, rank);
            first = false;
            prevName = name;
            prevRank = rank;
        }

        if (canonical) {
            return updateProps;
        }

        final List<Map.Entry<String, Object>> entries = new ArrayList<>(updateProps.entrySet());

        entries.sort((a, b) -> {
            final int c = Integer.compare(ranks.get(a.getKey()), ranks.get(b.getKey()));

            return c != 0 ? c : N.compare(a.getKey(), b.getKey());
        });

        final Map<String, Object> result = N.newLinkedHashMap(entries.size());

        for (final Map.Entry<String, Object> entry : entries) {
            result.put(entry.getKey(), entry.getValue());
        }

        return result;
    }

    /**
     * Returns the place of each property of {@code beanInfo} in its {@code propInfoList}: for any {@code PropInfo p},
     * {@code get(p)} is {@code propInfoList.indexOf(p)}, or {@code null} where that is {@code -1} (the map is keyed by
     * {@code PropInfo.equals}, as {@code indexOf} compares, and keeps the first index of equal entries). Cached per class.
     */
    private static Map<PropInfo, Integer> propPlaces(final Class<?> targetClass, final BeanInfo beanInfo) {
        PropPlaces cached = propPlacesPool.get(targetClass);

        if (cached == null || cached.source() != beanInfo) {
            final List<PropInfo> propInfoList = beanInfo.propInfoList;
            final Map<PropInfo, Integer> places = N.newHashMap(propInfoList.size());

            for (int i = 0, size = propInfoList.size(); i < size; i++) {
                places.putIfAbsent(propInfoList.get(i), i);
            }

            cached = new PropPlaces(beanInfo, places);
            propPlacesPool.put(targetClass, cached);
        }

        return cached.places();
    }

    /**
     * Removes the value of the key property {@code keyName} from {@code updateProps} and returns it.
     *
     * <p>The entry named exactly {@code keyName} is taken first. Otherwise an entry is the key's when its name is the key's
     * canonical {@code PropInfo} name, or {@code BeanInfo.getPropInfo} resolves its name to the key or to that canonical name,
     * the same spellings {@link #checkNoPrimaryKeyProperties(Class, Collection, String)} treats as a key.</p>
     *
     * @param updateProps the mutable copy of one batch row
     * @param keyName a registered/annotated key name, as {@link #getKeyNameSet(Class)} holds it
     * @param beanInfo the entity's bean info
     * @return the key value (possibly {@code null})
     * @throws IllegalArgumentException if no entry names the key property
     */
    private static Object removeKeyPropValue(final Map<String, Object> updateProps, final String keyName, final BeanInfo beanInfo)
            throws IllegalArgumentException {
        if (updateProps.containsKey(keyName)) {
            return updateProps.remove(keyName);
        }

        // WHY: a row may name the key property by another spelling than the key name: prepareUpdate's key check takes every
        // spelling BeanInfo.getPropInfo resolves to the key property for that key ("userId" or "user_id" for the key "userID" of
        // getUserId() over a field userID; "URL" for a key name "url"). Matching the exact spelling only rejected such a row with
        // "Missing required key property: userID" although prepareUpdate(cls, {"userId": ..}) treats "userId" as that key.
        final PropInfo keyPropInfo = beanInfo.getPropInfo(keyName);
        final String canonicalName = keyPropInfo == null ? keyName : keyPropInfo.name;

        for (final Map.Entry<String, Object> entry : updateProps.entrySet()) {
            final String propName = entry.getKey();

            if (propName == null) {
                continue;
            }

            final PropInfo propInfo = propName.equals(canonicalName) ? null : beanInfo.getPropInfo(propName);

            if (propName.equals(canonicalName) || (propInfo != null && (propInfo.name.equals(keyName) || propInfo.name.equals(canonicalName)))) {
                // Returning right after the removal, so the iteration never resumes on the modified map.
                return updateProps.remove(propName);
            }
        }

        throw new IllegalArgumentException("Missing required key property: " + keyName);
    }

    /**
     * Prepares a batch UPDATE statement for multiple entities.
     *
     * @param entities collection of entities to update
     * @param propNamesToUpdate collection of property names to update
     * @param type the batch type
     * @return the prepared batch statement
     * @throws IllegalArgumentException if {@code entities} is null, empty, or contains a null row; {@code propNamesToUpdate} is null, empty,
     *         contains a key or unknown property; or an entity has no declared key or a null/empty key value
     * @throws RuntimeException if configuring, preparing, or binding a batch statement fails
     * @throws IllegalStateException if the batch exceeds the driver's statement-count limit
     */
    protected abstract ST prepareBatchUpdateStatement(final Collection<?> entities, final Collection<String> propNamesToUpdate, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException;

    /**
     * Prepares a batch UPDATE statement for multiple property maps.
     *
     * @param targetClass the entity class
     * @param propsList collection of property maps
     * @param type the batch type
     * @return the prepared batch statement
     * @throws IllegalArgumentException if {@code targetClass} is null or has no key, {@code propsList} is null, empty, or contains a null map,
     *         or a row lacks a non-null/nonempty key value or has no non-key property
     * @throws RuntimeException if configuring, preparing, or binding a batch statement fails
     * @throws IllegalStateException if the batch exceeds the driver's statement-count limit
     */
    protected abstract ST prepareBatchUpdateStatement(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException;

    /**
     * Prepares a batch UPDATE statement with parameterized queries.
     *
     * @param query the update query template
     * @param parametersList collection of parameter arrays
     * @param type the batch type
     * @return the prepared batch statement
     * @throws IllegalArgumentException if {@code query} is null, {@code parametersList} is null, empty, or contains a null element, the CQL
     *         contains malformed or mixed markers, or a row does not match the statement parameter count or names
     * @throws RuntimeException if configuring, preparing, or binding a batch statement fails
     * @throws IllegalStateException if the batch exceeds the driver's statement-count limit
     */
    protected abstract ST prepareBatchUpdateStatement(final String query, final Collection<?> parametersList, final BT type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException;

    /**
     * Prepares a DELETE statement with a WHERE clause.
     *
     * @param targetClass the entity class
     * @param propNamesToDelete collection of property names to delete, or null to delete entire records
     * @param whereClause the WHERE condition
     * @return the prepared statement with parameters
     * @throws IllegalArgumentException if {@code targetClass} or {@code whereClause} is {@code null}, a named deletion property is
     *         a primary key, or the condition uses a relation unsupported by CQL
     */
    protected SP prepareDelete(final Class<?> targetClass, final Collection<String> propNamesToDelete, final Condition whereClause)
            throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        if (N.notEmpty(propNamesToDelete)) {
            checkNoPrimaryKeyProperties(targetClass, propNamesToDelete, "propNamesToDelete");
        }

        N.checkArgNotNull(whereClause, cs.whereClause);

        switch (namingPolicy) {
            case SNAKE_CASE:
                if (N.isEmpty(propNamesToDelete)) {
                    return buildCql(NSC.deleteFrom(targetClass), builder -> builder.where(whereClause));
                } else {
                    return buildCql(NSC.delete(propNamesToDelete), builder -> builder.from(targetClass).where(whereClause));
                }

            case SCREAMING_SNAKE_CASE:
                if (N.isEmpty(propNamesToDelete)) {
                    return buildCql(NAC.deleteFrom(targetClass), builder -> builder.where(whereClause));
                } else {
                    return buildCql(NAC.delete(propNamesToDelete), builder -> builder.from(targetClass).where(whereClause));
                }

            case CAMEL_CASE:
                if (N.isEmpty(propNamesToDelete)) {
                    return buildCql(NLC.deleteFrom(targetClass), builder -> builder.where(whereClause));
                } else {
                    return buildCql(NLC.delete(propNamesToDelete), builder -> builder.from(targetClass).where(whereClause));
                }

            default:
                throw new RuntimeException("Unsupported naming policy: " + namingPolicy);
        }
    }

    /**
     * Prepares a SELECT query for the specified entity class and conditions.
     *
     * @param targetClass the entity class
     * @param selectPropNames the property names to select (null for all properties)
     * @param whereClause the WHERE condition
     * @return the prepared statement with parameters
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, selected properties cannot be mapped, or the condition
     *         uses a relation unsupported by CQL
     */
    protected SP prepareQuery(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException {
        return prepareQuery(targetClass, selectPropNames, whereClause, 0);
    }

    /**
     * Prepares a SELECT query statement with the specified parameters.
     *
     * <p>This method constructs a CQL SELECT query based on the target entity class,
     * optional property selection, WHERE condition, and result limit. The query is
     * built according to the configured naming policy for column name transformation.</p>
     *
     * <p>The method supports different naming policies:</p>
     * <ul>
     * <li><strong>SNAKE_CASE:</strong> camelCase → snake_case</li>
     * <li><strong>SCREAMING_SNAKE_CASE:</strong> camelCase → SCREAMING_SNAKE_CASE</li>
     * <li><strong>CAMEL_CASE:</strong> preserves original camelCase</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Select specific properties with condition and limit
     * SP limitedStatement = prepareQuery(User.class,
     *     Arrays.asList("name", "email"),
     *     Filters.eq("status", "active"),
     *     10);
     *
     * // Select all properties without condition
     * SP allStatement = prepareQuery(User.class, null, null, 0);
     * }</pre>
     *
     * @param targetClass the entity class
     * @param selectPropNames the property names to select (null for all properties)
     * @param whereClause the WHERE condition
     * @param count the maximum number of results to return ({@code 0} or a negative value for no limit)
     * @return an SP (Statement/Parameters) pair ready for execution
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, selected properties cannot be mapped, or the condition
     *         uses a relation unsupported by CQL
     * @throws IllegalStateException if {@code count} is positive and {@code whereClause} already carries a {@code LIMIT}
     */
    protected SP prepareQuery(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause, final int count)
            throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        final boolean isNonNullCond = whereClause != null;
        final boolean selectAll = N.isEmpty(selectPropNames);
        final CqlBuilder cqlBuilder;

        switch (namingPolicy) {
            case SNAKE_CASE:
                cqlBuilder = selectAll ? NSC.selectFrom(targetClass) : NSC.select(selectPropNames);

                break;

            case SCREAMING_SNAKE_CASE:
                cqlBuilder = selectAll ? NAC.selectFrom(targetClass) : NAC.select(selectPropNames);

                break;

            case CAMEL_CASE:
                cqlBuilder = selectAll ? NLC.selectFrom(targetClass) : NLC.select(selectPropNames);

                break;

            default:
                throw new RuntimeException("Unsupported naming policy: " + namingPolicy);
        }

        return buildCql(cqlBuilder, builder -> {
            if (!selectAll) {
                builder.from(targetClass);
            }

            builder.appendIf(isNonNullCond, whereClause);
            if (count > 0) {
                builder.limit(count);
            }
        });
    }

    /**
     * Prepares a statement from a CQL query string.
     *
     * @param query the CQL query
     * @return a bound (executable) statement ready for {@code execute}
     * @throws IllegalArgumentException if {@code query} is null, contains malformed or mixed parameter markers, or its bind parameters do not
     *         match the supplied values
     * @throws RuntimeException if preparing CQL, reading a parameter property, or binding a value fails
     */
    protected abstract ST prepareStatement(final String query) throws IllegalArgumentException, RuntimeException;

    /**
     * Prepares a statement from a CQL query with parameters.
     *
     * @param query the CQL query
     * @param parameters the query parameters
     * @return a bound (executable) statement ready for {@code execute}
     * @throws IllegalArgumentException if {@code query} is null, contains malformed or mixed parameter markers, its bind parameters do not
     *         match the supplied values, or a value is rejected when converted to its column's type (see <i>Bind Value Conversion</i> in
     *         the class documentation)
     * @throws RuntimeException if preparing CQL, reading a parameter property, or binding a value fails
     */
    protected abstract ST prepareStatement(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException;

    /**
     * Prepares a reusable prepared statement from a CQL query.
     *
     * @param query the CQL query
     * @return the prepared statement
     * @throws IllegalArgumentException if {@code query} is null (enforced by the shipped executors)
     * @throws RuntimeException if the session is closed, the CQL cannot be prepared, or configured statement settings are rejected
     */
    protected abstract PS prepare(final String query) throws IllegalArgumentException, RuntimeException;

    /**
     * Binds parameters to a prepared statement.
     *
     * @param preStmt the prepared statement
     * @param parameters the query parameters
     * @return the bound statement ready for execution
     * @throws IllegalArgumentException if {@code preStmt} is null (enforced by the shipped executors)
     * @throws RuntimeException if a parameter cannot be encoded for its CQL type or configured statement settings are rejected
     */
    protected abstract ST bind(final PS preStmt, final Object... parameters) throws IllegalArgumentException, RuntimeException;

    /**
     * Parses a CQL query string into a ParsedCql object with caching support.
     *
     * <p>This method first attempts to retrieve a pre-configured CQL statement from
     * the CQL mapper (if available), falling back to parsing the raw CQL string if
     * not found. This provides a two-tier approach to CQL management:</p>
     * <ol>
     * <li><strong>Mapped CQL:</strong> {@link CqlMapper} id → stored {@link ParsedCql}</li>
     * <li><strong>Ad-hoc CQL:</strong> {@link ParsedCql#parse(String)} (placeholder normalize + cache)</li>
     * </ol>
     *
     * <p>The parsing process includes:</p>
     * <ul>
     * <li>Parameter detection and normalization (positional, named, MyBatis-style)</li>
     * <li>Placeholder-style validation (mixed/malformed styles rejected)</li>
     * <li>Caching for improved performance on repeated queries</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Parse mapped CQL (retrieved from CqlMapper if available)
     * ParsedCql parsed1 = parseCql("getUserById");
     *
     * // Parse ad-hoc CQL string
     * ParsedCql parsed2 = parseCql("SELECT * FROM users WHERE status = ?");
     *
     * // Access parsing results
     * String parameterizedCql = parsed2.parameterizedCql();
     * int paramCount = parsed2.parameterCount();
     * }</pre>
     *
     * @param cql the CQL query string to parse (may be a mapper key or raw CQL)
     * @return a ParsedCql object containing the parsed query and metadata
     * @throws IllegalArgumentException if {@code cql} is {@code null}, or an unmapped CQL string contains malformed or mixed parameter markers
     * @see CqlMapper#get(String)
     * @see ParsedCql#parse(String)
     */
    protected ParsedCql parseCql(final String cql) throws IllegalArgumentException {
        ParsedCql parsedCql = null;

        if (cqlMapper != null) {
            parsedCql = cqlMapper.get(cql);
        }

        if (parsedCql == null) {
            parsedCql = ParsedCql.parse(cql);
        }

        return parsedCql;
    }

    /**
     * Converts a result set to a List of the specified type.
     *
     * @param <T> the target type
     * @param targetClass the entity class
     * @param resultSet the result set to convert
     * @return a List of mapped objects
     * @throws IllegalArgumentException if {@code targetClass} or {@code resultSet} is null, or a single-value target type does not match the
     *         result column count
     * @throws RuntimeException if fetching rows, converting a column, or assigning a bean property fails
     */
    protected abstract <T> List<T> toList(Class<T> targetClass, RS resultSet) throws IllegalArgumentException, RuntimeException;

    /**
     * Extracts data from a result set into a Dataset.
     *
     * @param targetClass the entity class
     * @param resultSet the result set to extract from
     * @return a Dataset containing the extracted data
     * @throws IllegalArgumentException if {@code resultSet} is null
     * @throws RuntimeException if fetching rows or converting a column to a requested property type fails
     */
    protected abstract Dataset extractData(Class<?> targetClass, RS resultSet) throws IllegalArgumentException, RuntimeException;

    /**
     * Fetches exactly one row from a result set.
     *
     * @param <T> the target type
     * @param targetClass the entity class
     * @param resultSet the result set to read from
     * @return the mapped row, or null if no row is present
     * @throws IllegalArgumentException if {@code resultSet} is null (enforced by the shipped executors)
     * @throws RuntimeException if fetching a row fails or its columns cannot be mapped to {@code targetClass}
     * @throws DuplicateResultException if more than one row is present
     */
    protected abstract <T> T fetchOnlyOne(Class<T> targetClass, RS resultSet) throws IllegalArgumentException, RuntimeException, DuplicateResultException;

    /**
     * Creates a row mapper function for the specified target class.
     *
     * @param <T> the target type
     * @param targetClass the entity class
     * @return a function that maps result rows to the target type
     */
    protected abstract <T> Function<RW, T> createRowMapper(Class<T> targetClass);

    /**
     * Reads the first column of the given row and converts it to the target type.
     *
     * <p>Used by the single-value query paths (e.g. {@code queryForSingleValue}) to extract
     * a scalar from the first column of the first row.</p>
     *
     * @param <T> the target type
     * @param row the driver row to read from
     * @param targetClass the type to convert the first column value to
     * @return the converted first-column value (may be null)
     * @throws IllegalArgumentException if {@code row} or {@code targetClass} is null (enforced by the shipped executors)
     * @throws RuntimeException if the first column cannot be read or converted to {@code targetClass}
     */
    protected abstract <T> T readFirstColumn(RW row, Class<T> targetClass) throws IllegalArgumentException, RuntimeException;
}
