/*
 * Copyright (C) 2022 HaiYang Li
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

package com.landawn.abacus.da.gcp;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.IntFunction;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.JobException;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.Range;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Dsl;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.SqlBuilder;
import com.landawn.abacus.query.SqlDialect.IdentifierQuote;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Numbers;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.SK;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.Tuple.Tuple2;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

/**
 * A high-level executor on top of the Google Cloud {@link BigQuery} client. It provides POJO- and
 * map-driven INSERT/UPDATE/DELETE, parameterised SELECTs, and {@link Stream}/{@link Dataset}
 * result handling against BigQuery's <i>query jobs</i> API.
 *
 * <p><b>Naming convention:</b> this executor uses the abacus "house" CRUD vocabulary shared by the
 * {@code Condition}/{@code SqlBuilder}-based executors (e.g. Cassandra): {@code list}, {@code query}
 * (returns a {@code Dataset}), {@code stream}, {@code exists},
 * {@code queryForSingleValue}/{@code queryForSingleNonNull}, and
 * {@code insert}/{@code update}/{@code delete}. Driver-native method names are intentionally not exposed;
 * contrast the driver-passthrough executors (HBase, DynamoDB, Cosmos, Neo4j), which keep their
 * underlying driver's vocabulary.</p>
 *
 * <h2>Query-Job Semantics (no streaming insert)</h2>
 * <p>The database operations exposed by this executor submit work as synchronous BigQuery <i>query jobs</i>
 * via {@link BigQuery#query(QueryJobConfiguration, com.google.cloud.bigquery.BigQuery.JobOption...)}.
 * That includes the DML helpers ({@link #insert(Object)}, {@link #update(Object)},
 * {@link #delete(Object)}), which build {@code INSERT}/{@code UPDATE}/{@code DELETE} statements
 * with {@link SqlBuilder} and submit them as ordinary query jobs. As a result, every call:</p>
 * <ul>
 *   <li>Counts against BigQuery's <i>bytes processed</i> billing model (DML on partitioned tables
 *       processes whole partitions; consider partition filters for cost control).</li>
 *   <li>Is governed by BigQuery's per-table DML concurrency limits.</li>
 *   <li>Blocks the calling thread until the job completes; an {@link InterruptedException} during
 *       the wait is rethrown as a {@link RuntimeException} after the thread's interrupt flag is
 *       restored.</li>
 * </ul>
 * <p>This executor <b>does not</b> wrap the BigQuery <i>streaming insert</i> API
 * ({@code tabledata.insertAll}), the load-job API, the dataset/table administrative API, or
 * dry-run cost estimation. For those, obtain the underlying client via {@link #bigQuery()} and
 * build the appropriate {@code JobConfiguration} (e.g.
 * {@code QueryJobConfiguration.newBuilder(sql).setDryRun(true).build()}) yourself, then submit it
 * with {@code bigQuery.query(...)} or {@code bigQuery.create(JobInfo.of(...))}.</p>
 *
 * <h2>Dataset and Table Naming</h2>
 * <p>The {@link SqlBuilder}-driven helpers derive the BigQuery table name from the target Java
 * class (via the configured {@link NamingPolicy}, unless the class declares a {@code @Table} name); a name derived
 * that way is <i>unqualified</i>. This executor submits generated statements, and the SQL passed to its
 * {@code String}-taking methods, with a {@link QueryJobConfiguration} of its own, which sets no default dataset, and the
 * client offers no default dataset either ({@code BigQueryOptions} has none), so BigQuery rejects an unqualified table
 * name in them as missing its dataset. Qualify the table instead:</p>
 * <ul>
 *   <li>For the generated statements, declare the qualified name on the class, as in
 *       {@code @Table("mydataset.customer")} or {@code @Table("`my-project.mydataset.customer`")}; it is emitted
 *       as written in every generated statement.</li>
 *   <li>In SQL passed to the {@link #execute(String, Object...)}, {@link #list(Class, String, Object...)},
 *       {@link #query(Class, String, Object...)}, or {@link #stream(Class, String, Object...)}
 *       overloads, write the qualified name ({@code mydataset.customers} or {@code `project.dataset.table`}).
 *       Only {@link #stream(Class, QueryJobConfiguration)} and {@link #stream(QueryJobConfiguration)} run a
 *       configuration of your own, on which {@code QueryJobConfiguration.Builder#setDefaultDataset} can be set.</li>
 * </ul>
 * <p>The examples in this documentation write unqualified table names (such as {@code customers}) for brevity.</p>
 *
 * <h2>Parameter Binding</h2>
 * <p>Custom SQL methods use positional ({@code ?}) parameters; each value is converted to a
 * {@link QueryParameterValue} (a {@code QueryParameterValue} itself is bound as is, and an untyped {@code null} is rejected with
 * {@link IllegalArgumentException}, since BigQuery must know the SQL type of a {@code NULL} parameter) by these rules (e.g. {@code String},
 * {@code Boolean}, integer/floating-point primitives and their boxed equivalents,
 * {@link BigDecimal}, {@code java.util.Date}/{@code java.sql.*}, {@code com.google.cloud.Date},
 * {@code com.google.cloud.Timestamp}, {@link Range}, {@code java.util.Calendar} (as a {@code TIMESTAMP}), {@code byte[]}, and
 * {@link java.nio.ByteBuffer} (its remaining bytes) are mapped to their native BigQuery types; arrays, collections, maps,
 * and beans are serialised to a {@code JSON} parameter, which BigQuery does not coerce to an {@code ARRAY} or {@code STRUCT}
 * (bind {@code QueryParameterValue.array(...)}/{@code struct(...)} for such a column); any other scalar &mdash;
 * including {@code java.time} types such as {@code LocalDate}/{@code LocalDateTime}/{@code Instant},
 * enums, {@code UUID}, {@code BigInteger}, and value wrappers such as {@code Optional} (the text of their content; an empty
 * one binds a {@code STRING} {@code NULL}) &mdash; is bound as a {@code STRING} parameter, so use
 * {@code java.sql.Date}/{@code java.sql.Timestamp} to bind native DATE/TIMESTAMP values).
 * {@code java.sql.Time} binds as a native {@code TIME}, preserving milliseconds and using ASCII digits
 * independently of the JVM's formatting locale. A {@link BigDecimal} binds as {@code BIGNUMERIC}, which BigQuery does not
 * implicitly coerce to {@code NUMERIC}: it compares with a {@code NUMERIC} column, but inserting it into or assigning it to
 * one (including a {@code BigDecimal} property written by {@link #insert(Object)} or {@link #update(Object)}) is rejected;
 * for such a column bind {@code QueryParameterValue.numeric(value)}, write {@code CAST(? AS NUMERIC)}, or declare the
 * column {@code BIGNUMERIC}.
 * {@code null} parameters must be wrapped in a {@link QueryParameterValue} so the SQL type is
 * known.</p>
 *
 * <h2>Result Value Conversion</h2>
 * <p>BigQuery returns every scalar cell as text. When a row is mapped to a bean property or a single-value
 * type, {@code BYTES} cells (base64 text) are decoded for {@code byte[]}/{@link java.nio.ByteBuffer} targets and
 * {@code TIMESTAMP} cells (epoch seconds or microseconds) are decoded for date/time targets. Microsecond precision
 * is retained where the target supports it; {@code java.util.Date} and {@code Calendar} retain milliseconds. A local or zoned
 * {@code java.time} target ({@code LocalDateTime}, {@code LocalDate}, {@code LocalTime}, {@code ZonedDateTime},
 * {@code OffsetDateTime}) receives the instant in the JVM default time zone, not in UTC, in which BigQuery displays it.
 * {@code TIME} cells ({@code HH:MM:SS[.ffffff]}) are decoded for {@code java.sql.Time} targets, retaining milliseconds, and
 * {@code DATE} cells ({@code YYYY-MM-DD}) for {@code com.google.cloud.Date} targets, the type a {@code DATE} parameter binds from.
 * A {@code RANGE} cell is the exception to the text rule: the client returns it as a {@link Range}, which a {@code Range} or
 * {@code Object} target (also as the content of a value wrapper with an {@code Object} element, such as
 * {@code Optional<Object>}, {@code Nullable<Object>}, {@code Holder<Object>} or a raw {@code Optional} row class) and the
 * {@code Map}, {@code Collection} and {@code Object[]} rows receive as is, and which a {@code String}
 * or other {@code CharSequence} target receives as its {@code RANGE} literal, e.g. {@code [2020-01-01, 2020-12-31)}
 * ({@code UNBOUNDED} for an open bound). This holds for a {@code RANGE} column and for a {@code RANGE} field of a (non-{@code REPEATED}) {@code STRUCT}
 * column: the elements of a
 * {@code REPEATED RANGE} column, and a {@code RANGE} field of a {@code STRUCT} element of a {@code REPEATED} column, arrive from
 * the client as their literal text (e.g. {@code [2021-01-01, NULL)}, with {@code NULL} for an open bound), which the
 * {@code Map}, {@code Collection} and {@code Object[]} rows keep as that {@code String}; a {@code Range} or {@code CharSequence}
 * element type of a bean property or of a single-value read (e.g. {@code List<Range>}, or
 * {@code queryForSingleValue(Range[].class, ...)}), and a {@code Range} or {@code CharSequence} property of a bean element,
 * parses it, so it receives a {@code Range}, or the literal in the form above.
 * The same decoding applies to elements of typed collection and array bean properties for {@code REPEATED}
 * columns, and a {@code REPEATED STRUCT} column mapped to a collection or array of beans maps each element
 * like a {@code STRUCT} bean property. A {@code STRUCT} cell mapped to a {@code Map} or {@code Collection} bean property
 * with typed elements (e.g. {@code Map<String, Long>} or {@code List<Long>}) is converted to those element types; structured
 * values in {@code Map<String, String>} or {@code List<String>} properties become JSON text. The fields of such a
 * {@code STRUCT} are converted from their cell text without the native decoding described above, so, for example, a
 * {@code TIMESTAMP} (epoch seconds) or {@code BYTES} (base64) field cannot be read into a {@code Map<String, Instant>} or
 * {@code Map<String, byte[]>} property; map such a {@code STRUCT} to a bean instead. A {@code STRUCT} cell mapped to a
 * {@link FieldValueList}, {@code Object}, or {@code Serializable} bean property (or the element of a {@code FieldValueList[]} array row)
 * receives the raw {@link FieldValueList}, as {@code queryForSingleValue(Object.class, ...)} and
 * {@code queryForSingleValue(FieldValueList.class, ...)} do; an {@code Iterable} target that is neither a {@code Collection} nor a bean
 * (e.g. {@code Iterable} itself) is not supported for a {@code STRUCT} cell, nor as the element type of a {@code REPEATED STRUCT}
 * column (e.g. {@code List<Iterable<Object>>}), and is rejected with {@link IllegalArgumentException}. Such an {@code Iterable}
 * type declared by a bean property (as the property type, the content of a value wrapper, or the element of a collection, map
 * or array, e.g. {@code Iterable<Long>}, {@code Optional<Iterable<Object>>} or {@code List<Iterable<Long>>}) holds only
 * {@code Iterable} values. An {@code Iterable<E>} with an element type is read from a {@code REPEATED} column (as the property
 * type or a wrapper's content), or from a field holding a {@code REPEATED} value (as an array element), exactly as a
 * {@code List<E>} is, with the native decoding described above, and receives that {@code List} (an
 * {@code Iterable<java.time.Instant>} reads a {@code REPEATED TIMESTAMP} column, an {@code Iterable<List<Long>>} the field
 * values of a {@code REPEATED STRUCT} column); an {@code Iterable} with {@code Object} elements, or a raw use of a generic
 * {@code Iterable} type, receives the {@code List} of the raw element values, while a non-generic {@code Iterable} class that is
 * not a {@code List} (e.g. {@code java.nio.file.Path}) cannot hold that {@code List} and fails with
 * {@link IllegalArgumentException}. Where such an {@code Iterable<E>} is the element (value) of a
 * collection or map read from a {@code STRUCT} cell (e.g. a {@code Map<String, Iterable<Long>>}), the elements of a field
 * holding a {@code REPEATED} value are converted from their cell text to {@code E}, without native decoding; an element that
 * cannot be built as an {@code E} fails the read as that conversion fails (e.g. with an {@link IllegalArgumentException} for
 * the text of a {@code DATE} read as a {@code com.google.cloud.Date}, or a {@code DateTimeParseException} for epoch-seconds
 * text read as an {@code Instant}), and no element of another class is kept, though the elements of an element (the
 * {@code Long}s of an {@code Iterable<List<Long>>}) are not checked again. A {@code STRUCT} field read into such an
 * {@code Iterable} as an array element, or as the element of a collection or map read from a {@code STRUCT} cell, is rejected
 * as a {@code STRUCT} cell is; and a scalar cell or field, which the type conversion would otherwise keep as its text (e.g.
 * {@code Optional("7")} in an {@code Optional<Iterable<Object>>}), fails with {@link IllegalArgumentException}, as for a plain
 * {@code Iterable<Object>} property, unless the conversion of the type holding it (e.g. a {@code Map<String, Iterable<Long>>})
 * rejects the cell first.
 * A {@code REPEATED STRUCT} element mapped to
 * a collection or array element type, as in {@code List<List<Long>>}, becomes
 * the list of its field values first, like a {@code STRUCT} cell mapped to a {@code Collection} property, and a
 * {@code STRUCT} cell or element mapped to a generic bean type (e.g. a {@code Box<Long>} property or a
 * {@code List<Box<java.time.Instant>>} element) is mapped with its type arguments. A (non-{@code REPEATED}) {@code STRUCT} cell
 * read into an array whose component type is a collection or map with a type argument other than {@code Object} (a
 * {@code String} map key aside; e.g. {@code List<Long>[]}, {@code Set<Long>[]} or {@code Map<String, Long>[]}), a generic bean
 * ({@code Box<Long>[]}), an {@code Iterable} of the kind above with a type argument ({@code Iterable<Long>[]}), or an array of
 * these ({@code List<Long>[][]}), holds one element per field, each read from its field's cell as a property of the component
 * type is (an {@code INT64} field gives a {@code List<Long>} element its {@code Long}), or failing as that property fails; an
 * array of any other component type (e.g. {@code Long[]}, {@code Instant[]}, {@code Long[][]} or {@code List<Object>[]})
 * decodes and converts each field to the component class. A property declared with a type variable
 * (e.g. {@code T value} of {@code Box<T>}, read through {@code class LongBox extends Box<Long>} or {@code Box<Long>}) is
 * decoded and converted to the type it is bound to, like any other typed property.
 * Scalar text that still needs property conversion uses the property's configured JSON/XML reader, including date/number
 * formats and time zones. Native {@code BYTES}, {@code TIMESTAMP}, {@code TIME} and {@code DATE} decoding takes precedence over text formats.
 * Other cells go through the standard abacus type conversion. {@code Map}, {@code Collection}, and
 * {@code Object[]} rows keep the raw cell values; a typed array row (e.g. {@code Long[]} or {@code byte[][]}) decodes
 * and converts each cell to the array's component type.</p>
 * <p>A <i>value wrapper</i> with a declared content type &mdash; abacus-common's {@code Optional<T>}, {@code Nullable<T>} and
 * {@code Holder<T>}, and {@code java.util.Optional<T>}, also one inside another, as in {@code Optional<Nullable<T>>} &mdash; is
 * read by its content type {@code T} wherever it is a bean property or the element type of a collection or array bean
 * property (of the row's bean, of a {@code STRUCT} bean or of a {@code REPEATED STRUCT} bean element, and for the bean-class
 * {@code Dataset} of {@link #extractData(TableResult, Class)}): the native decoding described above applies to it exactly as
 * to a {@code T} in the same place, and the decoded value is then wrapped. So an {@code Optional<Instant>} property reads a
 * {@code TIMESTAMP} cell, a {@code Holder<byte[]>} a {@code BYTES} cell, a {@code Nullable<java.sql.Time>} a {@code TIME} cell,
 * a {@code java.util.Optional<com.google.cloud.Date>} a {@code DATE} cell, and an {@code Optional<String>} a {@code RANGE}
 * cell as its literal; a {@code List<Optional<Instant>>}, {@code Optional<Instant>[]}, {@code Optional<List<Instant>>} or
 * {@code Optional<Instant[]>} property reads a {@code REPEATED TIMESTAMP} column; and a {@code STRUCT} cell read into a wrapper
 * of a bean, {@code Map}, {@code Collection}, array or {@link FieldValueList} content (e.g. {@code Optional<Address>}) is
 * mapped as for a property of that content type, as are the {@code STRUCT} elements of a {@code REPEATED} column read into a
 * {@code List<Optional<Address>>} or {@code Optional<List<Address>>}. A {@code REPEATED} column read into a wrapper of a
 * collection, array or {@link FieldValueList} content, or into a collection or array of such wrappers, is likewise read as for
 * a property of that content type and then converted to it: a {@code REPEATED STRUCT} column gives an
 * {@code Optional<List<List<Long>>>}, a {@code Holder<Long[][]>} and each element of a {@code List<Optional<List<Long>>>} the
 * field values of its {@code STRUCT}s, as it gives a {@code List<List<Long>>}, a {@code List<Optional<Iterable<Object>>>} is
 * rejected as a {@code List<Iterable<Object>>} is, and an {@code Optional<FieldValueList>} holds the raw {@code REPEATED} value
 * a {@code FieldValueList} property receives. A (non-{@code REPEATED}) {@code STRUCT} cell read into an array of such wrappers
 * (e.g. {@code Optional<Instant>[]} or {@code Optional<List<Long>>[]}) holds one wrapper per field, each read from its field's
 * cell as a property of the wrapper type is (a {@code TIMESTAMP} field gives an {@code Optional} of an {@code Instant}); a
 * {@code NULL} field is an empty {@code Optional} or {@code Nullable} and a {@code null} {@code Holder}, as a {@code NULL}
 * element of a {@code REPEATED} column read into such an array is. A {@code STRUCT} cell read into a collection of wrappers
 * (e.g. {@code List<Optional<Long>>}) is converted like any typed collection, from the cell text of its fields. A cell that
 * needs none of this decoding is converted by
 * the wrapper's own type conversion (an {@code INT64} cell into an {@code Optional<Long>}; a {@code REPEATED} column into an
 * {@code Optional<String>} is the JSON text of its elements). A {@code NULL} cell leaves a wrapper property of a bean as its
 * empty value ({@code Optional.empty()}, {@code Nullable.empty()}, a {@code Holder} of {@code null}) and is a {@code null}
 * cell in a {@code Dataset}. A wrapper whose content is {@code Object} ({@code Optional<Object>}, {@code Optional<?>} or a
 * raw {@code Optional}) has nothing to decode for: it holds what an {@code Object} target is given for a scalar cell (the cell
 * text; the {@link Range} of a {@code RANGE} cell), the JSON text of a {@code REPEATED} column's elements, and cannot hold a
 * {@code STRUCT} of more than one field ({@link IllegalArgumentException}); a wrapper of such a wrapper (e.g.
 * {@code Optional<Optional<Object>>}) holds the inner wrapper, read as for a property of the inner wrapper's type. That is
 * also all a wrapper <i>class</i> can ask for as the row or value class of {@code toList}, {@code list}, {@code stream},
 * {@code queryForSingleValue}/{@code queryForSingleNonNull} or a typed array row (e.g. {@code Optional.class},
 * {@code Holder[].class}), since a class carries no content type; for such a row class a {@code NULL} cell, and a
 * {@code STRUCT} cell of one field that is {@code NULL}, is the wrapper's empty value (for the element of a wrapper array row
 * it is {@code null}), and likewise the empty value of a primitive
 * optional row class, such as abacus-common's {@code OptionalInt} and {@code OptionalLong} or {@code java.util.OptionalLong}
 * and {@code java.util.OptionalDouble}, which {@code queryForSingleValue} returns for it as well.</p>
 * <p>A cell read into a {@code Boolean}/{@code boolean} bean property, or by {@code queryForSingleValue}/{@code queryForSingleNonNull},
 * {@code toList} or {@code stream} with a {@code Boolean}/{@code boolean} value class, follows abacus-common's strict rule for the
 * cell text: a {@code BOOL} cell converts, and so does any other cell whose text, without its leading and trailing whitespace
 * padding, is {@code 1}, {@code y}, {@code Y} or {@code true} (any ASCII case, giving {@code true}) or {@code 0}, {@code -1},
 * {@code n}, {@code N} or {@code false} (any ASCII case, giving {@code false}); a {@code STRING} {@code " Y"} or {@code " true "}
 * converts, while any other text, such as an {@code INT64} {@code 2}, a {@code FLOAT64} {@code 1.0} or a {@code STRING}
 * {@code yes} or {@code T}, throws {@link IllegalArgumentException}. A {@code NULL} cell is {@code null} for a {@code Boolean}
 * and {@code false} for a {@code boolean}. Blank or empty {@code STRING} text is not an error: a bean property reads it like
 * {@code NULL} ({@code null} for a {@code Boolean}, {@code false} for a {@code boolean}), while the single-value reads above
 * read it as {@code false} for both.</p>
 * <p>A {@code REPEATED} cell is told apart from a {@code STRUCT} cell by its {@link FieldValue.Attribute#REPEATED} attribute
 * (the BigQuery client returns both as a {@link FieldValueList}). Its element values are unwrapped into a {@code List} for
 * {@code Map}, {@code Collection} and {@code Object[]} rows (a {@code STRUCT} element becomes a {@code Map}), and are converted
 * as described above for typed bean properties, typed array rows and single-value reads (e.g.
 * {@code queryForSingleValue(List.class, ...)} or {@code String[].class}); a {@link FieldValueList} target (a bean property,
 * {@code queryForSingleValue}/{@code queryForSingleNonNull(FieldValueList.class, ...)}, or the element of a
 * {@code FieldValueList[]} array row) receives the raw {@code REPEATED} value as the client decoded it. A
 * {@code FieldValueList} row type, as in {@code toList(result, FieldValueList.class)}, receives each row as the client returned
 * it, as {@link #stream(QueryJobConfiguration)} does; for a row of one {@code STRUCT} or {@code REPEATED} column that is the row,
 * whose first cell holds the value, as for a {@code List} row type, whereas {@code queryForSingleValue(FieldValueList.class, ...)}
 * returns the first cell's value. A nested
 * {@code STRUCT} is read with the sub-schema
 * of the enclosing column, so a {@code STRUCT} inside a {@code REPEATED} value, which carries no schema of its own, converts
 * like any other.</p>
 *
 * <h2>Result Set Pagination</h2>
 * <p>Pagination is delegated to BigQuery's {@link TableResult}: {@link #list}/{@link #query}
 * eagerly materialise every page (via {@link TableResult#iterateAll()}); {@link #stream} submits and
 * waits for the query job before returning, but defers row iteration and conversion through a
 * {@link Stream} backed by the same iterator. Use {@link #stream} to avoid eagerly materialising all
 * converted rows in application memory.</p>
 *
 * <h2>Naming Policy</h2>
 * <p>Property-to-column translation is governed by the {@link NamingPolicy} passed at
 * construction time:</p>
 * <ul>
 *   <li>{@link NamingPolicy#SNAKE_CASE} (default) &mdash; e.g. {@code firstName} &rarr; {@code first_name}</li>
 *   <li>{@link NamingPolicy#SCREAMING_SNAKE_CASE} &mdash; e.g. {@code firstName} &rarr; {@code FIRST_NAME}</li>
 *   <li>{@link NamingPolicy#CAMEL_CASE} &mdash; e.g. {@code firstName} &rarr; {@code firstName}</li>
 * </ul>
 * <p>Any other naming policy is rejected at construction time with {@link IllegalArgumentException}.</p>
 * <p>Property names inside a raw {@code Filters.expr(...)} condition are translated as well, but only up to an
 * ambiguous string literal: once the expression contains a backslash-escaped quote (BigQuery's escape syntax, e.g.
 * {@code 'O\'Brien'}), the SQL builder cannot tell where that literal ends, so names after it are emitted as written
 * ({@code firstName = 'O\'Brien' AND bonusPoints > 1} renders {@code first_name = 'O\'Brien' AND bonusPoints > 1} under
 * {@code SNAKE_CASE}). Bind such values as {@code ?} parameters or {@code Filters.eq(...)} conditions, place the
 * literal last, or write the following names as column names.</p>
 * <p>Generated table and column names are not quoted (only the {@code AS} aliases of a {@code SELECT} are). A name that is a
 * GoogleSQL reserved keyword, such as the table {@code order} derived from a class {@code Order} or a {@code from}, {@code to}
 * or {@code group} property, is therefore a syntax error in BigQuery. Declare such a name with backticks, as in
 * {@code @Table("`order`")} or {@code @Column("`from`")}: the quoted name is emitted as written in every generated statement,
 * including for a property name inside a raw {@code Filters.expr(...)} condition.</p>
 * <p>A bean-typed property (a {@code STRUCT} column) without {@code @Column} is a sub-entity to the SQL builder: the generated
 * {@code SELECT}, {@code INSERT} and {@code UPDATE} statements leave it out, and a dotted path through it (in a condition, in
 * a raw {@code Filters.expr(...)} condition, or as a selected property name) is rendered with the table name of the
 * sub-entity's class: {@code homeAddress.city} of an {@code Address homeAddress} property becomes {@code address.city},
 * which BigQuery rejects or, if the table has an {@code address} column, silently reads from that column. Annotate such a
 * property with {@code @Column}: it is then in the generated column lists (its value binds as a JSON parameter, see
 * <i>Parameter Binding</i>), and {@code homeAddress.city} renders as {@code home_address.city} under {@code SNAKE_CASE}.
 * A dotted path does not use a {@code @Column} name, however ({@code @Column("home_addr")} still renders
 * {@code home_address.city}); a path whose first segment is backtick-quoted, as in
 * {@code Filters.eq("`home_addr`.city", "SF")}, is emitted as written in either case.</p>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * // Initialize executor
 * BigQuery bigQuery = BigQueryOptions.getDefaultInstance().getService();
 * BigQueryExecutor executor = new BigQueryExecutor(bigQuery);
 *
 * // Entity operations
 * Customer customer = new Customer("123", "John Doe");
 * executor.insert(customer);
 *
 * // SQL queries
 * List<Customer> customers = executor.list(Customer.class,
 *     "SELECT * FROM customers WHERE status = ?", "active");
 *
 * // Streaming operations
 * Stream<Customer> customerStream = executor.stream(Customer.class,
 *     "SELECT * FROM customers WHERE created_date > ?", yesterday);
 *
 * // Complex queries with conditions (Java property names; the naming policy maps them to columns)
 * Dataset results = executor.query(Customer.class,
 *     Filters.and(Filters.eq("status", "active"), Filters.gt("createdDate", yesterday)));
 * }</pre>
 *
 * @see com.google.cloud.bigquery.BigQuery
 * @see com.google.cloud.bigquery.QueryJobConfiguration
 * @see com.google.cloud.bigquery.TableResult
 */
public class BigQueryExecutor {

    private static final Logger logger = LoggerFactory.getLogger(BigQueryExecutor.class);

    private static volatile java.lang.reflect.Field schemaFieldOfFieldList;

    static {
        java.lang.reflect.Field tmp = null;

        try {
            tmp = FieldValueList.class.getDeclaredField("schema");
        } catch (final NoSuchFieldException | SecurityException e) {
            // ignore: schema-from-row access is disabled; getSchema(FieldValueList) will then fail and
            // callers must use the overloads that take an explicit FieldList/Schema.
            if (logger.isDebugEnabled()) {
                logger.debug(
                        "Unable to access FieldValueList.schema via reflection; schema-from-row methods will fail - use the explicit FieldList/Schema overloads",
                        e);
            }
        }

        if (tmp != null && tmp.getType().equals(FieldList.class)) {
            if (ClassUtil.setAccessibleQuietly(tmp, true)) {
                // Good!
            } else {
                tmp = null;
            }
        }

        schemaFieldOfFieldList = tmp != null && tmp.getType().equals(FieldList.class) ? tmp : null;
    }

    static {
        final BiFunction<FieldValueList, Class<?>, Object> converter = BigQueryExecutor::readRow;

        N.registerConverter(FieldValueList.class, converter);
    }

    private static final Dsl PSC = Dsl.forDialect(Dsl.PSC.sqlDialect().toBuilder().identifierQuote(IdentifierQuote.BACKTICK).build());
    private static final Dsl PAC = Dsl.forDialect(Dsl.PAC.sqlDialect().toBuilder().identifierQuote(IdentifierQuote.BACKTICK).build());
    private static final Dsl PLC = Dsl.forDialect(Dsl.PLC.sqlDialect().toBuilder().identifierQuote(IdentifierQuote.BACKTICK).build());

    private final BigQuery bigQuery;
    private final NamingPolicy namingPolicy;

    /**
     * Constructs a {@code BigQueryExecutor} backed by the supplied {@link BigQuery} client with
     * the default {@link NamingPolicy#SNAKE_CASE} translation policy (e.g.
     * {@code firstName} &rarr; {@code first_name}).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BigQuery bigQuery = BigQueryOptions.getDefaultInstance().getService();
     * BigQueryExecutor executor = new BigQueryExecutor(bigQuery);
     * executor.bigQuery();                       // returns the same bigQuery instance
     *
     * // Edge: a null client is rejected eagerly
     * new BigQueryExecutor(null);                // throws IllegalArgumentException
     * }</pre>
     *
     * @param bigQuery the Google Cloud BigQuery client this executor will delegate to
     * @throws IllegalArgumentException if {@code bigQuery} is {@code null}
     * @see #BigQueryExecutor(BigQuery, NamingPolicy)
     * @see NamingPolicy#SNAKE_CASE
     */
    public BigQueryExecutor(final BigQuery bigQuery) throws IllegalArgumentException {
        this(bigQuery, NamingPolicy.SNAKE_CASE);
    }

    /**
     * Constructs a {@code BigQueryExecutor} backed by the supplied {@link BigQuery} client with an
     * explicit property-to-column {@link NamingPolicy}.
     * <p>
     * Only {@link NamingPolicy#SNAKE_CASE}, {@link NamingPolicy#SCREAMING_SNAKE_CASE}, and
     * {@link NamingPolicy#CAMEL_CASE} are honoured by the DML helpers; passing any other naming
     * policy is rejected at construction time with {@link IllegalArgumentException}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BigQuery bigQuery = BigQueryOptions.getDefaultInstance().getService();
     * BigQueryExecutor executor =
     *     new BigQueryExecutor(bigQuery, NamingPolicy.SCREAMING_SNAKE_CASE);  // firstName -> FIRST_NAME
     * executor.bigQuery();                                                    // returns the same bigQuery instance
     *
     * // Edge: all arguments are validated eagerly
     * new BigQueryExecutor(null, NamingPolicy.SNAKE_CASE);                    // throws IllegalArgumentException
     * new BigQueryExecutor(bigQuery, null);                                   // throws IllegalArgumentException
     * new BigQueryExecutor(bigQuery, NamingPolicy.NO_CHANGE);                 // throws IllegalArgumentException (unsupported policy)
     * }</pre>
     *
     * @param bigQuery the Google Cloud BigQuery client this executor will delegate to
     * @param namingPolicy the convention used when translating Java property names to BigQuery
     *                     column/table names; one of {@link NamingPolicy#SNAKE_CASE},
     *                     {@link NamingPolicy#SCREAMING_SNAKE_CASE} or {@link NamingPolicy#CAMEL_CASE}
     * @throws IllegalArgumentException if {@code bigQuery} or {@code namingPolicy} is {@code null}, or if {@code namingPolicy} is not one of
     *         the three supported policies
     * @see NamingPolicy
     */
    public BigQueryExecutor(final BigQuery bigQuery, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        if (bigQuery == null) {
            throw new IllegalArgumentException("bigQuery cannot be null");
        }
        if (namingPolicy == null) {
            throw new IllegalArgumentException("namingPolicy cannot be null");
        }
        // Fail fast: the prepare* methods support only these three policies; without this check an
        // unsupported policy would surface as an IllegalStateException on the first Condition-based operation.
        if (namingPolicy != NamingPolicy.SNAKE_CASE && namingPolicy != NamingPolicy.SCREAMING_SNAKE_CASE && namingPolicy != NamingPolicy.CAMEL_CASE) {
            throw new IllegalArgumentException(
                    "Unsupported naming policy: " + namingPolicy + ". Only SNAKE_CASE, SCREAMING_SNAKE_CASE and CAMEL_CASE are supported");
        }
        this.bigQuery = bigQuery;
        this.namingPolicy = namingPolicy;
    }

    /**
     * Returns the underlying {@link BigQuery} client this executor was constructed with.
     * <p>
     * Use this to reach BigQuery features not surfaced by this executor &mdash; for example
     * streaming inserts via {@code bigQuery().insertAll(...)}, dry-run cost estimation via a
     * custom {@link QueryJobConfiguration} with {@code setDryRun(true)}, or dataset/table
     * administration.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BigQuery bigQuery = BigQueryOptions.getDefaultInstance().getService();
     * BigQueryExecutor executor = new BigQueryExecutor(bigQuery);
     *
     * BigQuery client = executor.bigQuery();   // returns the exact same instance passed to the constructor
     * client.listDatasets();                   // reach an admin API not surfaced by this executor
     * }</pre>
     *
     * @return the underlying BigQuery client; never {@code null}
     * @see com.google.cloud.bigquery.BigQuery
     */
    public BigQuery bigQuery() {
        return bigQuery;
    }

    /**
     * Converts a BigQuery {@link FieldValueList} (a single result row) to an instance of
     * {@code targetClass}, mapping column names to bean properties according to the supplied
     * {@link Schema}.
     * <p>
     * Convenience overload that immediately extracts {@code schema.getFields()} and delegates to
     * {@link #toEntity(FieldList, FieldValueList, Class)}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64),
     *                                 Field.of("name", StandardSQLTypeName.STRING));
     * Schema schema = Schema.of(fields);
     * FieldValueList row = FieldValueList.of(Arrays.asList(
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "123"),
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "John")), fields);
     *
     * Customer c = BigQueryExecutor.toEntity(schema, row, Customer.class);
     * c.getId();                                                  // returns 123
     * c.getName();                                                // returns "John"
     *
     * // Edge: a null schema is rejected
     * BigQueryExecutor.toEntity((Schema) null, row, Customer.class);  // throws IllegalArgumentException
     *
     * // Edge: a non-bean target class is rejected
     * BigQueryExecutor.toEntity(schema, row, String.class);          // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the entity type
     * @param schema the schema describing {@code fieldValueList}; must not be {@code null}
     * @param fieldValueList the row to convert
     * @param targetClass the bean class to instantiate: a class with getter/setter properties, or an immutable bean such as a record
     * @return a new {@code targetClass} instance with properties populated from {@code fieldValueList}
     * @throws IllegalArgumentException if {@code schema} or {@code fieldValueList} is {@code null}, the schema and row widths differ,
     *         {@code targetClass} is null or not a recognised bean class, or the container of a collection or map property rejects a
     *         decoded element (see {@link #toEntity(FieldList, FieldValueList, Class)})
     * @throws RuntimeException if a field value cannot be decoded or converted, or a target bean or container cannot be constructed or populated
     * @see #toEntity(FieldList, FieldValueList, Class)
     * @see #toEntity(FieldValueList, Class)
     */
    public static <T> T toEntity(final Schema schema, final FieldValueList fieldValueList, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(schema, cs.schema);

        return toEntity(schema.getFields(), fieldValueList, targetClass);
    }

    /**
     * Converts a BigQuery {@link FieldValueList} (a single result row) to an instance of
     * {@code targetClass}, mapping field names to bean properties via the supplied
     * {@link FieldList}.
     * <p>
     * Column-to-property resolution proceeds in this order: the bean's property-name lookup (which
     * also accepts case- and underscore-insensitive spellings, e.g. {@code first_name} &rarr;
     * {@code firstName}), then a column-to-property name map derived from the bean's annotations
     * ({@code @Column}, etc.). Columns whose names contain a period are written via
     * {@code BeanInfo#setPropValue(..., true)} so dotted paths can populate nested beans even when
     * no top-level property matches; a nested bean the path has to create needs a no-argument constructor (a nested record
     * fails the read with {@link IllegalArgumentException}; read it from a {@code STRUCT} column instead), and is assigned before
     * the value is written into the instance its owner then holds, so a setter that copies the bean keeps it. A path through a
     * collection property (e.g. {@code addresses.city} for a {@code List<Address> addresses}) is left whole to the dependency's
     * path setter, which writes into the first element of the collection, or into a new bean it adds when the collection is
     * missing or empty; in a builder-based target bean it reads the first property of the path from the builder and fails the
     * row with {@link ClassCastException}. Nested {@code STRUCT}
     * values are converted recursively, with the sub-schema of
     * their field in {@code fields}, into the property's declared type (including the element types of a {@code Map} or
     * {@code Collection} property such as {@code Map<String, Long>}, and the type arguments of a generic bean property such as
     * {@code Box<Long>}); an {@code Object} or {@code Serializable} property (the non-{@code Iterable} types a
     * {@link FieldValueList} is an instance of) receives a {@code STRUCT} value as the raw {@code FieldValueList}, while a
     * property declared as {@code Iterable} (or another {@code Iterable} type that is neither a {@code Collection} nor a bean) is not
     * supported for a {@code STRUCT} value and fails the row with {@link IllegalArgumentException}.
     * {@code REPEATED} values are converted to the property's collection or array type. When the property's own collection or
     * map rejects an element, the read fails with {@link IllegalArgumentException} naming the field (for a {@code STRUCT}, the
     * sub-field), with the container's exception as the cause, as a row of that container class does. This applies to an
     * {@link ArrayBlockingQueue} property; to a collection or map property built by its JSON codec ({@code ArrayDeque<Long>},
     * {@code TreeSet<Long>}, {@code ConcurrentHashMap<String, Long>} and so on) that rejects an element decodable to its
     * element type, such as a {@code NULL} field of a {@code STRUCT}, or an element it cannot compare (a {@code STRUCT} element
     * of a {@code REPEATED} column read into a {@code TreeSet<Map<String, Long>>}); and to any collection property filled with
     * decoded {@code REPEATED} elements ({@code BYTES}, {@code TIMESTAMP}, {@code TIME}, {@code DATE} or bean {@code STRUCT}
     * elements) that rejects one, such as a bean a {@code TreeSet} cannot compare. Otherwise (a rejection inside a nested
     * container, such as a {@code NULL} in a {@code ConcurrentHashMap<String, ConcurrentHashMap<String, Long>>} property's inner
     * map, or a value that cannot be decoded to the element type) the codec's exception propagates as is.
     * {@code BYTES}, {@code TIMESTAMP}, {@code TIME} and {@code DATE} cells are decoded for binary,
     * date/time, {@code java.sql.Time} and {@code com.google.cloud.Date} properties as described under <i>Result Value Conversion</i> in
     * the class documentation.
     * A property declared with a type variable that {@code targetClass} binds (e.g. {@code T value} inherited by
     * {@code class LongBox extends Box<Long>}) is converted to the bound type.
     * A direct column that matches a read-only property (one with no setter or permitted field write: a getter-only
     * property, or a field restricted by {@code @AccessFieldByMethod} without a setter) is ignored, whatever its
     * {@code @JsonXmlField} direction (an explicit {@code DESERIALIZE_ONLY} cannot make it writable); a dotted column is
     * ignored when its terminal property is read-only.
     * A {@code targetClass} that is a {@code Map} (an {@code @Entity}-annotated {@code Map} subclass, which counts as a bean
     * class) receives one entry per column, as from {@link #toMap(FieldList, FieldValueList, IntFunction)}, like the
     * {@code Map} rows of {@link #toList(TableResult, Class)}; its bean properties are not assigned.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64),
     *                                 Field.of("name", StandardSQLTypeName.STRING));
     * FieldValueList row = FieldValueList.of(Arrays.asList(
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "456"),
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Jane")), fields);
     *
     * Customer c = BigQueryExecutor.toEntity(fields, row, Customer.class);
     * c.getId();                                                  // returns 456
     * c.getName();                                                // returns "Jane"
     *
     * // Edge: a non-bean target class is rejected
     * BigQueryExecutor.toEntity(fields, row, String.class);      // throws IllegalArgumentException
     *
     * // Edge: a null field list is rejected
     * BigQueryExecutor.toEntity((FieldList) null, row, Customer.class);  // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the entity type
     * @param fields the field list describing {@code fieldValueList}; must not be {@code null}
     * @param fieldValueList the row to convert; must not be {@code null}
     * @param targetClass the bean class to instantiate: a class with getter/setter properties, or an immutable bean such as a record
     * @return a new {@code targetClass} instance with properties populated from {@code fieldValueList}
     * @throws IllegalArgumentException if {@code fields} or {@code fieldValueList} is null, the field and row-value counts differ,
     *         {@code targetClass} is null or not a recognised bean class, or the container of a collection or map property rejects a
     *         decoded element (see above)
     * @throws RuntimeException if a field value cannot be decoded or converted, or a target bean or container cannot be constructed or populated
     * @see #toEntity(Schema, FieldValueList, Class)
     * @see #toEntity(FieldValueList, Class)
     */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static <T> T toEntity(final FieldList fields, final FieldValueList fieldValueList, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(fields, cs.fields);
        N.checkArgNotNull(fieldValueList, cs.fieldValueList);
        checkFieldCount(fields, fieldValueList);
        N.checkArgument(Beans.isBeanClass(targetClass), "{} is not a valid entity class with getter/setter method", targetClass);

        // Beans.isBeanClass accepts an @Entity-annotated Map subclass, which every other read (toList, stream, extractData,
        // N.convert, STRUCT properties) fills from the row's columns as a Map. Mapping it as a bean left its entries empty
        // and wrote only the columns that happen to match its bean properties.
        if (Map.class.isAssignableFrom(targetClass)) {
            return (T) toMap(fields, fieldValueList, IntFunctions.ofMap((Class<Map>) targetClass));
        }

        return toEntity(fields, fieldValueList, ParserUtil.getBeanInfo(targetClass));
    }

    /**
     * Per-schema plan mapping each column to its writable {@link PropInfo} (and dotted-path chain). It is the single
     * column-to-property resolution of every bean-typed read: extractData types the columns of its bean-class Dataset with
     * the plan of its result schema (one per call), so a Dataset column and the bean property the same column is written to
     * cannot resolve differently. The bean row mapper of
     * toList, list and stream builds one on the first row and reuses it for every row of the result; the plans of the
     * {@code STRUCT} bean values read for its columns (a {@code STRUCT} bean property, the bean elements of a {@code REPEATED
     * STRUCT} property, at any nesting depth) are kept in {@link #nestedPlans} and so are also built once per result, as are
     * those of the {@code STRUCT} and {@code REPEATED STRUCT} property columns of extractData's bean-class Dataset. The public
     * {@link BigQueryExecutor#toEntity(FieldList, FieldValueList, Class)} maps a single row and builds a new plan on every
     * call; within that row, the elements of a {@code REPEATED STRUCT} value share one element plan. Other bean reads (a
     * {@code STRUCT} cell, or the elements of a {@code REPEATED STRUCT} cell, of a bean element type in an array or
     * single-value row, and a record element decoded for a non-{@code RECORD} field) build a plan per value. A plan is held only
     * by the mapper (or the call) that built it, never beyond the result.
     */
    private static final class BeanRowPlan {
        final BeanInfo entityInfo;
        final FieldList fields;
        final int fieldCount;
        final Field[] columnFields;
        final String[] propNames;
        final PropInfo[] propInfos;
        final List<PropInfo>[] propInfoChains;
        // The content type of each column's value-wrapper property (T of an Optional<T>, Nullable<T>, Holder<T> or
        // java.util.Optional<T> property, also of a wrapper of such a wrapper), null for any other property: resolved here,
        // once per plan, so that no row has to inspect the property type (see wrappedValueTypeOf).
        final Type<?>[] wrappedTypes;
        // That content type again where it is a container that convertRepeatedValue reads a REPEATED value into (an object array
        // or a parameterized collection: Optional<List<Instant>>, Holder<Long[][]>) or a FieldValueList, by which a REPEATED
        // cell of the column is read (see convertRepeatedProperty); null for any other column. Decided here, once per plan,
        // not for every cell.
        final Type<?>[] wrappedContainerTypes;
        // The property type of each column whose property declares, at some depth, an Iterable that is neither a Collection nor
        // a bean (Iterable<Object>, Optional<Iterable<Object>>, List<Iterable<Object>>), by which the read value is checked
        // (toBareIterables); null for any other column.
        final Type<?>[] bareIterableTypes;
        // The plans of the STRUCT and REPEATED STRUCT bean values of this plan's columns, built on a column's first such value
        // and reused for the column's later values in the rows mapped with this plan.
        final NestedPlans nestedPlans;

        @SuppressWarnings("unchecked")
        BeanRowPlan(final BeanInfo entityInfo, final FieldList fields) {
            this.entityInfo = entityInfo;
            this.fields = fields;
            this.fieldCount = fields.size();
            this.columnFields = new Field[fieldCount];
            this.propNames = new String[fieldCount];
            this.propInfos = new PropInfo[fieldCount];
            this.propInfoChains = new List[fieldCount];
            this.wrappedTypes = new Type<?>[fieldCount];
            this.wrappedContainerTypes = new Type<?>[fieldCount];
            this.bareIterableTypes = new Type<?>[fieldCount];
            this.nestedPlans = new NestedPlans(fieldCount);

            final Map<String, String> column2FieldNameMap = QueryUtil.columnToPropNameMap(entityInfo.clazz);

            for (int i = 0; i < fieldCount; i++) {
                final Field field = fields.get(i);
                String propName = field.getName();
                PropInfo propInfo = entityInfo.getPropInfo(propName);
                String fieldName;

                if (propInfo == null && (fieldName = column2FieldNameMap.get(propName)) != null) {
                    propName = fieldName;
                    propInfo = entityInfo.getPropInfo(propName);
                }

                List<PropInfo> propInfoChain = null;

                if (propInfo == null && propName.indexOf(SK._PERIOD) > 0) { //NOSONAR
                    final List<PropInfo> chain = entityInfo.getPropInfoChain(propName);

                    if (!chain.isEmpty()) {
                        propInfo = chain.get(chain.size() - 1);
                        propInfoChain = chain;
                    }
                }

                // Generated SELECTs can project computed properties that cannot be assigned: a read-only property (direct or a
                // nested-path terminal) is ignored. WHY no direction test: an explicit DESERIALIZE_ONLY, only declarable on an
                // @AccessFieldByMethod field without a setter, cannot make the property writable; setPropValue rejected it and
                // failed the whole row. Skipped whatever its direction, as by the HBase, DynamoDB and MongoDB executors.
                if (propInfo != null && !propInfo.isReadOnlyProperty) {
                    this.columnFields[i] = field;
                    this.propNames[i] = propName;
                    this.propInfos[i] = propInfo;
                    this.propInfoChains[i] = propInfoChain;

                    final Type<?> wrappedType = wrappedValueTypeOf(propInfo.jsonXmlType);

                    this.wrappedTypes[i] = wrappedType;
                    this.wrappedContainerTypes[i] = wrappedType != null && isRepeatedContentType(wrappedType) ? wrappedType : null;
                    this.bareIterableTypes[i] = holdsBareIterable(propInfo.jsonXmlType) ? propInfo.jsonXmlType : null;
                }
            }
        }
    }

    /**
     * The plans of the bean values read for the columns of one result, per column: the plan of a {@code STRUCT} column's bean
     * value and the plan of a {@code REPEATED STRUCT} column's bean elements. Its owner (a {@link BeanRowPlan}, or extractData
     * for its bean-class Dataset) fixes each column's field and property, and so the bean type, so a plan built on a column's
     * first such value is valid for all its later values; it is returned only for the sub-schema ({@link FieldList} instance)
     * it was built with. The arrays are allocated on first use; a race at most builds an equal plan twice (a plan's mapping
     * fields are final).
     */
    private static final class NestedPlans {
        private final int columnCount;
        private BeanRowPlan[] structPlans;
        private BeanRowPlan[] elementPlans;

        NestedPlans(final int columnCount) {
            this.columnCount = columnCount;
        }

        BeanRowPlan structPlan(final int column, final FieldList subFields) {
            return planOf(structPlans, column, subFields);
        }

        void setStructPlan(final int column, final BeanRowPlan plan) {
            BeanRowPlan[] plans = structPlans;

            if (plans == null) {
                plans = new BeanRowPlan[columnCount];
                structPlans = plans;
            }

            plans[column] = plan;
        }

        BeanRowPlan elementPlan(final int column, final FieldList subFields) {
            return planOf(elementPlans, column, subFields);
        }

        void setElementPlan(final int column, final BeanRowPlan plan) {
            BeanRowPlan[] plans = elementPlans;

            if (plans == null) {
                plans = new BeanRowPlan[columnCount];
                elementPlans = plans;
            }

            plans[column] = plan;
        }

        private static BeanRowPlan planOf(final BeanRowPlan[] plans, final int column, final FieldList subFields) {
            final BeanRowPlan plan = plans == null ? null : plans[column];

            return plan != null && plan.fields == subFields ? plan : null;
        }
    }

    /**
     * Converts a row (or STRUCT value) to the bean described by {@code entityInfo}, which may be resolved against the type
     * arguments of a parameterized bean type (see {@link #readBean(FieldList, FieldValueList, Type)}). The caller validates
     * the arguments.
     *
     * @throws RuntimeException if a field value cannot be decoded or converted, or the bean or a nested container cannot be constructed or populated
     */
    private static <T> T toEntity(final FieldList fields, final FieldValueList fieldValueList, final BeanInfo entityInfo) throws RuntimeException {
        return toEntity(new BeanRowPlan(entityInfo, fields), fieldValueList);
    }

    private static <T> T toEntity(final BeanRowPlan plan, final FieldValueList fieldValueList) throws RuntimeException {
        final BeanInfo entityInfo = plan.entityInfo;
        final Object entity = entityInfo.createBeanResult();
        Map<PropInfo, Object> builderIntermediates = null;

        for (int i = 0, size = plan.fieldCount; i < size; i++) {
            final PropInfo propInfo = plan.propInfos[i];

            if (propInfo == null) {
                continue;
            }

            final Field field = plan.columnFields[i];
            final FieldValue cell = fieldValueList.get(i);
            final Object propValue = cell.getValue();
            final Class<?> parameterType = propInfo.clazz;
            // Non-null for a value-wrapper property (Optional<T>, ...): its content type T, by which the cell is read.
            final Type<?> wrappedType = plan.wrappedTypes[i];
            final Object readValue;

            if (isRecordCell(cell)) {
                readValue = readStructProperty(field, (FieldValueList) propValue, propInfo, wrappedType, plan.nestedPlans, i);
            } else if (isRepeatedCell(cell)) {
                // A FieldValueList-typed property takes the client's REPEATED value as is, like a STRUCT (readStructProperty).
                readValue = propValue instanceof FieldValueList && FieldValueList.class.isAssignableFrom(parameterType) ? propValue
                        : convertRepeatedProperty(field, (List<?>) propValue, propInfo.jsonXmlType, plan.wrappedContainerTypes[i], plan.nestedPlans, i);
            } else {
                readValue = decodePropertyValue(field, cell, propInfo, wrappedType);
            }

            final Object value = checkBareIterables(plan.bareIterableTypes[i], propInfo, readValue);

            final List<PropInfo> propInfoChain = plan.propInfoChains[i];

            if (propInfoChain != null) {
                if (builderIntermediates == null && needsBuilderIntermediates(entityInfo, entity)) {
                    builderIntermediates = new HashMap<>();
                }

                if (!setDottedPathValue(entity, propInfoChain, value, builderIntermediates)) {
                    entityInfo.setPropValue(entity, plan.propNames[i], value, true);
                }

                continue;
            }

            // PropInfo.setPropValue converts a value only when storing it FAILS, so a value it can store as is skips the
            // conversion: an immutable bean (e.g. a record) collects its values in a constructor-argument array (the raw
            // cell text "5" for a long component failed the constructor call with "argument type mismatch"), and a
            // type-variable property resolved to a concrete type (LongBox extends Box<Long>, or a Box<Long> property or
            // element mapped with its type arguments) has an erased Object field, which took the cell text and failed
            // with ClassCastException on read. Such values are converted up front, with the conversion setPropValue
            // applies on failure, so the values of typed properties are unchanged. A text-typed property of a settable
            // bean whose field/setter is itself declared as text is left to setPropValue, which stores a non-text value of
            // an isJsonRawValue property as JSON; but a type variable bound to a text type (Box<StringBuilder>, Box<String>,
            // SbBox extends Box<StringBuilder>) is stored in an erased Object field, which would take the String or the
            // REPEATED List as is, so it is converted like any other type-variable property.
            // Repeated-value decoding already applies the property's full element type. Re-converting that container
            // for a record copies it again and tries to construct a zero-capacity queue for an empty repeated value.
            final boolean decodedRepeatedValue = isRepeatedCell(cell) && isInstanceOf(propInfo.jsonXmlType.javaType(), value);
            // A value wrapper read for a value-wrapper property already holds content of the property's content type (it was
            // parsed, or decoded and wrapped, for that type), so an immutable bean takes it as it is, as a settable bean does.
            // WHY: converting it again would hand the decoded content (a List<Instant>, a bean) to the content type's codec.
            final boolean readWrapper = wrappedType != null && propInfo.clazz.isInstance(value);
            final boolean converts = value != null && !readWrapper && ((entityInfo.isImmutable && !decodedRepeatedValue)
                    || (!isInstanceOf(propInfo.clazz, value) && (!propInfo.jsonXmlType.isCharSequence() || isStoredAsIs(propInfo, value))));

            propInfo.setPropValue(entity, converts ? N.convert(value, propInfo.jsonXmlType) : value);
        }

        return entityInfo.finishBeanResult(entity);
    }

    /**
     * Writes {@code value} to the last property of the writable dotted path {@code chain} on {@code entity}, creating and
     * assigning each missing intermediate bean as the dependency's path setter does (no-argument constructor, then the
     * property's setter). Returns {@code false} without creating anything when an intermediate is a collection: such a path is
     * left to the path setter, which adds the bean it creates to the collection before assigning the collection.
     * <p>
     * The path setter writes the rest of the path into the instance it created, or into whatever the getter returns, so the
     * value was silently lost when an accessor copies: a setter that stores a copy of its argument (PropInfo calls the setter of
     * an {@code @AccessFieldByMethod} bean, for example) kept an empty intermediate, and a getter that returns a copy on every
     * read gave a detached instance to every column after the first one through it. Here an intermediate whose getter returns
     * the same instance twice is written in place; any other is written and then set on its owner again, innermost first, so
     * the owner stores it through its setter (a copying setter stores a copy that holds the value). A getter's copy replaces the
     * stored instance this way, so it must copy every property. A read-only intermediate whose getter copies cannot be set
     * again, and the value is lost there as before.
     * <p>
     * For an immutable bean built through its builder, {@code entity} is the builder, which has none of the bean's getters, so
     * the first intermediate of each path is the one created for an earlier dotted column of the same row, kept in
     * {@code builderIntermediates} (see {@link #needsBuilderIntermediates(BeanInfo, Object)}) and set on the builder after each
     * write; a plain column of that property read before the dotted column is replaced by it.
     *
     * @return {@code true} if the value was written, {@code false} if the path is left to the path setter
     * @throws RuntimeException if reading or writing a property, or creating an intermediate bean, fails (as in the path setter)
     */
    private static boolean setDottedPathValue(final Object entity, final List<PropInfo> chain, final Object value,
            final Map<PropInfo, Object> builderIntermediates) {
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
     * Returns whether {@code entity}, the result of {@link BeanInfo#createBeanResult()}, is the builder of an immutable bean
     * that requires a per-row map of first intermediates when {@link #setDottedPathValue(Object, List, Object, Map)} writes
     * dotted paths (as opposed to a mutable bean or the constructor arguments {@code Object[]} of a record).
     */
    private static boolean needsBuilderIntermediates(final BeanInfo entityInfo, final Object entity) {
        return entityInfo.isImmutable && !(entity instanceof Object[]);
    }

    // Reads a STRUCT cell for a bean property (toEntity and the bean-class Dataset of extractData). A FieldValueList IS a
    // List, so a plain assignability check against a List-typed property would store the raw FieldValue wrappers; the
    // value is converted through readRow unless the property explicitly wants the raw FieldValueList. readRow reads a
    // STRUCT as a plain Map/List of the raw cell text, so a container property with typed elements (Map<String, Long>,
    // List<Long>) goes through the property's JSON codec instead. This supersedes the earlier decision to leave such
    // properties raw: REPEATED STRUCT bean elements are now mapped through toEntity rather than the JSON codec, which
    // typed their container properties, so leaving them raw would regress those elements. A parameterized bean property
    // (Box<Long>) is mapped with its type arguments (readBean); readRow maps by raw class, which left a type-variable
    // property holding the raw cell text.
    /**
     * Converts a STRUCT cell to the type of the bean property it is mapped to. A bean value read with the field's sub-schema
     * is mapped with the plan kept in {@code nestedPlans} for {@code column}, built on the column's first such value.
     *
     * @param wrappedType the content type of the property when it is a value wrapper (see wrappedValueTypeOf), else {@code null}
     * @param nestedPlans the nested plans of the enclosing row plan (or of extractData), whose column {@code column} has
     *        {@code field} and {@code propInfo}, or {@code null} to build the plan for this value only
     * @param column the column index of {@code field}; ignored when {@code nestedPlans} is {@code null}
     * @throws RuntimeException if the record cannot be read or converted to the property type
     */
    private static Object readStructProperty(final Field field, final FieldValueList struct, final PropInfo propInfo, final Type<?> wrappedType,
            final NestedPlans nestedPlans, final int column) throws RuntimeException {
        // A value-wrapper property of a typed content (Optional<Address>, Nullable<Map<String, Long>>, Holder<List<Long>>) holds
        // what a property of the content type is given for the STRUCT. WHY: the wrapper class is none of the types a STRUCT is
        // mapped to, so the record was read as a single-value row of the wrapper class: "Field count must be 1 ..." for a
        // STRUCT of two or more fields, and the only field's raw text as the content (a String in an Optional<Long>) for a
        // one-field STRUCT. A wrapper with Object content (Optional<Object>, a raw Optional) is still read that way.
        if (wrappedType != null && wrappedType.javaType() != Object.class) {
            return wrapValue(propInfo.jsonXmlType, readStructValue(field, struct, wrappedType.javaType(), wrappedType, nestedPlans, column));
        }

        // A wrapper of such an Object-content wrapper (Optional<Optional<Object>>, Nullable<Holder<Object>>) holds what a
        // property of its content type is given: the record is read as the innermost wrapper, which is then wrapped in each
        // wrapper around it. WHY: read as the outer wrapper class, it held the innermost wrapper's content where a wrapper is
        // declared (the String "7" of a one-field STRUCT in an Optional<Optional<Object>>, which a scalar cell reads as
        // Optional(Optional("7"))).
        if (wrappedType != null) {
            final Type<?> innermostType = innermostWrapperTypeOf(propInfo.jsonXmlType);

            if (innermostType != propInfo.jsonXmlType) {
                return wrapAroundInnermost(propInfo.jsonXmlType, readStructValue(field, struct, innermostType.javaType(), innermostType, nestedPlans, column));
            }
        }

        return readStructValue(field, struct, propInfo.clazz, propInfo.jsonXmlType, nestedPlans, column);
    }

    /**
     * Converts a STRUCT cell to the property type {@code propType}, of class {@code propClass}, as described for
     * {@link #readStructProperty(Field, FieldValueList, PropInfo, Type, NestedPlans, int)}.
     *
     * @throws RuntimeException if the record cannot be read or converted to the property type
     */
    private static Object readStructValue(final Field field, final FieldValueList struct, final Class<?> propClass, final Type<?> propType,
            final NestedPlans nestedPlans, final int column) throws RuntimeException {
        if (FieldValueList.class.isAssignableFrom(propClass)) {
            return struct;
        }

        // A property type the record already is, other than an Iterable (so Object or Serializable), keeps the raw record,
        // as queryForSingleValue does for such a value class (readSingleValue). WHY: readRow maps to such a type as a
        // single-value row, so an Object property failed the whole row with "Field count must be 1 ..." for a STRUCT of
        // two or more fields and silently held only the first field's text for a one-field STRUCT. (An Object property
        // took the raw record until the assignability test was narrowed to FieldValueList for List-typed properties.) An
        // Iterable or Collection property is not given the record: its elements are FieldValue wrappers, so an
        // Iterable<Long> property would hold FieldValue elements and fail with ClassCastException only when iterated.
        if (propClass.isInstance(struct) && !Iterable.class.isAssignableFrom(propClass)) {
            return struct;
        }

        final FieldList subFields = subFieldsOf(field);

        if (isTypedContainer(propType)) {
            final Class<?> iterableClass = bareIterableHeldClassOf(propType);

            // A STRUCT field read for an element (a map's value) that is, or wraps, an Iterable that is neither a Collection nor
            // a bean (List<Iterable<Long>>, Map<String, Optional<Iterable<Long>>>) is rejected as a STRUCT cell read into that
            // Iterable type is, as the STRUCT elements of a REPEATED column read into such a container are (convertRepeatedValue).
            // WHY: it was read as the List of its field values, which the element held as is (["c", "5"] in an Iterable<Long>).
            if (iterableClass != null) {
                for (int i = 0, size = struct.size(); i < size; i++) {
                    if (isRecordCell(struct.get(i))) {
                        checkStructTarget(subFields != null && i < subFields.size() ? subFields.get(i) : null, iterableClass);
                    }
                }
            }

            final Object typedMap = readMapOfTypedCollections(subFields, struct, propType);

            if (typedMap != null) {
                return typedMap;
            }

            final Object plain = !propType.isMap() ? readRow(subFields, struct, List.class)
                    : subFields == null ? readRow(struct, Map.class) : toMap(subFields, struct, IntFunctions.ofMap());

            // A container property that rejects a field (a NULL one in an ArrayBlockingQueue, ArrayDeque, TreeSet or
            // ConcurrentHashMap, an uncomparable one in a TreeSet) names that sub-field, as a STRUCT read into a row map does.
            return valueOfJson(propType, plain, i -> subFields != null && i < subFields.size() ? subFields.get(i).getName() : field.getName());
        }

        // WHY the plan: readBean and readRow (through toEntity(FieldList, FieldValueList, Class)) built a new column-to-property
        // plan, a property lookup per sub-field, for the STRUCT value of every row. The same values are produced: the plan is
        // the one they build (same bean info, same sub-schema), taken only where readRow would map the class as a bean.
        if (propType.isBean() && propType.isParameterizedType()) {
            return nestedPlans == null || subFields == null ? readBean(subFields, struct, propType)
                    : readPlannedBean(subFields, struct, nestedPlans, column, propType, null);
        }

        final Type<?> typedComponentType = typedComponentTypeOf(propType);

        if (typedComponentType != null) {
            return readTypedArray(field, struct, subFields, typedComponentType);
        }

        checkStructTarget(field, propClass);

        if (nestedPlans != null && subFields != null && (nestedPlans.structPlan(column, subFields) != null || isPlainBeanRowClass(propClass))) {
            return readPlannedBean(subFields, struct, nestedPlans, column, null, propClass);
        }

        return readRow(subFields, struct, propClass);
    }

    // WHY: the JSON codec of a Map<String, List<E>> got each field's REPEATED value as the List of its text and kept the text
    // of an element class it cannot build from text: a Map<String, List<com.google.cloud.Date>> read from a STRUCT held Strings
    // in its lists (ClassCastException only where the caller read an element). Each field is now read as a List<E> property
    // reads its cell (readTypedElement: natively decoded), as the fields of a STRUCT read into a List<Long>[] are.
    /**
     * Reads a STRUCT cell, with {@code subFields}, into the map type {@code mapType} when its values are typed collections
     * ({@code Map<String, List<E>>}, {@code Map<String, Set<E>>}): one entry per field, its value read for the value type as
     * a property of that type reads the cell. {@code null} for any other type, when the schema and record widths differ, or
     * when the map class rejects an entry (a {@code null} value in a {@code ConcurrentHashMap}), which the caller then reads
     * and reports as before.
     *
     * @throws RuntimeException if a field cannot be decoded or converted to the value type
     */
    private static Object readMapOfTypedCollections(final FieldList subFields, final FieldValueList struct, final Type<?> mapType) throws RuntimeException {
        if (!mapType.isMap() || subFields == null || subFields.size() != struct.size() || mapType.parameterTypes().size() != 2) {
            return null;
        }

        final Class<?> keyClass = mapType.parameterTypes().get(0).javaType();
        final Type<?> valueType = mapType.parameterTypes().get(1);

        if ((keyClass != String.class && keyClass != Object.class) || !valueType.isCollection() || !isTypedContainer(valueType)) {
            return null;
        }

        final Map<String, Object> entries = N.newLinkedHashMap(subFields.size());

        for (int i = 0, size = subFields.size(); i < size; i++) {
            entries.put(subFields.get(i).getName(), readTypedElement(subFields.get(i), struct.get(i), valueType));
        }

        try {
            return toRowClass(entries, mapType.javaType());
        } catch (final NullPointerException | ClassCastException e) {
            return null;
        }
    }

    // The component type of an object array type whose components need their full declared type to be read from the fields of
    // a STRUCT: value wrappers read for a declared content (Optional<Long>[], Holder<java.time.Instant>[], Optional<List<Long>>[],
    // also Optional<Optional<Object>>[], a wrapper of an Object-content wrapper), typed containers (List<Long>[], Set<Long>[],
    // Map<String, Long>[], see isTypedContainer), parameterized beans (Box<Long>[]), parameterized Iterables that are neither a
    // Collection nor a bean (Iterable<Long>[], see isBareIterableClass) and arrays of such components (List<Long>[][]); null
    // for any other type. Any other component class (Long[], Instant[], byte[][], Long[][], a bean, and an
    // array of Object-content wrappers, Optional<Object>[] or a raw Optional[], which has nothing to read its fields for) carries
    // all a field is read for and is read by its class as before (readRow, toArrayElement).
    private static Type<?> typedComponentTypeOf(final Type<?> type) {
        if (!type.isObjectArray()) {
            return null;
        }

        final Type<?> componentType = elementTypeOf(type, type.javaType().getComponentType());

        if (isValueWrapperClass(componentType.javaType())) {
            return wrappedValueTypeOf(componentType).javaType() != Object.class || innermostWrapperTypeOf(componentType) != componentType ? componentType
                    : null;
        }

        return isTypedContainer(componentType)
                || (componentType.isParameterizedType() && (componentType.isBean() || isBareIterableClass(componentType.javaType())))
                || typedComponentTypeOf(componentType) != null ? componentType : null;
    }

    // WHY: a STRUCT cell read into an array whose component type has type arguments was read as a row of the array class, whose
    // fields readRow reads for the raw component class, which no type argument reaches. The array held each field's text where a
    // typed value is declared: Optional("7") in an Optional<List<Long>>[] or an Optional<Long>[], the epoch seconds text of a
    // TIMESTAMP field in an Optional<Instant>[], a List<String> ["7"] in a List<Long>[], a Map {a="7"} in a Map<String, Long>[],
    // the text "7" as the Long value of a Box<Long> element. Each field is now read as a property of the component type is read
    // from that cell (readTypedElement), so it is typed, or fails as that property fails.
    /**
     * Reads a STRUCT cell into an array of {@code componentType} (see typedComponentTypeOf), one element per field, with
     * {@code subFields}, or the schema attached to the record when {@code subFields} is {@code null}.
     *
     * @throws IllegalArgumentException if {@code subFields} is null and the record has no schema attached, or the schema and record widths differ
     * @throws RuntimeException if a field cannot be decoded or converted to the component type
     */
    private static Object[] readTypedArray(final Field field, final FieldValueList struct, final FieldList subFields, final Type<?> componentType)
            throws IllegalArgumentException, RuntimeException {
        final FieldList fields = subFields == null ? getSchema(struct) : subFields;

        if (subFields != null) {
            checkFieldCount(fields, struct);
        }

        final Object[] array = N.newArray(componentType.javaType(), fields.size());

        for (int i = 0; i < array.length; i++) {
            array[i] = readTypedElement(fields.get(i), struct.get(i), componentType);
        }

        return array;
    }

    /**
     * Reads one cell as a bean property of type {@code type} reads it (a value wrapper by readWrapperElement): a {@code STRUCT}
     * cell as readStructValue, a {@code REPEATED} cell as convertRepeatedValue, a scalar cell decoded as decodePropertyValue
     * decodes it, and the result converted to {@code type} as toEntity converts a property value (text by the type's reader). A
     * {@code NULL} cell is {@code null}.
     *
     * @throws RuntimeException if the cell cannot be decoded or converted to {@code type}
     */
    private static Object readTypedElement(final Field field, final FieldValue cell, final Type<?> type) throws RuntimeException {
        if (isValueWrapperClass(type.javaType())) {
            return readWrapperElement(field, cell, type);
        }

        final Class<?> cls = type.javaType();
        final Object value = cell.getValue();
        final Object element = isRecordCell(cell) ? readStructValue(field, (FieldValueList) value, cls, type, null, -1)
                : isRepeatedCell(cell) ? convertRepeatedValue(field, (List<?>) value, type) : decodeTypedValue(field, cell, cls);

        final Object converted = element == null || isInstanceOf(cls, element) ? element
                : element instanceof final String text && !type.isCharSequence() ? type.valueOf(text) : N.convert(element, type);

        // A reader that keeps the text where it cannot build the type (the codec of an Iterable<Long>) gives a value the array
        // cannot store (ArrayStoreException): it is converted as a property of the type converts it, which rejects it.
        return converted == null || isInstanceOf(cls, converted) ? converted : N.convert(converted, type);
    }

    /**
     * Reads one cell as a bean property of the value-wrapper type {@code wrapperType} reads it: a {@code STRUCT} cell as
     * readStructProperty, a {@code REPEATED} cell as convertRepeatedProperty, a scalar cell as decodePropertyValue, the result
     * converted to {@code wrapperType} as toEntity converts a property value. A {@code NULL} cell is what a {@code NULL} element
     * of a {@code REPEATED} wrapper array is (see convertRepeatedValue): the empty value of an {@code Optional} or
     * {@code Nullable}, {@code null} for a {@code Holder}.
     *
     * @throws RuntimeException if the cell cannot be decoded or converted to the wrapper type
     */
    private static Object readWrapperElement(final Field field, final FieldValue cell, final Type<?> wrapperType) throws RuntimeException {
        final Type<?> contentType = wrappedValueTypeOf(wrapperType);
        final Class<?> contentClass = contentType.javaType();
        final Object value = cell.getValue();
        final Object element;

        if (isRecordCell(cell)) {
            if (contentClass != Object.class) {
                element = wrapValue(wrapperType, readStructValue(field, (FieldValueList) value, contentClass, contentType, null, -1));
            } else {
                final Type<?> innermostType = innermostWrapperTypeOf(wrapperType);
                element = wrapAroundInnermost(wrapperType, readStructValue(field, (FieldValueList) value, innermostType.javaType(), innermostType, null, -1));
            }
        } else if (isRepeatedCell(cell)) {
            element = convertRepeatedProperty(field, (List<?>) value, wrapperType, isRepeatedContentType(contentType) ? contentType : null, null, -1);
        } else {
            final Object decoded = decodeTypedValue(field, cell, contentClass);

            element = decoded != value ? wrapValue(wrapperType, contentClass.isInstance(decoded) ? decoded : N.convert(decoded, contentType))
                    : decoded != null && !(decoded instanceof String) && contentClass != Object.class && contentClass.isInstance(decoded)
                            ? wrapValue(wrapperType, decoded)
                            : decoded;
        }

        if (element == null) {
            return wrapperType.isOptionalOrNullable() ? wrapperType.defaultValue() : null;
        }

        // Text is parsed by the wrapper type's reader, as a property without a configured format parses it (readPropValue).
        return wrapperType.javaType().isInstance(element) ? element
                : element instanceof final String text ? wrapperType.valueOf(text) : N.convert(element, wrapperType);
    }

    /**
     * Maps a STRUCT value to a bean as {@link #readBean(FieldList, FieldValueList, Type)} (for {@code genericBeanType}) or
     * {@code readRow} (for the plain bean class {@code beanClass}) do, with the plan kept in {@code nestedPlans} for
     * {@code column}, built here on the column's first value.
     *
     * @throws IllegalArgumentException if the schema and value widths differ
     * @throws RuntimeException if a field value cannot be decoded or converted, or the bean or a nested container cannot be constructed or populated
     */
    private static Object readPlannedBean(final FieldList subFields, final FieldValueList struct, final NestedPlans nestedPlans, final int column,
            final Type<?> genericBeanType, final Class<?> beanClass) throws IllegalArgumentException, RuntimeException {
        checkFieldCount(subFields, struct);

        BeanRowPlan plan = nestedPlans.structPlan(column, subFields);

        if (plan == null) {
            plan = new BeanRowPlan(genericBeanType != null ? ParserUtil.getBeanInfo(genericBeanType.reflectType()) : ParserUtil.getBeanInfo(beanClass),
                    subFields);
            nestedPlans.setStructPlan(column, plan);
        }

        return toEntity(plan, struct);
    }

    // Whether readRow maps a STRUCT value of rowClass through its bean branch to toEntity with the class's own BeanInfo:
    // not an array, Collection or Map row (readRow's earlier branches), and neither rejected nor read as a Map by
    // toEntity(FieldList, FieldValueList, Class).
    private static boolean isPlainBeanRowClass(final Class<?> rowClass) {
        final Type<?> rowType = N.typeOf(rowClass);

        return rowType.isBean() && !rowType.isObjectArray() && !rowType.isCollection() && !rowType.isMap() && !Map.class.isAssignableFrom(rowClass)
                && Beans.isBeanClass(rowClass);
    }

    // A STRUCT value mapped to a bean type, which may be parameterized (Box<Long>, GenericValue<Instant>): the bean's
    // properties are resolved against the type arguments (ParserUtil.getBeanInfo(Type), cached per Type), so a
    // type-variable property is decoded and converted to its argument type like any other typed property, and the
    // instance is of the raw class. readRow/toEntity(Class) would map by raw class only.
    /**
     * Converts a STRUCT value to {@code beanType} with {@code schema}, or the schema attached to the value when {@code schema} is {@code null}.
     *
     * @throws IllegalArgumentException if {@code schema} is null and the value has no schema attached, or the schema and value widths differ
     * @throws RuntimeException if a field value cannot be decoded or converted, or the bean or a nested container cannot be constructed or populated
     */
    private static Object readBean(final FieldList schema, final FieldValueList struct, final Type<?> beanType)
            throws IllegalArgumentException, RuntimeException {
        final FieldList fields = schema == null ? getSchema(struct) : schema;
        checkFieldCount(fields, struct);

        return toEntity(fields, struct, ParserUtil.getBeanInfo(beanType.reflectType()));
    }

    // convertRepeatedValue returns the property's container type for a collection or array property, but the plain unwrapped
    // List for any other property type (a String, StringBuilder or scalar property mapped to a REPEATED column). toEntity
    // converts that List when it stores it (up front, or in setPropValue); the bean-class Dataset of extractData has no bean to
    // store it in, so its column held the List itself (an ArrayList in a String column). Convert it the same way. (A property
    // toEntity ignores never gets here: extractData treats its column as one without a property.)
    private static Object toPropertyType(final PropInfo propInfo, final Object value) {
        if (value == null || isInstanceOf(propInfo.jsonXmlType.javaType(), value)) {
            return value;
        }

        return N.convert(value, propInfo.jsonXmlType);
    }

    // Whether value can be stored in a property of type cls as is (a primitive property takes its wrapper; a primitive
    // array is matched exactly, unlike ClassUtil.wrap, which maps byte[] to Byte[]).
    private static boolean isInstanceOf(final Class<?> cls, final Object value) {
        return (cls.isPrimitive() ? ClassUtil.wrap(cls) : cls).isInstance(value);
    }

    // Whether PropInfo.setPropValue would store value without converting it although it is not of the property's resolved
    // type: the property's field or setter is declared with a type the value already is (an erased type variable).
    private static boolean isStoredAsIs(final PropInfo propInfo, final Object value) {
        return (propInfo.field != null && propInfo.field.getType().isInstance(value))
                || (propInfo.setMethod != null && propInfo.setMethod.getParameterTypes()[0].isInstance(value));
    }

    // The value wrappers of abacus-common and the JDK that hold one value of a declared content type.
    private static boolean isValueWrapperClass(final Class<?> cls) {
        return cls == Optional.class || cls == Nullable.class || cls == Holder.class || cls == java.util.Optional.class;
    }

    // WHY a value wrapper is read by its content type: every typed read below (decodeTypedValue, the element decoding of
    // convertRepeatedValue, readStructValue) decides by the target class, and the class of an Optional<T>, Nullable<T>,
    // Holder<T> or java.util.Optional<T> target is the wrapper, which none of them decodes for. The undecoded cell was then
    // converted to T by the wrapper's codec: a RANGE cell's debug text for a String content, a BYTES cell's base64 text
    // failing as a number (or giving an empty ByteBuffer), a TIMESTAMP cell's epoch seconds failing to parse, and the cell text
    // kept as the content of an Optional<com.google.cloud.Timestamp> or Optional<com.google.cloud.Date>. Such a target is
    // read as a target of type T would be in the same position, and the result is wrapped (wrapValue).
    /**
     * Returns the content type of a value-wrapper type: {@code T} for {@code Optional<T>}, {@code Nullable<T>}, {@code Holder<T>} and
     * {@code java.util.Optional<T>}, and for a wrapper of such a wrapper ({@code Optional<Optional<T>>}); {@code Object} for a raw
     * wrapper. Returns {@code null} if {@code type} is not a value-wrapper type.
     */
    private static Type<?> wrappedValueTypeOf(final Type<?> type) {
        if (!isValueWrapperClass(type.javaType())) {
            return null;
        }

        Type<?> valueType = type;

        do {
            valueType = valueType.elementType();
        } while (valueType != null && isValueWrapperClass(valueType.javaType()));

        return valueType == null ? N.typeOf(Object.class) : valueType;
    }

    /**
     * Wraps {@code value}, which was read for the content type of the value-wrapper type {@code wrapperType} (see
     * wrappedValueTypeOf), in that wrapper, and in every wrapper it nests ({@code Optional<Nullable<T>>}). A {@code null} value
     * is returned as {@code null}, for which the caller gives what it gives for a {@code NULL} cell.
     */
    private static Object wrapValue(final Type<?> wrapperType, final Object value) {
        if (value == null) {
            return null;
        }

        final Type<?> contentType = wrapperType.elementType();

        return wrapIn(wrapperType.javaType(), contentType != null && isValueWrapperClass(contentType.javaType()) ? wrapValue(contentType, value) : value);
    }

    // The innermost value-wrapper type of the value-wrapper type wrapperType: Optional<Object> for Optional<Optional<Object>>,
    // wrapperType itself when its content is not a value wrapper.
    private static Type<?> innermostWrapperTypeOf(final Type<?> wrapperType) {
        Type<?> type = wrapperType;

        while (type.elementType() != null && isValueWrapperClass(type.elementType().javaType())) {
            type = type.elementType();
        }

        return type;
    }

    /**
     * Wraps {@code value}, which was read for the innermost value-wrapper type of {@code wrapperType} (see
     * innermostWrapperTypeOf) and so already is such a wrapper, in each wrapper around that one: {@code Optional(value)} for an
     * {@code Optional<Optional<Object>>}. A {@code null} value is returned as {@code null}, as by wrapValue.
     */
    private static Object wrapAroundInnermost(final Type<?> wrapperType, final Object value) {
        final Type<?> contentType = wrapperType.elementType();

        if (value == null || contentType == null || !isValueWrapperClass(contentType.javaType())) {
            return value;
        }

        return wrapIn(wrapperType.javaType(), wrapAroundInnermost(contentType, value));
    }

    // A new instance of the value-wrapper class wrapperClass holding the non-null content.
    private static Object wrapIn(final Class<?> wrapperClass, final Object content) {
        return wrapperClass == Optional.class ? Optional.of(content)
                : wrapperClass == Nullable.class ? Nullable.of(content) : wrapperClass == Holder.class ? Holder.of(content) : java.util.Optional.of(content);
    }

    // The BigQuery client decodes a REPEATED cell into a FieldValueList (FieldValue.fromPb: REPEATED ->
    // FieldValueList.fromPb(list, null)), the same class a RECORD cell holds, so `value instanceof FieldValueList` alone took
    // every real REPEATED value for a STRUCT (and then failed on its missing schema). The cell's attribute tells them apart;
    // a plain List value (e.g. FieldValue.of(REPEATED, list)) is REPEATED as well.
    private static boolean isRecordCell(final FieldValue fieldValue) {
        return fieldValue.getValue() instanceof FieldValueList && fieldValue.getAttribute() != FieldValue.Attribute.REPEATED;
    }

    private static boolean isRepeatedCell(final FieldValue fieldValue) {
        final Object value = fieldValue.getValue();

        return value instanceof List && (!(value instanceof FieldValueList) || fieldValue.getAttribute() == FieldValue.Attribute.REPEATED);
    }

    // The schema of a STRUCT cell is the sub-schema of its enclosing field. A STRUCT inside a REPEATED value (and every
    // STRUCT nested in it) carries no schema of its own, so the schema is threaded down from the enclosing Field rather than
    // read off the record; null (read it off the record) only where no Field is in hand.
    private static FieldList subFieldsOf(final Field field) {
        return field == null ? null : field.getSubFields();
    }

    // Object elements keep structured values as is. String elements still need conversion: a nested STRUCT or REPEATED
    // value must become JSON text, not remain a Map/List inside a string-typed container. STRUCT map keys already are Strings.
    private static boolean isTypedContainer(final Type<?> type) {
        if (!(type.isMap() || type.isCollection())) {
            return false;
        }

        final List<Type<?>> parameterTypes = type.parameterTypes();

        for (int i = 0; i < parameterTypes.size(); i++) {
            final Class<?> parameterClass = parameterTypes.get(i).javaType();

            if (parameterClass != Object.class && !(type.isMap() && i == 0 && parameterClass == String.class)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Unwraps a REPEATED column's value (a schema-less FieldValueList, or any List, of FieldValue wrappers) into a List of
     * plain values, converting nested RECORD elements via the field's sub-fields. This is the entity/array/Dataset
     * sibling of the map path's toMapValue.
     *
     * @throws RuntimeException if a nested record has no readable schema or its schema does not describe every field value
     */
    private static Object unwrapRepeatedValue(final Field field, final List<?> values) throws RuntimeException {
        return unwrapRepeatedValue(field, values, false);
    }

    /**
     * Unwraps a REPEATED column's value like {@link #unwrapRepeatedValue(Field, List)}, with each RECORD element as the List
     * of its field values instead of a Map when {@code recordsAsValueLists} is {@code true}.
     *
     * @throws RuntimeException if a nested record has no readable schema or its schema does not describe every field value
     */
    private static Object unwrapRepeatedValue(final Field field, final List<?> values, final boolean recordsAsValueLists) throws RuntimeException {
        final List<Object> list = new ArrayList<>(values.size());
        final FieldList subFields = subFieldsOf(field);

        for (final Object element : values) {
            if (element instanceof final FieldValue repeatedFieldValue) {
                final Object repeatedValue = repeatedFieldValue.getValue();

                if (isRecordCell(repeatedFieldValue)) {
                    list.add(recordsAsValueLists ? readRow(subFields, (FieldValueList) repeatedValue, List.class)
                            : subFields == null ? readRow((FieldValueList) repeatedValue, Object[].class)
                                    : toMap(subFields, (FieldValueList) repeatedValue, IntFunctions.ofMap()));
                } else {
                    list.add(repeatedValue);
                }
            } else {
                list.add(element);
            }
        }

        return list;
    }

    /**
     * Converts a repeated field using the bean property's element type. Binary, timestamp and time elements use
     * BigQuery's typed accessors before constructing the container, preserving readable buffers and timestamp precision;
     * {@code STRUCT} elements of a bean element type (a parameterized one, such as {@code GenericValue<Long>}, with its type
     * arguments) are mapped like a {@code STRUCT} property.
     * Other parameterized values use the property's JSON codec so their elements are converted as well. An
     * {@link ArrayBlockingQueue} property, raw or parameterized, is sized for all elements (at least one). An element the
     * property's collection rejects (a {@code null} one in an {@code ArrayBlockingQueue}, {@code ArrayDeque} or {@code TreeSet},
     * or one a {@code TreeSet} cannot compare) fails with {@link IllegalArgumentException} naming the field, with the
     * collection's exception as the cause; this covers every collection built for decoded elements, and every collection built
     * by the codec (or for an {@code ArrayBlockingQueue}) for codec-converted ones (see valueOfJson); a raw collection type
     * counts as parameterized, with {@code Object} elements.
     *
     * @param field the schema field describing the repeated elements
     * @param values the repeated values, normally wrapped in {@link FieldValue}
     * @param targetType the bean property's complete Java type
     * @return the decoded container, or unwrapped values converted using the property's normal type codec
     * @throws RuntimeException if a repeated element cannot be decoded or converted, a nested record's schema is invalid,
     *         or the requested container cannot be constructed or populated
     */
    private static Object convertRepeatedValue(final Field field, final List<?> values, final Type<?> targetType) throws RuntimeException {
        return convertRepeatedValue(field, values, targetType, null, -1);
    }

    /**
     * Converts a repeated field for a bean property of type {@code targetType} like
     * {@link #convertRepeatedValue(Field, List, Type, NestedPlans, int)}. A value-wrapper property whose content type is a
     * container that a {@code REPEATED} value is read into ({@code Optional<List<Instant>>}, {@code Holder<byte[][]>},
     * {@code Nullable<List<Address>>}, {@code Optional<List<List<Long>>>}) or a {@link FieldValueList} holds what a property
     * of the content type is given, converted to the content type.
     *
     * @param wrappedContainerType the content type of the property when it is a value wrapper of such a content (the plan's
     *        {@code wrappedContainerTypes} entry of the column, see isRepeatedContentType), else {@code null}
     * @throws RuntimeException if a repeated element cannot be decoded or converted, a nested record's schema is invalid,
     *         or the requested container cannot be constructed or populated
     */
    private static Object convertRepeatedProperty(final Field field, final List<?> values, final Type<?> targetType, final Type<?> wrappedContainerType,
            final NestedPlans nestedPlans, final int column) throws RuntimeException {
        // WHY: the wrapper type has no element class, so the whole value went to the wrapper's JSON codec, which converted the
        // raw element text (base64, epoch seconds, a RANGE literal) to the content's element type, and received a STRUCT element
        // as a JSON object where the content's element type is a collection or array (Optional<List<List<Long>>> failed with
        // ParsingException where a List<List<Long>> property reads the field values) and tried to construct a FieldValueList
        // for an Optional<FieldValueList> ("No default constructor found"). Such a content is read here as a property of the
        // content type is (a FieldValueList content takes the client's REPEATED value, as a FieldValueList property does), and
        // then converted to the content type, as toEntity and extractData convert a property's value: convertRepeatedValue
        // returns the unwrapped List for a content that is not parameterized (String[], Long[][]), which the wrapper must not
        // hold. Any other wrapper property keeps the codec's result (JSON text for an Optional<String> or Optional<Object>).
        if (wrappedContainerType != null) {
            final Object content = values instanceof FieldValueList && FieldValueList.class.isAssignableFrom(wrappedContainerType.javaType()) ? values
                    : convertRepeatedValue(field, values, wrappedContainerType, nestedPlans, column);

            return wrapValue(targetType,
                    content == null || isInstanceOf(wrappedContainerType.javaType(), content) ? content : N.convert(content, wrappedContainerType));
        }

        return convertRepeatedValue(field, values, targetType, nestedPlans, column);
    }

    // The class of the elements that convertRepeatedValue can decode one by one for a container type: the component type of
    // an object array, the element class of a parameterized collection; null for any other type.
    private static Class<?> repeatedElementClassOf(final Type<?> containerType) {
        return containerType.isObjectArray() ? containerType.javaType().getComponentType()
                : containerType.isCollection() && containerType.isParameterizedType() ? containerType.parameterTypes().get(0).javaType() : null;
    }

    // Whether a REPEATED value is read for the content type of a value-wrapper property by convertRepeatedProperty, as for a
    // property of that type: a container whose elements convertRepeatedValue reads (repeatedElementClassOf), whether it
    // decodes them one by one or hands them to the content type's codec, a FieldValueList, or an Iterable that is neither a
    // Collection nor a bean (read as a List, see convertRepeatedValue). Asked once per plan column
    // (BeanRowPlan.wrappedContainerTypes).
    private static boolean isRepeatedContentType(final Type<?> contentType) {
        return repeatedElementClassOf(contentType) != null || FieldValueList.class.isAssignableFrom(contentType.javaType())
                || isBareIterableClass(contentType.javaType());
    }

    /**
     * Converts a repeated field like {@link #convertRepeatedValue(Field, List, Type)}, for column {@code column} of the rows
     * whose nested plans are {@code nestedPlans}, where the plan of {@code STRUCT} bean elements is reused across the column's values.
     *
     * @param nestedPlans the nested plans of the enclosing row plan (or of extractData), whose column {@code column} has
     *        {@code field} and a property of {@code declaredType}, or {@code null} to build the element plan for this value only
     * @param column the column index of {@code field}; ignored when {@code nestedPlans} is {@code null}
     * @throws RuntimeException if a repeated element cannot be decoded or converted, a nested record's schema is invalid,
     *         or the requested container cannot be constructed or populated
     */
    @SuppressWarnings({ "unchecked" })
    private static Object convertRepeatedValue(final Field field, final List<?> values, final Type<?> declaredType, final NestedPlans nestedPlans,
            final int column) throws RuntimeException {
        // An Iterable type that is neither a Collection nor a bean, with an element type (Iterable<Long>, Iterable<Instant>), is
        // read exactly as a List of that element type, which it receives. WHY: such a type has no container to create; its own
        // codec returned the elements' JSON text, which no such property can hold ("Conversion returned java.lang.String for
        // java.lang.Iterable"), and a List codec alone left out the native element decoding of a List property (an
        // Iterable<com.google.cloud.Date> held the DATE text, an Iterable<Instant> failed on the epoch seconds).
        final Type<?> targetType = declaredType.isParameterizedType() && isBareIterableClass(declaredType.javaType()) ? listTypeOf(declaredType) : declaredType;
        final Class<?> elementClass = repeatedElementClassOf(targetType);
        // The elements of a value-wrapper element type (List<Optional<Instant>>, Holder<byte[]>[]) are decoded for the wrapper's
        // content type and then wrapped (see wrappedValueTypeOf): wrapperElementType is that element type and wrappedElementType
        // its content type, both null for any other element type (whose own type is resolved only where it is needed).
        final Type<?> wrapperElementType = elementClass != null && isValueWrapperClass(elementClass) ? elementTypeOf(targetType, elementClass) : null;
        final Type<?> wrappedElementType = wrapperElementType == null ? null : wrappedValueTypeOf(wrapperElementType);
        // The class each element is decoded for.
        final Class<?> decodedClass = wrappedElementType == null ? elementClass : wrappedElementType.javaType();

        if (elementClass != null && isDecodedElementClass(field, decodedClass, wrappedElementType, targetType)) {
            // The type each element is decoded for.
            final Type<?> elementType = wrappedElementType == null ? elementTypeOf(targetType, elementClass) : wrappedElementType;
            final Object[] array = targetType.isObjectArray() ? N.newArray(elementClass, values.size()) : null;
            final Collection<Object> collection = array == null ? newValueCollection(targetType.javaType(), values.size()) : null;

            // The column-to-property plan of the STRUCT elements (all mapped to the same bean type with the same sub-schema),
            // built on the first STRUCT element and reused. WHY: each element was mapped through readBean, which built a new
            // plan (a property lookup per sub-field) for every element of every REPEATED STRUCT value. With the enclosing nested
            // plans, it is also reused for the column's later values (the column's field and property type are fixed there), so a
            // REPEATED STRUCT column of a mapped result (also one nested in a STRUCT, or extractData's) builds it once per result.
            final FieldList elementFields = LegacySQLTypeName.RECORD.equals(field.getType()) ? field.getSubFields() : null; // field: non-null (isDecodedElementClass)
            BeanRowPlan elementPlan = nestedPlans == null || elementFields == null ? null : nestedPlans.elementPlan(column, elementFields);

            // Repeated values may use a sequential List; indexed reads would make decoding quadratic.
            int index = 0;
            for (final Object element : values) {
                Object decoded;

                if (elementFields != null && element instanceof final FieldValue fieldValue && isRecordCell(fieldValue)) {
                    // As readBean does, with the element sub-schema (an element carries none of its own).
                    final FieldValueList struct = (FieldValueList) fieldValue.getValue();

                    if (elementPlan == null) {
                        elementPlan = new BeanRowPlan(ParserUtil.getBeanInfo(elementType.reflectType()), elementFields);

                        if (nestedPlans != null) {
                            nestedPlans.setElementPlan(column, elementPlan);
                        }
                    }

                    checkFieldCount(elementFields, struct);
                    decoded = toEntity(elementPlan, struct);
                } else {
                    decoded = element instanceof FieldValue ? decodeRepeatedElement(field, (FieldValue) element, decodedClass, elementType) : element;
                }

                if (wrappedElementType != null) {
                    // A NULL element stays what the wrapper's JSON codec, which read such a container before, gives it: an
                    // empty Optional or Nullable, null for a Holder.
                    decoded = decoded == null ? (wrapperElementType.isOptionalOrNullable() ? wrapperElementType.defaultValue() : null)
                            : element instanceof FieldValue ? wrapValue(wrapperElementType, decoded) : N.convert(decoded, wrapperElementType);
                }

                if (array == null) {
                    // An element the property's collection rejects (null in an ArrayBlockingQueue, ArrayDeque or TreeSet,
                    // an uncomparable one in a TreeSet) names the field, as in valueOfJson and for rows (addRowValue).
                    addPropertyElement(collection, field.getName(), decoded); // field is non-null: isDecodedElementClass
                } else {
                    array[index++] = decoded;
                }
            }

            return array == null ? toRowClass(collection, targetType.javaType()) : array;
        }

        final Object typedMaps = readRepeatedMapsOfTypedCollections(field, values, targetType, elementClass, wrappedElementType);

        if (typedMaps != null) {
            return typedMaps;
        }

        // A STRUCT element of a Collection or array element type (List<List<Long>>, Long[][], List<Object[]>) is unwrapped as
        // the List of its field values, as a STRUCT cell read into a Collection property or an array is (readStructProperty,
        // readRow), and then typed by the codec. The Map that rows and other element types get was rejected by a typed
        // element codec ("{"a": "1", "b": "2"} is not a valid Long"), turned into its JSON text for List<List<String>>, and
        // stored as is in a List<List<Object>> / List<Object[]>, whose elements must be Lists / arrays.
        // Both tests below are made for decodedClass, the content class of a value-wrapper element type, by which the element
        // is read before it is wrapped. WHY: made for the wrapper class, a List<Optional<List<Long>>> element was given the
        // Map and failed in the codec ("A JSON object cannot be read as List<Long>"), and a List<Optional<Iterable<Object>>>
        // held an Optional of a HashMap, where the plain element types List<Long> and Iterable<Object> are read or rejected.
        final boolean recordsAsValueLists = decodedClass != null && (Collection.class.isAssignableFrom(decodedClass) || decodedClass.isArray());

        // A STRUCT element of an Iterable element type that is neither a Collection nor a bean (List<Iterable<Object>>) is
        // rejected as a STRUCT cell of that type is (checkStructTarget). WHY: it was unwrapped as a Map and stored as is, so a
        // List<Iterable<Object>> property held HashMaps and failed with ClassCastException only where an element was read.
        if (decodedClass != null && field != null && !recordsAsValueLists && LegacySQLTypeName.RECORD.equals(field.getType())) {
            for (final Object element : values) {
                if (element instanceof final FieldValue fieldValue && isRecordCell(fieldValue)) {
                    checkStructTarget(field, decodedClass);
                    break;
                }
            }
        }
        final Object unwrapped = unwrapRepeatedValue(field, values, recordsAsValueLists);
        return targetType.isParameterizedType() || targetType.javaType() == ArrayBlockingQueue.class
                ? valueOfJson(targetType, unwrapped, i -> field == null ? String.valueOf(i) : field.getName())
                : unwrapped;
    }

    /**
     * Reads the STRUCT elements of a REPEATED STRUCT field into a container (or object array) of maps of typed collections
     * ({@code List<Map<String, List<com.google.cloud.Date>>>}, {@code Map<String, List<Long>>[]}), each element as
     * {@link #readMapOfTypedCollections} reads a STRUCT cell of that map type; {@code null} for any other field, target type or
     * element, which the caller then reads as before.
     *
     * <p><b>WHY:</b> such an element is no bean, so it was unwrapped as the map of its fields' text and given to the JSON codec,
     * which left the DATE text in a {@code List<com.google.cloud.Date>} (a ClassCastException where an element was read), where
     * the same map read from a STRUCT cell holds Dates.</p>
     */
    private static Object readRepeatedMapsOfTypedCollections(final Field field, final List<?> values, final Type<?> targetType, final Class<?> elementClass,
            final Type<?> wrappedElementType) {
        if (field == null || elementClass == null || wrappedElementType != null || !Map.class.isAssignableFrom(elementClass) || values.isEmpty()
                || !LegacySQLTypeName.RECORD.equals(field.getType()) || field.getSubFields() == null) {
            return null;
        }

        final Type<?> elementType = elementTypeOf(targetType, elementClass);
        final Object[] array = targetType.isObjectArray() ? N.newArray(elementClass, values.size()) : null;
        final Collection<Object> collection = array == null ? newValueCollection(targetType.javaType(), values.size()) : null;
        int index = 0;

        for (final Object element : values) {
            if (!(element instanceof final FieldValue fieldValue) || !isRecordCell(fieldValue)) {
                return null;
            }

            final Object map = readMapOfTypedCollections(field.getSubFields(), (FieldValueList) fieldValue.getValue(), elementType);

            if (map == null) {
                return null;
            }

            if (array == null) {
                addPropertyElement(collection, field.getName(), map);
            } else {
                array[index++] = map;
            }
        }

        return array == null ? toRowClass(collection, targetType.javaType()) : array;
    }

    // The List type of the element type of a parameterized Iterable type (List<Long> for Iterable<Long>).
    private static Type<?> listTypeOf(final Type<?> iterableType) {
        return N.typeOf("java.util.List<" + iterableType.parameterTypes().get(0).name() + ">");
    }

    // WHY: the JSON codec of a collection type, and N.convert to one, create the container with a no-argument constructor,
    // which ArrayBlockingQueue lacks. A REPEATED (INT64, STRING, ...) or STRUCT value read into an ArrayBlockingQueue property
    // therefore failed with "No default constructor found", although rows of that class work (newValueCollection). Such a
    // queue is decoded as a List of the same element type, with the same codec, and copied into a queue that has room for
    // every element (at least one for an empty value). As for rows, a null element is rejected by the queue.
    // WHY: that rejection was the bare NullPointerException of queue.addAll (a STRUCT with a NULL field read into an
    // ArrayBlockingQueue property), while a row of that class names the rejected column (addRowValue). The queue is now filled
    // element by element and a rejected element fails with IllegalArgumentException naming its field (the STRUCT sub-field,
    // or the REPEATED field), with the queue's exception as the cause.
    // WHY: any other parameterized container the codec builds failed the same way, with the container's bare exception
    // (a STRUCT with a NULL field read into an ArrayDeque<Long>, TreeSet<Long>, ConcurrentLinkedQueue<Long> or
    // ConcurrentHashMap<String, Long> property; a REPEATED STRUCT read into a TreeSet<Map<String, Long>> or a raw TreeSet),
    // while a STRUCT read into a raw container class names the field (readRow: addRowValue, putRowValue). Such a failure is now
    // named as well (see nameRejectedElement).
    /**
     * Decodes plain cell values to {@code targetType} with its JSON codec.
     *
     * @param elementFieldName the name of the field the element at an index came from, used to name an element a
     *        collection target rejects (a map target names the entry's key, the STRUCT sub-field)
     * @throws IllegalArgumentException if the container of {@code targetType} rejects an element (a {@code null} one in an
     *         {@code ArrayBlockingQueue}, {@code ArrayDeque}, {@code TreeSet} or {@code ConcurrentLinkedQueue}, a {@code null} value in a
     *         {@code ConcurrentHashMap}, or one a {@code TreeSet} cannot compare), naming that element's field, with the
     *         container's exception as the cause (see addPropertyElement and nameRejectedElement). A rejection inside a nested
     *         container, or a codec failure with no element the container itself rejects, propagates the codec's exception as is
     *         (with the failed diagnosis, if any, suppressed)
     * @throws RuntimeException if a value cannot be converted to the target type, or the container cannot be constructed or populated
     */
    @SuppressWarnings("unchecked")
    private static Object valueOfJson(final Type<?> targetType, final Object plain, final IntFunction<String> elementFieldName)
            throws IllegalArgumentException, RuntimeException {
        if (targetType.javaType() != ArrayBlockingQueue.class) {
            final String json = N.toJson(plain);

            try {
                return targetType.valueOf(json);
            } catch (final NullPointerException | ClassCastException e) {
                throw nameRejectedElement(targetType, json, elementFieldName, e);
            }
        }

        final Collection<Object> elements = (Collection<Object>) (targetType.isParameterizedType()
                ? N.typeOf("java.util.List<" + targetType.parameterTypes().get(0).name() + ">").valueOf(N.toJson(plain))
                : plain);
        final ArrayBlockingQueue<Object> queue = new ArrayBlockingQueue<>(Math.max(1, elements.size()));
        int index = 0;

        for (final Object element : elements) {
            addPropertyElement(queue, elementFieldName.apply(index++), element);
        }

        return queue;
    }

    /**
     * Adds an element read from the field {@code fieldName} to the collection of a property.
     *
     * @throws IllegalArgumentException if {@code c} rejects the element (a {@code null} one in an {@code ArrayBlockingQueue},
     *         {@code ArrayDeque}, {@code ConcurrentLinkedQueue} or {@code TreeSet}, or one a {@code TreeSet} cannot compare, such as
     *         a bean that is not {@code Comparable}), with the collection's exception as the cause
     */
    private static void addPropertyElement(final Collection<Object> c, final String fieldName, final Object element) throws IllegalArgumentException {
        try {
            c.add(element);
        } catch (final NullPointerException | ClassCastException e) {
            // WHY: as in addRowValue (which catches the same two), a bare JDK exception from Collection.add does not say which
            // field the property's collection rejected (a REPEATED STRUCT read into a TreeSet<Bean> property failed with a bare
            // ClassCastException).
            throw new IllegalArgumentException(
                    "Field (" + fieldName + ", " + element + ") is not accepted by the property collection " + ClassUtil.getCanonicalClassName(c.getClass()),
                    e);
        }
    }

    /**
     * Names the element that made the JSON codec of the container type {@code targetType} fail with {@code e}: the elements of
     * {@code json} are decoded to their declared types into a {@code List} (or a {@code LinkedHashMap}), which accepts any
     * element, and added one by one to a new container of the property's class until one is rejected.
     *
     * @return an {@link IllegalArgumentException} naming the rejected element's field (a map entry's key), with {@code e} as the
     *         cause, in the form of addPropertyElement; or {@code e} itself if {@code targetType} is not a parameterized collection
     *         or map type or no element is rejected (the codec failed for another reason)
     */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static RuntimeException nameRejectedElement(final Type<?> targetType, final String json, final IntFunction<String> elementFieldName,
            final RuntimeException e) {
        if (!targetType.isParameterizedType() || !(targetType.isCollection() || targetType.isMap())) {
            return e;
        }

        final List<Type<?>> parameterTypes = targetType.parameterTypes();

        try {
            if (targetType.isMap()) {
                final Map<Object, Object> entries = (Map<Object, Object>) N
                        .typeOf("java.util.LinkedHashMap<" + parameterTypes.get(0).name() + ", " + parameterTypes.get(1).name() + ">")
                        .valueOf(json);
                final Map<Object, Object> map = IntFunctions.ofMap((Class<Map>) targetType.javaType()).apply(entries.size());

                for (final Map.Entry<Object, Object> entry : entries.entrySet()) {
                    try {
                        map.put(entry.getKey(), entry.getValue());
                    } catch (final NullPointerException | ClassCastException rejected) {
                        return new IllegalArgumentException("Field (" + entry.getKey() + ", " + entry.getValue() + ") is not accepted by the property map "
                                + ClassUtil.getCanonicalClassName(map.getClass()), e);
                    }
                }
            } else {
                final Collection<Object> elements = (Collection<Object>) N.typeOf("java.util.List<" + parameterTypes.get(0).name() + ">").valueOf(json);
                final Collection<Object> c = newValueCollection(targetType.javaType(), elements.size());
                int index = 0;

                for (final Object element : elements) {
                    try {
                        c.add(element);
                    } catch (final NullPointerException | ClassCastException rejected) {
                        return new IllegalArgumentException("Field (" + elementFieldName.apply(index) + ", " + element
                                + ") is not accepted by the property collection " + ClassUtil.getCanonicalClassName(c.getClass()), e);
                    }

                    index++;
                }
            }
        } catch (final RuntimeException diagnosisFailure) {
            e.addSuppressed(diagnosisFailure);
        }

        return e;
    }

    // Whether the elements of a REPEATED field must be decoded one by one for elementClass instead of going through the
    // JSON codec, which would hand the raw cell text (base64, epoch seconds, fractional TIME) to the element type (or,
    // for a com.google.cloud.Date element, which it cannot convert to, keep the DATE text as the element).
    // RECORD elements use the same bean test as readRow's STRUCT dispatch: Beans.isBeanClass alone also accepts value
    // types with bean accessors (GregorianCalendar, ByteBuffer), which toEntity would populate from same-named
    // sub-fields instead of failing. A generic element bean (e.g. G<Long>) is decoded too: it is mapped with its type
    // arguments (readBean), so its type-variable properties are converted (and TIMESTAMP/BYTES/TIME decoded) for them.
    // elementClass is the class the elements are decoded for: the content class of a value-wrapper element type (see
    // wrappedValueTypeOf), with wrappedElementType its content type, else the container's own element class, with a null
    // wrappedElementType (the element's full type is then resolved from the container, only for a RECORD field).
    private static boolean isDecodedElementClass(final Field field, final Class<?> elementClass, final Type<?> wrappedElementType,
            final Type<?> containerType) {
        if (field == null) { // single-value read of a result without a schema: nothing to decode by
            return false;
        }

        final LegacySQLTypeName fieldType = field.getType();

        if (LegacySQLTypeName.RECORD.equals(fieldType)) {
            return (wrappedElementType == null ? elementTypeOf(containerType, elementClass) : wrappedElementType).isBean();
        }

        return (LegacySQLTypeName.BYTES.equals(fieldType) && (elementClass == byte[].class || elementClass == ByteBuffer.class))
                || (LegacySQLTypeName.TIMESTAMP.equals(fieldType) && isDateTimeClass(elementClass))
                || (LegacySQLTypeName.TIME.equals(fieldType) && elementClass == java.sql.Time.class)
                || (LegacySQLTypeName.DATE.equals(fieldType) && elementClass == com.google.cloud.Date.class)
                || (LegacySQLTypeName.RANGE.equals(fieldType) && (elementClass == Range.class || CharSequence.class.isAssignableFrom(elementClass)));
    }

    // The full type of a container's elements, including type arguments (GenericValue<Long> for List<GenericValue<Long>> or
    // GenericValue<Long>[]).
    private static Type<?> elementTypeOf(final Type<?> containerType, final Class<?> elementClass) {
        final List<Type<?>> parameterTypes = containerType.parameterTypes();

        return parameterTypes.isEmpty() ? N.typeOf(elementClass) : parameterTypes.get(0);
    }

    // A REPEATED STRUCT element (a FieldValueList) of a bean element type is mapped like a STRUCT property, through
    // toEntity with the element schema and the element's full type (readBean), so its BYTES/TIMESTAMP/TIME fields are
    // decoded and its type-variable properties converted. The JSON codec used for other element types would pass their
    // raw text to the bean (a TIMESTAMP field's epoch seconds failed to parse).
    /**
     * Decodes one element of a REPEATED field for {@code elementClass}, a STRUCT element for its full type {@code elementType}.
     *
     * @throws RuntimeException if the element cannot be decoded, or a nested record cannot be mapped to {@code elementType}
     */
    private static Object decodeRepeatedElement(final Field field, final FieldValue element, final Class<?> elementClass, final Type<?> elementType)
            throws RuntimeException {
        if (isRecordCell(element)) {
            return readBean(field.getSubFields(), (FieldValueList) element.getValue(), elementType);
        }

        final Object decoded = decodeTypedValue(field, element, elementClass);
        // decodeTypedValue returns text for a text target (a RANGE element's literal is a String), which must still be converted to the
        // element class: a StringBuilder[] or List<StringBuilder> property cannot hold the String.
        return decoded == null || elementClass.isInstance(decoded) ? decoded : N.convert(decoded, elementType);
    }

    // BigQuery returns a BYTES cell as base64 text and a TIMESTAMP cell as epoch seconds ("1.7189E9") or
    // epoch microseconds, none of which N.convert/setPropValue can decode (base64 -> NumberFormatException,
    // epoch seconds -> parse failure, epoch micros -> misread as millis). Decode those through FieldValue's
    // typed accessors when the target is a binary or date/time type. A TIME cell is HH:MM:SS[.ffffff], whose
    // fractional part the java.sql.Time conversion rejects, so it is parsed here for a java.sql.Time target, and a
    // DATE cell (YYYY-MM-DD) is parsed for a com.google.cloud.Date target, which the standard conversion cannot create.
    // Apart from a RANGE cell read into a text target, and a RANGE literal String (as REPEATED elements carry it) parsed into a
    // Range for a Range target or normalized for a text target (whether or not the field declares its range element type), every
    // other value (including the raw String for String/Object targets) is returned unchanged for the caller's normal conversion path.
    /**
     * Decodes a BYTES, TIMESTAMP, TIME or DATE cell for a binary, date/time, {@code java.sql.Time} or {@code com.google.cloud.Date} target,
     * a RANGE cell (a {@code Range}, or the RANGE literal String that REPEATED elements carry) for a {@code CharSequence} target, and such
     * a RANGE literal String for a {@code Range} target; returns any other cell value unchanged. A RANGE literal String is parsed or
     * normalized whether or not {@code field} declares its range element type; without one, the parsed {@code Range} has no type.
     * <p>
     * {@code targetClass} is the class the value is read for. For a value-wrapper target with a declared content type (an
     * {@code Optional<Instant>} bean property, a {@code List<Holder<byte[]>>} element) the caller passes the class of that content
     * and wraps the decoded value (see decodePropertyValue, convertRepeatedValue and wrappedValueTypeOf). A wrapper class itself
     * (a raw {@code Optional}, {@code Nullable}, {@code Holder} or {@code java.util.Optional} row or value class, whose content is
     * {@code Object}) is not a class anything is decoded for, so its cell value is returned unchanged, as for {@code Object}.
     *
     * @param targetClass the class the value is read for, or {@code null} to decode nothing
     * @throws RuntimeException if a BYTES value is not valid Base64, a TIMESTAMP value cannot be parsed, or its timestamp cannot be converted to the
     *         requested date/time type, or a TIME, DATE or RANGE literal value cannot be parsed
     */
    private static Object decodeTypedValue(final Field field, final FieldValue fieldValue, final Class<?> targetClass) throws RuntimeException {
        final Object value = fieldValue.getValue();

        // The client decodes a RANGE cell into a Range (FieldValue.fromPb, Attribute.RANGE), not text. WHY: a String target
        // received its toString(), AutoValue's debug text "Range{startInner=2020-01-01, endInner=..., type=FieldElementType{...}}",
        // instead of the value. The RANGE literal BigQuery sent is rebuilt from the bounds Range.of split it into.
        if (value instanceof final Range range && targetClass != null && CharSequence.class.isAssignableFrom(targetClass)) {
            return rangeLiteral(range);
        }

        if (field == null || targetClass == null || !(value instanceof String)) {
            return value;
        }

        final LegacySQLTypeName fieldType = field.getType();

        if (LegacySQLTypeName.BYTES.equals(fieldType)) {
            if (targetClass == byte[].class) {
                return fieldValue.getBytesValue();
            } else if (targetClass == ByteBuffer.class) {
                return ByteBuffer.wrap(fieldValue.getBytesValue());
            }
        } else if (LegacySQLTypeName.TIMESTAMP.equals(fieldType) && isDateTimeClass(targetClass)) {
            final long micros = fieldValue.getTimestampValue();

            if (targetClass == com.google.cloud.Timestamp.class) {
                return com.google.cloud.Timestamp.ofTimeMicroseconds(micros);
            }

            final java.sql.Timestamp timestamp = new java.sql.Timestamp(Math.floorDiv(micros, 1000L));
            timestamp.setNanos((int) (Math.floorMod(micros, 1_000_000L) * 1000L));

            if (targetClass == java.sql.Timestamp.class) {
                return timestamp;
            } else if (targetClass == java.util.Date.class) {
                return new java.util.Date(timestamp.getTime());
            } else {
                return N.convert(timestamp, targetClass);
            }
        } else if (LegacySQLTypeName.TIME.equals(fieldType) && targetClass == java.sql.Time.class) {
            // Same local-time-on-1970-01-01 value the standard conversion gives for "HH:MM:SS", plus the milliseconds.
            final java.time.LocalTime localTime = java.time.LocalTime.parse((String) value);
            final java.sql.Time time = java.sql.Time.valueOf(localTime);
            time.setTime(time.getTime() + localTime.getNano() / 1_000_000);

            return time;
        } else if (LegacySQLTypeName.DATE.equals(fieldType) && targetClass == com.google.cloud.Date.class) {
            // com.google.cloud.Date is what a DATE parameter binds from (queryParameterMap), but abacus-common has no
            // conversion to it: N.convert failed with "Conversion returned java.lang.String", and a List<com.google.cloud.Date>
            // property silently kept the String texts. The DATE cell text ("YYYY-MM-DD") is the format parseDate reads.
            return com.google.cloud.Date.parseDate((String) value);
        } else if (LegacySQLTypeName.RANGE.equals(fieldType)) {
            // Inside REPEATED columns or REPEATED STRUCTs, FieldValueList.fromPb(list, null) has no schema and keeps RANGE
            // values as raw literal Strings rather than Range objects. Parse them into Range for Range targets, and normalize
            // NULL bounds to UNBOUNDED for CharSequence targets to match top-level RANGE cells. Parsed whether or not the field
            // declares its range element type: Range.of(text, null) splits the bounds just the same (the Range then has no
            // type). WHY: a schema without the element type left a List<Range>/Range[] target failing on the String and a
            // String target keeping the NULL bound, unlike the same field with the element type.
            if (targetClass == Range.class) {
                return Range.of((String) value, field.getRangeElementType());
            } else if (CharSequence.class.isAssignableFrom(targetClass)) {
                return rangeLiteral(Range.of((String) value, field.getRangeElementType()));
            }
        }

        return value;
    }

    // "[start, end)" as BigQuery writes a RANGE value; Range.of maps an UNBOUNDED (or NULL) bound to a null one.
    private static String rangeLiteral(final Range range) {
        final FieldValue start = range.getStart();
        final FieldValue end = range.getEnd();

        return "[" + (start.isNull() ? "UNBOUNDED" : start.getStringValue()) + ", " + (end.isNull() ? "UNBOUNDED" : end.getStringValue()) + ")";
    }

    /**
     * Decodes a cell for a bean property, then parses remaining scalar text with the property's configured reader. A cell that
     * is decoded for the content type of a value-wrapper property is returned in that wrapper; the wrapper's other cells (text
     * that needs no native decoding, {@code NULL}) are read as for any other property.
     *
     * @param wrappedType the content type of the property when it is a value wrapper (see wrappedValueTypeOf), else {@code null}
     * @throws RuntimeException if BigQuery decoding or the property's configured conversion fails
     */
    private static Object decodePropertyValue(final Field field, final FieldValue cell, final PropInfo propInfo, final Type<?> wrappedType)
            throws RuntimeException {
        final Object value = decodeTypedValue(field, cell, wrappedType == null ? propInfo.clazz : wrappedType.javaType());

        // decodeTypedValue returns the cell's own value where it decodes nothing, so another object is a value decoded for the
        // wrapper's content class (see wrappedValueTypeOf for WHY it is decoded for that class). It is wrapped as it is:
        // converting it to the wrapper type would hand the decoded value to the content type's codec again. A RANGE literal
        // decoded for a text content is a String, which a StringBuilder content still has to be converted from, as for a
        // repeated element (decodeRepeatedElement).
        // A cell value that is not text and already is of a declared (non-Object) content class, the client's Range of a RANGE
        // cell for an Optional<Range>, is wrapped as it is too. WHY: left to the conversion to the wrapper type, it is the
        // content only where abacus-common passes an instance of the content class through; earlier versions converted its
        // text, so the Optional<Range> held the Range's debug text. (Object content is not wrapped here: see the class Javadoc.)
        if (wrappedType != null) {
            final Class<?> contentClass = wrappedType.javaType();

            if (value != cell.getValue()) {
                return wrapValue(propInfo.jsonXmlType, contentClass.isInstance(value) ? value : N.convert(value, wrappedType));
            } else if (value != null && !(value instanceof String) && contentClass != Object.class && contentClass.isInstance(value)) {
                return wrapValue(propInfo.jsonXmlType, value);
            }
        }

        // General N.convert ignores date/number formats. Use the same reader as the JSON codec previously used for
        // repeated beans, after native BigQuery decoding. Text properties stay on their existing assignment path so
        // setPropValue can preserve isJsonRawValue handling; Object properties continue to keep raw text.
        return value instanceof String && !propInfo.jsonXmlType.isCharSequence() && !isInstanceOf(propInfo.clazz, value)
                ? propInfo.readPropValue((String) value)
                : value;
    }

    private static boolean isDateTimeClass(final Class<?> cls) {
        return java.util.Date.class.isAssignableFrom(cls) || java.util.Calendar.class.isAssignableFrom(cls)
                || java.time.temporal.Temporal.class.isAssignableFrom(cls) || cls == com.google.cloud.Timestamp.class;
    }

    /**
     * Converts a {@link FieldValueList} to an instance of {@code targetClass}, extracting the
     * schema from the row itself via {@link #getSchema(FieldValueList)} (reflection-based access
     * to {@code FieldValueList.schema}).
     * <p>
     * This is a convenience overload of {@link #toEntity(FieldList, FieldValueList, Class)} for
     * callers who don't have a separate {@link FieldList} handy. Note that the underlying
     * reflection-based schema extraction will fail if the BigQuery client library hides the
     * {@code schema} field; in long-running processes prefer the
     * {@link #toEntity(FieldList, FieldValueList, Class)} overload.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64),
     *                                 Field.of("name", StandardSQLTypeName.STRING));
     * FieldValueList row = FieldValueList.of(Arrays.asList(
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "789"),
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Bob")), fields);
     *
     * Customer c = BigQueryExecutor.toEntity(row, Customer.class);   // schema read reflectively from the row
     * c.getId();                                                     // returns 789
     * c.getName();                                                   // returns "Bob"
     *
     * // Edge: a non-bean target class is rejected
     * BigQueryExecutor.toEntity(row, String.class);                 // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the entity type
     * @param fieldValueList the row to convert; must not be {@code null}
     * @param targetClass the bean class to instantiate: a class with getter/setter properties, or an immutable bean such as a record
     * @return a new {@code targetClass} instance with properties populated from {@code fieldValueList}
     * @throws IllegalArgumentException if {@code fieldValueList} is {@code null}, if the schema cannot be retrieved from
     *         {@code fieldValueList}, if {@code targetClass} is null or not a recognised bean class, or if the container of a
     *         collection or map property rejects a decoded element (see {@link #toEntity(FieldList, FieldValueList, Class)})
     * @throws RuntimeException if a field value cannot be decoded or converted, or a target bean or container cannot be constructed or populated
     * @see #toEntity(FieldList, FieldValueList, Class)
     */
    public static <T> T toEntity(final FieldValueList fieldValueList, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(fieldValueList, cs.fieldValueList);

        return toEntity(getSchema(fieldValueList), fieldValueList, targetClass);
    }

    /**
     * Converts a BigQuery {@link FieldValueList} (a single result row) to a {@code Map}, using the
     * supplied {@link Schema} to provide the column names that become the map's keys.
     * <p>
     * Returns a {@link HashMap}. Nested {@link FieldValueList} values (BigQuery {@code STRUCT}s)
     * are recursively converted to nested {@link Map}s.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64),
     *                                 Field.of("name", StandardSQLTypeName.STRING));
     * Schema schema = Schema.of(fields);
     * FieldValueList row = FieldValueList.of(Arrays.asList(
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "123"),
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "John")), fields);
     *
     * Map<String, Object> map = BigQueryExecutor.toMap(schema, row);  // a HashMap
     * map.get("id");                                                  // returns "123"
     * map.get("name");                                                // returns "John"
     *
     * // Edge: a null schema is rejected
     * BigQueryExecutor.toMap((Schema) null, row);                    // throws IllegalArgumentException
     * }</pre>
     *
     * @param schema the schema describing {@code fieldValueList}; must not be {@code null}
     * @param fieldValueList the row to convert
     * @return a new {@code HashMap} with one entry per field in {@code schema}
     * @throws IllegalArgumentException if {@code schema} or {@code fieldValueList} is {@code null}, or if the schema and row widths differ
     * @see #toMap(FieldList, FieldValueList)
     */
    public static Map<String, Object> toMap(final Schema schema, final FieldValueList fieldValueList) throws IllegalArgumentException {
        N.checkArgNotNull(schema, cs.schema);

        return toMap(schema.getFields(), fieldValueList);
    }

    /**
     * Converts a BigQuery {@link FieldValueList} (a single result row) to a {@link HashMap} keyed
     * by the column names in the supplied {@link FieldList}.
     * <p>
     * Nested {@link FieldValueList} values (BigQuery {@code STRUCT}s) are recursively converted to
     * nested maps. This is equivalent to calling
     * {@code toMap(fields, fieldValueList, IntFunctions.ofMap())}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64),
     *                                 Field.of("name", StandardSQLTypeName.STRING));
     * FieldValueList row = FieldValueList.of(Arrays.asList(
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "456"),
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Jane")), fields);
     *
     * Map<String, Object> map = BigQueryExecutor.toMap(fields, row);  // a HashMap
     * map.get("id");                                                  // returns "456"
     * map.get("name");                                                // returns "Jane"
     *
     * // Edge: a null field list is rejected
     * BigQueryExecutor.toMap((FieldList) null, row);                 // throws IllegalArgumentException
     * }</pre>
     *
     * @param fields the BigQuery field list defining field structure and names
     * @param fieldValueList the row data from BigQuery containing the values
     * @return a HashMap containing column names as keys and corresponding values
     * @throws IllegalArgumentException if {@code fields} or {@code fieldValueList} is {@code null}, or if their sizes differ
     * @see #toMap(FieldList, FieldValueList, IntFunction)
     */
    public static Map<String, Object> toMap(final FieldList fields, final FieldValueList fieldValueList) throws IllegalArgumentException {
        return toMap(fields, fieldValueList, IntFunctions.ofMap());
    }

    /**
     * Converts a BigQuery {@link FieldValueList} to a {@code Map} of caller-chosen type, using the
     * supplied {@link FieldList} for the column names that become the map's keys.
     * <p>
     * {@code mapSupplier} is invoked with the expected entry count and must return a writable map of
     * the desired implementation type (e.g. {@link IntFunctions#ofMap()},
     * {@link IntFunctions#ofLinkedHashMap()}). Nested {@link FieldValueList} values are recursively
     * converted into nested maps, with each recursion also using {@code mapSupplier} (the inner
     * schemas are taken from the parent {@link Field}'s {@code getSubFields()}).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64),
     *                                 Field.of("name", StandardSQLTypeName.STRING));
     * FieldValueList row = FieldValueList.of(Arrays.asList(
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "9"),
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Z")), fields);
     *
     * Map<String, Object> map = BigQueryExecutor.toMap(fields, row, IntFunctions.ofLinkedHashMap());
     * boolean preservesOrder = map instanceof LinkedHashMap;         // true
     * map.get("id");                                                 // returns "9"
     *
     * // Edge: a null mapSupplier is rejected
     * BigQueryExecutor.toMap(fields, row, null);                     // throws IllegalArgumentException
     * }</pre>
     *
     * @param fields the field list describing {@code fieldValueList}; must not be {@code null}
     * @param fieldValueList the row to convert; must not be {@code null}
     * @param mapSupplier creates the outer {@link Map} instance given the expected size; must not be
     *                    {@code null}
     * @return the map produced by {@code mapSupplier}, populated with one entry per field
     * @throws IllegalArgumentException if any argument is {@code null}, if the number of fields differs from the number of row values, or
     *         if a map from {@code mapSupplier} rejects a field value (a {@code NULL} value in a {@code ConcurrentHashMap} or
     *         {@code Hashtable}, for example), with the map's exception as the cause
     * @throws RuntimeException if {@code mapSupplier} throws while creating a result map
     * @throws NullPointerException if {@code mapSupplier} returns {@code null} and a row value must be inserted into that map
     * @see IntFunctions#ofMap()
     * @see IntFunctions#ofLinkedHashMap()
     */
    public static Map<String, Object> toMap(final FieldList fields, final FieldValueList fieldValueList,
            final IntFunction<? extends Map<String, Object>> mapSupplier) throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(fields, cs.fields);
        N.checkArgNotNull(fieldValueList, cs.fieldValueList);
        checkFieldCount(fields, fieldValueList);
        N.checkArgNotNull(mapSupplier, cs.mapSupplier);

        final Map<String, Object> map = mapSupplier.apply(fieldValueList.size());

        for (int i = 0, size = fieldValueList.size(); i < size; i++) {
            putRowValue(map, fields.get(i).getName(), toMapValue(fields.get(i), fieldValueList.get(i), mapSupplier));
        }

        return map;
    }

    /**
     * Puts the value of the field {@code name} into the row (or {@code STRUCT}) map {@code map}.
     *
     * @throws IllegalArgumentException if {@code map} rejects the entry (a {@code NULL} value in a {@code ConcurrentHashMap} or
     *         {@code Hashtable}, for example), with the map's exception as the cause
     * @throws NullPointerException if {@code map} is {@code null}
     */
    private static void putRowValue(final Map<String, Object> map, final String name, final Object value)
            throws IllegalArgumentException, NullPointerException {
        try {
            map.put(name, value);
        } catch (final NullPointerException | ClassCastException e) {
            if (map == null) {
                throw e;
            }

            // WHY: a bare JDK exception from Map.put (a NULL cell read into a ConcurrentHashMap row gave an NPE without a
            // message) does not say which field the requested map type rejected; the Cassandra and DynamoDB executors name
            // the column the same way.
            throw new IllegalArgumentException(
                    "Field (" + name + ", " + value + ") is not accepted by the map " + ClassUtil.getCanonicalClassName(map.getClass()), e);
        }
    }

    /**
     * Adds the value of the field {@code name} to the row collection {@code c}.
     *
     * @throws IllegalArgumentException if {@code c} rejects the value (a {@code NULL} value in an {@code ArrayBlockingQueue},
     *         {@code ArrayDeque} or {@code TreeSet}, for example), with the collection's exception as the cause
     */
    private static void addRowValue(final Collection<Object> c, final String name, final Object value) throws IllegalArgumentException {
        try {
            c.add(value);
        } catch (final NullPointerException | ClassCastException e) {
            // WHY: as in putRowValue, a bare JDK exception from Collection.add does not say which field the row type rejected.
            throw new IllegalArgumentException(
                    "Field (" + name + ", " + value + ") is not accepted by the row collection " + ClassUtil.getCanonicalClassName(c.getClass()), e);
        }
    }

    /**
     * Verifies that an explicitly supplied schema has the same number of fields as the row. A
     * width mismatch would otherwise either omit trailing schema fields or fail later with an
     * unrelated index exception.
     * @throws IllegalArgumentException if the schema field count differs from the row value count
     */
    private static void checkFieldCount(final FieldList fields, final FieldValueList fieldValueList) throws IllegalArgumentException {
        N.checkArgument(fields.size() == fieldValueList.size(), "Schema field count ({}) does not match row value count ({})", fields.size(),
                fieldValueList.size());
    }

    /**
     * Unwraps a field value, recursively converting nested records to maps.
     *
     * @throws IllegalArgumentException if a nested record has no schema or its field count differs from the schema
     * @throws RuntimeException if the map supplier or a supplied map rejects a nested record or field value
     */
    private static Object toMapValue(final Field field, final FieldValue fieldValue, final IntFunction<? extends Map<String, Object>> mapSupplier)
            throws IllegalArgumentException, RuntimeException {
        final Object value = fieldValue.getValue();

        if (isRecordCell(fieldValue)) {
            // Use the sub-schema already in hand rather than reading it reflectively off the nested row.
            return toMap(field.getSubFields(), (FieldValueList) value, mapSupplier);
        }

        if (isRepeatedCell(fieldValue)) {
            final List<?> values = (List<?>) value;
            final List<Object> list = new ArrayList<>(values.size());
            final FieldList subFields = field.getSubFields();

            for (final Object element : values) {
                if (element instanceof final FieldValue repeatedFieldValue) {
                    final Object repeatedValue = repeatedFieldValue.getValue();
                    list.add(isRecordCell(repeatedFieldValue) ? toMap(subFields, (FieldValueList) repeatedValue, mapSupplier) : repeatedValue);
                } else {
                    list.add(element);
                }
            }

            return list;
        }

        return value;
    }

    /**
     * Converts a BigQuery {@link FieldValueList} (a single result row) to a {@link HashMap} keyed
     * by column names, extracting the schema from the row itself via
     * {@link #getSchema(FieldValueList)} (reflection-based access to {@code FieldValueList.schema}).
     * <p>
     * This is a convenience overload of {@link #toMap(FieldList, FieldValueList)} for callers who
     * don't have a separate {@link FieldList} handy. Note that the underlying reflection-based
     * schema extraction will fail if the BigQuery client library hides the {@code schema} field;
     * in long-running processes prefer the {@link #toMap(FieldList, FieldValueList)} overload.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64),
     *                                 Field.of("name", StandardSQLTypeName.STRING));
     * FieldValueList row = FieldValueList.of(Arrays.asList(
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "111"),
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Amy")), fields);
     *
     * Map<String, Object> map = BigQueryExecutor.toMap(row);  // schema read reflectively from the row
     * map.get("id");                                          // returns "111"
     * map.get("name");                                        // returns "Amy"
     * }</pre>
     *
     * @param fieldValueList the row data from BigQuery containing both schema and values
     * @return a HashMap containing column names as keys and corresponding values
     * @throws IllegalArgumentException if {@code fieldValueList} is {@code null}, or if the schema cannot be extracted from
     *         {@code fieldValueList}
     * @throws RuntimeException if reflective access to the row schema becomes inaccessible
     * @see #toMap(Schema, FieldValueList)
     * @see #toMap(FieldList, FieldValueList)
     */
    public static Map<String, Object> toMap(final FieldValueList fieldValueList) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(fieldValueList, cs.fieldValueList);

        return toMap(getSchema(fieldValueList), fieldValueList);
    }

    /**
     * Converts a BigQuery {@link FieldValueList} (a single result row) to a {@code Map} of
     * caller-chosen type, extracting the schema from the row itself via
     * {@link #getSchema(FieldValueList)} (reflection-based access to {@code FieldValueList.schema}).
     * <p>
     * Convenience overload of {@link #toMap(FieldList, FieldValueList, IntFunction)}; nested
     * {@link FieldValueList} values are recursively converted into maps of the same supplier type.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64),
     *                                 Field.of("name", StandardSQLTypeName.STRING));
     * FieldValueList row = FieldValueList.of(Arrays.asList(
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "222"),
     *         FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Sam")), fields);
     *
     * Map<String, Object> map = BigQueryExecutor.toMap(row, IntFunctions.ofLinkedHashMap());
     * boolean preservesOrder = map instanceof LinkedHashMap; // true
     * map.get("id");                                         // returns "222"
     * map.get("name");                                       // returns "Sam"
     * }</pre>
     *
     * @param fieldValueList the row data from BigQuery containing both schema and values
     * @param mapSupplier a function that creates Map instances given the expected size
     * @return a Map of the mapSupplier's type containing column names as keys and corresponding values
     * @throws IllegalArgumentException if {@code fieldValueList} or {@code mapSupplier} is {@code null}, if the schema cannot be extracted
     *         from {@code fieldValueList}, or if a map from {@code mapSupplier} rejects a field value (a {@code NULL} value in a
     *         {@code ConcurrentHashMap} or {@code Hashtable}, for example), with the map's exception as the cause
     * @throws RuntimeException if {@code mapSupplier} throws while creating a result map
     * @throws NullPointerException if {@code mapSupplier} returns {@code null} and a row value must be inserted into that map
     * @see #toMap(FieldList, FieldValueList, IntFunction)
     */
    public static Map<String, Object> toMap(final FieldValueList fieldValueList, final IntFunction<? extends Map<String, Object>> mapSupplier)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(fieldValueList, cs.fieldValueList);
        N.checkArgNotNull(mapSupplier, cs.mapSupplier);

        return toMap(getSchema(fieldValueList), fieldValueList, mapSupplier);
    }

    /**
     * Converts a row (or nested STRUCT value) to {@code rowClass}, reading its schema from the row itself. Also registered as the
     * {@code N.convert} converter for {@link FieldValueList}.
     *
     * @throws RuntimeException if a field value cannot be decoded or converted, or a target bean or container cannot be constructed or populated
     */
    private static <T> T readRow(final FieldValueList row, final Class<T> rowClass) throws RuntimeException {
        return readRow(null, row, rowClass);
    }

    /**
     * Converts a row (or nested STRUCT value) to {@code rowClass} using {@code schema}, or the schema attached to the row when
     * {@code schema} is {@code null}.
     *
     * @throws IllegalArgumentException if {@code schema} is null and the row has no schema attached, or the schema and row widths differ
     * @throws RuntimeException if a field value cannot be decoded or converted, or a target bean or container cannot be constructed or populated
     */
    @SuppressWarnings({ "rawtypes", "null" })
    private static <T> T readRow(final FieldList schema, final FieldValueList row, final Class<T> rowClass) throws IllegalArgumentException, RuntimeException {
        if (row == null) {
            return rowClass == null ? null : N.defaultValueOf(rowClass);
        }

        // A FieldValueList row class asks for the client's raw row, which is returned as is (see isRawRowClass).
        if (isRawRowClass(rowClass, row)) {
            return (T) row;
        }

        final Type<?> rowType = rowClass == null ? null : N.typeOf(rowClass);
        final FieldList fields = schema == null ? getSchema(row) : schema;

        if (schema != null) {
            checkFieldCount(fields, row);
        }

        final int fieldCount = fields.size();
        Object res = null;
        Object value = null;

        if (rowType == null || rowType.isObjectArray()) {
            final Class<?> componentType = rowClass == null ? Object.class : rowClass.getComponentType();
            final Object[] a = N.newArray(componentType, fieldCount);

            for (int i = 0; i < fieldCount; i++) {
                a[i] = toArrayElement(fields.get(i), row.get(i), componentType);
            }

            res = a;
        } else if (rowType.isCollection()) {
            res = readCollectionRow(fields, row, rowClass);
        } else if (rowType.isMap()) {
            res = toRowClass(toMap(fields, row, IntFunctions.ofMap((Class<Map>) rowClass)), rowClass);
        } else if (rowType.isBean()) {
            res = toEntity(fields, row, rowClass);
        } else if (fieldCount == 1) {
            final FieldValue cell = row.get(0);

            if (isRepeatedCell(cell)) {
                res = readRepeatedCell(fields.get(0), (List<?>) cell.getValue(), rowClass);
            } else if (isRecordCell(cell) && !keepsRawRecord(rowClass, cell.getValue())) {
                res = readRecordCell(fields.get(0), (FieldValueList) cell.getValue(), rowClass);
            } else {
                value = decodeTypedValue(fields.get(0), cell, rowClass);

                if (value == null || rowClass.isAssignableFrom(value.getClass())) {
                    res = value;
                } else {
                    res = N.convert(value, rowClass);
                }
            }
        } else {
            throw new IllegalArgumentException("Field count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + fieldCount + " columns");
        }

        return (T) res;
    }

    // N.newCollection and IntFunctions.ofMap return a mutable stand-in for a row class they cannot create as such (an
    // ArrayList for ImmutableList, a HashSet for ImmutableSet, a HashMap for ImmutableMap, a TreeMap for ImmutableSortedMap).
    // WHY: handing the stand-in back as the row put HashMaps into a List<ImmutableMap> (toList/list/stream), which failed with
    // ClassCastException only where the caller read a row, and made N.convert(row, ImmutableMap.class) reject its own result.
    // N.convert copies such a stand-in into the requested immutable type, keeping the cell values as they are; a stand-in that
    // it cannot turn into the row class (an EnumMap row class, whose keys must be enums, or an AbstractQueue) now fails with
    // IllegalArgumentException instead of being returned as a row of another class. No null check: the row is a container
    // just created by the factory.
    private static Object toRowClass(final Object row, final Class<?> rowClass) {
        if (rowClass == CopyOnWriteArrayList.class && row instanceof Collection<?> && !(row instanceof CopyOnWriteArrayList<?>)) {
            return new CopyOnWriteArrayList<>((Collection<?>) row);
        }

        return rowClass.isInstance(row) ? row : N.convert(row, rowClass);
    }

    @SuppressWarnings("rawtypes")
    private static Collection<Object> newValueCollection(final Class<?> collectionClass, final int size) {
        // ArrayBlockingQueue has no no-argument constructor. Copy-on-write lists must be populated
        // in a temporary buffer and finalized once, otherwise each cell copies the entire prefix.
        return collectionClass == CopyOnWriteArrayList.class ? new ArrayList<>(size)
                : collectionClass == ArrayBlockingQueue.class ? new ArrayBlockingQueue<>(Math.max(1, size))
                        : N.newCollection((Class<Collection>) collectionClass);
    }

    // Whether a STRUCT cell's raw FieldValueList is returned as-is for targetClass instead of being read with the column's
    // sub-schema. WHY: a FieldValueList IS a List<FieldValue>, so an instance check alone would hand Iterable targets
    // (Iterable itself, or List/Collection as a queryForSingleValue value class) the raw FieldValue wrappers rather than
    // the decoded values - those targets are read with the sub-schema instead (an Iterable target that is neither a Collection nor a bean is then rejected, see checkStructTarget). Targets that only an opaque holder can satisfy
    // (Object, Serializable) keep the record. A FieldValueList target is checked first because it is itself Iterable and
    // would otherwise be excluded too, although the raw record is exactly what it asks for (readRow cannot build one).
    private static boolean keepsRawRecord(final Class<?> targetClass, final Object value) {
        return FieldValueList.class.isAssignableFrom(targetClass) ? targetClass.isInstance(value)
                : targetClass.isInstance(value) && !Iterable.class.isAssignableFrom(targetClass);
    }

    // Whether a row (or STRUCT value) of row class rowClass is the row itself: a FieldValueList row class, as in
    // toList(result, FieldValueList.class), asks for the client's raw row, which stream(QueryJobConfiguration) also returns.
    // WHY: FieldValueList is a List, so it took the Collection row branch, where N.newCollection cannot create one (it has no
    // public constructor), and every row failed with IllegalArgumentException. The whole row is returned, also for a row of
    // one STRUCT column (whose get(0) holds the STRUCT), as for a List row class; queryForSingleValue(FieldValueList.class)
    // reads the first cell instead, so it returns the STRUCT itself.
    private static boolean isRawRowClass(final Class<?> rowClass, final FieldValueList row) {
        return rowClass != null && FieldValueList.class.isAssignableFrom(rowClass) && rowClass.isInstance(row);
    }

    private static Object readCollectionRow(final FieldList fields, final FieldValueList row, final Class<?> rowClass) {
        checkFieldCount(fields, row);
        final Collection<Object> values = newValueCollection(rowClass, fields.size());

        for (int i = 0; i < fields.size(); i++) {
            final FieldValue cell = row.get(i);
            final Object value;

            if (isRecordCell(cell)) {
                value = readRow(subFieldsOf(fields.get(i)), (FieldValueList) cell.getValue(), List.class);
            } else if (isRepeatedCell(cell)) {
                value = unwrapRepeatedValue(fields.get(i), (List<?>) cell.getValue());
            } else {
                value = cell.getValue();
            }

            addRowValue(values, fields.get(i).getName(), value);
        }

        return toRowClass(values, rowClass);
    }

    // Element of an array row. Object[] rows keep the raw cell values (nested STRUCT -> Object[], REPEATED -> List). A
    // typed array (e.g. Long[] or byte[][]) would reject the raw cell text with ArrayStoreException, so for any other
    // component type each cell is decoded (BYTES/TIMESTAMP) and converted to that type.
    /**
     * Converts one cell of an array row to the array's component type.
     *
     * @throws RuntimeException if the cell cannot be decoded or converted to {@code componentType}
     */
    private static Object toArrayElement(final Field field, final FieldValue fieldValue, final Class<?> componentType) throws RuntimeException {
        final Object value = fieldValue.getValue();

        if (isRecordCell(fieldValue)) {
            // WHY: a FieldValueList[] row (or element type) asks for the client's raw record, which the cell already is;
            // readRow cannot rebuild one (FieldValueList has no public constructor and is not a supported row type), so the
            // record is returned unchanged, as readRepeatedCell does for a REPEATED payload.
            if (FieldValueList.class.isAssignableFrom(componentType) && componentType.isInstance(value)) {
                return value;
            }

            final Class<?> nestedRowClass = componentType.isAssignableFrom(Object[].class) ? Object[].class : componentType;
            // An Iterable[] / Path[] row (or element type) is rejected as a STRUCT cell of that type is (see checkStructTarget).
            checkStructTarget(field, nestedRowClass);
            return readRow(subFieldsOf(field), (FieldValueList) value, nestedRowClass);
        } else if (isRepeatedCell(fieldValue)) {
            // A REPEATED BYTES/TIMESTAMP cell holds base64 / epoch-seconds text per element: decode the elements by schema
            // (as for bean properties) so an array component such as Instant[] or byte[][] doesn't get the raw text.
            // Other component types (including Object) receive the unwrapped List, as before.
            return readRepeatedCell(field, (List<?>) value, componentType);
        } else if (value == null || componentType == Object.class) {
            return value;
        }

        final Object decoded = decodeTypedValue(field, fieldValue, componentType);
        return componentType.isInstance(decoded) ? decoded : N.convert(decoded, componentType);
    }

    // A REPEATED cell read into one target class (an array-row element, a single-value query, a single-column row or a
    // one-field STRUCT read as a scalar): the elements are unwrapped and decoded as for a bean property of that type, then
    // converted when the result is not already an instance (e.g. the unwrapped List for a Set or String[] target). A
    // FieldValueList target receives the client's raw REPEATED payload.
    /**
     * Converts a REPEATED cell to {@code targetClass}.
     *
     * @throws RuntimeException if an element cannot be decoded, or the elements cannot be converted to {@code targetClass}
     */
    private static Object readRepeatedCell(final Field field, final List<?> values, final Class<?> targetClass) throws RuntimeException {
        // An explicitly requested FieldValueList gets the raw REPEATED payload (the client decodes it as one), as a
        // FieldValueList-typed bean property does; unwrapping it would try to rebuild a FieldValueList, which has no
        // default constructor.
        if (FieldValueList.class.isAssignableFrom(targetClass) && targetClass.isInstance(values)) {
            return values;
        }

        final Object converted = convertRepeatedValue(field, values, Type.of(targetClass));

        return targetClass.isInstance(converted) ? converted : N.convert(converted, targetClass);
    }

    // A STRUCT cell read into a target class it is not already an instance of. Does what N.convert's registered readRow
    // converter would (including a primitive target's default value for a NULL result), but with the sub-schema of the
    // enclosing field instead of the one attached to the record, which a STRUCT inside a REPEATED value doesn't have.
    /**
     * Converts a STRUCT cell to {@code targetClass}.
     *
     * @throws RuntimeException if the record cannot be read or converted to {@code targetClass}
     */
    private static Object readRecordCell(final Field field, final FieldValueList struct, final Class<?> targetClass) throws RuntimeException {
        checkStructTarget(field, targetClass);

        final Object converted = readRow(subFieldsOf(field), struct, targetClass);

        return converted == null && targetClass.isPrimitive() ? N.defaultValueOf(targetClass) : converted;
    }

    // A STRUCT cell read as the value of a row or value class (the scalar row mapper of toList, list and stream, and
    // queryForSingleValue/queryForSingleNonNull) like readRecordCell. A null result (a one-field STRUCT whose field is NULL) is
    // the class's default value, as a NULL cell is there: the empty value of a value-wrapper class (Optional, Nullable, Holder,
    // java.util.Optional) and of a primitive optional class (OptionalInt, java.util.OptionalLong, ...), the default of a
    // primitive, null for any other class. WHY: such a STRUCT was a null row for a wrapper or primitive-optional row class
    // (toList, list, stream), Nullable[null] from queryForSingleValue and a NullPointerException from queryForSingleNonNull,
    // where a NULL cell gives the empty value. Only the value read for the row or value class itself is defaulted: a STRUCT
    // nested in the read STRUCT, a STRUCT element of an array row and a STRUCT bean property are read as before, as are the
    // rows of N.convert's registered converter (whose NULL single-value row is null as well).
    /**
     * Converts a STRUCT cell to the row or value class {@code rowClass}.
     *
     * @throws RuntimeException if the record cannot be read or converted to {@code rowClass}
     */
    private static Object readRecordValue(final Field field, final FieldValueList struct, final Class<?> rowClass) throws RuntimeException {
        final Object value = readRecordCell(field, struct, rowClass);

        return value == null ? N.defaultValueOf(rowClass) : value;
    }

    // An Iterable type that is neither a Collection nor a bean (Iterable itself, an Iterable sub-interface, java.nio.file.Path)
    // cannot hold a STRUCT value: the raw record is not given to it (keepsRawRecord, readStructProperty: its elements are
    // FieldValue wrappers) and there is no container to create. WHY explicit: readRow mapped such a type as a single-value
    // row, so the read failed with a misleading message, "Field count must be 1 to map a row to the single-value type" for a
    // STRUCT of two or more fields, "Conversion returned java.lang.String for java.lang.Iterable" for a one-field STRUCT.
    // (An Iterable bean, such as a bean class implementing Iterable, is mapped as a bean, as before.)
    /**
     * Rejects a {@code STRUCT} target type that is an {@link Iterable} but neither a {@link Collection} nor a bean.
     *
     * @throws IllegalArgumentException if {@code targetClass} is such a type
     */
    private static void checkStructTarget(final Field field, final Class<?> targetClass) throws IllegalArgumentException {
        if (isBareIterableClass(targetClass)) {
            throw new IllegalArgumentException("A STRUCT value" + (field == null ? "" : " of field '" + field.getName() + "'")
                    + " cannot be read into the Iterable type " + ClassUtil.getCanonicalClassName(targetClass)
                    + "; use a Collection (e.g. List), Map, array, bean, Object or FieldValueList type instead");
        }
    }

    // An Iterable type that is neither a Collection nor a bean (Iterable itself, an Iterable sub-interface, java.nio.file.Path):
    // it can hold only an Iterable value, and there is no container to create for it.
    private static boolean isBareIterableClass(final Class<?> cls) {
        return Iterable.class.isAssignableFrom(cls) && !Collection.class.isAssignableFrom(cls) && !N.typeOf(cls).isBean();
    }

    // Whether type declares such an Iterable (isBareIterableClass) as itself, as the content of a value wrapper, or as the
    // element (a map's value) of a collection, map or array, at any depth: Iterable<Object>, Optional<Iterable<Object>>,
    // List<Iterable<Object>>, Optional<Iterable<Long>>[]. Asked once per plan column (BeanRowPlan.bareIterableTypes).
    private static boolean holdsBareIterable(final Type<?> type) {
        final Class<?> cls = type.javaType();

        if (isBareIterableClass(cls)) {
            return true;
        }

        final Type<?> heldType = heldTypeOf(type);

        return heldType != null && holdsBareIterable(heldType);
    }

    // The class of the Iterable that is neither a Collection nor a bean which the elements (a map's values) of the container
    // type are, or which they wrap (List<Iterable<Long>>, Map<String, Optional<Iterable<Long>>>); null for any other type.
    private static Class<?> bareIterableHeldClassOf(final Type<?> containerType) {
        Type<?> heldType = heldTypeOf(containerType);

        while (heldType != null && isValueWrapperClass(heldType.javaType())) {
            heldType = heldType.elementType();
        }

        return heldType != null && isBareIterableClass(heldType.javaType()) ? heldType.javaType() : null;
    }

    // The type of the values type holds: the content of a value wrapper, the component of an object array, the element of a
    // collection, the value of a map; null for any other type (or a raw one).
    private static Type<?> heldTypeOf(final Type<?> type) {
        if (isValueWrapperClass(type.javaType())) {
            return type.elementType();
        }

        if (!(type.isObjectArray() || type.isCollection() || type.isMap())) {
            return null;
        }

        final List<Type<?>> parameterTypes = type.parameterTypes();

        return parameterTypes.isEmpty() ? null : parameterTypes.get(parameterTypes.size() - 1);
    }

    // A value read for the property propInfo of a column whose property type declares such an Iterable (bareIterableType, the
    // plan's bareIterableTypes entry): converted to the property type as it is stored (toPropertyType: a REPEATED value read for
    // an array property is still the List of its elements), then checked (toBareIterables). Any other value as is.
    private static Object checkBareIterables(final Type<?> bareIterableType, final PropInfo propInfo, final Object value) throws IllegalArgumentException {
        return bareIterableType == null ? value : toBareIterables(bareIterableType, toPropertyType(propInfo, value));
    }

    // WHY: the JSON codec of a container type, and the conversion of a value wrapper, keep a scalar where the type declares such
    // an Iterable (they have no container to create for it): a STRUCT field, REPEATED element or scalar cell read into a
    // List<Iterable<Object>>, Optional<Iterable<Object>>, List<Optional<Iterable<Object>>> or Optional<Iterable<Object>>[]
    // property held its text (Optional("7") where an Iterable is declared), where a plain Iterable<Object> property, and an
    // Iterable<Object>[] element, reject it.
    /**
     * Converts every value that {@code value}, read for a property of type {@code type} (see holdsBareIterable), holds where
     * {@code type} declares an {@link Iterable} that is neither a {@code Collection} nor a bean, and that is not an
     * {@code Iterable}, to that type, as toEntity converts a property value of that type: such a conversion of a scalar fails.
     * An {@code Iterable} held there whose elements are not of the declared element type is read again for it (typedIterable).
     * Containers and arrays are changed in place (a container that rejects changes, such as an {@code ImmutableList}, is
     * replaced by a new one of its class), a value wrapper is replaced.
     *
     * @param type the property type, or {@code null} to return {@code value} as is
     * @throws IllegalArgumentException if such a value cannot be converted to the declared {@code Iterable} type
     */
    @SuppressWarnings("unchecked")
    private static Object toBareIterables(final Type<?> type, final Object value) throws IllegalArgumentException {
        if (type == null || value == null) {
            return value;
        }

        final Class<?> cls = type.javaType();

        if (isBareIterableClass(cls)) {
            return cls.isInstance(value) ? typedIterable(type, value) : N.convert(value, type);
        }

        final Type<?> heldType = heldTypeOf(type);

        if (heldType == null) {
            return value;
        }

        if (isValueWrapperClass(cls)) {
            final Object content = contentOf(value);
            final Object converted = toBareIterables(heldType, content);

            return converted == content ? value : wrapIn(cls, converted);
        }

        if (value instanceof final Object[] array) {
            for (int i = 0; i < array.length; i++) {
                array[i] = toBareIterables(heldType, array[i]);
            }
        } else if (value instanceof final Collection<?> c) {
            final List<Object> elements = new ArrayList<>(c.size());
            boolean changed = false;

            for (final Object element : c) {
                final Object converted = toBareIterables(heldType, element);
                elements.add(converted);
                changed |= converted != element;
            }

            if (changed) {
                try {
                    if (value instanceof final List<?> list) {
                        final ListIterator<Object> iter = ((List<Object>) list).listIterator();

                        for (final Object element : elements) {
                            iter.next();
                            iter.set(element);
                        }
                    } else {
                        c.clear();
                        ((Collection<Object>) c).addAll(elements);
                    }
                } catch (final UnsupportedOperationException e) {
                    // WHY: the property's own container class (an ImmutableList<Iterable<Long>> or ImmutableSet, created by
                    // toPropertyType) rejects any change, which failed the whole read; a new one of that class holds the
                    // converted elements instead (nothing was changed: an immutable container rejects the first change).
                    return N.convert(elements, cls);
                }
            }
        } else if (value instanceof final Map<?, ?> map) {
            final Map<Object, Object> entries = N.newLinkedHashMap(map.size());
            boolean changed = false;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object converted = toBareIterables(heldType, entry.getValue());
                entries.put(entry.getKey(), converted);
                changed |= converted != entry.getValue();
            }

            if (changed) {
                try {
                    ((Map<Object, Object>) map).putAll(entries);
                } catch (final UnsupportedOperationException e) {
                    // WHY: as for a collection above, an ImmutableMap<String, Iterable<Long>> property's map rejects the change
                    return N.convert(entries, cls);
                }
            }
        }

        return value;
    }

    // An Iterable value held where the Iterable type type (isBareIterableClass) with a declared element type is declared: as is
    // when every element is of that element class, else read again by the codec of a List of the element type (the cell is no
    // longer at hand, so from the elements' text, without native decoding), and every element that is still not of the element
    // class is converted to the element type, which fails where it cannot be built (IllegalArgumentException "Conversion
    // returned java.lang.String for ..."). WHY: the JSON codec of a container gave such an element the List of a REPEATED
    // field's elements as text, an Iterable<Long> holding the Strings "1" and "2" in a Map<String, Iterable<Long>> or
    // List<Iterable<Long>> read from a STRUCT; and the List codec keeps the text of an element class it cannot build from text
    // (com.google.cloud.Date, java.nio.file.Path), which no element of such an Iterable may hold. Only the elements' own class
    // is checked: the elements of an element (the Longs of an Iterable<List<Long>>) are as the codec gives them.
    @SuppressWarnings("unchecked")
    private static Object typedIterable(final Type<?> type, final Object value) {
        final List<Type<?>> parameterTypes = type.parameterTypes();
        final Class<?> elementClass = parameterTypes.isEmpty() ? Object.class : parameterTypes.get(0).javaType();

        if (elementClass == Object.class || isOfElementClass((Iterable<?>) value, elementClass)) {
            return value;
        }

        final Type<?> elementType = parameterTypes.get(0);
        final List<Object> elements = new ArrayList<>((Collection<Object>) listTypeOf(type).valueOf(N.toJson(value)));

        for (final ListIterator<Object> iter = elements.listIterator(); iter.hasNext();) {
            final Object element = iter.next();

            if (element != null && !isInstanceOf(elementClass, element)) {
                iter.set(N.convert(element, elementType));
            }
        }

        return elements;
    }

    // Whether every non-null element of iterable is of elementClass.
    private static boolean isOfElementClass(final Iterable<?> iterable, final Class<?> elementClass) {
        for (final Object element : iterable) {
            if (element != null && !isInstanceOf(elementClass, element)) {
                return false;
            }
        }

        return true;
    }

    // The content of a value wrapper (null for an empty one, or for a value that is no value wrapper).
    private static Object contentOf(final Object wrapper) {
        return wrapper instanceof final Optional<?> optional ? optional.orElseNull()
                : wrapper instanceof final Nullable<?> nullable ? nullable.orElseNull()
                        : wrapper instanceof final Holder<?> holder ? holder.value()
                                : wrapper instanceof final java.util.Optional<?> jdkOptional ? jdkOptional.orElse(null) : null;
    }

    private static <T> Function<? super FieldValueList, ? extends T> createRowMapper(final Class<T> rowClass, final FieldList fields) {
        final Type<?> rowType = rowClass == null ? null : Type.of(rowClass);
        Function<? super FieldValueList, ? extends T> mapper = null;

        if (rowClass != null && FieldValueList.class.isAssignableFrom(rowClass)) {
            // The client's raw row, returned as is (see isRawRowClass); checked before the Collection branch, which cannot
            // create a FieldValueList. Like stream(QueryJobConfiguration), nothing is decoded, so no schema is needed.
            // (FieldValueList has only a private constructor, so rowClass is FieldValueList itself and every row is one.)
            mapper = row -> (T) row;
        } else if (rowType == null || rowType.isObjectArray()) {
            final Class<?> componentType = rowClass == null ? Object.class : rowClass.getComponentType();

            mapper = new Function<>() {
                private FieldList rowFields = fields;
                private int fieldCount = fields == null ? 0 : fields.size();

                /**
                 * Converts one query row to the requested result type.
                 *
                 * @param row the query row to convert
                 * @return the converted row
                 * @throws RuntimeException if the row schema cannot be read or a column value cannot be converted to the target array component
                 *         type
                 */
                @Override
                public T apply(final FieldValueList row) throws RuntimeException {
                    if (rowFields == null) {
                        rowFields = getSchema(row);
                        fieldCount = rowFields.size();
                    }

                    checkFieldCount(rowFields, row);
                    final Object[] a = N.newArray(componentType, fieldCount);

                    for (int i = 0; i < fieldCount; i++) {
                        a[i] = toArrayElement(rowFields.get(i), row.get(i), componentType);
                    }

                    return (T) a;
                }
            };

        } else if (rowType.isCollection()) {
            mapper = new Function<>() {
                private FieldList rowFields = fields;

                /**
                 * Converts one query row to the requested result type.
                 *
                 * @param row the query row to convert
                 * @return the converted row
                 * @throws RuntimeException if the row schema cannot be read, the collection type cannot be instantiated, or a nested value
                 *         cannot be converted
                 */
                @Override
                public T apply(final FieldValueList row) throws RuntimeException {
                    if (rowFields == null) {
                        rowFields = getSchema(row);
                    }

                    return (T) readCollectionRow(rowFields, row, rowClass);
                }
            };
        } else if (Map.class.isAssignableFrom(rowClass)) {
            mapper = new Function<>() {
                private FieldList rowFields = fields;
                // The map factory, looked up on the first row and then reused, instead of once per row. It is not resolved
                // when the mapper is built: IntFunctions.ofMap rejects a row class it cannot create (an abstract Map subclass,
                // one without a usable constructor) with IllegalArgumentException, and stream() documents row-conversion
                // failures as raised during traversal, so stream(AbstractMap subclass, ...) must not throw before traversal
                // (an empty result streams no rows at all). A failed lookup leaves this null, so each later row fails the same way.
                private IntFunction<? extends Map<String, Object>> mapSupplier;

                /**
                 * Converts one query row to the requested result type.
                 *
                 * @param row the query row to convert
                 * @return the converted row
                 * @throws RuntimeException if the row schema cannot be read, the target map cannot be instantiated, or an attribute cannot be
                 *         converted
                 */
                @SuppressWarnings("rawtypes")
                @Override
                public T apply(final FieldValueList row) throws RuntimeException {
                    if (rowFields == null) {
                        rowFields = getSchema(row);
                    }

                    if (mapSupplier == null) {
                        mapSupplier = IntFunctions.ofMap((Class<Map>) rowClass);
                    }

                    return (T) toRowClass(toMap(rowFields, row, mapSupplier), rowClass);
                }
            };
        } else if (rowType.isBean()) {
            // Scalar types such as Calendar and ByteBuffer also expose bean accessors; keep them on the scalar decoding path.
            mapper = new Function<>() {
                // The column-to-property plan, built on the first row and then reused for every row of the result. It is not
                // built (nor the BeanInfo resolved) when the mapper is built, as the Map branch's map factory: the bean's
                // metadata can be invalid (ParserUtil.getBeanInfo rejects, e.g., @JsonXmlField(dateFormat = "long") on a
                // LocalDate property with UnsupportedOperationException), which is a row-conversion failure that stream()
                // documents as raised during traversal, so an empty result streams no rows and does not fail at all. A failed
                // build leaves this null, so each later row fails the same way. (A plain field: the plan's column-to-property
                // mapping fields are final, so a race at most builds an equal plan twice; its nested-plan cache is filled
                // lazily and benignly racy, a lost write only rebuilding an equal nested plan.)
                private BeanRowPlan plan;

                /**
                 * Converts one query row to the requested result type.
                 *
                 * @param row the query row to convert
                 * @return the converted row
                 * @throws RuntimeException if the row schema cannot be read, its width differs from the schema, or a column cannot be assigned
                 *         to its bean property
                 */
                @Override
                public T apply(final FieldValueList row) throws RuntimeException {
                    if (plan == null) {
                        plan = new BeanRowPlan(ParserUtil.getBeanInfo(rowClass), fields == null ? getSchema(row) : fields);
                    }

                    checkFieldCount(plan.fields, row);
                    return toEntity(plan, row);
                }
            };
        } else {
            mapper = new Function<>() {
                private FieldList rowFields = fields;

                /**
                 * Converts one query row to the requested result type.
                 *
                 * @param row the query row to convert
                 * @return the converted row
                 * @throws RuntimeException if the row does not contain exactly one column or its value cannot be converted to the requested
                 *         scalar type
                 */
                @SuppressWarnings("null")
                @Override
                public T apply(final FieldValueList row) throws RuntimeException {
                    FieldList currentFields = rowFields;

                    // Without a table schema, the schema attached to the row (if the client attached one) supplies the column
                    // type, so a BYTES or TIMESTAMP value is still decoded by decodeTypedValue instead of being converted from its
                    // base64 / epoch-seconds text. A row without one is read schema-less (raw text, no column-type decoding)
                    // rather than failed, as before.
                    if (currentFields == null) {
                        currentFields = tryGetSchema(row);
                        if (currentFields != null) {
                            rowFields = currentFields;
                        }
                    }

                    // Checked on every row, not only the first: a row narrower or wider than the schema would otherwise be
                    // decoded with another column's field type, as the bean and map mappers already check per row.
                    if (currentFields != null) {
                        checkFieldCount(currentFields, row);
                    }

                    final int rowSize = row.size();

                    if (rowSize != 1) {
                        throw new IllegalArgumentException("Field count must be 1 to map a row to the single-value type: "
                                + ClassUtil.getCanonicalClassName(rowClass) + ", but the row has " + rowSize + " columns");
                    }

                    final Field field = currentFields == null ? null : currentFields.get(0);
                    final FieldValue cell = row.get(0);

                    if (isRepeatedCell(cell)) {
                        return (T) readRepeatedCell(field, (List<?>) cell.getValue(), rowClass);
                    } else if (isRecordCell(cell) && !keepsRawRecord(rowClass, cell.getValue())) {
                        return (T) readRecordValue(field, (FieldValueList) cell.getValue(), rowClass);
                    }

                    final Object value = decodeTypedValue(field, cell, rowClass);

                    // Each value is tested on its own rather than by an assignability result cached from the first row, which is
                    // the simpler rule: a value is returned as is when it already is of the row class, and converted otherwise.
                    // A NULL cell is converted too, to the row class's default value, as the single-value reads convert it
                    // (readSingleValue) and as readRecordValue gives it for a one-field STRUCT whose field is NULL: null for an
                    // ordinary reference type, the default of a primitive, and the empty value of a value-wrapper row class and
                    // of a primitive optional class (abacus-common's OptionalInt, OptionalLong, ..., and
                    // java.util.OptionalInt/OptionalLong/OptionalDouble).
                    if (value != null && rowClass.isInstance(value)) {
                        return (T) value;
                    }

                    return N.convert(value, rowClass);
                }
            };
        }

        return mapper;
    }

    /**
     * Materialises every row of a BigQuery {@link TableResult} into a {@link List}.
     * <p>
     * The row mapper used internally is chosen by {@code targetClass}:
     * <ul>
     *   <li>An entity bean class &rarr; each row is mapped via
     *       {@link #toEntity(FieldList, FieldValueList, Class)}.</li>
     *   <li>{@link Map} or a {@link Map} subclass &rarr; each row becomes a map of column-to-value. A map that rejects a
     *       value, such as a {@code ConcurrentHashMap} or {@code Hashtable} for a {@code NULL} cell, fails the row with
     *       {@link IllegalArgumentException} naming the column.</li>
     *   <li>An object-array class (e.g. {@code Object[].class}) or {@code null} &rarr; each row is
     *       returned as an object array sized to the row width. {@code Object[]} rows keep the raw cell values; a typed
     *       array class (e.g. {@code Long[].class}) converts each cell to its component type.</li>
     *   <li>{@link FieldValueList} &rarr; each row is returned as the client returned it, without decoding (for a row of one
     *       {@code STRUCT} column, the row itself, not the {@code STRUCT}).</li>
     *   <li>A {@link Collection} subclass &rarr; each row becomes a collection of values in column
     *       order, subject to that collection's ordering, duplicate and null rules; a value it rejects, such as a {@code NULL}
     *       cell for an {@link ArrayBlockingQueue}, {@code ArrayDeque} or {@code TreeSet}, fails the row with
     *       {@link IllegalArgumentException} naming the column. An {@link ArrayBlockingQueue}
     *       has capacity for the row (at least one for an empty row); a {@link CopyOnWriteArrayList} is populated in bulk.</li>
     *   <li>Any other class, including primitive arrays (e.g. {@code byte[].class}) and recognized scalar types such as
     *       {@link java.util.Calendar} and {@link ByteBuffer}, &rarr; the result is treated as a single-column scalar;
     *       the first column's value is converted to {@code targetClass}. Rows with more than one column raise
     *       {@link IllegalArgumentException} during iteration.</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // tableResult holds two rows: (1,"Name1") and (2,"Name2")
     * List<Customer> customers = BigQueryExecutor.toList(tableResult, Customer.class);
     * customers.size();                                  // returns 2
     * customers.get(0).getId();                          // returns 1
     *
     * // Map rows: each row becomes a column-to-value map
     * List<LinkedHashMap<String, Object>> maps = BigQueryExecutor.toList(tableResult, com.landawn.abacus.util.Clazz.PROPS_MAP);
     *
     * // Edge: an empty result (getTotalRows() == 0) yields an empty list
     * BigQueryExecutor.toList(emptyResult, Customer.class).isEmpty();        // returns true
     *
     * // Edge: a DML TableResult yields an empty list. Its getTotalRows() may be the affected-row count
     * // (the client reports it there when the result carries a schema), which is not taken as a row count
     * BigQueryExecutor.toList(dmlResult, Customer.class).isEmpty();          // returns true
     * }</pre>
     *
     * @param <T> the element type of the returned list
     * @param tableResult the BigQuery query result to materialise; must not be {@code null}
     * @param targetClass selects the per-row mapping strategy as described above; may be
     *                    {@code null} to fall back to {@code Object[]} rows
     * @return a {@link List} containing one element per data row; an empty list if the result has no
     *         schema or reports no rows. {@link TableResult#getTotalRows()} is taken as the row count only for a
     *         result without {@link TableResult#getNumDmlAffectedRows() a DML affected-row count}: for a DML statement
     *         the client can report the affected-row count there, so the rows the result holds (none) are read instead
     * @throws IllegalArgumentException if {@code tableResult} is {@code null}, if {@code targetClass} is incompatible with the row width
     *         (see scalar case above), if a row's value count differs from the result schema's field count (except for
     *         {@code FieldValueList} rows), if a {@code Map} or {@code Collection} row of {@code targetClass} rejects a cell value (see
     *         above), or if the container of a collection or map property of an entity bean {@code targetClass} rejects a decoded
     *         element (see {@link #toEntity(FieldList, FieldValueList, Class)})
     * @throws ArithmeticException if the result has a schema and no DML affected-row count, and its reported row count exceeds
     *         {@link Integer#MAX_VALUE}
     * @throws RuntimeException if retrieving a result page fails, a field cannot be converted, or a target bean or container cannot be constructed or
     *         populated
     * @see #toEntity(FieldValueList, Class)
     * @see #stream(Class, String, Object...)
     */
    public static <T> List<T> toList(final TableResult tableResult, final Class<T> targetClass)
            throws IllegalArgumentException, ArithmeticException, RuntimeException {
        N.checkArgNotNull(tableResult, cs.tableResult);

        final Schema schema = tableResult.getSchema();

        // A null schema has no result columns.
        if (schema == null) {
            return new ArrayList<>(0);
        }

        final int rowCount = resultRowCountOf(tableResult);

        if (rowCount == 0) {
            return new ArrayList<>(0);
        }

        final FieldList fields = schema.getFields();
        final Iterable<FieldValueList> rows = tableResult.iterateAll();

        final List<T> resultList = new ArrayList<>(initialRowCapacity(rowCount));
        final Function<? super FieldValueList, ? extends T> mapper = createRowMapper(targetClass, fields);

        for (final FieldValueList row : rows) {
            resultList.add(mapper.apply(row));
        }

        return resultList;
    }

    /** Upper bound on the capacity pre-allocated from a result's reported row count (lists grow past it as rows arrive). */
    private static final int MAX_PRESIZED_ROW_COUNT = 1 << 14;

    // WHY: for a DML statement google-cloud-bigquery reports the affected-row count as getTotalRows() (BigQueryImpl sets it
    // from numDmlAffectedRows for a jobs.query response that carries a schema, and for an Arrow DML result whose schema comes
    // from the job statistics), so a non-null schema did not mean getTotalRows() counted result rows: toList/extractData did
    // toIntExact on it (ArithmeticException above Integer.MAX_VALUE affected rows) and pre-sized their lists to the affected-row
    // count. A result with getNumDmlAffectedRows() != null now has no known row count (-1): the rows it holds (none for a DML
    // statement) are read without trusting getTotalRows(). Otherwise getTotalRows() is the result row count.
    private static int resultRowCountOf(final TableResult tableResult) {
        return tableResult.getNumDmlAffectedRows() != null ? -1 : Numbers.toIntExact(tableResult.getTotalRows());
    }

    // The reported total is only a sizing hint (an Arrow result reports the read session's estimate): pre-size to at most
    // MAX_PRESIZED_ROW_COUNT, nothing for an unknown (-1) count.
    private static int initialRowCapacity(final int rowCount) {
        return rowCount <= 0 ? 0 : Math.min(rowCount, MAX_PRESIZED_ROW_COUNT);
    }

    /**
     * Materialises a BigQuery {@link TableResult} into a columnar {@link Dataset}.
     * <p>
     * The result is column-oriented: each output column holds every value for that field across
     * all rows. {@code targetClass} drives per-column type conversion:
     * <ul>
     *   <li>If {@code targetClass} is an entity bean, each output column is converted to the
     *       declared type of the matching bean property, resolved exactly as
     *       {@link #toEntity(FieldList, FieldValueList, Class)} resolves it: the bean's property-name lookup, then the
     *       column-to-property name map ({@code @Column}), then, for a column name containing a period, the dotted path
     *       into nested bean properties at any depth (a column {@code address.zip} is typed by the {@code zip} property of
     *       the {@code address} bean, also through a collection property such as {@code List<Address> addresses}), so
     *       each non-null cell is the value the bean read would assign. A SQL {@code NULL} is always a {@code null} cell,
     *       for every column, also where the property is a primitive ({@code long}) that the bean read leaves at its
     *       default ({@code 0}): a Dataset keeps the distinction between {@code NULL} and {@code 0}. Columns without a matching property (including a dotted
     *       name whose path does not resolve, such as one through a {@code Map} property) are left unconverted, except that nested
     *       {@code STRUCT} values become {@code Object[]}. A column whose property {@code toEntity}
     *       ignores (a read-only property, such as a getter-only property, whatever its direction, direct or the last
     *       property of a dotted path) counts as a column
     *       without a matching property: its cells are kept raw (the cell text, a {@code List} for {@code REPEATED}, an
     *       {@code Object[]} for a {@code STRUCT}), whether or not they would convert to the property type, exactly as
     *       {@code toEntity} leaves that property untouched.</li>
     *   <li>If {@code targetClass} is assignable to {@link Map}, nested BigQuery {@code STRUCT}
     *       values are converted to {@link Map}s; primitive values are left as-is.</li>
     *   <li>For any other non-{@code null} {@code targetClass} (and for {@code null}), nested
     *       {@code STRUCT} values are converted to {@code Object[]} and primitive values are left
     *       as-is.</li>
     * </ul>
     * In the unconverted cases a {@code REPEATED} value becomes a {@code List} of its element values (a {@code STRUCT}
     * element as a {@code Map}).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // tableResult holds one row: (1,"Name1") with columns id, name
     * Dataset ds = BigQueryExecutor.extractData(tableResult, Customer.class);
     * ds.columnCount();                                  // returns 2
     * ds.size();                                         // returns 1 (row count)
     * ds.columnNames().contains("name");                 // returns true
     *
     * // Map hint keeps nested STRUCTs as Maps
     * Dataset asMaps = BigQueryExecutor.extractData(tableResult, Map.class);
     *
     * // Edge: a DML TableResult yields a Dataset with no rows (and no columns when it has no schema),
     * // even when its getTotalRows() reports the affected-row count
     * Dataset empty = BigQueryExecutor.extractData(dmlResult, Customer.class);
     * empty.size();                                      // returns 0
     * }</pre>
     *
     * @param tableResult the BigQuery query result to materialise; must not be {@code null}
     * @param targetClass type hint used to choose per-column conversion as described above; may be
     *                    {@code null}
     * @return a {@link RowDataset} backed by per-column lists, or {@link N#newEmptyDataset()} if
     *         {@code tableResult} has no schema. {@link TableResult#getTotalRows()} is not taken as the row count of a result
     *         with {@link TableResult#getNumDmlAffectedRows() a DML affected-row count} (the client can report the affected-row
     *         count there, with a schema): its rows (none for a DML statement) are read as they are
     * @throws IllegalArgumentException if {@code tableResult} is {@code null}, if a row's value count differs from the result schema's
     *         field count, or if the container of a collection or map property of
     *         an entity bean {@code targetClass} rejects a decoded element of its {@code STRUCT} or {@code REPEATED} column (see
     *         {@link #toEntity(FieldList, FieldValueList, Class)})
     * @throws ArithmeticException if the result has a schema and no DML affected-row count, and its reported row count exceeds
     *         {@link Integer#MAX_VALUE}
     * @throws RuntimeException if retrieving a result page fails, a field cannot be converted, or a target bean or container cannot be constructed or
     *         populated
     * @see RowDataset
     * @see #query(Class, String, Object...)
     */
    @SuppressWarnings({ "null" })
    public static Dataset extractData(final TableResult tableResult, final Class<?> targetClass)
            throws IllegalArgumentException, ArithmeticException, RuntimeException {
        N.checkArgNotNull(tableResult, cs.tableResult);

        final Schema schema = tableResult.getSchema();

        if (schema == null) {
            return N.newEmptyDataset();
        }

        final int rowCount = initialRowCapacity(resultRowCountOf(tableResult));

        final FieldList fields = schema.getFields();
        final Iterable<FieldValueList> rows = tableResult.iterateAll();
        final int fieldCount = fields.size();

        final List<String> columnNameList = new ArrayList<>(fieldCount);
        final List<List<Object>> columnList = new ArrayList<>(fieldCount);
        final Class<?>[] columnClasses = new Class<?>[fieldCount];
        final PropInfo[] columnPropInfos = new PropInfo[fieldCount];
        final boolean isEntity = targetClass != null && N.typeOf(targetClass).isBean();
        final boolean isMap = targetClass != null && Map.class.isAssignableFrom(targetClass);
        // The column-to-property plan toEntity maps a row with (direct property, @Column name, dotted path into nested beans;
        // read-only properties left out), so a column is typed by exactly the property the bean read assigns it to. WHY: the
        // lookup was repeated here without the dotted-path step, so a column named "address.zip" had no property and its
        // cells stayed the raw cell text ("42") where toList sets the Long 42 on the nested bean.
        // Its nested plans are those of the bean values of STRUCT and REPEATED STRUCT property columns, built on a column's
        // first such value and reused for its later rows. WHY: each cell built a new plan (a property lookup per sub-field)
        // for every row.
        final BeanRowPlan rowPlan = isEntity ? new BeanRowPlan(ParserUtil.getBeanInfo(targetClass), fields) : null;
        final NestedPlans nestedPlans = isEntity ? rowPlan.nestedPlans : null;
        // The plan's content types of the value-wrapper property columns, by which their cells are read, as toEntity reads them.
        final Type<?>[] columnWrappedTypes = isEntity ? rowPlan.wrappedTypes : null;
        String columnName = null;
        PropInfo propInfo = null;

        for (int i = 0; i < fieldCount; i++) {
            columnName = fields.get(i).getName();
            columnNameList.add(columnName);
            columnList.add(new ArrayList<>(rowCount));

            if (isEntity) {
                // A column of a property toEntity ignores (read-only, direct or the terminal of a dotted path, or a dotted
                // name that resolves to no property path) has no property in the plan and is a column without a property
                // here: toEntity never decodes or converts its value, so decoding it per cell for the Dataset failed reads
                // toEntity completes (a getter-only Long under a STRING "abc" column: NumberFormatException; earlier, a
                // REPEATED INT64 under a getter-only Long). The column keeps its raw cell values, like any unmatched column.
                propInfo = rowPlan.propInfos[i];

                columnPropInfos[i] = propInfo;
                columnClasses[i] = propInfo == null ? null : propInfo.clazz;
            } else {
                // null = no per-column conversion (raw values), per the documented contract for non-bean
                // targets; nested STRUCTs still flatten to Object[] through the readRow branch below.
                // Object[].class here would force every scalar through N.convert(value, Object[].class).
                columnClasses[i] = isMap ? Map.class : null;
            }
        }

        Object value = null;

        for (final FieldValueList row : rows) {
            checkFieldCount(fields, row);

            for (int i = 0; i < fieldCount; i++) {
                final FieldValue cell = row.get(i);
                final PropInfo columnPropInfo = columnPropInfos[i];
                final Class<?> columnClass = columnClasses[i];
                final Type<?> wrappedType = columnPropInfo == null ? null : columnWrappedTypes[i];
                // The read value is checked for the Iterable types its property declares, as toEntity checks it.
                final Type<?> bareIterableType = columnPropInfo == null ? null : rowPlan.bareIterableTypes[i];
                final Object rawValue = cell.getValue();
                // A FieldValueList-typed property keeps the raw STRUCT or (client-decoded) REPEATED value, as in toEntity.
                final boolean keepsRawValue = rawValue instanceof FieldValueList && columnClass != null && FieldValueList.class.isAssignableFrom(columnClass);

                // RECORD value. Note a FieldValueList IS a List, so a plain assignability check against a
                // List-typed property would store the raw FieldValue wrappers; convert through readRow
                // unless the property explicitly wants the raw FieldValueList (same rule as toEntity).
                if (!keepsRawValue && isRecordCell(cell)) {
                    columnList.get(i)
                            .add(columnPropInfo == null ? readRow(subFieldsOf(fields.get(i)), (FieldValueList) rawValue, columnClass)
                                    : checkBareIterables(bareIterableType, columnPropInfo,
                                            readStructProperty(fields.get(i), (FieldValueList) rawValue, columnPropInfo, wrappedType, nestedPlans, i)));
                } else if (!keepsRawValue && isRepeatedCell(cell)) {
                    columnList.get(i)
                            .add(columnPropInfo == null ? unwrapRepeatedValue(fields.get(i), (List<?>) rawValue)
                                    : checkBareIterables(bareIterableType, columnPropInfo, toPropertyType(columnPropInfo, convertRepeatedProperty(fields.get(i),
                                            (List<?>) rawValue, columnPropInfo.jsonXmlType, rowPlan.wrappedContainerTypes[i], nestedPlans, i))));
                } else {
                    // Bean-property columns share native decoding and configured text formats with toEntity; other columns stay raw.
                    value = columnPropInfo == null ? rawValue
                            : checkBareIterables(bareIterableType, columnPropInfo, decodePropertyValue(fields.get(i), cell, columnPropInfo, wrappedType));

                    if (value == null || targetClass == null || isMap || columnPropInfo == null || isInstanceOf(columnPropInfo.jsonXmlType.javaType(), value)) {
                        // isInstanceOf: a primitive property (int, long) takes the boxed value as is instead of N.convert per cell.
                        columnList.get(i).add(value);
                    } else {
                        // Converted with the property's full type, type arguments included, as toEntity converts it. Converting to
                        // the raw class wrapped a non-text cell (the client's Range for a top-level RANGE cell) as the element of a
                        // List<String>/Set<Long> column, a container holding the wrong element type, where toList rejects the row.
                        // (Text cells were already parsed with the full type by decodePropertyValue.)
                        columnList.get(i).add(N.convert(value, columnPropInfo.jsonXmlType));
                    }
                }
            }
        }

        // The public constructor shallow-copies every column (abacus-common 8.1+), holding the whole result twice while it
        // copies. These lists were built here, one per column, and are never exposed or mutated again: hand them over.
        return RowDataset.fromOwnedColumns(columnNameList, columnList);
    }

    /**
     * Inserts a Java entity into the corresponding BigQuery table.
     * <p>
     * This method converts the entity to the appropriate BigQuery format and executes
     * an INSERT statement. The table name is derived from the entity class name using
     * the configured naming policy. All non-null properties of the entity will be
     * included in the INSERT statement, including id properties holding {@code 0}: BigQuery does not generate ids, so the
     * SQL convention of leaving out a zero-valued id for the database to generate is not applied (a {@code null} id is left
     * out like any other {@code null} property). An {@code @Entity}-annotated {@code Map} subclass is inserted from its
     * entries (not its bean properties), into the table of its class; a {@code null} entry value is kept, and is rejected
     * as an untyped {@code null} parameter.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Define entity class
     * public class Customer {
     *     private String customerId;
     *     private String name;
     *     private String email;
     *     // getters and setters...
     * }
     *
     * // Insert entity
     * Customer customer = new Customer();
     * customer.setCustomerId("CUST123");
     * customer.setName("John Doe");
     * customer.setEmail("john@example.com");
     *
     * TableResult result = executor.insert(customer);   // returns a TableResult; result.getNumDmlAffectedRows() is the affected-row count
     *
     * // Edge: a null entity is rejected before any query is built
     * executor.insert((Object) null);                   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the entity instance to insert; the table name is resolved from its class via the configured naming policy
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if {@code entity} is null, if it is neither a bean nor an {@code @Entity}-annotated {@code Map}
     *         subclass (a plain {@code Map} names no table; use {@link #insert(Class, Map)}), or if the SQL builder finds no insertable value
     *         in it (every insertable property is null)
     * @throws RuntimeException if an entity property accessor or parameter converter fails, BigQuery rejects the statement or query job, or the
     *         calling thread is interrupted while waiting for the job
     * @see #insert(Class, Map)
     */
    public TableResult insert(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        final SP sp = prepareInsert(entity);

        return execute(sp);
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if {@code entity} cannot be mapped to insertable properties or its mapped property names are invalid
     * @throws RuntimeException if reading or converting an entity property fails while constructing the statement
     */
    private SP prepareInsert(final Object entity) throws IllegalArgumentException, RuntimeException {
        final Class<?> targetClass = entity.getClass();
        final Map<String, Object> props = insertedProps(entity);

        switch (namingPolicy) {
            case SNAKE_CASE:
                return buildSql(props == null ? PSC.insert(entity) : PSC.insert(props), builder -> builder.into(targetClass));

            case SCREAMING_SNAKE_CASE:
                return buildSql(props == null ? PAC.insert(entity) : PAC.insert(props), builder -> builder.into(targetClass));

            case CAMEL_CASE:
                return buildSql(props == null ? PLC.insert(entity) : PLC.insert(props), builder -> builder.into(targetClass));

            default:
                throw new IllegalStateException("Unsupported naming policy: " + namingPolicy);
        }
    }

    // The SQL builder's insert(entity) follows the SQL "database-generated id" convention: while every id property (@Id, or
    // a conventional `id`) holds null or a numeric zero, it leaves all of them out of the INSERT. BigQuery never generates
    // ids, so an id 0 (or an all-zero composite key) was inserted as NULL (silent data loss; a REQUIRED column failed the
    // job), and an entity whose only value was a zero id was rejected. The bean's non-null insertable values, ids included,
    // are therefore bound through the Map-based insert, which renders the same columns in the same order for every other
    // entity; a null id is still left out. Returns null, keeping insert(entity) and its exceptions, for a Map or non-bean
    // entity and for a bean without any non-null insertable value.
    private static Map<String, Object> insertedProps(final Object entity) throws RuntimeException {
        final Class<?> entityClass = entity.getClass();

        // insert(entity) inserts any Map from its entries, including an @Entity-annotated Map subclass, which
        // Beans.isBeanClass accepts: its bean accessors would replace the entries with an `empty` column (isEmpty()).
        if (entity instanceof Map || !Beans.isBeanClass(entityClass)) {
            return null;
        }

        final BeanInfo entityInfo = ParserUtil.getBeanInfo(entityClass);
        final Collection<String> propNames = QueryUtil.insertPropNames(entityClass, null);
        final Map<String, Object> props = N.newLinkedHashMap(propNames.size());

        for (final String propName : propNames) {
            final Object propValue = entityInfo.getPropValue(entity, propName);

            if (propValue != null) {
                props.put(propName, propValue);
            }
        }

        return props.isEmpty() ? null : props;
    }

    /**
     * Inserts data into a BigQuery table using property-value mappings.
     * <p>
     * This method creates and executes an INSERT statement using the provided properties map.
     * The table name is derived from the target class name using the configured naming policy.
     * Column names are determined by the map keys, and values are properly converted to BigQuery types.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Insert using a Map
     * Map<String, Object> customerData = new HashMap<>();
     * customerData.put("customerId", "CUST456");
     * customerData.put("name", "Jane Smith");
     * customerData.put("email", "jane@example.com");
     * customerData.put("createdDate", java.sql.Date.valueOf(LocalDate.now()));   // java.sql.Date binds as a native DATE parameter
     *
     * TableResult result = executor.insert(Customer.class, customerData);   // returns a TableResult; getNumDmlAffectedRows() is the affected-row count
     * }</pre>
     *
     * @param targetClass the class representing the target table (used for table name resolution)
     * @param props a Map containing column names as keys and values to insert
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if {@code targetClass} is null, if {@code props} is null or empty or contains a null, empty, or blank
     *         key, or if a value in {@code props} is an untyped null (wrap SQL nulls in a typed {@code QueryParameterValue})
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see #insert(Object)
     */
    public TableResult insert(final Class<?> targetClass, final Map<String, Object> props) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(N.notEmpty(props), "props cannot be null or empty");

        final SP sp = prepareInsert(targetClass, props);

        return execute(sp);
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if the target type has no usable table mapping or {@code props} contains invalid property names
     */
    private SP prepareInsert(final Class<?> targetClass, final Map<String, Object> props) throws IllegalArgumentException {
        switch (namingPolicy) {
            case SNAKE_CASE:
                return buildSql(PSC.insert(props), builder -> builder.into(targetClass));

            case SCREAMING_SNAKE_CASE:
                return buildSql(PAC.insert(props), builder -> builder.into(targetClass));

            case CAMEL_CASE:
                return buildSql(PLC.insert(props), builder -> builder.into(targetClass));

            default:
                throw new IllegalStateException("Unsupported naming policy: " + namingPolicy);
        }
    }

    /**
     * Updates a BigQuery table record using an entity's primary key fields.
     * <p>
     * This method performs an UPDATE operation using the entity's primary key fields (identified
     * by @Id annotations or naming conventions) as the WHERE clause criteria. All non-null
     * non-key properties of the entity are included in the SET clause. An {@code @Entity}-annotated {@code Map} subclass
     * takes its key names from its class and every value, key values included, from its entries, as {@link #insert(Object)}
     * writes it.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Entity with @Id annotation
     * public class Customer {
     *     @Id
     *     private String customerId;
     *     private String name;
     *     private String email;
     *     // getters and setters...
     * }
     *
     * // Load and update entity
     * Customer customer = executor.list(Customer.class,
     *     "SELECT * FROM customers WHERE customer_id = ?", "CUST123").get(0);
     * customer.setEmail("newemail@example.com");
     *
     * TableResult result = executor.update(customer);   // returns a TableResult; getNumDmlAffectedRows() is the affected-row count
     *
     * // Edge: a null entity is rejected before any query is built
     * executor.update((Object) null);                   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the entity instance containing updated values and primary key values; null-valued
     *               properties are excluded from the SET clause (mirroring insert semantics) — to set a
     *               column to NULL explicitly, use {@link #update(Class, Map, Condition)} with a typed
     *               {@code QueryParameterValue}
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if entity is null or is neither a bean nor an {@code @Entity}-annotated {@code Map} subclass, if no
     *         primary key fields are found for the entity class, if a primary-key property of the entity has a null or empty value, or if every
     *         non-key property of the entity is null or not updatable (e.g. {@code @ReadOnly}, {@code @NonUpdatable}, transient, or a
     *         sub-entity), leaving nothing to update
     * @throws RuntimeException if an entity property accessor or parameter converter fails, BigQuery rejects the statement or query job, or the
     *         calling thread is interrupted while waiting for the job
     * @see #update(Object, Set)
     */
    public TableResult update(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        final Set<String> keyNames = getKeyNameSet(entity.getClass());

        if (keyNames.isEmpty()) {
            throw new IllegalArgumentException("No key names defined for entity class: " + entity.getClass().getSimpleName());
        }

        return update(entity, keyNames);
    }

    /**
     * Updates a BigQuery table record using specified primary key fields.
     * <p>
     * This method performs an UPDATE operation using the specified primary key field names
     * as the WHERE clause criteria. All non-null properties except the primary keys are included
     * in the SET clause with values from the entity. The key values and the SET values of an {@code @Entity}-annotated
     * {@code Map} subclass are its entries (its {@code null} entries are left out), as {@link #insert(Object)} writes it.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Entity with composite key
     * public class OrderItem {
     *     private String orderId;
     *     private String itemId;
     *     private int quantity;
     *     private BigDecimal price;
     *     // getters and setters...
     * }
     *
     * // Update with custom key fields
     * OrderItem item = new OrderItem();
     * item.setOrderId("ORD123");
     * item.setItemId("ITEM456");
     * item.setQuantity(5);
     * item.setPrice(new BigDecimal("99.99"));
     *
     * Set<String> keyFields = N.asSet("orderId", "itemId");
     * TableResult result = executor.update(item, keyFields);   // returns a TableResult; getNumDmlAffectedRows() is the affected-row count
     *
     * // Edge: an empty (or null) key set is rejected
     * executor.update(item, N.<String> asSet());               // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the entity instance containing updated values and primary key values; null-valued
     *               properties are excluded from the SET clause (mirroring insert semantics) — to set a
     *               column to NULL explicitly, use {@link #update(Class, Map, Condition)} with a typed
     *               {@code QueryParameterValue}
     * @param primaryKeyNames the set of property or column names (a column name, e.g. from {@code @Column}, is resolved to its property)
     *                        to use as primary key fields in the WHERE clause, which names the resolved property's column (its
     *                        {@code @Column} name, or its name under the executor's naming policy) whatever spelling was given; the
     *                        keys are left out of the SET clause
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if entity is null or is neither a bean nor an {@code @Entity}-annotated {@code Map} subclass, if
     *         primaryKeyNames is null or empty or contains a null or empty name, if a named primary-key property of the entity has a null or empty value, or if every non-key
     *         property of the entity is null or not updatable (e.g. {@code @ReadOnly}, {@code @NonUpdatable}, transient, or a sub-entity),
     *         leaving nothing to update
     * @throws RuntimeException if an entity property accessor or parameter converter fails, BigQuery rejects the statement or query job, or the
     *         calling thread is interrupted while waiting for the job
     * @see #update(Class, Map, Condition)
     */
    public TableResult update(final Object entity, final Set<String> primaryKeyNames) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        final SP sp = prepareUpdate(entity, primaryKeyNames);

        return execute(sp);
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if {@code primaryKeyNames} is null or empty or contains a null or empty name, a key value is null or
     *         empty, there are no non-null non-key properties, or a mapped property name is invalid
     * @throws RuntimeException if reading or converting an entity property fails while constructing the statement
     */
    private SP prepareUpdate(final Object entity, final Set<String> primaryKeyNames) throws IllegalArgumentException, RuntimeException {
        N.checkArgument(N.notEmpty(primaryKeyNames), "primaryKeyNames cannot be null or empty");

        final Class<?> targetClass = entity.getClass();
        final BeanInfo entityInfo = ParserUtil.getBeanInfo(targetClass);
        // An @Entity-annotated Map subclass (which ParserUtil accepts as a bean; a plain Map is rejected above) is read from
        // its entries, as insert(entity) writes it and the builder's set(entity) renders it. WHY: reading the key values and
        // the null filter through its bean accessors mixed the two views: the WHERE clause took a bean field instead of the
        // inserted key entry (updating another row, or none), and a null entry was not left out but bound as an untyped null.
        final Map<?, ?> mapEntity = entity instanceof Map ? (Map<?, ?>) entity : null;
        final Map<String, String> column2PropNameMap = mapEntity == null ? QueryUtil.columnToPropNameMap(targetClass) : null;
        final List<Condition> conds = new ArrayList<>(primaryKeyNames.size());
        final Set<String> excludedPropNames = new HashSet<>(primaryKeyNames.size() * 2);

        for (final String keyName : primaryKeyNames) {
            N.checkArgument(Strings.isNotEmpty(keyName), "Key name in primaryKeyNames cannot be null or empty: {}", primaryKeyNames);

            final Object propVal;
            // The name the WHERE condition is built with: the resolved property name when the key names a property. WHY: the
            // SQL builder maps a property name to its column (@Column, or the naming policy), but emits any other name as
            // written, so a key given by a lenient spelling ("customer_id" for customerId with @Column("cust_no")) or by its
            // column spelling under another naming policy ("CUST_NO" under CAMEL_CASE, rendered "custNo") named a column
            // that does not exist, while its value had been read from the resolved property.
            String condPropName = keyName;

            if (mapEntity == null) {
                PropInfo keyProp = entityInfo.getPropInfo(keyName);
                String mappedPropName;

                // A key may be given by its column spelling (@Column("order_id"), or the naming policy's column name) rather than
                // its property name: resolve it through columnToPropNameMap, as the row readers do. Both spellings are excluded from
                // SET, so the key property is neither read through an unknown name nor written back into its own SET clause.
                if (keyProp == null && (mappedPropName = column2PropNameMap.get(keyName)) != null) {
                    keyProp = entityInfo.getPropInfo(mappedPropName);
                }

                if (keyProp != null) {
                    propVal = keyProp.getPropValue(entity);
                    excludedPropNames.add(keyProp.name);
                    excludedPropNames.add(keyName);
                    condPropName = keyProp.name;
                } else {
                    propVal = entityInfo.getPropValue(entity, keyName);
                    excludedPropNames.add(keyName);
                }
            } else {
                propVal = mapEntity.get(keyName);
                excludedPropNames.add(keyName);
            }

            // Fail fast with a clear message (mirroring entityToCondition): a null/empty key value
            // would otherwise surface as a generic error from buildQueryParameterValue.
            if (propVal == null || (propVal instanceof CharSequence) && Strings.isEmpty(((CharSequence) propVal))) {
                throw new IllegalArgumentException("No property value specified in entity for key names: " + primaryKeyNames);
            }

            conds.add(Filters.eq(condPropName, propVal));
        }

        // Null-valued properties are excluded from the SET clause (mirroring insert semantics):
        // BigQuery requires null query parameters to be typed (QueryParameterValue), which a raw
        // bean property can't express, so a null in the parameter list would fail in
        // buildQueryParameterValue. To set a column to NULL explicitly, use the Map-based
        // update(Class, Map, Condition) overload with a typed QueryParameterValue.
        boolean hasNonNullProp = false;

        if (mapEntity == null) {
            // Only the properties the SET clause can contain (QueryUtil.updatePropNames, the builder's own selection) are scanned:
            // walking every bean property called the getters of @ReadOnly/@NonUpdatable/transient properties, which may compute or
            // fail, and counted their non-null values as something to update, so an entity with nothing updatable passed the
            // "nothing to update" check and the statement failed later with an empty SET clause.
            for (final String propName : QueryUtil.updatePropNames(targetClass, excludedPropNames)) {
                final PropInfo propInfo = entityInfo.getPropInfo(propName);

                if (propInfo != null && propInfo.getPropValue(entity) == null) {
                    excludedPropNames.add(propInfo.name);
                } else {
                    hasNonNullProp = true;
                }
            }
        } else {
            for (final Map.Entry<?, ?> entry : mapEntity.entrySet()) {
                if (entry.getValue() == null) {
                    if (entry.getKey() instanceof final String key) {
                        excludedPropNames.add(key);
                    }
                } else if (!excludedPropNames.contains(entry.getKey())) {
                    hasNonNullProp = true;
                }
            }
        }

        N.checkArgument(hasNonNullProp, "No non-null non-key properties to update in the given entity");

        switch (namingPolicy) {
            case SNAKE_CASE:
                return buildSql(PSC.update(targetClass), builder -> builder.set(entity, excludedPropNames).where(Filters.and(conds)));

            case SCREAMING_SNAKE_CASE:
                return buildSql(PAC.update(targetClass), builder -> builder.set(entity, excludedPropNames).where(Filters.and(conds)));

            case CAMEL_CASE:
                return buildSql(PLC.update(targetClass), builder -> builder.set(entity, excludedPropNames).where(Filters.and(conds)));

            default:
                throw new IllegalStateException("Unsupported naming policy: " + namingPolicy);
        }
    }

    /**
     * Updates BigQuery table records using property-value mappings and a condition.
     * <p>
     * This method creates and executes an UPDATE statement using the provided properties map
     * for the SET clause and the specified condition for the WHERE clause. This allows for
     * flexible updates based on any criteria.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Update multiple records with a condition
     * Map<String, Object> updates = new HashMap<>();
     * updates.put("status", "archived");
     * updates.put("archivedDate", java.sql.Date.valueOf(LocalDate.now()));   // java.sql.Date binds as a native DATE parameter
     *
     * Condition condition = Filters.and(
     *     Filters.eq("status", "inactive"),
     *     Filters.lt("lastAccessDate", java.sql.Date.valueOf(LocalDate.now().minusYears(1)))
     * );
     *
     * TableResult result = executor.update(Customer.class, updates, condition);   // returns a TableResult; getNumDmlAffectedRows() is the affected-row count
     *
     * // Edge: empty (or null) props are rejected
     * executor.update(Customer.class, new HashMap<>(), condition);                // throws IllegalArgumentException
     *
     * // Edge: a null whereClause is rejected before any SQL is built (it does NOT update all rows)
     * executor.update(Customer.class, updates, (Condition) null);                 // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the class representing the target table (used for table name resolution)
     * @param props a Map containing column names as keys and new values to set
     * @param whereClause the condition specifying which records to update; must not be {@code null}
     *                    (a {@code null} condition is rejected with {@link IllegalArgumentException})
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if {@code targetClass} is null, {@code props} is null or empty, or {@code whereClause} is null; if the
     *         SQL builder rejects the statement because {@code targetClass} declares no updatable property, {@code props} contains a null,
     *         empty, or blank key, or {@code whereClause} has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or
     *         other non-predicate condition; or if a value in {@code props} is an untyped null (wrap SQL nulls in a typed
     *         {@code QueryParameterValue})
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see com.landawn.abacus.query.Filters
     */
    public TableResult update(final Class<?> targetClass, final Map<String, Object> props, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(N.notEmpty(props), "props cannot be null or empty");

        N.checkArgNotNull(whereClause, cs.whereClause);

        final SP sp = prepareUpdate(targetClass, props, whereClause);

        return execute(sp);
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if the target type has no usable table mapping, {@code props} contains invalid property names, or {@code
     *         whereClause} cannot be represented by the SQL builder
     */
    private SP prepareUpdate(final Class<?> targetClass, final Map<String, Object> props, final Condition whereClause) throws IllegalArgumentException {
        switch (namingPolicy) {
            case SNAKE_CASE:
                return buildSql(PSC.update(targetClass), builder -> builder.set(props).where(whereClause));

            case SCREAMING_SNAKE_CASE:
                return buildSql(PAC.update(targetClass), builder -> builder.set(props).where(whereClause));

            case CAMEL_CASE:
                return buildSql(PLC.update(targetClass), builder -> builder.set(props).where(whereClause));

            default:
                throw new IllegalStateException("Unsupported naming policy: " + namingPolicy);
        }
    }

    /**
     * Deletes a BigQuery table record using an entity's primary key fields.
     * <p>
     * This method performs a DELETE operation using the entity's primary key fields as the
     * WHERE clause criteria. The entity must have valid primary key values set. The key values of an
     * {@code @Entity}-annotated {@code Map} subclass are its entries for the key names of its class, as
     * {@link #insert(Object)} writes it.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Entity with @Id annotation
     * Customer customer = new Customer();
     * customer.setCustomerId("CUST123");
     *
     * TableResult result = executor.delete(customer);   // returns a TableResult; getNumDmlAffectedRows() is the affected-row count
     *
     * // Or delete by loading first
     * Customer existing = executor.list(Customer.class,
     *     "SELECT * FROM customers WHERE customer_id = ?", "CUST456").get(0);
     * executor.delete(existing);                         // returns a TableResult
     *
     * // Edge: a null entity is rejected before any query is built
     * executor.delete((Object) null);                    // throws IllegalArgumentException
     *
     * // Edge: an entity whose only key is empty/null has no usable WHERE value
     * Customer blank = new Customer();                   // customerId left null
     * executor.delete(blank);                            // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the entity instance containing primary key values for deletion
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if entity is null or is neither a bean nor an {@code @Entity}-annotated {@code Map} subclass, if no
     *         primary key fields are defined, or if any key property value is null or an empty {@code CharSequence}
     * @throws RuntimeException if an entity property accessor or parameter converter fails, BigQuery rejects the statement or query job, or the
     *         calling thread is interrupted while waiting for the job
     * @see #delete(Class, Object...)
     */
    public TableResult delete(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        return delete(entity.getClass(), entityToCondition(entity));
    }

    /**
     * Deletes BigQuery table records using primary key values.
     * <p>
     * This method performs a DELETE operation using the provided ID values as criteria.
     * The IDs are matched against the primary key fields of the target class in order.
     * For single primary key tables, provide one ID; for composite keys, provide values
     * in the same order as the key fields.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete by single primary key
     * TableResult result = executor.delete(Customer.class, "CUST123");   // returns a TableResult; getNumDmlAffectedRows() is the affected-row count
     *
     * // Delete by composite key (values in key-field order)
     * TableResult result2 = executor.delete(OrderItem.class, "ORD123", "ITEM456");   // returns a TableResult
     *
     * // Delete multiple records one by one
     * List<String> customerIds = Arrays.asList("CUST001", "CUST002", "CUST003");
     * for (String id : customerIds) {
     *     executor.delete(Customer.class, id);
     * }
     *
     * // Edge: an empty id array is rejected
     * executor.delete(Customer.class, new Object[0]);                    // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the class representing the target table (used for table name and key resolution)
     * @param ids the primary key values to identify records for deletion
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if targetClass is null, if ids is null or empty, or the number of IDs doesn't match the primary key
     *         structure
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see #delete(Class, Condition)
     */
    public final TableResult delete(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return delete(targetClass, idsToCondition(targetClass, ids));
    }

    /**
     * Deletes BigQuery table records using a custom condition.
     * <p>
     * This method creates and executes a DELETE statement using the specified condition
     * for the WHERE clause. This allows for flexible deletion based on any criteria.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete with simple condition
     * Condition condition = Filters.eq("status", "inactive");
     * TableResult result = executor.delete(Customer.class, condition);   // returns a TableResult; getNumDmlAffectedRows() is the affected-row count
     *
     * // Delete with complex condition
     * Condition complexCondition = Filters.and(
     *     Filters.eq("status", "pending"),
     *     Filters.lt("createdDate", java.sql.Date.valueOf(LocalDate.now().minusDays(30))),   // java.sql.Date binds as a native DATE parameter
     *     Filters.isNull("processedDate")
     * );
     * TableResult result2 = executor.delete(Order.class, complexCondition);   // returns a TableResult
     *
     * // Edge: a null whereClause is rejected before any SQL is built (it does NOT delete all rows)
     * executor.delete(Customer.class, (Condition) null);                 // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the target class representing the table (used for table name resolution)
     * @param whereClause the condition specifying which records to delete; must not be {@code null}
     *                    (a {@code null} condition is rejected with {@link IllegalArgumentException})
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if {@code targetClass} is null, if {@code whereClause} is {@code null}, or if {@code whereClause} has a
     *         null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL builder
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see com.landawn.abacus.query.Filters
     */
    public TableResult delete(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(whereClause, cs.whereClause);

        final SP sp = prepareDelete(targetClass, whereClause);

        return execute(sp);
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if the target type has no usable table mapping or {@code whereClause} cannot be represented by the SQL
     *         builder
     */
    private SP prepareDelete(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException {
        switch (namingPolicy) {
            case SNAKE_CASE:
                return buildSql(PSC.deleteFrom(targetClass), builder -> builder.where(whereClause));

            case SCREAMING_SNAKE_CASE:
                return buildSql(PAC.deleteFrom(targetClass), builder -> builder.where(whereClause));

            case CAMEL_CASE:
                return buildSql(PLC.deleteFrom(targetClass), builder -> builder.where(whereClause));

            default:
                throw new IllegalStateException("Unsupported naming policy: " + namingPolicy);
        }
    }

    /**
     * Checks if a record exists in a BigQuery table using primary key values.
     * <p>
     * This method performs a SELECT query to determine if any records exist with the
     * specified primary key values. For single primary key tables, provide one ID;
     * for composite keys, provide values in the same order as the key fields.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Check existence by single primary key
     * boolean exists = executor.exists(Customer.class, "CUST123");   // returns true if a matching row exists
     *
     * // Check existence by composite key (values in key-field order)
     * boolean itemExists = executor.exists(OrderItem.class, "ORD123", "ITEM456");   // returns true if a matching row exists
     *
     * // Conditional logic based on existence
     * if (!executor.exists(Customer.class, customerId)) {
     *     executor.insert(newCustomer);
     * } else {
     *     executor.update(existingCustomer);
     * }
     *
     * // Edge: an empty id array is rejected
     * executor.exists(Customer.class, new Object[0]);                // throws IllegalArgumentException
     * }</pre>
     *
     * @param targetClass the class representing the target table (used for table name and key resolution)
     * @param ids the primary key values to check for existence
     * @return {@code true} if a record exists with the specified key values, {@code false} otherwise
     * @throws IllegalArgumentException if targetClass is null, if ids is null or empty, or the number of IDs doesn't match the primary key
     *         structure
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see #exists(Class, Condition)
     */
    public final boolean exists(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return exists(targetClass, idsToCondition(targetClass, ids));
    }

    private static final Map<Class<?>, Tuple2<ImmutableList<String>, ImmutableSet<String>>> entityKeyNamesMap = new ConcurrentHashMap<>();

    private static Tuple2<ImmutableList<String>, ImmutableSet<String>> getKeyTuple(final Class<?> targetClass) {
        Tuple2<ImmutableList<String>, ImmutableSet<String>> tp = entityKeyNamesMap.get(targetClass);

        if (tp == null) {
            final List<String> idPropNames = QueryUtil.idPropNames(targetClass);
            tp = Tuple.of(ImmutableList.copyOf(idPropNames), ImmutableSet.copyOf(idPropNames));
            entityKeyNamesMap.put(targetClass, tp);
        }

        return tp;
    }

    private static ImmutableList<String> getKeyNames(final Class<?> targetClass) {
        return getKeyTuple(targetClass)._1;
    }

    private static Set<String> getKeyNameSet(final Class<?> targetClass) {
        return getKeyTuple(targetClass)._2;
    }

    /**
     * Converts primary key ID values into a Condition for WHERE clauses.
     *
     * <p>This utility method creates appropriate conditions based on the primary key structure
     * of the target class. For single primary key tables, it creates a simple equality condition.
     * For composite primary keys, it creates an AND condition with multiple equality checks.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition condition = BigQueryExecutor.idsToCondition(Customer.class, "CUST123");
     * executor.delete(Customer.class, condition);
     * }</pre>
     *
     * @param targetClass the class representing the target table (used for key name resolution), must not be {@code null}
     * @param ids the primary key values in order corresponding to the key fields, must not be {@code null} or empty
     * @return a Condition suitable for WHERE clauses
     * @throws IllegalArgumentException if {@code targetClass} is null, if ids is null or empty, or if the number of IDs doesn't match the
     *         primary key structure
     * @see #entityToCondition(Object)
     */
    static Condition idsToCondition(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotEmpty(ids, cs.ids);

        final ImmutableList<String> keyNames = getKeyNames(targetClass);

        if (ids.length != keyNames.size()) {
            if (N.isEmpty(keyNames)) {
                throw new IllegalArgumentException("No @Id-annotated or id-named property found for class " + ClassUtil.getCanonicalClassName(targetClass)
                        + " (0 keys); can't build a key condition from the provided " + ids.length + " IDs");
            }

            throw new IllegalArgumentException("ID count mismatch: provided " + ids.length + " IDs but expected " + keyNames.size() + " keys "
                    + N.toString(keyNames) + " for class " + ClassUtil.getCanonicalClassName(targetClass));
        }

        if (keyNames.size() == 1) {
            return Filters.eq(keyNames.get(0), ids[0]);
        }

        final List<Condition> conds = new ArrayList<>(ids.length);
        final Iterator<String> iter = keyNames.iterator();

        for (final Object id : ids) {
            conds.add(Filters.eq(iter.next(), id));
        }

        return Filters.and(conds);
    }

    /**
     * Converts an entity's primary key values into a Condition for WHERE clauses.
     *
     * <p>This utility method extracts primary key values from an entity and creates appropriate
     * conditions for database operations. For single primary key entities, it creates a simple
     * equality condition. For composite primary keys, it creates an AND condition with an
     * equality check for every key field. A key field whose value is {@code null} or an empty
     * {@code CharSequence} is rejected rather than skipped.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Customer customer = new Customer("CUST123", "Electronics");
     * Condition condition = BigQueryExecutor.entityToCondition(customer);
     * }</pre>
     *
     * @param entity the entity instance containing primary key values, must not be {@code null}
     * @return a Condition suitable for WHERE clauses based on the entity's key values
     * @throws IllegalArgumentException if entity is null, its class declares no key property, or any key property value is null or an
     *         empty {@code CharSequence}
     * @throws RuntimeException if reading an entity's primary-key property fails
     * @see #idsToCondition(Class, Object...)
     */
    static Condition entityToCondition(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        final Class<?> targetClass = entity.getClass();
        final ImmutableList<String> keyNames = getKeyNames(targetClass);

        if (keyNames.isEmpty()) {
            throw new IllegalArgumentException("No key names defined for entity class: " + targetClass.getSimpleName());
        }

        if (keyNames.size() == 1) {
            final Object propVal = keyValueOf(entity, keyNames.get(0));

            if (propVal == null || (propVal instanceof CharSequence) && Strings.isEmpty(((CharSequence) propVal))) {
                throw new IllegalArgumentException("No property value specified in entity for key names: " + keyNames);
            }

            return Filters.eq(keyNames.get(0), propVal);
        } else {
            final List<Condition> conds = new ArrayList<>(keyNames.size());
            Object propVal = null;

            for (final String keyName : keyNames) {
                propVal = keyValueOf(entity, keyName);

                if (propVal == null || (propVal instanceof CharSequence) && Strings.isEmpty(((CharSequence) propVal))) {
                    throw new IllegalArgumentException("No property value specified in entity for key names: " + keyNames);
                }

                conds.add(Filters.eq(keyName, propVal));
            }

            if (N.isEmpty(conds)) {
                throw new IllegalArgumentException("No property value specified in entity for key names: " + keyNames);
            }

            return Filters.and(conds);
        }
    }

    // An @Entity-annotated Map subclass (accepted as a bean class by Beans/ParserUtil; a plain Map is rejected by the
    // key-name lookup) is keyed by its entries, as insert(entity) writes it: its bean accessors would delete by a field that
    // was never inserted.
    private static Object keyValueOf(final Object entity, final String keyName) {
        return entity instanceof Map ? ((Map<?, ?>) entity).get(keyName) : Beans.getPropValue(entity, keyName);
    }

    /**
     * Returns whether the table for {@code targetClass} contains at least one row matching
     * {@code whereClause}.
     * <p>
     * Implemented as a parameterised {@code SELECT <keys> FROM <table> WHERE ... LIMIT 1} query
     * job; the primary-key columns of {@code targetClass} (or all columns, if it declares no key) are
     * projected to keep bytes processed small. Note that even with {@code LIMIT 1} BigQuery still <i>scans</i> the qualifying
     * data before applying the limit, so this is not free on large unpartitioned tables.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Check if any active customers exist
     * Condition condition = Filters.eq("status", "active");
     * boolean hasActiveCustomers = executor.exists(Customer.class, condition);   // returns true if at least one row matches
     *
     * // Check for records matching complex criteria
     * Condition complexCond = Filters.and(
     *     Filters.gt("orderAmount", new BigDecimal("1000")),
     *     Filters.eq("paymentStatus", "pending"),
     *     Filters.between("orderDate", startDate, endDate)
     * );
     * boolean hasPendingLargeOrders = executor.exists(Order.class, complexCond);   // returns true if at least one row matches
     *
     * // A null whereClause checks whether the table has any rows at all
     * boolean tableHasRows = executor.exists(Customer.class, (Condition) null);    // returns true if the table is non-empty
     * }</pre>
     *
     * @param targetClass the class representing the target table (used for table name resolution)
     * @param whereClause the condition to check for matching records, or {@code null} to check whether the table has any rows
     * @return {@code true} if at least one record matches the condition, {@code false} otherwise
     * @throws IllegalArgumentException if targetClass is null (without this check the key-name lookup would fail with a bare
     *         {@code NullPointerException} from the internal cache map); if {@code targetClass} declares no key property and no selectable
     *         property; or if {@code whereClause} has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other
     *         non-predicate condition rejected by the SQL builder
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see com.landawn.abacus.query.Filters
     */
    public boolean exists(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final ImmutableList<String> keyNames = getKeyNames(targetClass);
        final SP sp = prepareQuery(targetClass, keyNames, whereClause, 1);
        final TableResult resultSet = execute(sp);

        return resultSet.getTotalRows() > 0;
    }

    /**
     * Builds a SELECT SQL query against the BigQuery table mapped to {@code targetClass} for the single
     * column named by {@code propName}, applies {@code whereClause}, executes it, and returns the value
     * of that column from the first row converted to {@code valueClass}.
     *
     * <p>Only the first column of the first row of the {@link TableResult} is read; any remaining rows
     * or columns are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL} in BigQuery, the returned
     * {@code Nullable} is <i>present-but-null</i> ({@code Nullable.of(null)}); a primitive {@code valueClass}
     * (e.g. {@code long.class}) receives its default value (e.g. {@code 0L}) instead. {@link Nullable} preserves
     * the distinction between "no row matched" and "row matched but value is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition condition = Filters.eq("customerId", "CUST123");
     * Nullable<String> email = executor.queryForSingleValue(
     *         Customer.class, String.class, "email", condition);   // present with the email when a row matches
     *
     * email.isPresent();          // returns true when at least one row matched
     * email.orElse("n/a");        // returns the column value, or "n/a" when no row matched
     *
     * // Edge: no matching row -> Nullable.empty()
     * Nullable<String> none = executor.queryForSingleValue(
     *         Customer.class, String.class, "email", Filters.eq("customerId", "MISSING"));
     * none.isPresent();           // returns false
     * }</pre>
     *
     * @param <V> the expected value type
     * @param targetClass the class representing the target BigQuery table
     * @param valueClass the expected class of the returned value, used for type conversion
     * @param propName the property/column name to select
     * @param whereClause the condition to filter records, or {@code null} to omit the WHERE clause
     * @return a <i>present</i> {@code Nullable<V>} holding the column value (possibly {@code null} for
     *         a BigQuery {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when
     *         the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; if {@code propName} is null, empty, or blank; if
     *         {@code whereClause} has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition
     *         rejected by the SQL builder; or if a row is returned and {@code valueClass} is null or the column value cannot be converted to it
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if a row is returned and the column value overflows an integral {@code valueClass}
     * @see #queryForSingleValue(Class, String, Object...)
     * @see #queryForSingleNonNull(Class, Class, String, Condition)
     * @see #execute(String, Object...)
     */
    public <V> Nullable<V> queryForSingleValue(final Class<?> targetClass, final Class<V> valueClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, ArithmeticException {
        final SP sp = prepareQuery(targetClass, N.asList(propName), whereClause, 1);

        return queryForSingleValue(execute(sp), valueClass);
    }

    /**
     * Executes a custom BigQuery SQL query with positional parameters and returns the value of the
     * first column of the first row, converted to {@code valueClass}.
     *
     * <p>Only the first column of the first row of the returned {@link TableResult} is read; any
     * remaining rows or columns are ignored. This method is designed for queries that return a single
     * scalar, such as {@code COUNT(*)}, {@code MAX(column)}, or single-field lookups.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows (including DML statements where BigQuery surfaces an affected-row count
     * but {@code getValues()} is empty). If a row exists but the column is {@code NULL} in BigQuery,
     * the returned {@code Nullable} is <i>present-but-null</i> ({@code Nullable.of(null)}); a primitive
     * {@code valueClass} (e.g. {@code long.class}) receives its default value (e.g. {@code 0L}) instead.
     * {@link Nullable} preserves the distinction between "no row matched" and "row matched but value
     * is null".</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Long> count = executor.queryForSingleValue(Long.class,
     *         "SELECT COUNT(*) FROM customers WHERE status = ?", "active");
     * count.orElse(0L);           // returns the COUNT(*) value (e.g. 5L), or 0L if the query returned no rows
     *
     * Nullable<String> name = executor.queryForSingleValue(String.class,
     *         "SELECT name FROM customers WHERE customer_id = ?", "CUST123");
     * name.isPresent();           // returns true when a row matched (even if the column value is null)
     *
     * // Edge: a query with no rows yields Nullable.empty()
     * Nullable<String> none = executor.queryForSingleValue(String.class,
     *         "SELECT name FROM customers WHERE customer_id = ?", "MISSING");
     * none.isPresent();           // returns false
     * }</pre>
     *
     * @param <V> the expected value type
     * @param valueClass the expected class of the returned value, used for type conversion
     * @param query the BigQuery SQL query string with {@code ?} positional parameter placeholders
     * @param parameters the parameter values to bind to the query, in positional order
     * @return a <i>present</i> {@code Nullable<V>} holding the column value converted to
     *         {@code valueClass} (possibly {@code null} for a BigQuery {@code NULL}) when at least one
     *         row is returned; {@code Nullable.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code query} is null or empty, if any positional parameter is an untyped null (wrap SQL nulls in a
     *         typed {@code QueryParameterValue}), or if a row is returned and {@code valueClass} is null or the column value cannot be
     *         converted to it
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if a row is returned and the column value overflows an integral {@code valueClass}
     * @see #queryForSingleValue(Class, Class, String, Condition)
     * @see #queryForSingleNonNull(Class, String, Object...)
     * @see #execute(String, Object...)
     */
    public final <V> Nullable<V> queryForSingleValue(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, ArithmeticException {
        return queryForSingleValue(execute(query, parameters), valueClass);
    }

    private static <V> Nullable<V> queryForSingleValue(final TableResult tableResult, final Class<V> valueClass) {
        // A DML statement has no result rows, but getTotalRows() can still be positive: the client reports the
        // affected-row count there (with a schema) when the statement completes within jobs.query, and for an Arrow result
        // (the job fallback reports the server's result-set count; the DML count itself is getNumDmlAffectedRows()). It is a row count only
        // without a DML count (as in toList); the iterator decides, so a DML result does not throw NoSuchElementException.
        if (tableResult.getNumDmlAffectedRows() == null && tableResult.getTotalRows() <= 0) {
            return (Nullable<V>) Nullable.empty();
        }

        final Iterator<FieldValueList> iter = tableResult.getValues().iterator();
        if (!iter.hasNext()) {
            return (Nullable<V>) Nullable.empty();
        }

        final FieldValueList row = iter.next();
        return Nullable.of(readSingleValue(firstField(tableResult, row), row.get(0), valueClass));
    }

    /**
     * Builds a SELECT SQL query against the BigQuery table mapped to {@code targetClass} for the single
     * column named by {@code propName}, applies {@code whereClause}, executes it, and returns the value
     * of that column from the first row converted to {@code valueClass}, wrapped in an {@link Optional}
     * that is guaranteed to be non-null when present.
     *
     * <p>Only the first column of the first row of the {@link TableResult} is read; any remaining rows
     * or columns are ignored.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is returned, the column value is wrapped in the {@code Optional}
     * via {@link Optional#of(Object)}, which does not accept a null payload — so if the column is
     * {@code NULL} in BigQuery (or the conversion to {@code valueClass} yields {@code null}), this
     * method throws {@link NullPointerException} rather than returning {@code Optional.empty()}. (A primitive
     * {@code valueClass} such as {@code long.class} converts {@code NULL} to its default value, e.g. {@code 0L},
     * which is returned.) Use {@link #queryForSingleValue(Class, Class, String, Condition)} (which returns {@link Nullable})
     * when the column may legitimately be {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Condition condition = Filters.eq("customerId", "CUST123");
     * Optional<String> email = executor.queryForSingleNonNull(
     *         Customer.class, String.class, "email", condition);   // present with the email when a row matches
     *
     * email.isPresent();          // returns true when at least one row matched with a non-null value
     * email.orElse("n/a");        // returns the column value, or "n/a" when no row matched
     *
     * // Edge: no matching row -> Optional.empty()
     * Optional<String> none = executor.queryForSingleNonNull(
     *         Customer.class, String.class, "email", Filters.eq("customerId", "MISSING"));
     * none.isPresent();           // returns false
     * }</pre>
     *
     * @param <V> the expected value type
     * @param targetClass the class representing the target BigQuery table
     * @param valueClass the expected class of the returned value, used for type conversion
     * @param propName the property/column name to select
     * @param whereClause the condition to filter records, or {@code null} to omit the WHERE clause
     * @return a <i>present</i> {@code Optional<V>} holding the (non-null) column value when at least one
     *         row is returned with a non-null value; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; if {@code propName} is null, empty, or blank; if
     *         {@code whereClause} has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition
     *         rejected by the SQL builder; or if a row is returned and {@code valueClass} is null or the column value cannot be converted to it
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if a row is returned and the column value overflows an integral {@code valueClass}
     * @throws NullPointerException if a row is returned but the column value (or its conversion) is {@code null}, because
     *         {@link Optional#of(Object)} rejects a null payload
     * @see #queryForSingleNonNull(Class, String, Object...)
     * @see #queryForSingleValue(Class, Class, String, Condition)
     * @see #execute(String, Object...)
     */
    public <V> Optional<V> queryForSingleNonNull(final Class<?> targetClass, final Class<V> valueClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, ArithmeticException, NullPointerException {
        final SP sp = prepareQuery(targetClass, N.asList(propName), whereClause, 1);

        return queryForSingleNonNull(execute(sp), valueClass);
    }

    /**
     * Executes a custom BigQuery SQL query with positional parameters and returns the value of the
     * first column of the first row, converted to {@code valueClass} and wrapped in an {@link Optional}
     * that is guaranteed to be non-null when present.
     *
     * <p>Only the first column of the first row of the returned {@link TableResult} is read; any
     * remaining rows or columns are ignored. This method is designed for queries that return a single
     * scalar, such as {@code COUNT(*)}, {@code MAX(column)}, or single-field lookups.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows (including DML statements where BigQuery surfaces an affected-row count
     * but {@code getValues()} is empty). When a row is returned, the column value is wrapped via
     * {@link Optional#of(Object)}, which does not accept a null payload — so a {@code NULL} column value
     * (or a conversion yielding {@code null}) results in a {@link NullPointerException}. (A primitive
     * {@code valueClass} such as {@code long.class} converts {@code NULL} to its default value, e.g. {@code 0L},
     * which is returned.) Use {@link #queryForSingleValue(Class, String, Object...)} (which returns {@link Nullable}) when the
     * column may legitimately be {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Long> count = executor.queryForSingleNonNull(Long.class,
     *         "SELECT COUNT(*) FROM customers WHERE status = ?", "active");
     * count.orElse(0L);           // returns the COUNT(*) value (e.g. 5L), or 0L if the query returned no rows
     *
     * // Edge: a query with no rows yields Optional.empty()
     * Optional<String> none = executor.queryForSingleNonNull(String.class,
     *         "SELECT name FROM customers WHERE customer_id = ?", "MISSING");
     * none.isPresent();           // returns false
     *
     * // Edge: a row whose column value is NULL cannot be held by Optional
     * executor.queryForSingleNonNull(String.class,
     *         "SELECT nickname FROM customers WHERE customer_id = ?", "CUST123"); // throws NullPointerException when nickname is NULL
     * }</pre>
     *
     * @param <V> the expected value type
     * @param valueClass the expected class of the returned value, used for type conversion
     * @param query the BigQuery SQL query string with {@code ?} positional parameter placeholders
     * @param parameters the parameter values to bind to the query, in positional order
     * @return a <i>present</i> {@code Optional<V>} holding the (non-null) column value converted to
     *         {@code valueClass} when at least one row is returned with a non-null value;
     *         {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code query} is null or empty, if any positional parameter is an untyped null (wrap SQL nulls in a
     *         typed {@code QueryParameterValue}), or if a row is returned and {@code valueClass} is null or the column value cannot be
     *         converted to it
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if a row is returned and the column value overflows an integral {@code valueClass}
     * @throws NullPointerException if a row is returned but the column value (or its conversion) is {@code null}, because
     *         {@link Optional#of(Object)} rejects a null payload
     * @see #queryForSingleNonNull(Class, Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     * @see #execute(String, Object...)
     */
    public final <V> Optional<V> queryForSingleNonNull(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, ArithmeticException, NullPointerException {
        return queryForSingleNonNull(execute(query, parameters), valueClass);
    }

    private static <V> Optional<V> queryForSingleNonNull(final TableResult tableResult, final Class<V> valueClass) {
        // A DML statement has no result rows, but getTotalRows() can still be positive: the client reports the
        // affected-row count there (with a schema) when the statement completes within jobs.query, and for an Arrow result
        // (the job fallback reports the server's result-set count; the DML count itself is getNumDmlAffectedRows()). It is a row count only
        // without a DML count (as in toList); the iterator decides, so a DML result does not throw NoSuchElementException.
        if (tableResult.getNumDmlAffectedRows() == null && tableResult.getTotalRows() <= 0) {
            return (Optional<V>) Optional.empty();
        }

        final Iterator<FieldValueList> iter = tableResult.getValues().iterator();
        if (!iter.hasNext()) {
            return (Optional<V>) Optional.empty();
        }

        final FieldValueList row = iter.next();
        return Optional.of(readSingleValue(firstField(tableResult, row), row.get(0), valueClass));
    }

    // Converts the first cell of a single-value query to valueClass. A REPEATED cell is unwrapped and converted like an
    // array-row element (a FieldValueList valueClass keeps the raw payload). A STRUCT cell is a FieldValueList, which IS a List: since abacus-common 8.1, N.convert returns a
    // source that is already an instance of the target unchanged instead of calling the registered readRow converter, so a
    // List/Collection/Iterable target would receive the raw FieldValue wrappers. A STRUCT is therefore read directly (with the
    // column's sub-schema) whenever keepsRawRecord is false; Object, Serializable and FieldValueList keep the record.
    @SuppressWarnings("unchecked")
    private static <V> V readSingleValue(final Field field, final FieldValue fieldValue, final Class<V> valueClass) {
        if (valueClass != null) {
            if (isRepeatedCell(fieldValue)) {
                return (V) readRepeatedCell(field, (List<?>) fieldValue.getValue(), valueClass);
            } else if (isRecordCell(fieldValue) && !keepsRawRecord(valueClass, fieldValue.getValue())) {
                return (V) readRecordValue(field, (FieldValueList) fieldValue.getValue(), valueClass);
            }
        }

        return N.convert(decodeTypedValue(field, fieldValue, valueClass), valueClass);
    }

    // The result's first column definition (drives BYTES/TIMESTAMP decoding), or, for a result without a schema, that of the
    // schema attached to the row (as stream's scalar row mapper does); null when neither is available.
    // WHY: without the fallback a schema-less result read its BYTES cell's base64 text as the value ("AQID" for byte[] failed
    // with NumberFormatException), while stream(byte[].class, ...) on the same result decoded it.
    private static Field firstField(final TableResult tableResult, final FieldValueList row) {
        final Schema schema = tableResult.getSchema();
        final FieldList fields = schema == null ? tryGetSchema(row) : schema.getFields();

        return N.isEmpty(fields) ? null : fields.get(0);
    }

    /**
     * Queries a BigQuery table and returns results as a Dataset using a condition.
     * <p>
     * This method performs a SELECT query on the table corresponding to the target class
     * and returns the results in a columnar Dataset format. Every column mapped to a property of
     * the target class is selected (not {@code SELECT *}), and the result columns are named after
     * the properties.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Query for dataset with condition
     * Condition condition = Filters.eq("status", "active");
     * Dataset dataset = executor.query(Customer.class, condition);   // returns a columnar Dataset of matching rows
     * dataset.size();                                                // returns the number of matching rows
     *
     * // Access columns by name
     * ImmutableList<String> names = dataset.getColumn("name");
     * ImmutableList<String> emails = dataset.getColumn("email");
     *
     * // A null condition selects all rows (the read path omits the WHERE clause)
     * Dataset all = executor.query(Customer.class, (Condition) null);   // returns every row in the table
     * }</pre>
     *
     * @param targetClass the class representing the target table
     * @param whereClause the condition to filter records, or {@code null} to select all rows
     * @return a Dataset containing all matching records in columnar format
     * @throws IllegalArgumentException if {@code targetClass} is null or declares no selectable property, if {@code whereClause} has a
     *         null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL builder,
     *         or if a returned row's value count differs from the result schema's field count
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if the result has a schema and no DML affected-row count, and its reported row count exceeds
     *         {@link Integer#MAX_VALUE}
     * @see #query(Class, Collection, Condition)
     * @see Dataset
     */
    public Dataset query(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException, ArithmeticException {
        return query(targetClass, null, whereClause);
    }

    /**
     * Queries specific columns from a BigQuery table and returns results as a Dataset.
     * <p>
     * This method performs a SELECT query on specified columns of the table corresponding
     * to the target class and returns the results in a columnar Dataset format. If
     * selectPropNames is null or empty, all columns are selected.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Query specific columns
     * Collection<String> columns = Arrays.asList("customerId", "name", "email");
     * Condition condition = Filters.eq("status", "active");
     * Dataset dataset = executor.query(Customer.class, columns, condition);   // returns a Dataset with exactly those 3 columns
     * dataset.columnCount();                                                  // returns 3
     * dataset.size();                                                         // returns the number of matching rows
     *
     * // Access specific columns by name
     * ImmutableList<String> customerIds = dataset.getColumn("customerId");
     * ImmutableList<String> names = dataset.getColumn("name");
     *
     * // null selectPropNames selects all columns (equivalent to query(Class, Condition))
     * Dataset full = executor.query(Customer.class, (Collection<String>) null, condition);
     * }</pre>
     *
     * @param targetClass the class representing the target table
     * @param selectPropNames the collection of property/column names to select, or null for all columns
     * @param whereClause the condition to filter records, or {@code null} to select all rows
     * @return a Dataset containing matching records for the selected columns in columnar format
     * @throws IllegalArgumentException if {@code targetClass} is null; if {@code selectPropNames} contains a null, empty, or blank element;
     *         if {@code selectPropNames} is null or empty and {@code targetClass} declares no selectable property; if {@code whereClause}
     *         has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL
     *         builder; or if a returned row's value count differs from the result schema's field count
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if the result has a schema and no DML affected-row count, and its reported row count exceeds
     *         {@link Integer#MAX_VALUE}
     * @see #query(Class, String, Object...)
     */
    public Dataset query(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, ArithmeticException {
        final SP sp = prepareQuery(targetClass, selectPropNames, whereClause);

        return extractData(execute(sp), targetClass);
    }

    /**
     * Executes a custom BigQuery SQL query and returns results as a Dataset.
     * <p>
     * This method executes the provided SQL query with parameter binding and returns
     * the results in a columnar Dataset format. The target class is used to determine
     * appropriate column types and conversion strategies.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Execute custom SQL query
     * String sql = "SELECT customer_id, name, email FROM customers " +
     *              "WHERE status = ? AND created_date > ?";
     * Dataset dataset = executor.query(Customer.class, sql,
     *     "active", java.sql.Date.valueOf(LocalDate.now().minusMonths(6)));   // java.sql.Date binds as a native DATE parameter
     *
     * // Process results
     * dataset.size();                                  // returns the number of rows
     * dataset.getColumn("name").forEach(System.out::println);
     *
     * // Complex query with aggregation
     * String aggQuery = "SELECT status, COUNT(*) as count, AVG(order_amount) as avg_amount " +
     *                   "FROM orders WHERE order_date >= ? GROUP BY status";
     * Dataset aggDataset = executor.query(Map.class, aggQuery,
     *     java.sql.Date.valueOf(LocalDate.now().minusMonths(1)));   // returns a Dataset
     * }</pre>
     *
     * @param targetClass the target class for result conversion (entity class with getter/setter methods or Map.class)
     *                   used for type information and conversion
     * @param query the SQL query string with ? parameter placeholders
     * @param parameters the parameter values to bind to the query
     * @return a Dataset containing query results in columnar format
     * @throws IllegalArgumentException if {@code query} is null or empty, if any positional parameter is an untyped null (wrap SQL nulls in a
     *         typed {@code QueryParameterValue}), or if a returned row's value count differs from the result schema's field count
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if the result has a schema and no DML affected-row count, and its reported row count exceeds
     *         {@link Integer#MAX_VALUE}
     * @see #execute(String, Object...)
     * @see Dataset
     */
    public final Dataset query(final Class<?> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, ArithmeticException {
        return extractData(execute(query, parameters), targetClass);
    }

    /**
     * Queries a BigQuery table and returns results as a List using a condition.
     * <p>
     * This method performs a SELECT query on the table corresponding to the target class
     * and returns the results as a List of objects. Every column mapped to a property of the
     * target class is selected (not {@code SELECT *}).
     * The target class determines the format of returned objects.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // List all active customers
     * Condition condition = Filters.eq("status", "active");
     * List<Customer> customers = executor.list(Customer.class, condition);   // returns a List of matching entities (empty if none)
     *
     * customers.forEach(customer -> {
     *     System.out.println(customer.getName() + ": " + customer.getEmail());
     * });
     *
     * // List with complex condition
     * Condition complexCond = Filters.and(
     *     Filters.eq("status", "active"),
     *     Filters.gt("orderCount", 10),
     *     Filters.between("lastOrderDate", startDate, endDate)
     * );
     * List<Customer> vipCustomers = executor.list(Customer.class, complexCond);   // returns a List of matching entities
     *
     * // A null condition selects all rows
     * List<Customer> everyone = executor.list(Customer.class, (Condition) null);  // returns every row in the table
     * }</pre>
     *
     * @param <T> the target type for list elements
     * @param targetClass the entity class used both to derive the table name and to map result rows
     * @param whereClause the condition to filter records, or {@code null} to select all rows
     * @return a List containing all matching records converted to the target type, empty list if no matches
     * @throws IllegalArgumentException if {@code targetClass} is null or declares no selectable property, if {@code whereClause} has a
     *         null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL builder,
     *         or if a returned row's value count differs from the result schema's field count
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if the result has a schema and no DML affected-row count, and its reported row count exceeds
     *         {@link Integer#MAX_VALUE}
     * @see com.landawn.abacus.query.Filters
     * @see #list(Class, Collection, Condition)
     */
    public <T> List<T> list(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException, ArithmeticException {
        return list(targetClass, null, whereClause);
    }

    /**
     * Queries specific columns from a BigQuery table and returns results as a List.
     * <p>
     * This method performs a SELECT query on specified columns of the table corresponding
     * to the target class and returns the results as a List of objects. If selectPropNames
     * is null or empty, all columns are selected.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Select specific columns
     * Collection<String> columns = Arrays.asList("customerId", "name", "email");
     * Condition condition = Filters.eq("status", "active");
     * List<Customer> customers = executor.list(Customer.class, columns, condition);   // returns a List of entities populated from the 3 columns
     *
     * // Map and scalar targets require the raw-SQL overload because this overload derives the
     * // table from targetClass.
     * List<LinkedHashMap<String, Object>> results = executor.list(com.landawn.abacus.util.Clazz.PROPS_MAP,
     *     "SELECT customer_id, name FROM customers WHERE status = ?", "active");
     * List<String> customerIds = executor.list(String.class,
     *     "SELECT customer_id FROM customers WHERE status = ?", "active");
     * }</pre>
     *
     * @param <T> the target type for list elements
     * @param targetClass the entity class used both to derive the table name and to map result rows
     * @param selectPropNames the collection of property/column names to select, or null for all columns
     * @param whereClause the condition to filter records, or {@code null} to select all rows
     * @return a List containing matching records for the selected columns converted to the target type
     * @throws IllegalArgumentException if {@code targetClass} is null; if {@code selectPropNames} contains a null, empty, or blank element;
     *         if {@code selectPropNames} is null or empty and {@code targetClass} declares no selectable property; if {@code whereClause}
     *         has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL
     *         builder; or if a returned row's value count differs from the result schema's field count
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if the result has a schema and no DML affected-row count, and its reported row count exceeds
     *         {@link Integer#MAX_VALUE}
     * @see com.landawn.abacus.query.Filters
     * @see #list(Class, String, Object...)
     */
    public <T> List<T> list(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, ArithmeticException {
        final SP sp = prepareQuery(targetClass, selectPropNames, whereClause);

        return toList(execute(sp), targetClass);
    }

    /**
     * Executes a custom BigQuery SQL query and returns results as a List.
     * <p>
     * This method executes the provided SQL query with parameter binding and returns
     * the results as a List of objects of the specified target type. Each row is
     * converted according to the target class specifications.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Execute SQL query with parameters
     * String sql = "SELECT * FROM customers WHERE status = ? AND created_date > ?";
     * List<Customer> customers = executor.list(Customer.class, sql,
     *     "active", java.sql.Date.valueOf(LocalDate.now().minusMonths(6)));   // java.sql.Date binds as a native DATE parameter
     *
     * // Complex JOIN query
     * String joinSql = "SELECT c.customer_id, c.name, COUNT(o.order_id) as order_count " +
     *                  "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id " +
     *                  "WHERE c.status = ? GROUP BY c.customer_id, c.name";
     * List<LinkedHashMap<String, Object>> results = executor.list(
     *     com.landawn.abacus.util.Clazz.PROPS_MAP, joinSql, "active");   // returns one Map per row
     *
     * // Query returning single values (single-column result -> scalar conversion)
     * String idQuery = "SELECT customer_id FROM customers WHERE status = ?";
     * List<String> activeIds = executor.list(String.class, idQuery, "active");   // returns one String per row
     * }</pre>
     *
     * @param <T> the target type for list elements
     * @param targetClass the target class for result conversion (entity class with getter/setter methods, Map.class,
     *                   or supported basic types)
     * @param query the SQL query string with ? parameter placeholders
     * @param parameters the parameter values to bind to the query
     * @return a List containing all query results converted to the target type, empty list if no results
     * @throws IllegalArgumentException if {@code query} is null or empty, if any positional parameter is an untyped null (wrap SQL nulls in a
     *         typed {@code QueryParameterValue}), or if a returned row's value count differs from the result schema's field count
     *         (except for {@code FieldValueList} rows)
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if the result has a schema and no DML affected-row count, and its reported row count exceeds
     *         {@link Integer#MAX_VALUE}
     * @see #execute(String, Object...)
     * @see #toList(TableResult, Class)
     */
    public final <T> List<T> list(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, ArithmeticException {
        return toList(execute(query, parameters), targetClass);
    }

    /**
     * Queries a BigQuery table and returns results as a Stream using a condition.
     * <p>
     * This method performs a SELECT query on the table corresponding to the target class
     * and returns the results as a Stream of objects. Every column mapped to a property of the
     * target class is selected (not {@code SELECT *}).
     * The query job is submitted and awaited before this method returns. Row iteration and conversion
     * are deferred until the returned Stream is consumed.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Stream and process records
     * Condition condition = Filters.eq("status", "active");
     * Stream<Customer> customerStream = executor.stream(Customer.class, condition);   // query completed; row conversion is deferred
     *
     * customerStream
     *     .filter(c -> c.getOrderCount() > 10)
     *     .map(Customer::getEmail)
     *     .forEach(System.out::println);
     *
     * // Stream with aggregation (abacus Stream)
     * BigDecimal totalAmount = executor.stream(Order.class, Filters.eq("status", "completed"))
     *     .map(Order::getAmount)
     *     .reduce(BigDecimal.ZERO, BigDecimal::add);   // returns the summed amount
     *
     * // Avoid eagerly materialising converted rows
     * long count = executor.stream(Customer.class, Filters.between("createdDate", start, end))
     *     .count();                                    // returns the number of matching rows
     * }</pre>
     *
     * @param <T> the target type for stream elements
     * @param targetClass the entity class used both to derive the table name and to map result rows
     * @param whereClause the condition to filter records, or {@code null} to select all rows
     * @return a Stream containing all matching records converted to the target type; later page-fetch and row-conversion failures are raised during stream traversal (including an {@link IllegalArgumentException} for a row whose value count differs from the result schema's field count)
     * @throws IllegalArgumentException if {@code targetClass} is null or declares no selectable property, or if {@code whereClause} has a
     *         null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL builder
     * @throws RuntimeException if BigQuery rejects the SQL or query job, or the calling thread is interrupted while waiting for the job
     * @see com.landawn.abacus.query.Filters
     * @see #stream(Class, Collection, Condition)
     */
    public <T> Stream<T> stream(final Class<T> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        return stream(targetClass, null, whereClause);
    }

    /**
     * Queries specific columns from a BigQuery table and returns results as a Stream.
     * <p>
     * This method performs a SELECT query on specified columns of the table corresponding
     * to the target class and returns the results as a Stream of objects. If selectPropNames
     * is null or empty, all columns are selected. The query job completes before this method returns;
     * row iteration and conversion are deferred until the Stream is consumed.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Stream specific columns
     * Collection<String> columns = Arrays.asList("customerId", "email");
     * Condition condition = Filters.eq("status", "active");
     *
     * List<String> emails = executor.stream(Customer.class, columns, condition)
     *     .map(Customer::getEmail)
     *     .filter(email -> email.endsWith("@example.com"))
     *     .toList();                                   // returns the matching emails as a List
     *
     * // Stream and group by (abacus Stream collector)
     * Map<String, List<Customer>> byStatus = executor.stream(Customer.class,
     *         Arrays.asList("customerId", "status"), Filters.isNotNull("status"))
     *     .groupTo(Customer::getStatus);              // returns a Map keyed by status
     * }</pre>
     *
     * @param <T> the target type for stream elements
     * @param targetClass the entity class used both to derive the table name and to map result rows
     * @param selectPropNames the collection of property/column names to select, or null for all columns
     * @param whereClause the condition to filter records, or {@code null} to select all rows
     * @return a Stream containing matching records for the selected columns converted to the target type; later page-fetch and row-conversion failures are raised during stream traversal (including an {@link IllegalArgumentException} for a row whose value count differs from the result schema's field count)
     * @throws IllegalArgumentException if {@code targetClass} is null; if {@code selectPropNames} contains a null, empty, or blank element;
     *         if {@code selectPropNames} is null or empty and {@code targetClass} declares no selectable property; or if {@code whereClause}
     *         has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL
     *         builder
     * @throws RuntimeException if BigQuery rejects the SQL or query job, or the calling thread is interrupted while waiting for the job
     * @see com.landawn.abacus.query.Filters
     * @see #stream(Class, String, Object...)
     */
    public <T> Stream<T> stream(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException {
        final SP sp = prepareQuery(targetClass, selectPropNames, whereClause);

        return streamTableResult(execute(sp), targetClass);
    }

    /**
     * Executes a custom BigQuery SQL query and returns results as a Stream.
     * <p>
     * This method executes the provided SQL query with parameter binding and returns
     * the results as a Stream of objects of the specified target type. Query execution is synchronous;
     * only result-row iteration and conversion are deferred until Stream consumption.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Stream query results
     * String sql = "SELECT * FROM customers WHERE status = ? AND created_date > ?";
     * Stream<Customer> stream = executor.stream(Customer.class, sql,
     *     "active", java.sql.Date.valueOf(LocalDate.now().minusMonths(6)));   // java.sql.Date binds as a native DATE parameter
     *
     * // Process stream with filtering and mapping (abacus Stream)
     * List<String> premiumEmails = stream
     *     .filter(c -> c.getOrderCount() > 100)
     *     .map(Customer::getEmail)
     *     .toList();                                   // returns the matching emails as a List
     *
     * // Stream for analytics
     * String analyticsSql = "SELECT order_date, SUM(amount) as total FROM orders " +
     *                       "WHERE order_date >= ? GROUP BY order_date";
     * executor.stream(Map.class, analyticsSql, java.sql.Date.valueOf(LocalDate.now().minusDays(30)))
     *     .forEach(row -> System.out.println(row.get("order_date") + ": " + row.get("total")));
     * }</pre>
     *
     * @param <T> the target type for stream elements
     * @param targetClass the target class for result conversion (entity class with getter/setter methods, Map.class,
     *                   or supported basic types)
     * @param query the SQL query string with ? parameter placeholders
     * @param parameters the parameter values to bind to the query
     * @return a Stream containing all query results converted to the target type; later page-fetch and row-conversion failures are raised during stream traversal (including an {@link IllegalArgumentException} for a row whose value count differs from the result schema's field count, except for {@code FieldValueList} rows)
     * @throws IllegalArgumentException if {@code query} is null or empty, or any positional parameter is an untyped null (wrap SQL nulls in a
     *         typed {@code QueryParameterValue})
     * @throws RuntimeException if BigQuery rejects the SQL or query job, or the calling thread is interrupted while waiting for the job
     * @see #execute(String, Object...)
     * @see Stream
     */
    public final <T> Stream<T> stream(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        return streamTableResult(execute(query, parameters), targetClass);
    }

    private static <T> Stream<T> streamTableResult(final TableResult tableResult, final Class<T> targetClass) {
        // Pass the result schema instead of null: the null path falls back to the reflective
        // FieldValueList.schema accessor, which is unavailable on some library versions.
        final FieldList fields = tableResult.getSchema() == null ? null : tableResult.getSchema().getFields();
        final Function<? super FieldValueList, ? extends T> mapper = createRowMapper(targetClass, fields);

        return Stream.of(tableResult.iterateAll()).map(mapper);
    }

    /**
     * Executes a BigQuery job using the provided configuration and returns results as a Stream.
     * <p>
     * This method provides direct access to BigQuery's QueryJobConfiguration for advanced
     * query scenarios requiring specific job settings like query priority, labels, or
     * custom timeout configurations.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Advanced query with custom job configuration
     * QueryJobConfiguration config = QueryJobConfiguration.newBuilder(
     *     "SELECT * FROM customers WHERE status = 'active'")
     *     .setUseLegacySql(false)
     *     .setPriority(QueryJobConfiguration.Priority.INTERACTIVE)
     *     .setMaximumBytesBilled(10000000L)
     *     .setLabels(Map.of("environment", "production"))
     *     .build();
     *
     * Stream<Customer> stream = executor.stream(Customer.class, config);   // query completed; row conversion is deferred
     * long count = stream.count();                                         // returns the number of rows produced by the job
     *
     * // Query with caching disabled
     * QueryJobConfiguration noCacheConfig = QueryJobConfiguration.newBuilder(
     *     "SELECT * FROM realtime_data")
     *     .setUseQueryCache(false)
     *     .build();
     *
     * executor.stream(Map.class, noCacheConfig)
     *     .forEach(System.out::println);
     * }</pre>
     *
     * @param <T> the target type for stream elements
     * @param targetClass the target class for result conversion (entity class with getter/setter methods, Map.class,
     *                   or basic single value types)
     * @param queryConfig the BigQuery QueryJobConfiguration with query and job settings; must not be {@code null}
     * @return a Stream containing all query results converted to the target type; later page-fetch and row-conversion failures are raised during stream traversal (including an {@link IllegalArgumentException} for a row whose value count differs from the result schema's field count, except for {@code FieldValueList} rows)
     * @throws IllegalArgumentException if {@code queryConfig} is {@code null}
     * @throws RuntimeException if BigQuery rejects {@code queryConfig} or its query job, the job fails or is cancelled, or the calling thread
     *         is interrupted while waiting for the job
     * @see QueryJobConfiguration
     * @see #stream(QueryJobConfiguration)
     */
    public final <T> Stream<T> stream(final Class<T> targetClass, final QueryJobConfiguration queryConfig) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(queryConfig, cs.queryConfig);

        if (logger.isDebugEnabled()) {
            logger.debug("Executing query: {}", queryConfig.getQuery());
        }

        try {
            final TableResult tableResult = bigQuery.query(queryConfig);
            // Pass the result schema instead of null: the null path falls back to the reflective
            // FieldValueList.schema accessor, which is unavailable on some library versions.
            final FieldList fields = tableResult.getSchema() == null ? null : tableResult.getSchema().getFields();
            final Function<? super FieldValueList, ? extends T> mapper = createRowMapper(targetClass, fields);

            return Stream.of(tableResult.iterateAll()).map(mapper);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ExceptionUtil.toRuntimeException(e, true);
        } catch (final JobException e) {
            throw ExceptionUtil.toRuntimeException(e, true);
        }
    }

    /**
     * Executes a BigQuery job and returns raw results as a Stream of FieldValueList.
     * <p>
     * This method provides direct access to BigQuery's native result format without
     * automatic conversion. This is useful when you need full control over result
     * processing or when working with complex nested data structures.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Stream raw FieldValueList for custom processing
     * QueryJobConfiguration config = QueryJobConfiguration.newBuilder(
     *     "SELECT * FROM customers")
     *     .build();
     *
     * Stream<FieldValueList> rawStream = executor.stream(config);   // query completed; raw-row iteration is deferred
     *
     * rawStream.forEach(row -> {
     *     // Access fields by index or name
     *     String id = row.get("customer_id").getStringValue();
     *     String name = row.get("name").getStringValue();
     *     System.out.println(id + ": " + name);
     * });
     *
     * // Handle complex nested structures
     * QueryJobConfiguration nestedConfig = QueryJobConfiguration.newBuilder(
     *     "SELECT id, STRUCT(name, email) as contact FROM customers")
     *     .build();
     *
     * executor.stream(nestedConfig)
     *     .forEach(row -> {
     *         FieldValueList contactStruct = (FieldValueList) row.get("contact").getValue();
     *         // Process nested structure
     *     });
     * }</pre>
     *
     * @param queryConfig the BigQuery QueryJobConfiguration with query and job settings; must not be {@code null}
     * @return a Stream containing raw FieldValueList objects from the query results; later page-fetch and row-conversion failures are raised during stream traversal
     * @throws IllegalArgumentException if {@code queryConfig} is {@code null}
     * @throws RuntimeException if BigQuery rejects {@code queryConfig} or its query job, the job fails or is cancelled, or the calling thread
     *         is interrupted while waiting for the job
     * @see QueryJobConfiguration
     * @see FieldValueList
     * @see #stream(Class, QueryJobConfiguration)
     */
    public final Stream<FieldValueList> stream(final QueryJobConfiguration queryConfig) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(queryConfig, cs.queryConfig);

        if (logger.isDebugEnabled()) {
            logger.debug("Executing query: {}", queryConfig.getQuery());
        }

        try {
            return Stream.of(bigQuery.query(queryConfig).iterateAll());
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ExceptionUtil.toRuntimeException(e, true);
        } catch (final JobException e) {
            throw ExceptionUtil.toRuntimeException(e, true);
        }
    }

    /**
     * Executes a generated statement and its positional parameters.
     *
     * @throws IllegalArgumentException if the SQL is empty or a parameter is an untyped null or has an unsupported value
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the SQL, the query job fails or is cancelled, or the calling thread
     *         is interrupted while waiting for its result
     */
    private TableResult execute(final SP sp) throws IllegalArgumentException, RuntimeException {
        return executeQuery(sp.query(), buildQueryParameterValue(sp.parameters()));
    }

    /**
     * Submits an arbitrary BigQuery SQL statement (SELECT/DML/DDL) as a query job with positional
     * parameters and blocks the calling thread until it completes.
     * <p>
     * Parameters are bound positionally to {@code ?} placeholders and converted to {@link QueryParameterValue}s by the rules
     * under <i>Parameter Binding</i> in the class documentation. The job runs synchronously through
     * {@link BigQuery#query(QueryJobConfiguration, com.google.cloud.bigquery.BigQuery.JobOption...)};
     * an {@link InterruptedException} during the wait is rethrown as a {@link RuntimeException}
     * after the thread's interrupt flag is restored, while a {@link JobException} (failed/cancelled
     * job) or {@code BigQueryException}, both {@link RuntimeException}s, propagates unchanged, so callers can catch it by type.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // SELECT (java.sql.Date binds as a native DATE parameter; a raw LocalDate would bind as STRING)
     * TableResult result = executor.execute(
     *     "SELECT * FROM customers WHERE status = ? AND created_date > ?",
     *     "active", java.sql.Date.valueOf(LocalDate.now().minusMonths(6)));   // returns a TableResult holding the selected rows
     *
     * // DML (returned TableResult exposes the affected-row count via getNumDmlAffectedRows())
     * TableResult updated = executor.execute(
     *     "UPDATE customers SET status = ? WHERE last_order_date < ?",
     *     "inactive", java.sql.Date.valueOf(LocalDate.now().minusYears(1)));   // returns a TableResult; getNumDmlAffectedRows() is the affected-row count
     *
     * // DDL (no parameters; returned TableResult has no schema)
     * executor.execute("CREATE TABLE IF NOT EXISTS test_table (id STRING, name STRING)");   // returns a TableResult
     * }</pre>
     *
     * @param query the SQL statement with {@code ?} positional placeholders; must not be {@code null}
     * @param parameters values bound to the placeholders, in order; may be omitted entirely if the
     *                   statement has no parameters
     * @return the {@link TableResult} returned by BigQuery; for SELECT statements this contains the
     *         rows, for DML the affected-row count via {@link TableResult#getNumDmlAffectedRows()} (not
     *         {@link TableResult#getTotalRows()}, which the client sets to that count, on a result that carries a schema, when the
     *         statement completes within the initial {@code jobs.query} call or results are read in the Arrow format, and
     *         otherwise to the server's result-set row count; {@link #toList(TableResult, Class)} and
     *         {@link #extractData(TableResult, Class)} do not take it as a row count when a DML count is present), for DDL
     *         a result with no schema
     * @throws IllegalArgumentException if {@code query} is null or empty, or any positional parameter is an untyped null (wrap SQL nulls in a
     *         typed {@code QueryParameterValue})
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the SQL, the query job fails or is cancelled, or the calling thread
     *         is interrupted while waiting for its result
     * @see #stream(Class, String, Object...)
     * @see #list(Class, String, Object...)
     */
    public final TableResult execute(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        N.checkArgument(Strings.isNotEmpty(query), "Provided query is null or empty");
        return executeQuery(query, buildQueryParameterValue(parameters));
    }

    private TableResult executeQuery(final String query, final List<QueryParameterValue> values) throws IllegalArgumentException, RuntimeException {
        N.checkArgument(Strings.isNotEmpty(query), "Provided query is null or empty");

        if (logger.isDebugEnabled()) {
            logger.debug("Executing query: {}", query);
        }
        final QueryJobConfiguration queryConfig = QueryJobConfiguration.newBuilder(query).setPositionalParameters(values).build();

        try {
            return bigQuery.query(queryConfig);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ExceptionUtil.toRuntimeException(e, true);
        } catch (final JobException e) {
            throw ExceptionUtil.toRuntimeException(e, true);
        }
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if {@code targetClass} is null or has no selectable properties, a selected property name is null or blank, or
     *         {@code whereClause} cannot be represented by the SQL builder
     */
    private SP prepareQuery(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause) throws IllegalArgumentException {
        return prepareQuery(targetClass, selectPropNames, whereClause, 0);
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if {@code targetClass} is null or has no selectable properties, a selected property name is null or blank, or
     *         {@code whereClause} cannot be represented by the SQL builder
     */
    private SP prepareQuery(final Class<?> targetClass, final Collection<String> selectPropNames, final Condition whereClause, final int count)
            throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        final boolean isNonNullCond = whereClause != null;
        final boolean hasSelectedProperties = N.notEmpty(selectPropNames);
        SqlBuilder sqlBuilder = null;

        switch (namingPolicy) {
            case SNAKE_CASE:
                if (!hasSelectedProperties) {
                    sqlBuilder = PSC.selectFrom(targetClass);
                } else {
                    sqlBuilder = PSC.select(selectPropNames);
                }

                break;

            case SCREAMING_SNAKE_CASE:
                if (!hasSelectedProperties) {
                    sqlBuilder = PAC.selectFrom(targetClass);
                } else {
                    sqlBuilder = PAC.select(selectPropNames);
                }

                break;

            case CAMEL_CASE:
                if (!hasSelectedProperties) {
                    sqlBuilder = PLC.selectFrom(targetClass);
                } else {
                    sqlBuilder = PLC.select(selectPropNames);
                }

                break;

            default:
                throw new IllegalStateException("Unsupported naming policy: " + namingPolicy);
        }

        final SP sp = buildSql(sqlBuilder, builder -> {
            if (hasSelectedProperties) {
                builder.from(targetClass);
            }

            if (isNonNullCond) {
                builder.where(whereClause);
            }

            if (count > 0) {
                builder.limit(count);
            }
        });

        // PSC/PAC/PLC are configured with IdentifierQuote.BACKTICK, so generated aliases already
        // use GoogleSQL syntax while quote characters inside caller-supplied expressions are untouched.
        return sp;
    }

    /**
     * Completes and builds an executor-owned builder, releasing it if configuration fails before build().
     * <p>
     * Scope boundary: the builder-creation call (e.g. {@code PSC.insert(entity)}, {@code PSC.select(props)}) is
     * evaluated as an argument before this method executes, so a creation-time failure never reaches this wrapper.
     * Release-on-failure for creation-time errors is the Dsl factory's responsibility: the factories validate and
     * snapshot their arguments before acquiring the pooled StringBuilder, and release any builder they already
     * allocated if their remaining set-up fails (pinned by {@code BigQueryExecutorTest}, so a dependency upgrade that
     * breaks this contract fails the tests). This wrapper guarantees release for
     * completion-time failures: {@code into}/{@code set}/{@code where}/{@code from}/{@code limit} and the terminal
     * {@code build()}.
     *
     * @throws RuntimeException if completing or building the statement fails
     */
    private static SP buildSql(final SqlBuilder builder, final Consumer<SqlBuilder> complete) throws RuntimeException {
        try {
            complete.accept(builder);
            return builder.build();
        } catch (final RuntimeException | Error e) {
            try {
                // Callers never receive this builder. Its terminal build releases the pooled buffer even if
                // incomplete; if already released, its closed-state guard prevents another decrement.
                builder.build();
            } catch (final RuntimeException | Error cleanupFailure) {
                // Preserve the original configuration/build failure over an incomplete or closed-builder failure.
            }

            throw e;
        }
    }

    private static final Function<Object, QueryParameterValue> defaultQueryParameterCreator = value -> {
        final Type<?> type = Type.of(value.getClass());

        if (type.isArray() || type.isCollection() || type.isMap() || type.isBean()) {
            return QueryParameterValue.json(N.toJson(value));
        } else {
            return QueryParameterValue.string(N.stringOf(value));
        }
    };

    private static final Map<Class<?>, Function<Object, QueryParameterValue>> queryParameterMap = new HashMap<>();

    static {
        queryParameterMap.put(String.class, value -> QueryParameterValue.string((String) value));
        queryParameterMap.put(Boolean.class, value -> QueryParameterValue.bool((Boolean) value));
        queryParameterMap.put(Character.class, value -> QueryParameterValue.string(value.toString()));
        queryParameterMap.put(Byte.class, value -> QueryParameterValue.int64(((Number) value).intValue()));
        queryParameterMap.put(Short.class, value -> QueryParameterValue.int64(((Number) value).intValue()));
        queryParameterMap.put(Integer.class, value -> QueryParameterValue.int64(((Number) value).intValue()));
        queryParameterMap.put(Long.class, value -> QueryParameterValue.int64(((Number) value).longValue()));
        queryParameterMap.put(Float.class, value -> QueryParameterValue.float64(Numbers.toFloat(value)));
        queryParameterMap.put(Double.class, value -> QueryParameterValue.float64(Numbers.toDouble(value)));
        queryParameterMap.put(BigDecimal.class, value -> QueryParameterValue.bigNumeric((BigDecimal) value));

        queryParameterMap.put(java.util.Date.class, value -> QueryParameterValue.timestamp(TimeUnit.MILLISECONDS.toMicros(((java.util.Date) value).getTime())));

        queryParameterMap.put(java.sql.Date.class, value -> QueryParameterValue.date(value.toString()));
        // java.sql.Time.toString() renders only HH:mm:ss; append the actual millisecond component
        // (floorMod guards pre-epoch values) instead of a hard-coded ".000000" that would discard it.
        // SQL parameter text requires ASCII digits even when the JVM's formatting locale uses another digit set.
        queryParameterMap.put(java.sql.Time.class,
                value -> QueryParameterValue.time(String.format(Locale.ROOT, "%s.%03d000", value, Math.floorMod(((java.sql.Time) value).getTime(), 1000L))));
        queryParameterMap.put(java.sql.Timestamp.class, value -> QueryParameterValue.timestamp(toMicros((java.sql.Timestamp) value)));

        // com.google.cloud.Date.toString() is String.format("%04d-%02d-%02d") in the JVM's formatting locale. WHY: under a locale
        // with other digits (ar-EG, fa-IR, th-TH-u-nu-thai) it rendered non-ASCII digits, which QueryParameterValue.date rejects,
        // so every com.google.cloud.Date parameter failed; format the fields with ASCII digits, as for java.sql.Time above.
        queryParameterMap.put(com.google.cloud.Date.class, value -> {
            final com.google.cloud.Date date = (com.google.cloud.Date) value;
            return QueryParameterValue.date(String.format(Locale.ROOT, "%04d-%02d-%02d", date.getYear(), date.getMonth(), date.getDayOfMonth()));
        });
        queryParameterMap.put(com.google.cloud.Timestamp.class, value -> {
            // Preserve microsecond precision: toDate() truncates to milliseconds, silently losing the
            // micro component that BigQuery TIMESTAMP carries (a WHERE equality on a value read back
            // from BigQuery could then fail to match).
            final com.google.cloud.Timestamp ts = (com.google.cloud.Timestamp) value;
            return QueryParameterValue.timestamp(TimeUnit.SECONDS.toMicros(ts.getSeconds()) + ts.getNanos() / 1_000L);
        });

        queryParameterMap.put(byte[].class, value -> QueryParameterValue.bytes((byte[]) value));
    }

    private static long toMicros(final java.sql.Timestamp timestamp) {
        return TimeUnit.MILLISECONDS.toMicros(timestamp.getTime()) + (timestamp.getNanos() % 1_000_000) / 1000;
    }

    /**
     * Converts an array of Java values into a list of BigQuery {@link QueryParameterValue}s
     * suitable for positional parameter binding in {@code QueryJobConfiguration.Builder#setPositionalParameters}.
     *
     * <p>Conversion rules (applied per element, in order):</p>
     * <ol>
     *   <li>Elements that are already {@link QueryParameterValue} instances are passed through
     *       unchanged.</li>
     *   <li>{@code null} elements raise {@link IllegalArgumentException} &mdash; BigQuery requires
     *       the SQL type of a {@code NULL} parameter to be known, so callers must wrap nulls in a
     *       {@code QueryParameterValue} of the appropriate type.</li>
     *   <li>Strings, primitives and their boxed counterparts, {@link BigDecimal},
     *       {@code java.util.Date}, {@code java.sql.Date}/{@code Time}/{@code Timestamp},
     *       {@code com.google.cloud.Date}, {@code com.google.cloud.Timestamp}, {@link Range}, and {@code byte[]}
     *       are mapped to their canonical BigQuery types ({@link BigDecimal} to {@code BIGNUMERIC}, see <i>Parameter Binding</i>
     *       in the class documentation); a {@link java.util.Calendar} binds as a {@code TIMESTAMP}, like {@code java.util.Date};
     *       a {@link ByteBuffer} binds its remaining bytes as
     *       {@code BYTES} without changing its position. {@code java.sql.Time} preserves milliseconds in its
     *       native {@code TIME} parameter, using ASCII digits regardless of the JVM's formatting locale.</li>
     *   <li>Arrays, collections, maps, and beans are serialised to JSON via
     *       {@link QueryParameterValue#json(String)}. BigQuery does not coerce a {@code JSON} parameter to an {@code ARRAY} or
     *       {@code STRUCT}; for such a column bind {@code QueryParameterValue.array(...)} or {@code QueryParameterValue.struct(...)}
     *       instead.</li>
     *   <li>Any other scalar (e.g. {@code java.time} types such as {@code LocalDate}, enums,
     *       {@code UUID}) is bound as a {@code STRING} parameter from its string form.</li>
     * </ol>
     *
     * <p>Package-private: the public SQL methods ({@link #execute(String, Object...)}, {@link #list(Class, String, Object...)},
     * {@link #query(Class, String, Object...)}, {@link #stream(Class, String, Object...)}, ...) bind their {@code parameters}
     * through it, as described under <i>Parameter Binding</i> in the class documentation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // From the public API: "John" binds as STRING, 25 as INT64, and LocalDate as STRING (use java.sql.Date for a native DATE)
     * executor.execute("SELECT * FROM customers WHERE name = ? AND age = ? AND created_date = ?", "John", 25, LocalDate.now());
     * }</pre>
     *
     * @param parameters the values to convert; may be {@code null} or empty
     * @return a list of {@link QueryParameterValue}s in the same order as {@code parameters}, or
     *         {@link N#emptyList()} when {@code parameters} is {@code null} or empty
     * @throws IllegalArgumentException if any element of {@code parameters} is {@code null} (wrap SQL nulls in a {@link QueryParameterValue})
     * @throws RuntimeException if a parameter converter fails, including serialization of a parameter to JSON or conversion of its value to the
     *         required BigQuery type
     * @see QueryParameterValue
     * @see #execute(String, Object...)
     */
    static List<QueryParameterValue> buildQueryParameterValue(final Object... parameters) throws IllegalArgumentException, RuntimeException {
        if (N.isEmpty(parameters)) {
            return N.emptyList();
        }

        for (final Object param : parameters) {
            N.checkArgument(param != null, "Null query parameters must be wrapped in QueryParameterValue so the SQL type is known");
        }

        final List<QueryParameterValue> queryParameterValues = new ArrayList<>(parameters.length);

        for (final Object param : parameters) {
            queryParameterValues.add(toQueryParameterValue(param));
        }

        return queryParameterValues;
    }

    private static List<QueryParameterValue> buildQueryParameterValue(final Collection<?> parameters) throws IllegalArgumentException, RuntimeException {
        if (N.isEmpty(parameters)) {
            return N.emptyList();
        }

        for (final Object param : parameters) {
            N.checkArgument(param != null, "Null query parameters must be wrapped in QueryParameterValue so the SQL type is known");
        }

        final List<QueryParameterValue> queryParameterValues = new ArrayList<>(parameters.size());

        for (final Object param : parameters) {
            queryParameterValues.add(toQueryParameterValue(param));
        }

        return queryParameterValues;
    }

    private static QueryParameterValue toQueryParameterValue(final Object param) {
        if (param instanceof final QueryParameterValue qpv) {
            return qpv;
        } else if (param instanceof final ByteBuffer buffer) {
            // Bind the remaining bytes without moving the caller's position. (A ByteBuffer is not a
            // byte[] key in queryParameterMap - its runtime class is HeapByteBuffer etc. - and its
            // abacus string form is empty, so the STRING fallback would silently bind "".)
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return QueryParameterValue.bytes(bytes);
        } else if (param instanceof final java.util.Calendar calendar) {
            // A TIMESTAMP cell is read into a Calendar property, but a Calendar (GregorianCalendar etc. are no
            // queryParameterMap keys) fell through to the STRING fallback, whose text ends in a bracketed zone id
            // ("...-08:00[America/Los_Angeles]") that BigQuery cannot coerce to TIMESTAMP: writing such a property
            // back (insert/update) or comparing with it failed. Bind it as java.util.Date is bound.
            return QueryParameterValue.timestamp(TimeUnit.MILLISECONDS.toMicros(calendar.getTimeInMillis()));
        } else if (param instanceof final Range range) {
            // Range is an abstract AutoValue class (runtime class AutoValue_Range), so it is not matched by
            // queryParameterMap.get(param.getClass()) and otherwise fell through to STRING with AutoValue debug text.
            return QueryParameterValue.range(range);
        }

        return queryParameterMap.getOrDefault(param.getClass(), defaultQueryParameterCreator).apply(param);
    }

    private static FieldList tryGetSchema(final FieldValueList fieldValueList) {
        if (fieldValueList == null) {
            return null;
        }

        final java.lang.reflect.Field schemaField = schemaFieldOfFieldList;
        if (schemaField == null) {
            return null;
        }

        try {
            return (FieldList) schemaField.get(fieldValueList);
        } catch (final IllegalAccessException e) {
            logger.warn("Unexpected: schema field of 'FieldValueList' became inaccessible; disabling reflection-based schema access", e);
            schemaFieldOfFieldList = null;
            return null;
        }
    }

    /**
     * Extracts the {@link FieldList} backing a {@link FieldValueList} by reflectively reading the
     * library-private {@code FieldValueList.schema} field.
     *
     * <p>The reflective accessor is resolved once in a static initialiser; if the BigQuery client
     * library hides or removes the field, that initialiser silently disables the accessor and
     * <i>this method then fails</i> with {@link IllegalArgumentException} when it validates the
     * captured accessor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * TableResult result = executor.execute("SELECT * FROM dataset.table");
     * FieldValueList row = result.getValues().iterator().next();
     * FieldList schema = BigQueryExecutor.getSchema(row);
     * }</pre>
     *
     * @param fieldValueList the row whose schema to extract; must not be {@code null}
     * @return the {@link FieldList} describing the columns of {@code fieldValueList}
     * @throws IllegalArgumentException if {@code fieldValueList} is {@code null}, or if the reflective accessor was not available at class-init
     *         time (e.g. on a future BigQuery client library version that removes the {@code schema} field), or if the row has no schema
     *         attached
     * @throws RuntimeException if the accessor was available at class-init but became inaccessible at call time (the accessor is also disabled
     *         for subsequent calls in that case)
     * @see FieldList
     * @see FieldValueList
     */
    static FieldList getSchema(final FieldValueList fieldValueList) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(fieldValueList, cs.fieldValueList);
        // Capture the volatile accessor once. Another thread may disable the shared accessor after
        // an IllegalAccessException; reading the field twice could otherwise pass the null check and
        // then dereference null.
        final java.lang.reflect.Field schemaField = schemaFieldOfFieldList;
        N.checkArgNotNull(schemaField, "Can't get schema of 'FieldValueList' by java reflect api");

        FieldList fields = null;

        try {
            fields = (FieldList) schemaField.get(fieldValueList);
        } catch (final IllegalAccessException e) {
            logger.warn("Unexpected: schema field of 'FieldValueList' became inaccessible; disabling reflection-based schema access", e);
            schemaFieldOfFieldList = null;
            throw ExceptionUtil.toRuntimeException(e, true);
        }

        N.checkArgNotNull(fields, "No schema is attached to the supplied FieldValueList; use an overload that takes an explicit FieldList or Schema");

        return fields;
    }

}
