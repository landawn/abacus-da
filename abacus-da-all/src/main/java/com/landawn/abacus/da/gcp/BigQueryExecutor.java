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

import static com.landawn.abacus.da.ValueWrappers.isObjectWrapperClass;
import static com.landawn.abacus.da.ValueWrappers.wrapElement;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.RandomAccess;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.DoubleAccumulator;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.regex.Pattern;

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
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.google.common.util.concurrent.AtomicDouble;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.ContainerTypes;
import com.landawn.abacus.da.DottedPaths;
import com.landawn.abacus.da.JsonBuffers;
import com.landawn.abacus.da.NumberText;
import com.landawn.abacus.da.RowContainers;
import com.landawn.abacus.da.StoredJson;
import com.landawn.abacus.da.TypedJson;
import com.landawn.abacus.da.ValueWrappers;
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
import com.landawn.abacus.util.BiMap;
import com.landawn.abacus.util.ByteList;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Dates;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.Fraction;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.MutableDouble;
import com.landawn.abacus.util.MutableFloat;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Numbers;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.SK;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.u;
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
 * dry-run cost estimation. For those, obtain the underlying client via {@link #bigQuery()}: call
 * direct client APIs such as {@code bigQuery.insertAll(...)} or the dataset/table administrative
 * methods, or build the appropriate {@code JobConfiguration} (for example a {@code LoadJobConfiguration}
 * or {@code QueryJobConfiguration.newBuilder(sql).setDryRun(true).build()}) and submit it via
 * {@code bigQuery.create(JobInfo.of(...))} (do <b>not</b> pass a dry-run
 * {@code QueryJobConfiguration} to {@code bigQuery.query(...)}, which rejects dry-run
 * configurations with {@link UnsupportedOperationException}).</p>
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
 *       {@code @Table(name = "mydataset.customer")} or {@code @Table(name = "`my-project.mydataset.customer`")}; it is emitted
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
 * {@link QueryParameterValue} (a {@code QueryParameterValue} itself is bound as is, and an untyped {@code null} is rejected
 * with {@link IllegalArgumentException}, since BigQuery must know the SQL type of a {@code NULL} parameter) by these rules (e.g. {@code String},
 * {@code Boolean}, integer/floating-point primitives and their boxed equivalents,
 * {@link BigDecimal}, {@code java.util.Date}/{@code java.sql.*}, {@code com.google.cloud.Date},
 * {@code com.google.cloud.Timestamp}, {@link Range}, {@code java.util.Calendar} (as a {@code TIMESTAMP}), {@code byte[]}, and
 * {@link java.nio.ByteBuffer} (its remaining bytes) are mapped to their native BigQuery types; arrays, collections, maps,
 * and beans are serialised to a {@code JSON} parameter, which BigQuery does not coerce to an {@code ARRAY} or {@code STRUCT}
 * (bind {@code QueryParameterValue.array(...)}/{@code struct(...)} for such a column); any other scalar &mdash;
 * including {@code java.time} types such as {@code LocalDate}/{@code LocalDateTime}/{@code Instant},
 * enums, {@code UUID} and {@code BigInteger} &mdash; is bound as a {@code STRING} parameter, so use
 * {@code java.sql.Date}/{@code java.sql.Timestamp} to bind native DATE/TIMESTAMP values).
 * A value wrapper ({@code Optional}, {@code Nullable}, {@code Holder}, or a primitive optional such as {@code OptionalLong},
 * also one inside another) binds exactly as its content does, so {@code Optional.of(5L)} is an {@code INT64}. An empty primitive
 * optional binds a {@code NULL} of its own type. Any other empty wrapper carries no content type: it binds a {@code STRING}
 * {@code NULL}, except that {@link #insert(Object)} and {@link #update(Object)} take the type from the bean property's
 * declaration, so an empty {@code Optional<Long>} property writes an {@code INT64} {@code NULL}. A {@link ByteBuffer}
 * or any subclass such as {@link java.nio.MappedByteBuffer} supplies the {@code BYTES} type even when the wrapper
 * is empty. A declaration that names no SQL type, such as {@code Optional<Object>} or {@code Optional<Range>},
 * keeps the {@code STRING} {@code NULL}.
 * {@code java.sql.Time} binds as a native {@code TIME}, preserving milliseconds and using ASCII digits
 * independently of the JVM's formatting locale. A {@link BigDecimal} binds as {@code BIGNUMERIC}, which BigQuery does not
 * implicitly coerce to {@code NUMERIC}: it compares with a {@code NUMERIC} column, but inserting it into or assigning it to
 * one (including a {@code BigDecimal} property written by {@link #insert(Object)} or {@link #update(Object)}) is rejected;
 * for such a column bind {@code QueryParameterValue.numeric(value)}, write {@code CAST(? AS NUMERIC)}, or declare the
 * column {@code BIGNUMERIC}.</p>
 *
 * <h2>Result Value Conversion</h2>
 * <h3>Scalar cells</h3>
 * <p>BigQuery returns every scalar cell as text. When a row is mapped to a bean property or a single-value
 * type, {@code BYTES} cells (base64 text) are decoded for {@code byte[]}/{@link java.nio.ByteBuffer} targets and
 * {@code TIMESTAMP} cells (epoch seconds or microseconds) are decoded for date/time targets. Microsecond precision
 * is retained where the target supports it. Decimal seconds round to the nearest microsecond, with ties rounded
 * away from zero. Values outside the signed 64-bit microsecond range are rejected.
 * {@code java.util.Date} and {@code Calendar} retain milliseconds.
 * A scalar cell read into a collection or array of these classes supplies its only element, decoded the same way.
 * For a hand-built {@code TIMESTAMP} cell read into a date/time collection or array property, blank text
 * (including a JSON string containing only whitespace) leaves the property absent. SQL {@code NULL} also
 * supplies no container. The text {@code null} supplies one null element, an empty optional in a
 * {@code List<Optional<Instant>>}. Quoted decimal text retains the cell's epoch units, including explicit
 * microseconds. A bare number inside a JSON array uses milliseconds. With no date pattern, a plain or
 * JSON-quoted ISO timestamp supplies one element at each level of a nested container.
 * <p>
 * On a timestamp collection or array, {@link JsonXmlField#dateFormat()} and {@link JsonXmlField#timeZone()}
 * apply to nonnumeric date text in each element. Supported element types are {@code java.util.Date},
 * {@code java.util.Calendar}, {@code java.sql.Date}, {@code java.sql.Time}, {@code java.sql.Timestamp} and
 * {@code java.time.Instant}. Unsupported formatted element types are rejected. An omitted time zone uses
 * the enclosing bean's configured zone or the JVM default. A pattern declared with fastjson2's {@code JSONField}
 * or Jackson's {@code JsonFormat} applies too, as it does to a single date property. A number format does not
 * apply to these elements. If parsing a formatted timestamp in a {@code REPEATED} cell fails, the exception
 * identifies the field and zero-based element index and retains the original cause.
 * For a scalar cell of any other column type, a date format is supported only on a single date property. On a collection,
 * array or wrapper it causes an {@link UnsupportedOperationException}.
 * <p>
 * Base64 text from a BYTES, STRING or JSON column read into a {@link ByteBuffer}, including in a nested JSON value or key, produces
 * a readable buffer positioned at zero. The same source types are required when one scalar supplies
 * a buffer inside a collection, array or wrapper. In a JSON column, a quoted Base64 scalar is decoded after
 * removing its JSON quotes and escapes. An unquoted JSON {@code null} is treated as a SQL null
 * for a typed result. Raw text and {@code Object} targets retain their original text.
 * A {@code JSON} array read into a collection or object-array class ({@code queryForSingleValue(List.class, ...)}, or the
 * component of a {@code List[]} row) supplies its elements, and any other {@code JSON} value the only element. {@code STRING}
 * text stays the only element of a {@code List}, {@code Collection}, {@code Object[]} or {@code String[]} even if it starts
 * with a bracket.
 * A supplied map for a JSON object may mix native buffers and Base64 strings. Map-to-bean
 * conversion respects the JSON property's alias, visibility and format. Cyclic objects are rejected.
 * For a text target, a manually supplied {@link ByteBuffer} is encoded as Base64 from its
 * position to its limit without changing either. A supplied {@code byte[]} in a {@code BYTES}
 * field also gives Base64 text. This includes individual elements of a repeated field.
 * A local or zoned {@code java.time} target ({@code LocalDateTime}, {@code LocalDate}, {@code LocalTime}, {@code ZonedDateTime},
 * {@code OffsetDateTime}) receives the instant in the JVM default time zone, not in UTC, in which BigQuery displays it.
 * {@code TIME} cells ({@code HH:MM:SS[.ffffff]}) are decoded for {@code java.sql.Time} targets, retaining milliseconds, and
 * {@code DATE} cells ({@code YYYY-MM-DD}) for {@code java.sql.Date} and {@code com.google.cloud.Date} targets, the types a
 * {@code DATE} parameter binds from. A {@code java.sql.Date} is the start of the same calendar day in the JVM default time zone,
 * if it can represent that day there.
 * A {@code RANGE} cell is the exception to the text rule: the client returns it as a {@link Range}, which a {@code Range} or
 * {@code Object} target (also as the content of a value wrapper with an {@code Object} element, such as
 * {@code Optional<Object>}, {@code Nullable<Object>}, {@code Holder<Object>} or a raw {@code Optional} row class) and the
 * untyped {@code Map}, {@code Collection} and {@code Object[]} rows receive as is, and which a {@code String}
 * or other {@code CharSequence} target receives as its {@code RANGE} literal, e.g. {@code [2020-01-01, 2020-12-31)}
 * ({@code UNBOUNDED} for an open bound). This holds for a {@code RANGE} column and for a {@code RANGE} field of a (non-{@code REPEATED}) {@code STRUCT}
 * column: the elements of a
 * {@code REPEATED RANGE} column, and a {@code RANGE} field of a {@code STRUCT} element of a {@code REPEATED} column, arrive from
 * the client as their literal text (e.g. {@code [2021-01-01, NULL)}, with {@code NULL} for an open bound), which the
 * untyped {@code Map}, {@code Collection} and {@code Object[]} rows keep as that {@code String}. A {@code Range} or {@code CharSequence}
 * element type of a bean property or of a single-value read (e.g. {@code List<Range>}, or
 * {@code queryForSingleValue(Range[].class, ...)}), and a {@code Range} or {@code CharSequence} property of a bean element,
 * parses it, so it receives a {@code Range}, or the literal in the form above.</p>
 *
 * <h3>Repeated columns and manually supplied records</h3>
 * <p>The same decoding applies to elements of typed collection and array bean properties for {@code REPEATED}
 * columns, including plain text or {@link FieldValueList} elements in a manually constructed repeated cell.
 * A repeated column can mix client records and manually supplied records, including wrapped
 * records. A bean or map accepts a map of schema field names, which may omit fields.
 * A positional record supplied to a bean, collection or array must contain exactly one value per
 * field in schema order, even when supplied as a one-shot iterable. For a record encoded as a JSON
 * array, the count applies before conversion to the requested collection, including a set.
 * The fields can be cell text, client cells or already decoded values. A typed property or
 * element can receive a wrapped record or field even if its declared wrapper differs from the
 * supplied one. A wrapped client cell keeps its timestamp units and the destination property's
 * configured formats. A hand-built scalar cell can hold an object array or iterable. For example, a
 * {@code List<Optional<Long>>} property decodes a client cell inside each present optional to a number.
 * <p>
 * The mapper rejects cycles in wrapper and client cell chains. It also checks for cycles through
 * materialized arrays, maps and collections when converting them to text or another type. Map keys,
 * set members and bidirectional map values can require structural hashing or comparison. Ordinary
 * {@code Object} slots can retain references unchanged.</p>
 *
 * <h3>Raw JSON and encoded records</h3>
 * <p>A text field annotated with {@code @JsonXmlField(isJsonRawValue = true)} retains supplied
 * JSON text, including an empty string. An absent wrapper yields {@code null}.
 * After native decoding, mutable beans, records and bean-class datasets use the JSON
 * writer for values that still need text conversion.
 * For example, an enum constant becomes a quoted JSON string.
 * <p>
 * An object encoded as text can use a bean property name or its column alias. Each
 * writable property supplied this way must resolve to a field in the schema. A
 * case-insensitive name match cannot override a different property's mapping.
 * When a typed map needs schema-based conversion, each name in the encoded object must be a schema field.
 * For example, an unknown key in a {@code STRUCT} containing a {@code TIMESTAMP} read as
 * {@code Map<String, Instant>} or {@code Map<String, List<Instant>>}, or a {@code DATE} read as
 * {@code Map<String, java.sql.Date>}, causes an {@link IllegalArgumentException}.
 * A map with a typed key may use the converted
 * key in place of a field name. To decode cell text, a client cell, nested fields or numbers needing
 * integral conversion under that key, exactly one distinct schema name must convert to it.
 * The same rule applies to a {@code byte[]} read as text, since the field type determines
 * whether the bytes represent a Base64 value or a numeric array.
 * Nulls, empty wrappers and decoded scalar values within range need no such lookup.</p>
 *
 * <h3>Integer range checks</h3>
 * <p>For an integral Java target, a manually supplied {@code INT64} number must be a
 * whole value within both the signed 64-bit range and the target's range. This includes
 * numbers inside typed lists, iterables, maps, arrays and beans, even when a scalar provides
 * the only element of a container. Numeric text supplied to a container is checked at the
 * same precision, including decimal and exponent forms. Formatted text is checked after scaling, so
 * {@code 100%} can supply a {@code Long} with a percent format and {@code 25%}
 * cannot. Floating-point accumulators are checked at their actual binary value.
 * For an encoded record, a bare {@code 1.0} or
 * {@code 1e0} is a whole number, while {@code 1.5} is rejected. Quoted integers in
 * positional records use integer text. Omitted elements and empty strings cannot
 * stand in for an integer. Use a bare {@code null} for a missing value. A nested object
 * must use a named target, since its fields can occur in any order. JSON fields retain
 * their own conversion rules.
 * <p>
 * With no number format, a scalar cell of a type other than {@code INT64} and {@code JSON} read into a collection of
 * integers must also hold whole numbers, as must each element of a {@code REPEATED} column. Decimal and exponent
 * notation work in singletons and encoded sequences, including nested sequences. For example, {@code [2.0,1e3]}
 * yields {@code [2,1000]}, while {@code 15e-1} causes a {@link NumberFormatException}. To bound the allocation
 * for a single expanded number, a nonzero value requiring more than 400 additional trailing zeros raises
 * {@link ArithmeticException} even for a {@code BigInteger} target.</p>
 *
 * <h3>Arrays and binary values</h3>
 * <p>A repeated field can supply a primitive array
 * from a sequence of text or client cells. For a {@code byte[]} target, each supplied number must
 * represent an integer from -128 through 127. Fractional and out-of-range numbers throw
 * {@link ArithmeticException}. An invalid byte in a manually supplied record causes an
 * {@link IllegalArgumentException} with the arithmetic exception as its cause.
 * A primitive array supplied to a collection property contributes one element per array entry,
 * even for a raw collection or {@code List<Object>}. A single binary {@code byte[]} supplies one
 * binary or untyped element, even when the payload is empty or the collection is wrapped.
 * An already decoded array, including a binary {@code byte[]}, keeps its contents. A {@link ByteBuffer}
 * can wrap a supplied {@code byte[]} directly. A {@code byte[]} target reads only a buffer's remaining
 * bytes without changing its position. In a supplied collection or map, an {@code Object} element receives the value of
 * a client cell just as it would in a client record. A repeated field supplied as an object array or
 * {@link Iterable} to an {@code Object} target retains an already decoded array or collection. Client
 * cells are unwrapped into a list, and a bare iterable is materialized in one pass.
 * An incompatible or cyclic manual record fails with {@link IllegalArgumentException}.
 * Errors decoding a repeated record identify the field and element index.</p>
 *
 * <h3>STRUCT cells</h3>
 * <p>A {@code REPEATED STRUCT} column mapped to a collection or array of beans maps each element
 * like a {@code STRUCT} bean property. A {@code STRUCT} cell mapped to a {@code Map} or {@code Collection} bean property
 * with typed elements (e.g. {@code Map<String, Long>} or {@code List<Long>}) is converted to those element types, and a
 * {@code Map} property with {@code String} keys and text, numeric or natively decoded values keeps the schema order of the
 * fields; structured
 * values in {@code Map<String, String>} or {@code List<String>} properties become JSON text. Native decoding also applies
 * to typed fields inside those containers and inside {@code REPEATED STRUCT} elements. For example, a {@code TIMESTAMP}
 * field can populate a {@code Map<String, Instant>} and a {@code BYTES} field a {@code Map<String, byte[]>} or
 * {@code List<ByteBuffer>}. A {@code STRUCT} cell mapped to a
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
 * {@link IllegalArgumentException}. The same native decoding applies to {@code Iterable<E>} elements or map values
 * read from a {@code STRUCT} with repeated fields. For example, {@code Map<String, Iterable<ByteBuffer>>}
 * receives readable buffers for repeated {@code BYTES} fields and {@code Map<String, Iterable<Instant>>}
 * receives the instants represented by repeated {@code TIMESTAMP} fields. A {@code STRUCT} field read into such an
 * {@code Iterable} as an array element, or as the element of a collection or map read from a {@code STRUCT} cell, is rejected
 * as a {@code STRUCT} cell is. A scalar cell or field cannot supply an {@code Iterable} and fails with
 * {@link IllegalArgumentException}. This also applies to a scalar {@code TIMESTAMP} in an encoded {@code STRUCT}.
 * Text containing a JSON array is read as that array.
 * A manually supplied {@code Iterable} that provides only one iterator is materialized once for an
 * {@code Iterable<T>} target, including inside a typed map, collection, array or value wrapper. Conversion
 * preserves the caller's containers, even if a later element is invalid. Already compatible containers
 * can be returned by reference. A JSON array element keeps its JSON kind during conversion. For example,
 * a bare JSON number for an {@link java.time.Instant} is an epoch in milliseconds. In an encoded {@code STRUCT},
 * quoted decimal text in a {@code TIMESTAMP} field follows the BigQuery client's epoch seconds convention,
 * including fractional seconds, also as the only element of a collection or array of a date/time class and for a
 * property with a date format. The schema takes precedence even when the digits match {@code yyyyMMdd}
 * or {@code long}. Use a {@code STRING} field for formatted digits such as {@code "20240102"} or a bare
 * JSON number for epoch milliseconds. A blank timestamp member supplies no collection or array.
 * In a repeated column each timestamp cell retains its own units, even alongside supplied Java date/time values.
 * A {@code REPEATED STRUCT} element mapped to
 * a collection or array element type, as in {@code List<List<Long>>}, becomes
 * a row of its field values in schema order. A nested {@code STRUCT} in a {@code List<Object>}
 * row is another list, and one in an {@code Object[]} row is another array.
 * A {@code STRUCT} cell or element mapped to a generic bean type (e.g. a {@code Box<Long>} property or a
 * {@code List<Box<java.time.Instant>>} element) is mapped with its type arguments. A (non-{@code REPEATED}) {@code STRUCT} cell
 * read into an array whose component type is a collection or map with a type argument other than {@code Object} (a
 * {@code String} map key aside; e.g. {@code List<Long>[]}, {@code Set<Long>[]} or {@code Map<String, Long>[]}), a generic bean
 * ({@code Box<Long>[]}), an {@code Iterable} of the kind above with a type argument ({@code Iterable<Long>[]}), or an array of
 * these ({@code List<Long>[][]}), holds one element per field, each read from its field's cell as a property of the component
 * type is (an {@code INT64} field gives a {@code List<Long>} element its {@code Long}), or failing as that property fails; an
 * array of any other component type (e.g. {@code Long[]}, {@code Instant[]}, {@code Long[][]} or {@code List<Object>[]})
 * decodes and converts each field to the component class. A property declared with a type variable
 * (e.g. {@code T value} of {@code Box<T>}, read through {@code class LongBox extends Box<Long>} or {@code Box<Long>}) is
 * decoded and converted to the type it is bound to, like any other typed property.</p>
 *
 * <h3>Formats, numbers and rows</h3>
 * <p>Scalar text that still needs property conversion uses the property's configured JSON/XML reader, including date/number
 * formats and time zones. Native {@code BYTES}, {@code TIMESTAMP}, {@code TIME} and {@code DATE} decoding takes precedence over text formats,
 * except that a {@code java.sql.Date} property with a date format reads a {@code DATE} cell with that format.
 * A target declared as {@link Number}, including a wrapped value or a typed container element, receives a {@link BigDecimal}
 * for decimal text that would lose significant digits as a {@code double}. A native {@code FLOAT64} cell containing
 * {@code NaN}, {@code Infinity} or {@code -Infinity} reads as the corresponding {@link Double}. Declare a concrete numeric
 * type to request a specific representation. When a typed map is read from JSON or a {@code STRUCT}, distinct names that convert to the
 * same key (such as {@code "1"} and {@code "01"} for a {@code Long} key) cause an {@link IllegalArgumentException}.
 * Other cells go through the standard abacus type conversion. Raw {@code Map}, {@code Collection} and
 * {@code Object[]} rows keep the raw cell values. A collection or map subclass that binds its element, key or value
 * type converts the corresponding cells or column names. A typed array row (e.g. {@code Long[]} or {@code byte[][]})
 * decodes and converts each cell to the array's component type.</p>
 *
 * <h3>Value wrappers</h3>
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
 * (e.g. {@code List<Optional<Long>>}) is converted like any typed collection, using the wrapped type for native decoding. A cell that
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
 *
 * <h3>Boolean targets</h3>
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
 *
 * <h3>REPEATED cells and raw client values</h3>
 * <p>A {@code REPEATED} cell is told apart from a {@code STRUCT} cell by its {@link FieldValue.Attribute#REPEATED} attribute
 * (the BigQuery client returns both as a {@link FieldValueList}). Its element values are unwrapped into a {@code List} for
 * untyped {@code Map}, {@code Collection} and {@code Object[]} rows (a {@code STRUCT} element becomes a {@code Map}), and are converted
 * as described above for typed bean properties, typed array, map or collection rows and single-value reads (e.g.
 * {@code queryForSingleValue(List.class, ...)} or {@code String[].class}); a {@link FieldValueList} target (a bean property,
 * {@code queryForSingleValue}/{@code queryForSingleNonNull(FieldValueList.class, ...)}, or the element of a
 * {@code FieldValueList[]} array row) receives the raw {@code REPEATED} value as the client decoded it.
 * A {@code List<FieldValueList>} property or {@code queryForSingleValue(FieldValueList[].class, ...)} over a
 * {@code REPEATED STRUCT} column receives each original record in order. A {@code FieldValueList}
 * inside a typed map or collection likewise receives the original repeated payload when available.
 * A manually supplied list is copied into a {@link FieldValueList}, retaining existing client cells.
 * Null, text, range and record elements are wrapped in the corresponding client cells.
 * A {@code FieldValueList} row type, as in {@code toList(result, FieldValueList.class)}, receives each row as the client returned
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
 * {@code @Table(name = "`order`")} or {@code @Column(name = "`from`")}: the quoted name is emitted as written in every generated statement,
 * including for a property name inside a raw {@code Filters.expr(...)} condition. Entity updates reject duplicate column
 * names even when they differ only in case or in backticks around a simple identifier.</p>
 * <p>A bean-typed property (a {@code STRUCT} column) without {@code @Column} is a sub-entity to the SQL builder: the generated
 * {@code SELECT}, {@code INSERT} and {@code UPDATE} statements leave it out, and a dotted path through it (in a condition, in
 * a raw {@code Filters.expr(...)} condition, or as a selected property name) is rendered with the table name of the
 * sub-entity's class: {@code homeAddress.city} of an {@code Address homeAddress} property becomes {@code address.city},
 * which BigQuery rejects or, if the table has an {@code address} column, silently reads from that column. Annotate such a
 * property with {@code @Column}: it is then in the generated column lists (its value binds as a JSON parameter, see
 * <i>Parameter Binding</i>), and {@code homeAddress.city} renders as {@code home_address.city} under {@code SNAKE_CASE}.
 * A dotted path does not use a {@code @Column} name, however ({@code @Column(name = "home_addr")} still renders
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

    // Buffer positions participate in equals and hashCode. Decode before building sets and maps.
    private static final TypedJson JSON_READER = TypedJson.forCells(JsonBuffers.READABLE);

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

        if (tmp != null && (tmp.getType() != FieldList.class || !ClassUtil.setAccessibleQuietly(tmp, true))) {
            tmp = null;
        }

        schemaFieldOfFieldList = tmp;
    }

    static {
        final BiFunction<FieldValueList, Class<?>, Object> converter = BigQueryExecutor::readRow;

        N.registerConverter(FieldValueList.class, converter);
    }

    private static final Dsl PSC = Dsl.forDialect(Dsl.PSC.sqlDialect().toBuilder().identifierQuote(IdentifierQuote.BACKTICK).build());
    private static final Dsl PAC = Dsl.forDialect(Dsl.PAC.sqlDialect().toBuilder().identifierQuote(IdentifierQuote.BACKTICK).build());
    private static final Dsl PLC = Dsl.forDialect(Dsl.PLC.sqlDialect().toBuilder().identifierQuote(IdentifierQuote.BACKTICK).build());

    // Strip backticks on simple path components only. A dot inside a quoted name is part of that name.
    private static final Pattern QUOTED_IDENTIFIER = Pattern.compile("(^|\\.)`([a-zA-Z_][a-zA-Z_0-9]*)`(?=\\.|$)");

    private final BigQuery bigQuery;
    private final Dsl sql;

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
        this.bigQuery = bigQuery;
        this.sql = switch (namingPolicy) {
            case SNAKE_CASE -> PSC;
            case SCREAMING_SNAKE_CASE -> PAC;
            case CAMEL_CASE -> PLC;
            default -> throw new IllegalArgumentException(
                    "Unsupported naming policy: " + namingPolicy + ". Only SNAKE_CASE, SCREAMING_SNAKE_CASE and CAMEL_CASE are supported");
        };
    }

    /**
     * Returns the underlying {@link BigQuery} client this executor was constructed with.
     * <p>
     * Use this to reach BigQuery features not surfaced by this executor &mdash; for example
     * streaming inserts via {@code bigQuery().insertAll(...)}, dry-run cost estimation via a
     * custom {@link QueryJobConfiguration} with {@code setDryRun(true)} submitted through
     * {@code bigQuery().create(JobInfo.of(...))}, or dataset/table administration.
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
     * An exact Java property name takes priority, preserving the aliases generated for a {@code SELECT}.
     * An exact {@code @Column} spelling comes next, before case- and underscore-insensitive spellings
     * such as {@code first_name} for {@code firstName}. Dotted columns can populate nested beans even when no top-level property
     * matches. Missing intermediate beans require a no-argument constructor. For nested records, read a
     * {@code STRUCT} column instead. When an accessor returns a defensive copy, the mapper writes it back
     * through the setter after assigning the leaf. The copy must preserve any fields from earlier columns. A getter-only
     * intermediate must expose the stored instance. When it returns null, the path is skipped. A path through a collection
     * (e.g. {@code addresses.city} for a {@code List<Address> addresses}) updates the current first element, creating one when
     * necessary. The element type can be fixed by a collection subclass. An update can reorder a set or priority queue.
     * Use a list when sibling columns must update the same member of a multi-element collection.
     * Builders apply columns in order. A complete column replaces earlier dotted updates to that property.
     * Subsequent dotted columns update the latest value, preserving the other members of a supplied collection.
     * A missing or empty collection receives a new element. Nested {@code STRUCT}
     * values are converted recursively, with the sub-schema of
     * their field in {@code fields}, into the property's declared type (including the element types of a {@code Map} or
     * {@code Collection} property such as {@code Map<String, Long>}, arguments fixed or reordered by a container subclass,
     * and the type arguments of a generic bean property such as {@code Box<Long>}). Raw target classes and nested beans
     * retain their declared bounds, so a property of type {@code T extends List<Long>} receives {@code Long} elements.
     * An {@code Object} or {@code Serializable}
     * property (the non-{@code Iterable} types a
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
     * date/time, {@code java.sql.Time}, {@code java.sql.Date} and {@code com.google.cloud.Date} properties as described under <i>Result Value Conversion</i> in
     * the class documentation.
     * A property declared with a type variable that {@code targetClass} binds (e.g. {@code T value} inherited by
     * {@code class LongBox extends Box<Long>}) is converted to the bound type.
     * Properties with no write target are ignored before decoding, whatever their {@code @JsonXmlField} direction.
     * These include getter-only properties on a mutable bean and computed properties that a record, constructor or
     * builder does not accept. This also applies to the last property of a dotted path and to the first property of
     * a dotted path into an immutable root.
     * A {@code targetClass} that is a {@code Map} (an {@code @Entity}-annotated {@code Map} subclass, which counts as a bean
     * class) receives one entry per column, using the key and value types bound by the class as in
     * {@link #toList(TableResult, Class)}. Its bean properties are not assigned.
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
     * @throws IllegalArgumentException if {@code fields} or {@code fieldValueList} is null, a row or positional record has the wrong width,
     *         {@code targetClass} is null or not a recognised bean class, distinct field names convert to the same map key,
     *         or the container of a collection or map property rejects a decoded element (see above)
     * @throws RuntimeException if a field value cannot be decoded or converted, or a target bean or container cannot be constructed or populated
     * @see #toEntity(Schema, FieldValueList, Class)
     * @see #toEntity(FieldValueList, Class)
     */
    public static <T> T toEntity(final FieldList fields, final FieldValueList fieldValueList, final Class<T> targetClass)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(fields, cs.fields);
        N.checkArgNotNull(fieldValueList, cs.fieldValueList);
        checkFieldCount(fields, fieldValueList);
        N.checkArgument(Beans.isBeanClass(targetClass) && !isValueClass(targetClass), "{} is not a valid entity class with getter/setter method", targetClass);

        // Beans.isBeanClass accepts an @Entity-annotated Map subclass, which every other read (toList, stream, extractData,
        // N.convert, STRUCT properties) fills from the row's columns as a Map. Mapping it as a bean left its entries empty
        // and wrote only the columns that happen to match its bean properties.
        if (Map.class.isAssignableFrom(targetClass)) {
            return readRow(fields, fieldValueList, targetClass);
        }

        // A class-only target may still have a bound such as T extends List<Long> on a repeated column.
        return toEntity(fields, fieldValueList, ContainerTypes.beanInfo(N.typeOf(targetClass)));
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
        final PropInfo[] propInfos;
        final ColumnOptions[] options;
        final NestedPlans nestedPlans;
        final boolean hasDottedColumns;
        private volatile Map<String, Integer> encodedColumns;

        BeanRowPlan(final BeanInfo entityInfo, final FieldList fields) {
            this.entityInfo = entityInfo;
            this.fields = fields;
            final int fieldCount = fields.size();
            this.propInfos = new PropInfo[fieldCount];
            this.nestedPlans = new NestedPlans(fieldCount);

            // Ordinary scalar properties need only their PropInfo. Avoid allocating separate arrays for
            // every kind of optional metadata, especially for wide results with few matched properties.
            ColumnOptions[] columnOptions = null;
            boolean hasDotted = false;

            final Map<String, String> column2FieldNameMap = QueryUtil.columnToPropNameMap(entityInfo.clazz);

            for (int i = 0; i < fieldCount; i++) {
                final Field field = fields.get(i);
                String propName = field.getName();
                PropInfo propInfo = DottedPaths.property(entityInfo, propName);
                String fieldName;

                if (propInfo == null && (fieldName = column2FieldNameMap.get(propName)) != null) {
                    propName = fieldName;
                    propInfo = entityInfo.getPropInfo(propName);
                }

                propInfo = ContainerTypes.boundedProperty(entityInfo, propInfo);
                List<PropInfo> propInfoChain = null;

                if (propInfo == null && propName.indexOf(SK._PERIOD) > 0) { //NOSONAR
                    final List<PropInfo> chain = DottedPaths.resolve(entityInfo, propName);

                    if (!DottedPaths.isWritable(entityInfo, chain)) {
                        continue;
                    }

                    propInfo = chain.getLast();
                    propInfoChain = chain;
                    hasDotted = true;
                } else if (propInfo != null && propInfo.isSkippedOnWrite()) {
                    // A computed getter may have no setter, constructor argument or builder slot.
                    continue;
                }

                if (propInfo != null) {
                    propInfos[i] = propInfo;
                    final Type<?> type = propInfo.jsonXmlType;
                    final Type<?> wrappedType = wrappedValueTypeOf(type);
                    final Type<?> contentType = wrappedType == null ? type : wrappedType;
                    final boolean bareIterable = holdsBareIterable(type);
                    final boolean rawJsonText = isTextType(type) && isRawJsonText(propInfo);
                    // A class-level format on a dotted leaf belongs to its enclosing bean, which may be the
                    // element of a collection. Resolve it once per column while the generic types are available.
                    BeanInfo owner = entityInfo;
                    if (propInfoChain != null) {
                        final Type<?> parent = propInfoChain.get(propInfoChain.size() - 2).type;
                        owner = ContainerTypes.beanInfo(parent.isCollection() ? ContainerTypes.element(parent) : parent);
                    }
                    // Precompute format and plain-read flags once per schema column so unformatted
                    // scalar cells (especially INT64) skip per-cell TypedJson format and type-cache lookups.
                    boolean hasFormat = TypedJson.hasFormat(owner, propInfo);
                    TimestampFormat dateFormat = null;
                    if (hasFormat && isTimestampSequence(field, contentType)) {
                        dateFormat = TimestampFormat.of(owner, propInfo);
                        // A number format says nothing about dates. Without a date pattern,
                        // text follows the same ISO rules as an unformatted property.
                        hasFormat = dateFormat != null;
                    }
                    final boolean plainPropertyRead = !JsonBuffers.holdsByteBufferType(type) && !TypedJson.requiresTypedRead(type)
                            && contentType.javaType() != Number.class
                            && (!hasFormat || wrappedType == null || !Number.class.isAssignableFrom(contentType.javaType())) && !isEntityMapType(contentType);

                    if (propInfoChain != null || wrappedType != null || bareIterable || rawJsonText || hasFormat || !plainPropertyRead) {
                        if (columnOptions == null) {
                            columnOptions = new ColumnOptions[fieldCount];
                        }

                        final Type<?> containerType = wrappedType != null && isRepeatedContentType(wrappedType) ? wrappedType : null;
                        columnOptions[i] = new ColumnOptions(propName, propInfoChain, wrappedType, containerType, bareIterable, rawJsonText, hasFormat,
                                plainPropertyRead, owner, dateFormat);
                    }
                }
            }

            options = columnOptions;
            hasDottedColumns = hasDotted;
        }

        ColumnOptions optionsAt(final int column) {
            return options == null ? null : options[column];
        }

        // A JSON record can use the Java name, the column name, or a regular bean alias.
        // Invert the plan only for encoded input and share it across the repeated records.
        // A name lookup that throws on every alias is costly even for narrow rows.
        Object readEncodedBean(final StoredJson row, final Type<?> type) {
            final Map<String, Integer> cached = encodedColumns;
            final Map<String, Integer> byProperty;
            if (cached != null) {
                byProperty = cached;
            } else {
                byProperty = HashMap.newHashMap(fields.size());
                for (int i = 0; i < propInfos.length; i++) {
                    final PropInfo property = propInfos[i];
                    if (property == null || hasDottedColumns && options[i] != null && options[i].path != null) {
                        continue;
                    }
                    // If two columns map to one property, only the original wire name
                    // can tell which field's numeric range or nested schema applies.
                    byProperty.put(property.name, byProperty.containsKey(property.name) ? null : i);
                }
                // Concurrent readers can build equivalent indexes. Publish only a complete one.
                encodedColumns = byProperty;
            }
            return JSON_READER.readObject(row, type, (name, input, property) -> {
                final Integer column = byProperty.get(property.name);
                final int index;
                if (column == null) {
                    // SDK lookups ignore case. An unrelated case variant must never
                    // lend this property its type or its range checks.
                    index = fields.getIndex(name);
                    if (propInfos[index] == null || !property.name.equals(propInfos[index].name)) {
                        throw new IllegalArgumentException("Field " + name + " does not map to " + property.name);
                    }
                } else {
                    index = column;
                }
                final Field member = fields.get(index);
                final ColumnOptions option = optionsAt(index);
                final Type<?> declared = property.jsonXmlType;
                final Type<?> wrapped = wrappedValueTypeOf(declared);
                final Type<?> content = wrapped == null ? declared : wrapped;
                if (option != null && option.dateFormat != null) {
                    // PropInfo parses a scalar date. Pass the format down to the actual date
                    // elements instead of asking it to parse a collection or array as one date.
                    return readEncodedMember(member, input, declared, content, false, option.dateFormat);
                }
                if (option != null && option.hasFormat && !input.isArray() && !input.isObject()) {
                    // Even a format that accepts all digits (e.g. "long") must not reinterpret
                    // client seconds as milliseconds. Only bare JSON numbers use milliseconds.
                    // For INT64 only a bare number bypasses the format (quoted text can be a percentage).
                    final String text = input.text();
                    final boolean timestamp = LegacySQLTypeName.TIMESTAMP.equals(member.getType()) && isDateTimeClass(content.javaType());
                    final boolean integer = !input.isQuoted() && LegacySQLTypeName.INTEGER.equals(member.getType()) && isIntegralTarget(content.javaType());
                    if (!(timestamp || integer) || !NumberText.isDecimalLiteral(text)) {
                        return readPropertyText(member, entityInfo, property, wrapped, text, true, false);
                    }
                }
                return readEncodedMember(member, input, declared, content, false);
            });
        }

        // Bean and Dataset reads must apply the same schema, wrapper and nested-element conversions.
        Object readProperty(final int column, final FieldValue supplied, final PropInfo prop, final ColumnOptions option) {
            final Field field = fields.get(column);
            final Type<?> wrappedType = option == null ? null : option.wrappedType;
            final FieldValue cell = typedCell(supplied, wrappedType == null ? prop.clazz : wrappedType.javaType());
            final Object raw = cell.getValue();
            final Object value;

            if (isRecordCell(cell)) {
                value = readStructProperty(field, (FieldValueList) raw, prop, wrappedType, nestedPlans, column);
            } else if (isRepeatedCell(cell)) {
                // FieldValueList implements List, but a property that requests the SDK type gets the original payload.
                value = raw instanceof FieldValueList && FieldValueList.class.isAssignableFrom(prop.clazz) ? raw
                        : convertRepeatedProperty(field, (List<?>) raw, prop.jsonXmlType, option == null ? null : option.wrappedContainerType, nestedPlans,
                                column, option == null ? null : option.dateFormat);
            } else if (isManualPayload(raw)
                    && (option != null && option.bareIterable || needsSuppliedConversion(field, raw, wrappedType == null ? prop.jsonXmlType : wrappedType))) {
                if (field.getMode() != Field.Mode.REPEATED && LegacySQLTypeName.JSON.equals(field.getType())
                        && matchesIterableTypes(prop.jsonXmlType, raw, true)) {
                    return raw;
                }
                // Materialize a one-shot Iterable before validating it. Converting a supplied
                // wrapper or sequence to the property type first can turn it into a singleton.
                value = readSuppliedProperty(field, raw, prop.jsonXmlType);
            } else {
                if (raw instanceof final String text && field.getSubFields() != null && field.getMode() != Field.Mode.REPEATED) {
                    final Type<?> target = wrappedType == null ? prop.jsonXmlType : wrappedType;
                    checkStructTarget(field, target.javaType());
                    final Object decoded = readEncodedRecord(field.getSubFields(), text, target);
                    if (decoded != null) {
                        return wrappedType == null ? decoded : wrapValue(prop.jsonXmlType, decoded);
                    }
                }
                value = decodePropertyValue(field, cell, option == null ? entityInfo : option.owner, prop, option);
            }

            if (option != null && option.rawJsonText && value != null && !prop.clazz.isInstance(value)) {
                // A setter can serialize a native value as raw JSON. Do this before
                // constructor or Dataset conversion can turn an enum into unquoted text.
                final Object content = ValueWrappers.unwrap(value);
                if (content == null) {
                    return null;
                }
                final String json = jsonText(content);
                // The scalar writer renders empty primitive optionals as empty text.
                // Keep a supplied empty string distinct from an absent value.
                return Strings.isEmpty(json) && isEmptyPrimitiveOptional(content) ? null : json;
            }
            if (option == null || !option.bareIterable) {
                return value;
            }

            final Object result = toPropertyType(prop, value);
            if (!matchesIterableTypes(prop.jsonXmlType, result, false)) {
                throw new IllegalArgumentException("Cannot read " + field.getName() + " into " + prop.jsonXmlType.name());
            }
            return result;
        }
    }

    private record ColumnOptions(String name, List<PropInfo> path, Type<?> wrappedType, Type<?> wrappedContainerType, boolean bareIterable, boolean rawJsonText,
            boolean hasFormat, boolean plainPropertyRead, BeanInfo owner, TimestampFormat dateFormat) {
    }

    // An @Entity-annotated Map subclass reports isBean() == true and isMap() == false,
    // even though it is populated from its map entries rather than its bean properties.
    private static boolean isMapType(final Type<?> type) {
        return type.isMap() || Map.class.isAssignableFrom(type.javaType());
    }

    private static boolean isEntityBeanType(final Type<?> type) {
        return type.isBean() && !Map.class.isAssignableFrom(type.javaType());
    }

    private static boolean isEntityMapType(final Type<?> type) {
        return !type.isMap() && Map.class.isAssignableFrom(type.javaType());
    }

    // The type library exposes CharSequence itself as ObjectType, even though
    // String, StringBuilder and StringBuffer report isCharSequence().
    private static boolean isTextType(final Type<?> type) {
        return type.isCharSequence() || type.javaType() == CharSequence.class;
    }

    // The parser recognizes raw JSON on fields. Resolve optional annotation APIs
    // once per projected text column without adding a dependency on either library.
    private static boolean isRawJsonText(final PropInfo prop) {
        if (prop.field == null || prop.annotations.isEmpty()) {
            return false;
        }
        final JsonXmlField config = prop.field.getAnnotation(JsonXmlField.class);
        if (config != null && config.isJsonRawValue()) {
            return true;
        }
        for (final var annotation : prop.field.getDeclaredAnnotations()) {
            final String method = switch (annotation.annotationType().getName()) {
                case "com.fasterxml.jackson.annotation.JsonRawValue" -> "value";
                case "com.alibaba.fastjson2.annotation.JSONField" -> "jsonDirect";
                default -> null;
            };
            if (method != null) {
                try {
                    if (Boolean.TRUE.equals(annotation.annotationType().getMethod(method).invoke(annotation))) {
                        return true;
                    }
                } catch (final ReflectiveOperationException e) {
                    throw new IllegalStateException("Cannot read raw JSON setting on " + prop.field, e);
                }
            }
        }
        return false;
    }

    /**
     * The plans of the bean values read for the columns of one result, per column: the plan of a {@code STRUCT} column's bean
     * value and the plan of a {@code REPEATED STRUCT} column's bean elements. Its owner (a {@link BeanRowPlan}, or extractData
     * for its bean-class Dataset) fixes each column's field and property, and so the bean type, so a plan built on a column's
     * first such value is valid for all its later values; it is returned only for the sub-schema ({@link FieldList} instance)
     * it was built with. The arrays are allocated atomically on first use and published with volatile semantics for safe
     * concurrent or parallel stream reads.
     */
    private static final class NestedPlans {
        private final int columnCount;
        private final AtomicReference<AtomicReferenceArray<BeanRowPlan>> structPlans = new AtomicReference<>();
        private final AtomicReference<AtomicReferenceArray<BeanRowPlan>> elementPlans = new AtomicReference<>();

        NestedPlans(final int columnCount) {
            this.columnCount = columnCount;
        }

        BeanRowPlan structPlan(final int column, final FieldList subFields) {
            return planOf(structPlans.get(), column, subFields);
        }

        void setStructPlan(final int column, final BeanRowPlan plan) {
            plansOf(structPlans).set(column, plan);
        }

        BeanRowPlan elementPlan(final int column, final FieldList subFields) {
            return planOf(elementPlans.get(), column, subFields);
        }

        void setElementPlan(final int column, final BeanRowPlan plan) {
            plansOf(elementPlans).set(column, plan);
        }

        private AtomicReferenceArray<BeanRowPlan> plansOf(final AtomicReference<AtomicReferenceArray<BeanRowPlan>> ref) {
            AtomicReferenceArray<BeanRowPlan> plans = ref.get();

            if (plans == null) {
                final AtomicReferenceArray<BeanRowPlan> created = new AtomicReferenceArray<>(columnCount);
                plans = ref.compareAndSet(null, created) ? created : ref.get();
            }

            return plans;
        }

        private static BeanRowPlan planOf(final AtomicReferenceArray<BeanRowPlan> plans, final int column, final FieldList subFields) {
            final BeanRowPlan plan = plans == null ? null : plans.get(column);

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
        return toEntity(plan, fieldValueList, null);
    }

    // Only a manually supplied record mixes client cells with already decoded objects. Reuse the
    // row plan for both so aliases, generic bindings and dotted assignments remain consistent.
    private static <T> T toEntity(final BeanRowPlan plan, final List<?> cells, final SuppliedPath ancestors) {
        final BeanInfo entityInfo = plan.entityInfo;
        final Object entity = entityInfo.createBeanResult();
        // A STRUCT can precede its first dotted update. Only builders with a dotted projection need this state.
        final Map<PropInfo, Object> builderIntermediates = plan.hasDottedColumns && needsBuilderIntermediates(entityInfo, entity) ? new HashMap<>() : null;

        for (int i = 0; i < plan.propInfos.length; i++) {
            final PropInfo propInfo = plan.propInfos[i];

            if (propInfo == null) {
                continue;
            }

            final Object raw = cells.get(i);
            final ColumnOptions option = plan.optionsAt(i);
            final boolean dotted = option != null && option.path != null;
            final Object value;
            if (raw instanceof final FieldValue cell) {
                if (ancestors != null) {
                    // A client cell can point back to the supplied bean's map or list.
                    ancestors.check(typedCell(cell, propInfo.jsonXmlType).getValue());
                }
                final Object decoded = plan.readProperty(i, cell, propInfo, option);
                value = assignmentValue(propInfo, option, cell, decoded, entityInfo.isImmutable && !dotted);
            } else if (raw == null) {
                // A missing name leaves the builder or constructor default alone. Explicit
                // nulls arrive above as a PRIMITIVE cell with a null value.
                continue;
            } else {
                value = readSuppliedValue(plan.fields.get(i), raw, propInfo.jsonXmlType, SuppliedPosition.PROPERTY, ancestors, null);
            }

            if (dotted) {
                if (!DottedPaths.set(entity, option.path, value, builderIntermediates)) {
                    entityInfo.setPropValue(entity, option.name, value, true);
                }
            } else if (builderIntermediates != null) {
                DottedPaths.setDirect(entityInfo, entity, propInfo, value, builderIntermediates);
            } else {
                propInfo.setPropValue(entity, value);
            }
        }

        return entityInfo.finishBeanResult(entity);
    }

    private static Object assignmentValue(final PropInfo prop, final ColumnOptions option, final FieldValue cell, final Object decoded,
            final boolean immutableArgument) {
        if (decoded == null) {
            return null;
        }

        if (immutableArgument) {
            // Constructor argument slots accept any object. Do not reconvert an already decoded container.
            // N.convert treats the first type argument of Reversed<V, K> as the key and can swap the types back.
            // A scalar (text, a number, a date) of an unparameterized type is already what a conversion would return.
            final Type<?> type = prop.jsonXmlType;
            final boolean converted = isInstanceOf(type.javaType(), decoded) && (decoded instanceof Comparable && type.parameterTypes().isEmpty()
                    || isRepeatedCell(cell) || isMapType(type) || type.isCollection() || type.isObjectArray());
            final boolean typedWrapper = option != null && option.wrappedType != null && prop.clazz.isInstance(decoded);

            if (!converted && !typedWrapper) {
                return convertSupplied(decoded, type);
            }
        }

        if (isInstanceOf(prop.clazz, decoded)) {
            return decoded;
        }
        // A generic setter could keep the wrong type through erasure. A concrete
        // text setter would reject the first assignment and retry with converted text.
        return convertSupplied(decoded, prop.jsonXmlType);
    }

    /**
     * Returns whether {@code entity}, the result of {@link BeanInfo#createBeanResult()}, is the builder of an immutable bean
     * that requires a per-row map of first intermediates when {@link DottedPaths#set(Object, List, Object, Map)} writes
     * dotted paths (as opposed to a mutable bean or the constructor arguments {@code Object[]} of a record).
     */
    private static boolean needsBuilderIntermediates(final BeanInfo entityInfo, final Object entity) {
        return entityInfo.isImmutable && !(entity instanceof Object[]);
    }

    /**
     * Converts a STRUCT cell to the type of the bean property it is mapped to (for toEntity and the bean-class Dataset of
     * extractData). A bean value read with the field's sub-schema
     * is mapped with the plan kept in {@code nestedPlans} for {@code column}, built on the column's first such value.
     *
     * <p>A {@link FieldValueList} is itself a {@code List}, so assignability alone does not decide: a {@code List} property
     * would hold the {@link FieldValue} wrappers. Only a property that asks for the client's record keeps it.</p>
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
        // what a property of the content type is given for the STRUCT. A wrapper with Object content (Optional<Object>, a raw
        // Optional) names no such type and is read as a single-value row of the wrapper class.
        if (wrappedType != null && wrappedType.javaType() != Object.class) {
            return wrapValue(propInfo.jsonXmlType, readStructValue(field, struct, wrappedType.javaType(), wrappedType, nestedPlans, column));
        }

        // A wrapper of such an Object-content wrapper (Optional<Optional<Object>>, Nullable<Holder<Object>>) holds what a
        // property of its content type is given: the record is read as the innermost wrapper, which is then wrapped in each
        // wrapper around it. Reading it as the outer wrapper class would drop the inner levels.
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
        // A property type the record already is, other than an Iterable (so Object or Serializable), keeps the raw record,
        // as queryForSingleValue does for such a value class (readSingleValue). readRow would treat such a type as a
        // single-value row. An Iterable or Collection property is not given the record: its elements are FieldValue wrappers,
        // so an Iterable<Long> would fail with ClassCastException only when iterated.
        if (FieldValueList.class.isAssignableFrom(propClass) || (propClass.isInstance(struct) && !Iterable.class.isAssignableFrom(propClass))) {
            return struct;
        }

        final FieldList subFields = subFieldsOf(field);

        if (subFields != null && propClass.isArray() && !propType.isObjectArray() && (field.getMode() == Field.Mode.REPEATED || propClass != byte[].class
                || subFields.size() != 1 || !LegacySQLTypeName.BYTES.equals(subFields.get(0).getType()))) {
            // Decode a STRUCT as a positional primitive array (for both REPEATED and non-REPEATED
            // STRUCT columns), preserving single-field Base64 decoding only for byte[] on a
            // non-REPEATED 1-field BYTES STRUCT.
            checkFieldCount(subFields, struct);
            return propClass == byte[].class ? numericBytes(struct)
                    : readSuppliedSequence(field, subFields, propType, new SuppliedPath(struct, null), false, true);
        }

        if (isTypedContainer(propType)) {
            final Class<?> iterableClass = bareIterableHeldClassOf(propType);

            // A STRUCT field read for an element (a map's value) that is, or wraps, an Iterable that is neither a Collection nor
            // a bean (List<Iterable<Long>>, Map<String, Optional<Iterable<Long>>>) is rejected as a STRUCT cell read into that
            // Iterable type is, as the STRUCT elements of a REPEATED column read into such a container are (convertRepeatedValue).
            if (iterableClass != null) {
                for (int i = 0, size = struct.size(); i < size; i++) {
                    if (isRecordCell(struct.get(i))) {
                        checkStructTarget(subFields != null && i < subFields.size() ? subFields.get(i) : null, iterableClass);
                    }
                }
            }

            final Type<?> structElementType = typedStructElementType(propType, subFields, struct);
            final Type<?> memberType = ContainerTypes.element(propType);
            // TypedJson.decode treats an @Entity Map subclass as a bean (isBean() == true, isMap() == false).
            // Decode typed map values directly here and populate the map via convertFieldMap instead of valueOfJson.
            // Plain members of an ordinary map need no JSON either, and then keep the schema order like decoded ones.
            final Type<?> effectiveElementType = structElementType != null ? structElementType
                    : propClass.isAssignableFrom(LinkedHashMap.class) && isDirectMember(memberType)
                            || isEntityMapType(propType) && memberType.javaType() != Object.class ? memberType : null;
            final Object container = readTypedStructContainer(subFields, struct, propType, effectiveElementType, "property");
            if (container != null) {
                return container;
            }

            // The codec cannot recover schema order after an intermediate HashMap has reordered the fields.
            final Object plain = !isMapType(propType) ? readRow(subFields, struct, List.class)
                    : subFields == null ? readRow(struct, LinkedHashMap.class) : toMap(subFields, struct, IntFunctions.ofLinkedHashMap());

            if (isEntityMapType(propType)) {
                return convertFieldMap((Map<?, ?>) plain, propType);
            }

            // A container property that rejects a field (a NULL one in an ArrayBlockingQueue, ArrayDeque, TreeSet or
            // ConcurrentHashMap, an uncomparable one in a TreeSet) names that sub-field, as a STRUCT read into a row map does.
            return valueOfJson(propType, plain, i -> subFields != null && i < subFields.size() ? subFields.get(i).getName() : field.getName());
        }

        // readBean and readRow build a new column-to-property plan, a property lookup per sub-field, for every value. The kept
        // plan is the same one (same bean info, same sub-schema), taken only where readRow would map the class as a bean.
        if (isEntityBeanType(propType) && propType.isParameterizedType()) {
            return nestedPlans == null || subFields == null ? readBean(subFields, struct, propType)
                    : readPlannedBean(subFields, struct, nestedPlans, column, propType, null);
        }

        final Type<?> typedComponentType = typedComponentTypeOf(propType);

        if (typedComponentType != null) {
            return readTypedArray(struct, subFields, typedComponentType, false);
        }

        checkStructTarget(field, propClass);

        if (nestedPlans != null && subFields != null && (nestedPlans.structPlan(column, subFields) != null || isPlainBeanRowClass(propClass))) {
            return readPlannedBean(subFields, struct, nestedPlans, column, null, propClass);
        }

        return readRow(subFields, struct, propClass);
    }

    // Common scalar members of a STRUCT container can be read cell by cell, avoiding a JSON string and a second
    // collection per record.
    private static boolean isDirectMember(final Type<?> memberType) {
        final Type<?> wrapped = wrappedValueTypeOf(memberType);
        return memberType.isNumber() || isTextType(wrapped == null ? memberType : wrapped);
    }

    /** The declared element or map value type when STRUCT fields need their native decoding. */
    private static Type<?> typedStructElementType(final Type<?> type, final FieldList subFields, final FieldValueList struct) {
        if (subFields == null || !isMapType(type) && !type.isCollection() && !type.isObjectArray()) {
            return null;
        }

        final Type<?> valueType = ContainerTypes.element(type);
        final Type<?> wrapped = wrappedValueTypeOf(valueType);
        final Type<?> content = wrapped == null ? valueType : wrapped;

        final Class<?> cls = content.javaType();
        if (needsFieldDecoder(cls) || isBufferSequence(content)) {
            return valueType;
        }

        // A nested STRUCT or REPEATED field needs its own schema to decode the next level. This includes
        // fields of beans (and @Entity Map subclasses) inside containers, where a JSON round trip would
        // lose TIMESTAMP units, BYTES, or map entries.
        final boolean nested = cls.isArray() || isTypedContainer(content) || content.isBean();
        final boolean manual = struct != null && struct.size() == subFields.size() && cls != Object.class;
        final boolean text = isTextType(content);
        for (int i = 0; i < subFields.size(); i++) {
            final Field field = subFields.get(i);
            // Rebuilding a STRUCT as a JSON object quotes each JSON field a second
            // time. In particular, an unquoted JSON null could become Base64 text.
            // INT64 fields read into BigInteger or an integral sequence also need the
            // signed 64-bit source range check before any wider codec runs.
            if (LegacySQLTypeName.JSON.equals(field.getType()) && isTypedJsonTarget(cls)
                    || nested && (field.getMode() == Field.Mode.REPEATED || LegacySQLTypeName.RECORD.equals(field.getType()))
                    || text && LegacySQLTypeName.RANGE.equals(field.getType()) || cls == Number.class && LegacySQLTypeName.FLOAT.equals(field.getType())
                    || LegacySQLTypeName.INTEGER.equals(field.getType()) && (cls == BigInteger.class || isIntegralSequence(content))) {
                return valueType;
            }
            if (manual) {
                // A wrapper may hold another client cell. A list may contain native
                // buffers. A JSON round trip can lose their contents or truncate an INT64.
                final Object raw = struct.get(i).getValue();
                if (raw instanceof FieldValue || ValueWrappers.isObjectWrapper(raw)
                        || text && (raw instanceof ByteBuffer || raw instanceof byte[] || raw instanceof List) || raw instanceof Number
                                && LegacySQLTypeName.INTEGER.equals(field.getType()) && (isIntegralTarget(cls) || isIntegralSequence(content))) {
                    return valueType;
                }
                // A JSON round trip would read the epoch seconds of a List<Instant> member as milliseconds, or drop
                // the fraction of a NUMERIC in a List<Long>.
                // A list or date supplied by hand is no such cell and keeps the ordinary codec.
                if (raw instanceof final String cell && !cell.isBlank()
                        && (isTemporalSequence(field, content) || holdsWholeNumbers(field, content) && !isJsonNull(cell))) {
                    return valueType;
                }
            }
        }

        return null;
    }

    private static boolean isTimestampSequence(final Field field, final Type<?> content) {
        return LegacySQLTypeName.TIMESTAMP.equals(field.getType()) && isDateTimeSequence(content);
    }

    // The cells whose text has to be decoded for the innermost element of a container, because the element codec
    // knows neither epoch seconds nor the DATE rules of readDateText.
    private static boolean isTemporalSequence(final Field field, final Type<?> content) {
        return isTimestampSequence(field, content) || LegacySQLTypeName.DATE.equals(field.getType()) && isDateSequence(content);
    }

    private static boolean isLongCell(final Field field, final Type<?> type) {
        return type.javaType() == Long.class && field != null && LegacySQLTypeName.INTEGER.equals(field.getType());
    }

    private static boolean isIntegralTarget(final Class<?> cls) {
        return cls == long.class || cls == Long.class || cls == int.class || cls == Integer.class || cls == short.class || cls == Short.class
                || cls == byte.class || cls == Byte.class || cls == BigInteger.class;
    }

    // A container may itself be the slot for a scalar INT64. Its innermost
    // element still determines whether converting through JSON can lose digits.
    private static boolean isIntegralSequence(final Type<?> type) {
        if (!isSequenceTarget(type) && !type.javaType().isArray()) {
            return false;
        }
        final Type<?> target = TypedJson.singletonTarget(type);
        return target != null && isIntegralTarget(target.javaType());
    }

    // A scalar TIMESTAMP can occupy a List<Instant> or Date[] slot. The element codec knows nothing
    // of epoch seconds, so the cell has to be decoded before it is wrapped.
    private static boolean isDateTimeSequence(final Type<?> type) {
        if (!isSequenceTarget(type)) {
            return false;
        }
        final Type<?> target = TypedJson.singletonTarget(type);
        return target != null && isDateTimeClass(target.javaType());
    }

    private static boolean isDateSequence(final Type<?> type) {
        if (!isSequenceTarget(type)) {
            return false;
        }
        final Type<?> target = TypedJson.singletonTarget(type);
        return target != null && isDateClass(target.javaType());
    }

    private static boolean isBufferSequence(final Type<?> type) {
        if (!isSequenceTarget(type)) {
            return false;
        }
        final Type<?> target = TypedJson.singletonTarget(type);
        return target != null && target.javaType() == ByteBuffer.class;
    }

    // A scalar such as INT64 "123" is syntactically valid Base64. Check its source
    // before a singleton collection or wrapper can send it to the generic JSON reader.
    private static void checkBufferSource(final LegacySQLTypeName source, final Class<?> cls, final Type<?> type) {
        if (source == null || LegacySQLTypeName.BYTES.equals(source) || LegacySQLTypeName.STRING.equals(source) || LegacySQLTypeName.JSON.equals(source)) {
            return;
        }
        if (cls == ByteBuffer.class
                || (cls == Iterable.class || cls.isArray() || Collection.class.isAssignableFrom(cls)) && isBufferSequence(type == null ? Type.of(cls) : type)) {
            throw new IllegalArgumentException("Cannot read a " + source + " field as a Base64 buffer");
        }
    }

    // Check supplied INT64 numbers before the general JSON or numeric codecs can
    // truncate fractions. SDK integer text retains its own parsing and diagnostics.
    private static Number exactInt64(final Number number) {
        if (number instanceof Long || number instanceof Integer || number instanceof Byte || number instanceof Short) {
            return number;
        }
        if (number instanceof final BigDecimal decimal) {
            return decimal.longValueExact();
        }
        if (number instanceof final BigInteger integer) {
            return integer.longValueExact();
        }
        if (number instanceof final Fraction fraction) {
            if (!fraction.isInteger()) {
                throw new ArithmeticException("Not an exact INT64 value: " + number);
            }
            return fraction.longValue();
        }
        if (number instanceof Double || number instanceof Float || number instanceof DoubleAdder || number instanceof DoubleAccumulator
                || number instanceof AtomicDouble || number instanceof MutableDouble || number instanceof MutableFloat) {
            // Read mutable numbers once. Their shortest decimal text can round a whole
            // binary value to a different integer, even when it fits in a long.
            final double value = number.doubleValue();
            // (double) Long.MAX_VALUE rounds up to 2^63. Use an exclusive upper
            // bound so a saturating cast cannot turn that value into a valid ID.
            if (!(value >= Long.MIN_VALUE && value < 0x1p63 && value == Math.rint(value))) {
                throw new ArithmeticException("Not an exact INT64 value: " + value);
            }
            return (long) value;
        }
        // Do not assume an arbitrary Number.longValue() rejects fractions or overflow.
        return new BigDecimal(number.toString()).longValueExact();
    }

    // Find the actual integer slot before narrowing. Converting to the raw outer
    // type first can silently round a decimal or bypass a signed range check.
    private static Object integerSingleton(final Number number, final Type<?> type) {
        return singletonOf(type, BigQueryExecutor::isIntegralTarget, content -> N.convert(exactInt64(number), content));
    }

    /**
     * Wraps one scalar in each level of a nested collection or array, decoding it for the innermost element type.
     *
     * @param type the collection or array to create
     * @param isElement whether a class is the scalar slot {@code decoder} can fill
     * @param decoder decodes the scalar for the element type it is given
     * @return the container, or {@code null} if its innermost element is no such slot
     */
    private static Object singletonOf(final Type<?> type, final Predicate<Class<?>> isElement, final Function<Type<?>, Object> decoder) {
        // A recursive bound on a raw element can expand just like an inherited Tree<List<T>>.
        if (type.isCollection() && ContainerTypes.hasAdjustedArguments(type)) {
            TypedJson.checkSingletonTarget(type);
        }
        final Type<?> element = arrayOrContainerElement(type);
        final Type<?> wrapped = wrappedValueTypeOf(element);
        final Type<?> content = wrapped == null ? element : wrapped;
        final Object decoded;
        if (isElement.test(content.javaType())) {
            decoded = decoder.apply(content);
        } else if (content.javaType().isArray() || isSequenceTarget(content)) {
            if (content.javaType() == Iterable.class && isDateTimeSequence(content)) {
                throw scalarIterableError();
            }
            // An inner Iterable has no collection constructor. Keep its element type while
            // descending to the scalar slot, before the generic codec can truncate a fraction.
            decoded = singletonOf(content.javaType() == Iterable.class ? listTypeOf(content) : content, isElement, decoder);
            if (decoded == null) {
                return null;
            }
        } else {
            return null;
        }

        final Object value = wrapped == null ? decoded : wrapValue(element, decoded);
        if (type.javaType().isArray()) {
            final Object array = Array.newInstance(element.javaType(), 1);
            Array.set(array, 0, value);
            return array;
        }
        final Collection<Object> items = RowContainers.newCollection(type.javaType(), 1);
        items.add(value);
        return RowContainers.finish(items, type.javaType());
    }

    // These values require field metadata or sequence validation. Passing them
    // through a generic JSON conversion could read an ordinary number as Base64.
    private static boolean needsFieldDecoder(final Class<?> cls) {
        return cls == ByteBuffer.class || cls == byte[].class || cls == com.google.cloud.Date.class || isDateTimeClass(cls) || cls == Range.class
                || cls == Iterable.class;
    }

    /**
     * Reads each STRUCT field using its schema and declared type, including wrappers. Converting all fields
     * to a single JSON document first would lose the original DATE, BYTES and JSON column types.
     * Map keys still need conversion and collision checks after decoding.
     * Returns {@code null} when the ordinary codec must handle the input. The {@code role} names the container in the
     * error for a rejected element.
     */
    private static Object readTypedStructContainer(final FieldList subFields, final FieldValueList struct, final Type<?> type, final Type<?> valueType,
            final String role) {
        final FieldList fields = subFields != null ? subFields : tryGetSchema(struct);
        if (valueType == null || fields == null || fields.size() != struct.size()) {
            return null;
        }

        if (type.isObjectArray()) {
            return readTypedArray(struct, fields, valueType, true);
        }

        if (type.isCollection()) {
            final Collection<Object> elements = RowContainers.newCollection(type.javaType(), struct.size());
            for (int i = 0, size = fields.size(); i < size; i++) {
                final Field field = fields.get(i);
                addRowValue(elements, field.getName(), readContainerElement(field, struct.get(i), valueType, false), role);
            }
            return finishCollection(elements, type.javaType());
        }

        final Map<String, Object> entries = N.newLinkedHashMap(fields.size());

        for (int i = 0, size = fields.size(); i < size; i++) {
            final Field field = fields.get(i);
            entries.put(field.getName(), readContainerElement(field, struct.get(i), valueType, true));
        }

        return convertFieldMap(entries, type);
    }

    private static Object convertFieldMap(final Map<?, ?> entries, final Type<?> type) {
        // The inverse index hashes every value, including unconverted Object slots.
        if (RowContainers.isBiMap(type.javaType())) {
            checkSuppliedPath(entries, null, true);
        }
        return JSON_READER.convertFieldMap(entries, type);
    }

    private static Object readContainerElement(final Field field, final FieldValue supplied, final Type<?> type, final boolean map) {
        // Resolve the client attribute before deciding whether text represents
        // a complete child record or just the value of its first field.
        final FieldValue cell = typedCell(supplied, type);
        if (isRecordCell(cell) || isRepeatedCell(cell)) {
            final Type<?> wrapped = wrappedValueTypeOf(type);
            final Type<?> content = wrapped == null ? type : wrapped;

            // A scalar RANGE needs native decoding even for a text target. Keep the other structured fields
            // in that same map or collection as JSON, normalizing nested Range, ByteBuffer and BYTES values.
            if (isTextType(content)) {
                final String json = jsonText(structuredJsonValue(field, cell, map, null));
                final Object text = content.javaType().isInstance(json) ? json : N.convert(json, content);
                return wrapped == null ? text : wrapValue(type, text);
            }
        }

        return readElementValue(field, cell, type);
    }

    // Normalizes nested STRUCT and REPEATED values before serializing them to JSON text for a
    // CharSequence slot (e.g. Map<String, String> or List<String>). Raw Range objects, REPEATED
    // RANGE literals with NULL bounds, ByteBuffers, and BYTES byte[] arrays would otherwise lose
    // their canonical BigQuery representation in N.toJson.
    // Check each input container before descending. jsonText checks the normalized output, which is too late
    // for a repeated cell containing itself. Siblings may safely share the same list or record.
    private static Object structuredJsonValue(final Field field, final FieldValue supplied, final boolean map, final SuppliedPath ancestors) {
        final FieldValue cell = typedCell(supplied, String.class);
        final Object value = cell.getValue();

        if (isRecordCell(cell)) {
            final FieldValueList record = (FieldValueList) value;
            final SuppliedPath path = new SuppliedPath(record, ancestors);
            final FieldList subFields = subFieldsOf(field);
            final FieldList fields = subFields == null ? getSchema(record) : subFields;
            checkFieldCount(fields, record);

            if (map) {
                final Map<String, Object> entries = N.newLinkedHashMap(fields.size());
                for (int i = 0, size = fields.size(); i < size; i++) {
                    entries.put(fields.get(i).getName(), structuredJsonValue(fields.get(i), record.get(i), true, path));
                }
                return entries;
            }

            final List<Object> items = new ArrayList<>(fields.size());
            for (int i = 0, size = fields.size(); i < size; i++) {
                items.add(structuredJsonValue(fields.get(i), record.get(i), false, path));
            }
            return items;
        }

        if (isRepeatedCell(cell)) {
            final List<?> values = (List<?>) value;
            final SuppliedPath path = new SuppliedPath(values, ancestors);
            final List<Object> list = new ArrayList<>(values.size());
            for (final Object element : values) {
                final Object unwrapped = ValueWrappers.unwrap(element);
                final FieldValue candidate = repeatedCell(unwrapped);
                if (candidate != null) {
                    // Inside a REPEATED value, a RECORD element becomes a Map (matching toMap/unwrapRepeatedValue).
                    list.add(structuredJsonValue(field, candidate, true, path));
                } else {
                    list.add(structuredJsonScalar(field, unwrapped));
                }
            }
            return list;
        }

        return structuredJsonScalar(field, value);
    }

    private static Object structuredJsonScalar(final Field field, final Object value) {
        final Object raw = ValueWrappers.unwrap(value);
        if (raw == null) {
            return null;
        }
        if (raw instanceof final Range range) {
            return rangeLiteral(range);
        }
        if (raw instanceof final String text && field != null && LegacySQLTypeName.RANGE.equals(field.getType())) {
            return rangeLiteral(Range.of(text, field.getRangeElementType()));
        }
        return binaryText(field, raw);
    }

    // TypedJson treats an @Entity-annotated Map subclass as a bean (type.isBean() is true and
    // type.isMap() is false). Decode JSON object text entry-by-entry and populate the map via convertFieldMap.
    private static Object decodeEntityMapJson(final String text, final Type<?> type) {
        final String trimmed = text.strip();
        if (trimmed.isEmpty() || "null".equals(trimmed)) {
            return null;
        }
        return readEntityMapToken(StoredJson.parse(trimmed), type);
    }

    private static Object readEntityMapToken(final StoredJson input, final Type<?> type) {
        if (input.isNull()) {
            return null;
        }
        if (!input.isObject()) {
            throw new IllegalArgumentException("Expected a JSON object for " + type.name());
        }
        final Type<?> valueType = ContainerTypes.element(type);
        final Map<Object, Object> entries = N.newLinkedHashMap(input.size());
        for (int i = 0; i < input.size(); i++) {
            final StoredJson val = input.get(i);
            final Object decoded = isEntityMapType(valueType) ? readEntityMapToken(val, valueType) : JSON_READER.readToken(val, valueType);
            entries.put(input.key(i).text(), decoded);
        }
        return convertFieldMap(entries, type);
    }

    // The component type of an object array type whose components need their full declared type to be read from the fields of
    // a STRUCT: value wrappers read for a declared content (Optional<Long>[], Holder<java.time.Instant>[], Optional<List<Long>>[],
    // also Optional<Optional<Object>>[], a wrapper of an Object-content wrapper), typed containers (List<Long>[], Set<Long>[],
    // Map<String, Long>[], see isTypedContainer), parameterized beans (Box<Long>[]), parameterized Iterables that are neither a
    // Collection nor a bean (Iterable<Long>[], see isBareIterableClass) and arrays of such components (List<Long>[][]); null
    // for any other type. Any other component class (Long[], Instant[], byte[][], Long[][], a bean, and an
    // array of Object-content wrappers, Optional<Object>[] or a raw Optional[], which has nothing to read its fields for) carries
    // all a field is read for and is read by its class (readRow, toArrayElement).
    private static Type<?> typedComponentTypeOf(final Type<?> type) {
        if (!type.isObjectArray()) {
            return null;
        }

        final Type<?> componentType = ContainerTypes.element(type);

        if (isObjectWrapperClass(componentType.javaType())) {
            return wrappedValueTypeOf(componentType).javaType() != Object.class || innermostWrapperTypeOf(componentType) != componentType ? componentType
                    : null;
        }

        return isTypedContainer(componentType)
                || (componentType.isParameterizedType() && (isEntityBeanType(componentType) || isBareIterableClass(componentType.javaType())))
                || typedComponentTypeOf(componentType) != null ? componentType : null;
    }

    /**
     * Reads a STRUCT cell into an array of {@code componentType} (see typedComponentTypeOf), one element per field, with
     * {@code subFields}, or the schema attached to the record when {@code subFields} is {@code null}. Each field is read as a
     * property of the component type is read from that cell. Reading a row of the array class instead would see only the raw
     * component class and leave text where a type argument declares a typed value.
     *
     * @throws IllegalArgumentException if {@code subFields} is null and the record has no schema attached, or the schema and record widths differ
     * @throws RuntimeException if a field cannot be decoded or converted to the component type
     */
    private static Object[] readTypedArray(final FieldValueList struct, final FieldList subFields, final Type<?> componentType, final boolean repeatedRecord)
            throws IllegalArgumentException, RuntimeException {
        final FieldList fields = subFields == null ? getSchema(struct) : subFields;

        if (subFields != null) {
            checkFieldCount(fields, struct);
        }

        final Object[] array = N.newArray(componentType.javaType(), fields.size());

        for (int i = 0; i < array.length; i++) {
            // A repeated record is a list of values even when a RANGE field selects native
            // decoding. Its structured text siblings must keep their JSON representation.
            array[i] = repeatedRecord ? readContainerElement(fields.get(i), struct.get(i), componentType, false)
                    : readTypedElement(fields.get(i), struct.get(i), componentType);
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
    private static Object readTypedElement(final Field field, final FieldValue supplied, final Type<?> type) throws RuntimeException {
        return readElementValue(field, typedCell(supplied, type), type);
    }

    private static FieldValue typedCell(final FieldValue supplied, final Type<?> type) {
        if (!isManualPayload(supplied.getValue())) {
            return supplied;
        }
        final Type<?> content = wrappedValueTypeOf(type);
        return typedCell(supplied, (content == null ? type : content).javaType());
    }

    private static Object readElementValue(final Field field, final FieldValue cell, final Type<?> type) {
        final Object value = cell.getValue();
        // INT64 cells use decimal integer text. Let the client check the range and avoid
        // invoking the JSON reader for every Long in a nested collection or array.
        // Leave empty text to the codec, as for a List<Long> property.
        if (value instanceof final String text && !text.isEmpty() && isLongCell(field, type)) {
            return cell.getLongValue();
        }
        if (value instanceof String && subFieldsOf(field) != null && field.getMode() != Field.Mode.REPEATED) {
            final Type<?> wrapped = wrappedValueTypeOf(type);
            final Object record = readEncodedRecord(field.getSubFields(), value, wrapped == null ? type : wrapped);
            if (record != null) {
                return wrapped == null ? record : wrapValue(type, record);
            }
        }
        if (isManualPayload(value)) {
            final Type<?> content = wrappedValueTypeOf(type);
            if (holdsBareIterable(type) || needsSuppliedConversion(field, value, content == null ? type : content)) {
                return readSuppliedProperty(field, value, type);
            }
        }

        if (isObjectWrapperClass(type.javaType())) {
            return readWrapperElement(field, cell, type);
        }

        final Class<?> cls = type.javaType();
        final Object element = isRecordCell(cell) ? readStructValue(field, (FieldValueList) value, cls, type, null, -1)
                : isRepeatedCell(cell) ? convertRepeatedValue(field, (List<?>) value, type) : decodeTypedValue(field, cell, cls, type);

        final Object converted = element == null || isInstanceOf(cls, element) ? element
                : element instanceof final String text && !isTextType(type)
                        ? isEntityMapType(type) ? decodeEntityMapJson(text, type) : JSON_READER.decode(text, type)
                        : convertSupplied(element, type);

        // Fail during conversion if a codec left text in place of an unsupported class.
        // An array assignment would otherwise fail later with ArrayStoreException.
        return converted == null || isInstanceOf(cls, converted) ? converted : convertSupplied(converted, type);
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
            element = convertRepeatedProperty(field, (List<?>) value, wrapperType, isRepeatedContentType(contentType) ? contentType : null, null, -1, null);
        } else {
            final Object decoded = decodeTypedValue(field, cell, contentClass, contentType);
            element = wrapDecodedValue(cell, decoded, wrapperType, contentType);
        }

        if (element == null) {
            return wrapperType.isOptionalOrNullable() ? wrapperType.defaultValue() : null;
        }
        if (element instanceof final String text && isEntityMapType(contentType)) {
            final Object decoded = decodeEntityMapJson(text, contentType);
            return decoded == null ? (wrapperType.isOptionalOrNullable() ? wrapperType.defaultValue() : null) : wrapValue(wrapperType, decoded);
        }

        // Text is parsed by the wrapper type's reader, as a property without a configured format parses it (readPropValue).
        return wrapperType.javaType().isInstance(element) ? element
                : element instanceof final String text ? JSON_READER.decode(text, wrapperType) : convertSupplied(element, wrapperType);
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
            // A raw STRUCT and its wildcard declaration must use the same declared bounds.
            plan = new BeanRowPlan(ContainerTypes.beanInfo(genericBeanType != null ? genericBeanType : N.typeOf(beanClass)), subFields);
            nestedPlans.setStructPlan(column, plan);
        }

        return toEntity(plan, struct);
    }

    // Whether readRow maps a STRUCT value of rowClass through its bean branch to toEntity with the class's own BeanInfo:
    // not an array, Collection or Map row (readRow's earlier branches), and neither rejected nor read as a Map by
    // toEntity(FieldList, FieldValueList, Class).
    private static boolean isPlainBeanRowClass(final Class<?> rowClass) {
        final Type<?> rowType = N.typeOf(rowClass);

        return isEntityBeanType(rowType) && !rowType.isObjectArray() && !rowType.isCollection() && !rowType.isMap() && Beans.isBeanClass(rowClass);
    }

    /**
     * Converts a STRUCT value to {@code beanType} with {@code schema}, or the schema attached to the value when {@code schema} is {@code null}.
     * The type may be parameterized ({@code Box<Long>}, {@code GenericValue<Instant>}): a type-variable property is then decoded
     * and converted to its argument type, where readRow and toEntity(Class) map by raw class only.
     *
     * @throws IllegalArgumentException if {@code schema} is null and the value has no schema attached, or the schema and value widths differ
     * @throws RuntimeException if a field value cannot be decoded or converted, or the bean or a nested container cannot be constructed or populated
     */
    private static Object readBean(final FieldList schema, final FieldValueList struct, final Type<?> beanType)
            throws IllegalArgumentException, RuntimeException {
        final FieldList fields = schema == null ? getSchema(struct) : schema;
        checkFieldCount(fields, struct);

        // The bounded declaration: the declared one types the B of a Box<List<Long>, ?> (Box<A, B extends A>) Object.
        return toEntity(fields, struct, ContainerTypes.beanInfo(beanType));
    }

    // convertRepeatedValue returns the property's container type for a collection or array property, but the plain unwrapped
    // List for any other property type. A Dataset has no bean setter, so convert the decoded value before
    // storing it. Otherwise an ordinary text column could retain a List. Raw JSON text is already encoded.
    private static Object toPropertyType(final PropInfo propInfo, final Object value) {
        if (value == null || isInstanceOf(propInfo.jsonXmlType.javaType(), value)) {
            return value;
        }

        return convertSupplied(value, propInfo.jsonXmlType);
    }

    // Whether value can be stored in a property of type cls as is (a primitive property takes its wrapper; a primitive
    // array is matched exactly, unlike ClassUtil.wrap, which maps byte[] to Byte[]).
    private static boolean isInstanceOf(final Class<?> cls, final Object value) {
        return (cls.isPrimitive() ? ClassUtil.wrap(cls) : cls).isInstance(value);
    }

    /**
     * Returns the content type of a value-wrapper type: {@code T} for {@code Optional<T>}, {@code Nullable<T>}, {@code Holder<T>} and
     * {@code java.util.Optional<T>}, and for a wrapper of such a wrapper ({@code Optional<Optional<T>>}); {@code Object} for a raw
     * wrapper. Returns {@code null} if {@code type} is not a value-wrapper type.
     *
     * <p>Every typed read (decodeTypedValue, convertRepeatedValue, readStructValue) decides by the target class and has no case
     * for a wrapper class, whose own codec knows nothing of base64, epoch seconds or RANGE cells. A wrapper is therefore read
     * for its content type, and the result is wrapped (wrapValue).</p>
     */
    private static Type<?> wrappedValueTypeOf(final Type<?> type) {
        if (!isObjectWrapperClass(type.javaType())) {
            return null;
        }

        Type<?> valueType = type;

        do {
            valueType = valueType.elementType();
        } while (valueType != null && isObjectWrapperClass(valueType.javaType()));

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

        return wrapElement(wrapperType.javaType(), contentType != null && isObjectWrapperClass(contentType.javaType()) ? wrapValue(contentType, value) : value);
    }

    // The innermost value-wrapper type of the value-wrapper type wrapperType: Optional<Object> for Optional<Optional<Object>>,
    // wrapperType itself when its content is not a value wrapper.
    private static Type<?> innermostWrapperTypeOf(final Type<?> wrapperType) {
        Type<?> type = wrapperType;

        while (type.elementType() != null && isObjectWrapperClass(type.elementType().javaType())) {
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

        if (value == null || contentType == null || !isObjectWrapperClass(contentType.javaType())) {
            return value;
        }

        return wrapElement(wrapperType.javaType(), wrapAroundInnermost(contentType, value));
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

    // FieldValue.of(REPEATED, list) also accepts a list of unwrapped records. Keep their
    // enclosing schema just as for the SDK's FieldValue wrappers.
    private static FieldValue repeatedCell(final Object element) {
        return element instanceof final FieldValue cell ? cell : element instanceof FieldValueList ? FieldValue.of(FieldValue.Attribute.RECORD, element) : null;
    }

    // A hand-built cell may contain a wrapped scalar. The declaring property must
    // still see the text (including its format), and TIMESTAMP must keep the SDK's
    // units. An erased wrapper match could otherwise leave a String in Optional<Long>.
    private static FieldValue typedCell(FieldValue cell, final Class<?> targetClass) {
        if (!isManualPayload(cell.getValue()) || targetClass == null || targetClass == Object.class || isObjectWrapperClass(targetClass)) {
            return cell;
        }

        SuppliedPath path = null;
        while (cell.getValue() instanceof FieldValue || ValueWrappers.isObjectWrapper(cell.getValue())) {
            final Object value = ValueWrappers.unwrap(cell.getValue());
            if (value instanceof final FieldValue nested) {
                // A mutable Holder may point back to the enclosing cell.
                path = new SuppliedPath(cell, path);
                cell = nested;
            } else {
                // Keep a present outer wrapper around an absent inner value.
                return value == null || isSuppliedRecord(value) && !(value instanceof FieldValueList) ? cell
                        : FieldValue.of(cell.getAttribute(), value, cell.getUseInt64Timestamps());
            }
        }
        return cell;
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
        final boolean map = isMapType(type);
        if (!(map || type.isCollection())) {
            return false;
        }

        final List<Type<?>> parameterTypes = ContainerTypes.arguments(type);

        for (int i = 0; i < parameterTypes.size(); i++) {
            final Class<?> parameterClass = parameterTypes.get(i).javaType();

            if (parameterClass != Object.class && !(map && i == 0 && parameterClass == String.class)) {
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
        return unwrapRepeatedValue(field, values, false, IntFunctions.ofMap(), null);
    }

    /**
     * Unwraps a REPEATED column's value like {@link #unwrapRepeatedValue(Field, List)}, with each RECORD element as the List
     * of its field values instead of a Map when {@code recordsAsValueLists} is {@code true}. A map that will
     * subsequently be converted to a typed map must preserve field order in the meantime.
     *
     * @param elementType the unwrapped target type for a typed field, or {@code null} to retain raw values
     *
     * @throws RuntimeException if a nested record has no readable schema or its schema does not describe every field value
     */
    private static List<Object> unwrapRepeatedValue(final Field field, final List<?> values, final boolean recordsAsValueLists,
            final IntFunction<? extends Map<String, Object>> mapFactory, final Type<?> elementType) throws RuntimeException {
        final Class<?> elementClass = elementType == null ? null : elementType.javaType();
        final List<Object> list = new ArrayList<>(values.size());
        final FieldList subFields = subFieldsOf(field);
        final boolean decodeJsonNull = field != null && LegacySQLTypeName.JSON.equals(field.getType()) && isTypedJsonTarget(elementClass);
        final boolean typed = elementClass != null && elementClass != Object.class;
        final boolean text = typed && isTextType(elementType);
        final boolean int64 = typed && field != null && LegacySQLTypeName.INTEGER.equals(field.getType());
        final boolean integral = int64 && isIntegralTarget(elementClass);
        final boolean singleton = int64 && (elementClass.isArray() || elementType.isCollection());
        final boolean integralSequence = singleton && isIntegralSequence(elementType);
        final boolean wholeNumbers = typed && field != null && isWholeNumberSource(field)
                && (isIntegralTarget(elementClass) || isIntegralSequence(elementType));

        for (final Object element : values) {
            // Resolve a wrapper around a client cell before checking the numeric payload.
            final Object supplied = typed ? ValueWrappers.unwrap(element) : element;
            final FieldValue candidate = repeatedCell(supplied);
            final FieldValue cell = candidate == null ? null : typedCell(candidate, elementClass);
            final Object value = cell == null ? supplied : cell.getValue();
            if (cell != null && isRecordCell(cell)) {
                // Validate as we unwrap. A supplied list may only provide one traversal.
                if (typed && !recordsAsValueLists && field != null && LegacySQLTypeName.RECORD.equals(field.getType())) {
                    checkStructTarget(field, elementClass);
                }
                if (text) {
                    list.add(structuredJsonValue(field, cell, !recordsAsValueLists, null));
                } else {
                    final FieldValueList record = (FieldValueList) value;
                    list.add(recordsAsValueLists ? readRow(subFields, record, List.class)
                            : subFields == null ? readRow(record, Object[].class) : toMap(subFields, record, mapFactory));
                }
            } else if ((integral || singleton) && value instanceof final Number number) {
                final Object converted = integral ? exactInt64(number) : integerSingleton(number, elementType);
                list.add(converted == null ? number : converted);
            } else if (integralSequence && value instanceof final String literal) {
                // Repeated cells can each supply a nested singleton or an encoded sequence.
                list.add(readEncodedMember(field, StoredJson.parse(literal), elementType, elementType, true));
            } else if (integral && elementClass == BigInteger.class && value instanceof final String literal && !literal.isEmpty()) {
                // BigInteger's reader alone cannot enforce the narrower source range.
                // Leave empty text to the nullable/optional element codecs, matching scalar BigInteger and List<Long>.
                list.add(new BigDecimal(literal).longValueExact());
            } else if (wholeNumbers && value instanceof final String literal && hasDecimalNotation(literal)) {
                // Decode before the JSON round trip. A validated exponent such as 1e3 is still not integer text.
                list.add(isIntegralTarget(elementClass) ? wholeNumber(literal.strip(), elementType)
                        : readEncodedContainer(field, storedSequence(literal), elementType, null));
            } else if (text) {
                list.add(structuredJsonScalar(field, value));
            } else {
                list.add(decodeJsonNull && isJsonNull(value) ? null : value);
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
        return convertRepeatedValue(field, values, targetType, null, -1, null);
    }

    /**
     * Converts a repeated field for a bean property of type {@code targetType} like
     * {@link #convertRepeatedValue(Field, List, Type, NestedPlans, int, TimestampFormat)}. A value-wrapper property whose content type is a
     * container that a {@code REPEATED} value is read into ({@code Optional<List<Instant>>}, {@code Holder<byte[][]>},
     * {@code Nullable<List<Address>>}, {@code Optional<List<List<Long>>>}) or a {@link FieldValueList} holds what a property
     * of the content type is given, converted to the content type.
     *
     * @param wrappedContainerType the content type of a wrapper that can hold the decoded container, else {@code null}
     * @param dateFormat the property format for textual TIMESTAMP elements, or {@code null} for native decoding
     * @throws RuntimeException if a repeated element cannot be decoded or converted, a nested record's schema is invalid,
     *         or the requested container cannot be constructed or populated
     */
    private static Object convertRepeatedProperty(final Field field, final List<?> values, final Type<?> targetType, final Type<?> wrappedContainerType,
            final NestedPlans nestedPlans, final int column, final TimestampFormat dateFormat) throws RuntimeException {
        // The wrapper type has no element class and its JSON codec cannot decode the element text (base64, epoch seconds, a
        // RANGE literal), so the value is read for the content type. convertRepeatedValue returns the unwrapped List for a
        // content that is not parameterized (String[], Long[][]), which the wrapper must not hold: convert it first. Any other
        // wrapper property keeps the codec's result (JSON text for an Optional<String> or Optional<Object>).
        if (wrappedContainerType != null) {
            final Object content = convertRepeatedValue(field, values, wrappedContainerType, nestedPlans, column, dateFormat);

            return wrapValue(targetType,
                    content == null || isInstanceOf(wrappedContainerType.javaType(), content) ? content : convertSupplied(content, wrappedContainerType));
        }

        return convertRepeatedValue(field, values, targetType, nestedPlans, column, dateFormat);
    }

    // Resolve the type supplied to Collection<E>, which can be fixed or nested in the superclass declaration.
    private static Type<?> repeatedElementTypeOf(final Type<?> containerType) {
        return containerType.isObjectArray() || containerType.isCollection() ? ContainerTypes.element(containerType) : null;
    }

    // A wrapped array, including a primitive array, has to be constructed before
    // the wrapper can be assigned. This also covers client FieldValueLists, typed containers
    // and a bare Iterable (read as a List). Asked once per plan column (ColumnOptions.wrappedContainerType).
    private static boolean isRepeatedContentType(final Type<?> contentType) {
        return contentType.javaType().isArray() || contentType.isCollection() || FieldValueList.class.isAssignableFrom(contentType.javaType())
                || isBareIterableClass(contentType.javaType());
    }

    /**
     * Converts a repeated field like {@link #convertRepeatedValue(Field, List, Type)}, for column {@code column} of the rows
     * whose nested plans are {@code nestedPlans}, where the plan of {@code STRUCT} bean elements is reused across the column's values.
     *
     * @param nestedPlans the nested plans of the enclosing row plan (or of extractData), whose column {@code column} has
     *        {@code field} and a property of {@code declaredType}, or {@code null} to build the element plan for this value only
     * @param column the column index of {@code field}; ignored when {@code nestedPlans} is {@code null}
     * @param dateFormat the property format for textual TIMESTAMP elements, or {@code null} for native decoding
     * @throws RuntimeException if a repeated element cannot be decoded or converted, a nested record's schema is invalid,
     *         or the requested container cannot be constructed or populated
     */
    private static Object convertRepeatedValue(final Field field, final List<?> values, final Type<?> declaredType, final NestedPlans nestedPlans,
            final int column, final TimestampFormat dateFormat) throws RuntimeException {
        // Requests for the SDK type can also arrive through a nested map or wrapper.
        if (declaredType.javaType() == FieldValueList.class) {
            return repeatedPayload(field, values);
        } else if (declaredType.javaType() == byte[].class) {
            return numericBytes(values);
        }

        // An Iterable type that is neither a Collection nor a bean, with an element type (Iterable<Long>, Iterable<Instant>),
        // has no container or codec of its own. It is read exactly as a List of that element type, which it receives.
        final Type<?> targetType = declaredType.isParameterizedType() && isBareIterableClass(declaredType.javaType()) ? listTypeOf(declaredType) : declaredType;
        final Type<?> declaredElement = repeatedElementTypeOf(targetType);
        final Object plain = readPlainElements(field, values, targetType, declaredElement);
        if (plain != null) {
            return plain;
        }
        final Class<?> elementClass = declaredElement == null ? null : declaredElement.javaType();
        // The elements of a value-wrapper element type (List<Optional<Instant>>, Holder<byte[]>[]) are decoded for the wrapper's
        // content type and then wrapped (see wrappedValueTypeOf): wrapperElementType is that element type and wrappedElementType
        // its content type, both null for any other element type.
        final Type<?> wrapperElementType = elementClass != null && isObjectWrapperClass(elementClass) ? declaredElement : null;
        final Type<?> wrappedElementType = wrapperElementType == null ? null : wrappedValueTypeOf(wrapperElementType);
        // The class each element is decoded for.
        final Type<?> elementType = wrappedElementType == null ? declaredElement : wrappedElementType;
        final Class<?> decodedClass = elementType == null ? null : elementType.javaType();

        // FieldValueList is a List but has no public constructor. An explicit element type asks for
        // the client records themselves, which need no schema or JSON conversion.
        final boolean rawRecords = decodedClass == FieldValueList.class && (field == null || LegacySQLTypeName.RECORD.equals(field.getType()));
        // Each repeated JSON cell already contains a complete value. Serializing all cells
        // as an array of strings quotes nulls and scalar text again. Read structured elements
        // individually, including any iterators in hand-built cells.
        final boolean typedJson = field != null && LegacySQLTypeName.JSON.equals(field.getType()) && isTypedJsonTarget(decodedClass);
        // Decode nested TIMESTAMP containers in this same pass. A sequential or mixed list
        // can hold both SDK cells with explicit units and already converted Java values.
        final boolean structuredElements = dateFormat != null || decodedClass == Iterable.class
                || field != null && elementType != null && isTemporalSequence(field, elementType)
                || typedJson && (elementType.isBean() || elementType.isMap() || isSequenceTarget(elementType));
        if (rawRecords || structuredElements || elementType != null && isDecodedElementClass(field, elementType)) {
            final Object[] array = targetType.isObjectArray() ? N.newArray(elementClass, values.size()) : null;
            final Collection<Object> collection = array == null ? newElementCollection(targetType.javaType(), values.size()) : null;

            // The column-to-property plan of the STRUCT elements (all mapped to the same bean type with the same sub-schema),
            // built on the first STRUCT element and reused. With the enclosing nested plans, it is also reused for the column's
            // later values (the column's field and property type are fixed there), so it is built once per result.
            final FieldList elementFields = !rawRecords && !structuredElements && field != null && LegacySQLTypeName.RECORD.equals(field.getType())
                    ? field.getSubFields()
                    : null;
            BeanRowPlan elementPlan = nestedPlans == null || elementFields == null ? null : nestedPlans.elementPlan(column, elementFields);

            // Repeated values may use a sequential List; indexed reads would make decoding quadratic.
            int index = 0;
            for (final Object element : values) {
                final FieldValue fieldValue = repeatedCell(element);
                // The source wrapper need not match the destination. Keep wrapped SDK rows on
                // the schema-aware path even for a bean that does not itself use a wrapper.
                final boolean wrappedInput = fieldValue == null && ValueWrappers.isObjectWrapper(element);
                final boolean manualRecord = elementFields != null && fieldValue == null && !decodedClass.isInstance(element) && isSuppliedRecord(element);
                final boolean clientRecord = elementFields != null && fieldValue != null && isRecordCell(fieldValue);
                if (elementPlan == null && elementFields != null && (fieldValue != null || manualRecord || wrappedInput || element instanceof String)) {
                    // Client, supplied and encoded records share one schema and binding.
                    elementPlan = new BeanRowPlan(ContainerTypes.beanInfo(elementType), elementFields);
                    if (nestedPlans != null) {
                        nestedPlans.setElementPlan(column, elementPlan);
                    }
                }

                Object decoded;
                if (dateFormat != null) {
                    decoded = readFormattedTimestampElement(field, element, declaredElement, elementType, dateFormat, index);
                } else if (typedJson && isJsonNull(fieldValue == null ? element : fieldValue.getValue())) {
                    decoded = null;
                } else if (structuredElements) {
                    // A scalar is not a sequence, and a client STRUCT cannot be treated as
                    // a list of fields. Decode the element before any JSON round trip can
                    // discard its iterator, cell attributes or native values.
                    if (decodedClass == Iterable.class && fieldValue != null && isRecordCell(fieldValue)) {
                        checkStructTarget(field, decodedClass);
                    }
                    decoded = readSuppliedElement(field, element, declaredElement, index, null);
                } else if (wrappedInput || manualRecord || elementFields != null && !clientRecord && (fieldValue != null || element instanceof String)) {
                    decoded = readSuppliedElement(field, element, wrappedInput ? declaredElement : elementType, index, elementPlan);
                } else if (rawRecords) {
                    decoded = fieldValue == null ? element : fieldValue.getValue();
                    if (decoded != null && !(decoded instanceof FieldValueList)) {
                        throw new IllegalArgumentException("Expected a FieldValueList at " + (field == null ? "" : field.getName()) + "[" + index + "]");
                    }
                } else if (clientRecord) {
                    final FieldValueList struct = (FieldValueList) fieldValue.getValue();
                    checkFieldCount(elementFields, struct);
                    decoded = toEntity(elementPlan, struct);
                } else if (decodedClass == Number.class && element instanceof final String text) {
                    // A hand-built REPEATED payload can contain the bare cell texts as well as FieldValues.
                    decoded = LegacySQLTypeName.FLOAT.equals(field.getType()) && NumberText.isNonFiniteLiteral(text) ? Double.valueOf(text)
                            : NumberText.parse(text);
                } else if (fieldValue != null || element instanceof String) {
                    // A plain text element also needs the schema decoder. Otherwise a List<ByteBuffer>
                    // can contain Strings and a ByteBuffer[] fails on assignment.
                    final FieldValue cell = fieldValue != null ? fieldValue : FieldValue.of(FieldValue.Attribute.PRIMITIVE, element);
                    decoded = decodeRepeatedElement(field, cell, decodedClass, elementType);
                } else {
                    final Object supplied = binaryValue(field, element, decodedClass);
                    decoded = supplied == null || decodedClass.isInstance(supplied) ? supplied : convertSupplied(supplied, elementType);
                }

                if (wrappedElementType != null && !wrappedInput && (decoded == null || !structuredElements)) {
                    // A NULL element is what the wrapper's JSON codec gives it: an empty Optional or Nullable, null for a Holder.
                    decoded = decoded == null ? (wrapperElementType.isOptionalOrNullable() ? wrapperElementType.defaultValue() : null)
                            : wrapValue(wrapperElementType, decoded);
                }

                if (array == null) {
                    addRowValue(collection, field == null ? String.valueOf(collection.size()) : field.getName(), decoded, "property");
                } else {
                    array[index] = decoded;
                }
                index++;
            }

            return array == null ? finishCollection(collection, targetType.javaType()) : array;
        }

        final Object typedStructs = readRepeatedTypedStructs(field, values, targetType, elementClass, wrapperElementType, elementType);

        if (typedStructs != null) {
            return typedStructs;
        }

        // A STRUCT element of a Collection or array element type (List<List<Long>>, Long[][], List<Object[]>) is unwrapped as
        // the List of its field values, as a STRUCT cell read into a Collection property or an array is (readStructProperty,
        // readRow), and then typed by the codec. Rows and other element types get a Map, which such an element cannot be.
        // Both tests below are made for decodedClass, the content class of a value-wrapper element type, by which the element
        // is read before it is wrapped, so List<Optional<List<Long>>> elements are read as List<List<Long>> elements are.
        final boolean recordsAsValueLists = decodedClass != null && (Collection.class.isAssignableFrom(decodedClass) || decodedClass.isArray());

        // A repeated column read into one String also needs binary values encoded
        // before the complete list is rendered as JSON.
        final Type<?> member;
        if (elementType != null) {
            member = elementType;
        } else if (targetType.javaType().isArray() && field != null && (LegacySQLTypeName.INTEGER.equals(field.getType())
                || isWholeNumberSource(field) && isIntegralTarget(targetType.javaType().componentType()))) {
            member = Type.of(targetType.javaType().componentType());
        } else {
            member = isTextType(targetType) ? targetType : null;
        }
        final List<Object> unwrapped = unwrapRepeatedValue(field, values, recordsAsValueLists,
                elementType != null && isMapType(elementType) ? IntFunctions.ofLinkedHashMap() : IntFunctions.ofMap(), member);
        if (elementClass == Object.class && targetType.javaType().isInstance(unwrapped)) {
            // The fresh list already has the requested shape. A JSON round trip would lose
            // opaque values, including client Range objects inside a supplied record.
            return unwrapped;
        }
        // An array of beans can contain numeric properties even though the array type itself is not
        // parameterized. Converting the unwrapped list later would parse those JSON cells as doubles.
        return targetType.isParameterizedType() || targetType.isCollection()
                || targetType.isObjectArray() && (TypedJson.requiresTypedRead(targetType) || JsonBuffers.holdsByteBufferType(targetType))
                        ? valueOfJson(targetType, unwrapped, i -> field == null ? String.valueOf(i) : field.getName())
                        : unwrapped;
    }

    /**
     * Reads a REPEATED column of ordinary text cells straight into a list or array of strings or numbers. The general path
     * writes the whole column as JSON and parses it again, which dominates the read of a long array such as an embedding.
     *
     * @return the filled list or array, or {@code null} if the general path must read the column: for any other target type,
     *         a cell that does not hold text, or a number whose spelling only the type's codec can judge
     */
    private static Object readPlainElements(final Field field, final List<?> values, final Type<?> targetType, final Type<?> elementType) {
        // A mixed payload can force a restart through the general decoder. Leave
        // sequential inputs to that decoder so we never exhaust their iterator here.
        if (!(values instanceof RandomAccess) && !(values instanceof FieldValueList)) {
            return null;
        }
        final Class<?> cls = targetType.javaType();
        final boolean array = cls.isArray();
        if (field == null || LegacySQLTypeName.RECORD.equals(field.getType()) || LegacySQLTypeName.RANGE.equals(field.getType())
                || !array && !(targetType.isCollection() && cls.isAssignableFrom(ArrayList.class))) {
            return null;
        }
        final Class<?> member = array ? cls.componentType() : elementType.javaType();
        if (!(member == String.class || isPlainNumberClass(member)) || elementType != null && !elementType.equals(Type.of(member))) {
            return null;
        }

        final int size = values.size();
        final Object items = array ? Array.newInstance(member, size) : null;
        final List<Object> list = array ? null : new ArrayList<>(size);
        for (int index = 0; index < size; index++) {
            if (!(values.get(index) instanceof final FieldValue cell)) {
                return null;
            }
            final Object raw = cell.getValue();
            final Object value = raw instanceof final String text && member != String.class ? plainNumber(text, member) : raw;
            if (raw != null && (value == null || !(raw instanceof String))) {
                return null;
            }
            if (!array) {
                list.add(value);
            } else if (value != null) {
                Array.set(items, index, value);
            }
        }
        return array ? items : list;
    }

    private static boolean isPlainNumberClass(final Class<?> cls) {
        return cls == long.class || cls == Long.class || cls == double.class || cls == Double.class || cls == int.class || cls == Integer.class
                || cls == float.class || cls == Float.class;
    }

    // Parses the decimal text the service sends. Returns null for text on which the codecs differ from the JDK parsers
    // (blank, padded, hexadecimal or suffixed text, NaN) or report their own error (a malformed or overflowing number).
    private static Number plainNumber(final String text, final Class<?> cls) {
        final boolean decimal = cls == double.class || cls == Double.class || cls == float.class || cls == Float.class;
        final int length = text.length();
        for (int i = 0; i < length; i++) {
            final char ch = text.charAt(i);
            if ((ch < '0' || ch > '9') && !(ch == '-' && i == 0 || decimal && i < length - 1 && ".eE+-".indexOf(ch) >= 0)) {
                return null;
            }
        }
        try {
            if (cls == long.class || cls == Long.class) {
                return Long.valueOf(text);
            } else if (cls == int.class || cls == Integer.class) {
                return Integer.valueOf(text);
            }
            return cls == double.class || cls == Double.class ? (Number) Double.valueOf(text) : Float.valueOf(text);
        } catch (final NumberFormatException e) {
            return null;
        }
    }

    /**
     * Reads a repeated STRUCT as one container per record. Each record has its own representation:
     * SDK cells retain their schema, supplied sequences can be single-use, and supplied maps can
     * omit members. A JSON round trip for the entire column would lose those distinctions.
     * Returns {@code null} for other inputs.
     */
    private static Object readRepeatedTypedStructs(final Field field, final List<?> values, final Type<?> targetType, final Class<?> elementClass,
            final Type<?> wrapperElementType, final Type<?> elementType) {
        if (field == null || elementType == null || values.isEmpty() || !LegacySQLTypeName.RECORD.equals(field.getType()) || field.getSubFields() == null
                || (!elementType.isCollection() && !elementType.javaType().isArray() && !isMapType(elementType))) {
            return null;
        }

        final FieldList fields = field.getSubFields();
        final Type<?> target = wrapperElementType == null ? elementType : wrapperElementType;
        final Type<?> nativeType = typedStructElementType(elementType, fields, null);
        final Type<?> memberType = nativeType != null ? nativeType : ContainerTypes.element(elementType);
        // Other types retain their STRUCT codec.
        final boolean direct = nativeType != null || isDirectMember(memberType);
        // Named and encoded records do not have the cells typedStructElementType inspects in a client record.
        final Type<?> wrappedMember = wrappedValueTypeOf(memberType);
        final Type<?> memberContent = wrappedMember == null ? memberType : wrappedMember;
        final boolean suppliedByField = nativeType != null || fields.stream().anyMatch(member -> isTemporalSequence(member, memberContent));

        final Object[] array = targetType.isObjectArray() ? N.newArray(elementClass, values.size()) : null;
        final Collection<Object> collection = array == null ? newElementCollection(targetType.javaType(), values.size()) : null;
        int index = 0;

        for (final Object element : values) {
            final Object decoded;
            final FieldValue cell;
            try {
                // A wrapped SDK row still carries the client's cell attributes, even if
                // the destination wrapper differs. Inspect it before the JSON fallback.
                final FieldValue supplied = repeatedCell(ValueWrappers.unwrap(element));
                cell = supplied == null ? null : typedCell(supplied, elementType.javaType());
            } catch (final IllegalArgumentException e) {
                throw cannotDecodeElement(field, index, target, e);
            }
            if (element == null || cell != null && cell.getValue() == null) {
                // One NULL must not force every other record through the untyped JSON fallback.
                decoded = wrapperElementType != null && wrapperElementType.isOptionalOrNullable() ? wrapperElementType.defaultValue() : null;
            } else if (cell != null && isRecordCell(cell)) {
                final FieldValueList record = (FieldValueList) cell.getValue();
                checkFieldCount(fields, record);
                final Object container;
                if (direct) {
                    container = readTypedStructContainer(fields, record, elementType, memberType, "property");
                } else {
                    container = readStructValue(field, record, elementType.javaType(), elementType, null, -1);
                }
                decoded = wrapperElementType == null ? container : wrapValue(wrapperElementType, container);
            } else {
                final Object raw = cell == null ? element : cell.getValue();
                decoded = suppliedByField ? readSuppliedElement(field, raw, target, index, null) : readPlainStruct(field, raw, target, elementType, index);
            }

            if (array == null) {
                addRowValue(collection, field.getName(), decoded, "property");
            } else {
                array[index] = decoded;
            }
            index++;
        }

        return array == null ? finishCollection(collection, targetType.javaType()) : array;
    }

    // Without a native codec, a record can also be supplied as JSON text. Keep that
    // conversion for other shapes, but decode positional values and named cells first.
    private static Object readPlainStruct(final Field field, final Object raw, final Type<?> target, final Type<?> type, final int index) {
        try {
            final Object content = ValueWrappers.unwrap(raw);
            final boolean array = content != null && content.getClass().isArray();
            final boolean record = isMapType(type) ? content instanceof Map
                    : array || content instanceof Iterable || type.javaType() == byte[].class && content instanceof ByteBuffer;
            if (!record) {
                final Object decoded = readEncodedRecord(field.getSubFields(), content, type);
                if (decoded != null) {
                    return type == target ? decoded : wrapValue(target, decoded);
                }
                return readJsonElement(raw, target);
            }
            if (array && !(content instanceof Object[]) && !(type.javaType().isArray() && !type.isObjectArray())) {
                checkFieldCount(field.getSubFields(), Array.getLength(content));
                if (isNumericArray(content) && isIntegralSequence(type)) {
                    final Object decoded = readNumericArray(field, field.getSubFields(), content, type);
                    return type == target ? decoded : wrapValue(target, decoded);
                }
                return readJsonElement(content, target);
            }
            return readSuppliedValue(field, raw, target, SuppliedPosition.REPEATED_ELEMENT, null, null);
        } catch (final RuntimeException e) {
            throw cannotDecodeElement(field, index, target, e);
        }
    }

    private static boolean isNumericArray(final Object value) {
        return value instanceof long[] || value instanceof int[] || value instanceof short[] || value instanceof byte[] || value instanceof double[]
                || value instanceof float[];
    }

    // A primitive array can supply a positional record or a sequence for a
    // single INT64 field. Decode each member directly into its final container.
    // A JSON round trip can truncate fractions or change large binary integers.
    private static Object readNumericArray(final Field field, final FieldList fields, final Object source, final Type<?> declaredType) {
        // Resolve both the element and the collection factory from the same concrete sequence type.
        final Type<?> type = declaredType.javaType() == Iterable.class ? listTypeOf(declaredType) : declaredType;
        final int size = Array.getLength(source);
        final boolean array = type.javaType().isArray();
        final Type<?> element = arrayOrContainerElement(type);
        final Object result = array ? Array.newInstance(element.javaType(), size) : null;
        final Collection<Object> elements = array ? null : RowContainers.newCollection(type.javaType(), size);
        final SuppliedPosition position = fields == null ? SuppliedPosition.REPEATED_ELEMENT
                : array ? SuppliedPosition.ARRAY_ELEMENT : SuppliedPosition.COLLECTION_ELEMENT;
        for (int i = 0; i < size; i++) {
            final Field member = fields == null ? field : fields.get(i);
            final Object decoded = readSuppliedValue(member, Array.get(source, i), element, position, null, null);
            if (array) {
                Array.set(result, i, decoded);
            } else {
                addRowValue(elements, member.getName(), decoded, "property");
            }
        }
        return array ? result : finishCollection(elements, type.javaType());
    }

    // A record encoded as text may contain another record. Keep the source of
    // each number until its field and destination type are both known. The
    // ordinary JSON codec can truncate 1.25 to 1 or reject even 1.0 for an array.
    private static Object readEncodedRecord(final FieldList fields, final Object value, final Type<?> type) {
        final boolean positional = type.isCollection() || type.javaType().isArray();
        if (!positional && !isMapType(type) && !isEntityBeanType(type) || value == null || isJsonNull(value)) {
            return null;
        }

        final StoredJson token;
        final String text;
        if (value instanceof final StoredJson item) {
            token = item;
            text = item.isQuoted() ? item.text() : null;
        } else {
            token = null;
            text = value instanceof final String s ? s : null;
        }
        final boolean encoded = text != null && text.stripLeading().startsWith(positional ? "[" : "{");
        if (!positional && !encoded && (token == null || !token.isObject())) {
            return null;
        }
        if (!positional && isEntityBeanType(type)) {
            final BeanRowPlan plan = new BeanRowPlan(ContainerTypes.beanInfo(type), fields);
            return plan.readEncodedBean(encoded ? StoredJson.parse(text) : token, type);
        }

        final Type<?> element = arrayOrContainerElement(type);
        final Type<?> wrapped = wrappedValueTypeOf(element);
        final Type<?> content = wrapped == null ? element : wrapped;
        // An ordinary map has no width constraint. Let its codec parse it once.
        // An @Entity Map subclass must stay here so it is populated as a map via convertFieldMap.
        if (!positional && !isEntityMapType(type) && !needsEncodedMembers(fields, content)) {
            return null;
        }

        final StoredJson row = encoded ? StoredJson.parse(text) : token;
        if (positional) {
            // Count positions before a Set can merge duplicates or a codec can
            // treat a scalar as a singleton. Object keys do not imply column order.
            if (row != null && row.isObject()) {
                throw new IllegalArgumentException("Expected a positional record for " + type.name());
            }
            checkFieldCount(fields, row != null && row.isArray() ? row.size() : 1);
            if (!needsEncodedMembers(fields, content)) {
                return null;
            }
        }

        if (row == null) {
            if (!isIntegralTarget(content.javaType())) {
                return null;
            }
            if (value instanceof final Number number) {
                return readJsonElement(exactInt64(number), type);
            }
            if (text == null || text.isBlank()) {
                return null;
            }
            return readEncodedSequence(StoredJson.parse(text), fields, null, type, element, content, null);
        }

        if (positional) {
            return readEncodedSequence(row, fields, null, type, element, content, null);
        }

        final Map<String, Object> entries = N.newLinkedHashMap(row.size());
        for (int i = 0; i < row.size(); i++) {
            final String name = row.key(i).text();
            // Require a schema field for each entry. Guessing a codec for an unknown name
            // could interpret the same timestamp text in different units within one map.
            entries.put(name, readEncodedMember(fields.get(name), row.get(i), element, content, false));
        }
        return convertFieldMap(entries, type);
    }

    private static boolean needsEncodedMembers(final FieldList fields, final Type<?> content) {
        if (content.javaType() == ByteBuffer.class || isBufferSequence(content)) {
            return true;
        }
        final boolean integral = isIntegralTarget(content.javaType());
        final boolean temporal = isDateTimeClass(content.javaType()) || isDateTimeSequence(content);
        final boolean date = isDateClass(content.javaType()) || isDateSequence(content);
        final boolean nested = content.isBean() || isMapType(content) || isSequenceTarget(content) || content.javaType().isArray();
        if (!integral && !nested && !temporal && !date) {
            return false;
        }
        for (final Field field : fields) {
            final boolean structured = field.getMode() == Field.Mode.REPEATED || field.getSubFields() != null;
            if (structured && nested || integral && field.getSubFields() != null || temporal && LegacySQLTypeName.TIMESTAMP.equals(field.getType())
                    || date && LegacySQLTypeName.DATE.equals(field.getType())
                    || LegacySQLTypeName.INTEGER.equals(field.getType()) && (integral || isIntegralSequence(content))) {
                return true;
            }
        }
        return false;
    }

    // A plain Set keeps the order of the array, as it does when the JSON codec builds it.
    private static Collection<Object> newElementCollection(final Class<?> cls, final int size) {
        return cls == Set.class || cls == HashSet.class ? LinkedHashSet.newLinkedHashSet(size) : RowContainers.newCollection(cls, size);
    }

    // A positional STRUCT uses the schema field at each index. A REPEATED
    // column uses the same field for every member, without grouping a second time.
    private static Object readEncodedSequence(final StoredJson row, final FieldList fields, final Field repeated, final Type<?> type, final Type<?> element,
            final Type<?> content, final TimestampFormat format) {
        final boolean array = type.javaType().isArray();
        final boolean singleton = !row.isArray();
        final int size = singleton ? 1 : row.size();
        final Object result = array ? Array.newInstance(element.javaType(), size) : null;
        final Collection<Object> elements = array ? null : newElementCollection(type.javaType(), size);
        for (int i = 0; i < size; i++) {
            final Field member = repeated == null ? fields.get(i) : repeated;
            final Object decoded = readEncodedMember(member, singleton ? row : row.get(i), element, content, repeated != null, format);
            if (array) {
                Array.set(result, i, decoded);
            } else {
                addRowValue(elements, member.getName(), decoded, "property");
            }
        }
        return array ? result : finishCollection(elements, type.javaType());
    }

    private static Object readEncodedMember(final Field member, final StoredJson input, final Type<?> type, final Type<?> content,
            final boolean repeatedElement) {
        return readEncodedMember(member, input, type, content, repeatedElement, null);
    }

    private static Object readEncodedMember(final Field member, final StoredJson input, final Type<?> type, final Type<?> content,
            final boolean repeatedElement, final TimestampFormat format) {
        // A blank timestamp or date member is absent. A fallback to the generic token reader can still construct
        // a singleton containing null, which a sorted set may reject, or keep the text of a client type.
        final boolean clientTime = isClientTime(member, content.javaType());
        if (input.isNull() || input.isQuoted() && input.text().isBlank() && (clientTime || isTemporalSequence(member, content))) {
            return type.isOptionalOrNullable() || type.javaType().isPrimitive() ? type.defaultValue() : null;
        }
        if (member.getSubFields() == null) {
            checkBufferSource(member.getType(), content.javaType(), content);
        }

        final Object value;
        if (!repeatedElement && member.getMode() == Field.Mode.REPEATED && (isSequenceTarget(content) || content.javaType().isArray())
                || (LegacySQLTypeName.INTEGER.equals(member.getType()) || repeatedElement && isWholeNumberSource(member)) && isIntegralSequence(content)
                || isTemporalSequence(member, content)) {
            // An encoded sequence can also occupy a quoted cell or be a singleton.
            // Inspect its original token before a collection reader narrows the number.
            final String text = input.isQuoted() ? input.text() : null;
            final StoredJson values = text != null && text.stripLeading().startsWith("[") ? StoredJson.parse(text) : input;
            if (content.javaType() == Iterable.class && LegacySQLTypeName.TIMESTAMP.equals(member.getType()) && !values.isArray()) {
                throw scalarIterableError();
            }
            value = readEncodedContainer(member, values, content, format);
        } else if (member.getSubFields() != null) {
            checkStructTarget(member, content.javaType());
            if (isIntegralTarget(content.javaType())) {
                // A scalar target can read only the sole field of a record. Keep
                // its schema even when that record is nested in another sequence.
                final FieldList fields = member.getSubFields();
                checkFieldCount(fields, 1);
                return readEncodedMember(fields.get(0), input, type, content, false);
            }
            value = readEncodedRecord(member.getSubFields(), input, content);
        } else if (isIntegralTarget(content.javaType()) && !LegacySQLTypeName.JSON.equals(member.getType())) {
            if (repeatedElement && isWholeNumberSource(member) && hasDecimalNotation(input.text())) {
                final Object exact = wholeNumber(input.text(), content);
                return type == content ? exact : wrapValue(type, exact);
            }
            return readEncodedInteger(member, input, type, content);
        } else if (LegacySQLTypeName.TIMESTAMP.equals(member.getType()) && isDateTimeClass(content.javaType()) && input.isQuoted()) {
            // Quoted numbers use the source cell's units, including an explicit microsecond
            // flag. Bare JSON numbers stay with the ordinary millisecond reader below.
            final String text = input.text();
            if (NumberText.isDecimalLiteral(text)) {
                final FieldValue cell = FieldValue.of(FieldValue.Attribute.PRIMITIVE, text, format != null && format.micros);
                value = decodeTypedValue(member, cell, content.javaType(), content);
            } else if (format != null) {
                value = format.parse(text, content);
            } else {
                value = clientTime ? readIsoTimestamp(text, content) : null;
            }
        } else if (clientTime && LegacySQLTypeName.TIMESTAMP.equals(member.getType())) {
            // The JSON reader has no conversion to the client type. It would leave a Long in the List<Timestamp>.
            value = com.google.cloud.Timestamp.ofTimeMicroseconds(Math.multiplyExact(input.longValueExact(), 1000L));
        } else if (LegacySQLTypeName.DATE.equals(member.getType()) && isDateClass(content.javaType())) {
            value = readDateText(input.text(), content.javaType());
        } else {
            value = null;
        }
        if (value == null) {
            return JSON_READER.readToken(input, type);
        }
        return type == content ? value : wrapValue(type, value);
    }

    private static Object readEncodedContainer(final Field field, final StoredJson values, final Type<?> content, final TimestampFormat format) {
        final Type<?> sequence = content.javaType() == Iterable.class ? listTypeOf(content) : content;
        final Type<?> element = arrayOrContainerElement(sequence);
        final Type<?> wrapped = wrappedValueTypeOf(element);
        return readEncodedSequence(values, null, field, sequence, element, wrapped == null ? element : wrapped, format);
    }

    private static Object readEncodedInteger(final Field member, final StoredJson input, final Type<?> element, final Type<?> content) {
        // Quoted cell text follows the client integer syntax. A bare decimal must
        // be exact before conversion, including a NUMERIC next to an INT64.
        final Object number;
        if (content.javaType() == BigInteger.class && !LegacySQLTypeName.INTEGER.equals(member.getType())) {
            number = input.isQuoted() ? new BigInteger(input.text()) : new BigDecimal(input.source()).toBigIntegerExact();
        } else {
            final long exact = input.isQuoted() ? Long.parseLong(input.text()) : input.longValueExact();
            number = content.javaType() == Long.class || content.javaType() == long.class ? Long.valueOf(exact) : N.convert(exact, content);
        }
        return content == element ? number : wrapValue(element, number);
    }

    private static Type<?> arrayOrContainerElement(final Type<?> type) {
        return type.javaType().isArray() && !type.isObjectArray() ? Type.of(type.javaType().componentType()) : ContainerTypes.element(type);
    }

    // A manual record is usually shallow. Track identities only along the current
    // branch, without allocating a hash table per record or rejecting shared siblings.
    private record SuppliedPath(Object source, SuppliedPath parent) {
        SuppliedPath {
            if (parent != null) {
                parent.check(source);
            }
        }

        void check(final Object child) {
            for (SuppliedPath step = this; step != null; step = step.parent) {
                if (step.source == child) {
                    throw new IllegalArgumentException("Cyclic BigQuery record");
                }
            }
        }
    }

    private static Object readSuppliedElement(final Field field, final Object value, final Type<?> type, final int index, final BeanRowPlan elementPlan) {
        try {
            return readSuppliedValue(field, value, type, SuppliedPosition.REPEATED_ELEMENT, null, elementPlan);
        } catch (final RuntimeException e) {
            throw cannotDecodeElement(field, index, type, e);
        }
    }

    private static IllegalArgumentException cannotDecodeElement(final Field field, final int index, final Type<?> type, final RuntimeException cause) {
        return new IllegalArgumentException("Cannot decode " + (field == null ? "" : field.getName()) + "[" + index + "] as " + type.name(), cause);
    }

    // A STRUCT in an Object slot has the shape of its enclosing row. Only a direct
    // Object property receives the original record, including its client metadata.
    private enum SuppliedPosition {
        PROPERTY(null), REPEATED_ELEMENT(Map.class), MAP_VALUE(Map.class), COLLECTION_ELEMENT(List.class), ARRAY_ELEMENT(Object[].class);

        final Class<?> recordShape;

        SuppliedPosition(final Class<?> recordShape) {
            this.recordShape = recordShape;
        }

        boolean isMember() {
            return this == MAP_VALUE || this == ARRAY_ELEMENT || this == COLLECTION_ELEMENT;
        }
    }

    private static boolean needsSuppliedConversion(final Field field, final Object value, final Type<?> type) {
        if (ValueWrappers.isObjectWrapper(value)) {
            // The erased class of Optional<Map> can match Optional<Child>.
            // Check the contained fields before a property can retain that map.
            return isMapType(type) || isSequenceTarget(type) || type.javaType().isArray() || isEntityBeanType(type);
        }
        if (value instanceof Map) {
            // A hand-built JSON object may already contain native buffers. Serializing
            // them to JSON would retain the written prefix and lose the readable bytes.
            return (field == null || LegacySQLTypeName.JSON.equals(field.getType()) || field.getSubFields() != null)
                    && (isMapType(type) || isEntityBeanType(type));
        }
        if (field != null && LegacySQLTypeName.INTEGER.equals(field.getType())
                && (value instanceof Object[] || value instanceof Iterable || isNumericArray(value)) && isIntegralSequence(type)) {
            return true;
        }
        // A manually supplied array or iterable can also occupy a scalar cell.
        // Decode its members before erasure lets Optional<FieldValue> pass as Optional<Long>.
        return isSuppliedSequence(value) && isSequenceTarget(type) || value instanceof byte[] && acceptsBinaryElement(type);
    }

    // A BYTES payload carries no sequence dimension. Do not change numeric byte-by-byte conversions.
    private static boolean acceptsBinaryElement(final Type<?> type) {
        if (!isSequenceTarget(type)) {
            return false;
        }
        final Type<?> element = type.javaType() == Iterable.class ? ContainerTypes.element(listTypeOf(type)) : ContainerTypes.element(type);
        final Type<?> content = wrappedValueTypeOf(element);
        final Class<?> cls = (content == null ? element : content).javaType();
        return cls == Object.class || cls == byte[].class || cls == ByteBuffer.class;
    }

    // Primitive arrays also carry a sequence dimension. Only byte[] represents a single binary value.
    private static boolean isSuppliedSequence(final Object value) {
        return value instanceof Iterable<?> || value != null && value.getClass().isArray() && !(value instanceof byte[]);
    }

    // SDK values are text, a Range, a list of cells (including FieldValueList), or null.
    private static boolean isManualPayload(final Object value) {
        return value != null && !(value instanceof String || value instanceof List || value instanceof Range);
    }

    private static Object readSuppliedProperty(final Field field, final Object value, final Type<?> type) {
        try {
            // A scalar wrapper or map that is itself the declared collection element
            // represents a singleton. A sequence already has its own dimension.
            final Object content = type.isCollection() ? ValueWrappers.unwrap(value) : value;
            final boolean singleton = type.isCollection() && !(content instanceof byte[]) && !isSuppliedSequence(content)
                    && ContainerTypes.element(type).javaType().isInstance(value);
            return readSuppliedValue(field, singleton ? List.of(value) : value, type, SuppliedPosition.PROPERTY, null, null);
        } catch (final ClassCastException e) {
            throw new IllegalArgumentException("Cannot decode " + (field == null ? "value" : field.getName()) + " as " + type.name(), e);
        }
    }

    // Only for manually supplied values. Check and decode in one pass: an Iterable may provide
    // just one iterator, and a raw class match cannot tell Map<String, String> from Map<String, Instant>.
    private static Object readSuppliedValue(final Field field, final Object value, final Type<?> declaredType, final SuppliedPosition position,
            final SuppliedPath ancestors, final BeanRowPlan elementPlan) {
        final boolean repeatedElement = position == SuppliedPosition.REPEATED_ELEMENT;
        final boolean repeatedField = !repeatedElement && field != null && field.getMode() == Field.Mode.REPEATED;
        final boolean untyped = declaredType == null || declaredType.javaType() == Object.class;
        final boolean suppliedSequence = repeatedField && (value instanceof Object[] || value instanceof Iterable<?>);
        if (untyped && !suppliedSequence) {
            final FieldValue cell = repeatedCell(value);
            if (cell == null) {
                // A manual STRUCT can itself contain client cells. Give these the
                // enclosing row's shape, leaving opaque Object properties alone.
                if (position.isMember() && !repeatedField && field != null && field.getSubFields() != null) {
                    if (position == SuppliedPosition.MAP_VALUE && value instanceof final Map<?, ?> map) {
                        return readSuppliedMap(field.getSubFields(), map, Type.of(Map.class), new SuppliedPath(value, ancestors), true);
                    }
                    if (position != SuppliedPosition.MAP_VALUE && (value instanceof Object[] || value instanceof Iterable)) {
                        return readSuppliedSequence(field, field.getSubFields(), Type.of(position.recordShape), new SuppliedPath(value, ancestors), true,
                                false);
                    }
                }
                return value;
            }
            if (isRecordCell(cell) && position.recordShape != null) {
                return readRow(subFieldsOf(field), (FieldValueList) cell.getValue(), position.recordShape);
            }
            return isRepeatedCell(cell) ? unwrapRepeatedValue(field, (List<?>) cell.getValue()) : cell.getValue();
        }

        // An untyped REPEATED field can mix SDK cells with opaque values. Decode it as
        // List<Object> in the same pass as a typed sequence, leaving its elements opaque
        // unless they are client cells. A list inside that field is itself one element.
        final Type<?> type = untyped ? Type.of(List.class) : declaredType;
        if (value == null || value instanceof final FieldValue cell && cell.isNull()) {
            return type.isOptionalOrNullable() ? type.defaultValue() : null;
        }

        final Class<?> cls = type.javaType();
        if (isObjectWrapperClass(cls)) {
            final boolean wrapped = cls.isInstance(value);
            if (!wrapped && field == null && (value instanceof String || value instanceof Number || value instanceof Boolean)) {
                // The JSON wrapper reader can distinguish an absent Nullable from a present
                // null, including the quoted "null" accepted by an abstract number reader.
                return readJsonElement(value, type);
            }
            final Object content = wrapped ? ValueWrappers.contentOf(value) : value;
            // An absent outer Optional must not acquire an empty inner Optional.
            if (content == null) {
                return value;
            }
            final Object decoded = readSuppliedValue(field, content, type.elementType(), position, ancestors, elementPlan);
            if (decoded == null) {
                return type.isOptionalOrNullable() ? type.defaultValue() : null;
            }
            return wrapped && content == decoded ? value : wrapElement(cls, decoded);
        }

        // Both the supplied row and its individual fields can have extra wrapper layers.
        if (ValueWrappers.isObjectWrapper(value)) {
            return readSuppliedValue(field, ValueWrappers.unwrap(value), type, position, ancestors, elementPlan);
        }

        // Group the entire payload after unwrapping both sides. Otherwise the generic array
        // conversion splits it into separate bytes and drops an empty payload altogether.
        if (value instanceof byte[] && acceptsBinaryElement(type)) {
            return readSuppliedValue(field, List.of(value), type, position, ancestors, elementPlan);
        }

        // A compatible wrapped list can keep both its identity and its wrapper
        // when the member-by-member conversion below leaves every value intact.
        if (suppliedSequence && ancestors == null && position == SuppliedPosition.PROPERTY && isSequenceTarget(type)
                && !(value instanceof List && cls.isInstance(value))) {
            // A repeated column is a list of separate cells. A supplied array or one-shot
            // iterable needs exactly the same decoding and scalar checks as the SDK list.
            final Object decoded = convertRepeatedValue(field, repeatedItems(value), type);
            // An object array may be staged as a List. Finish the conversion before
            // an erased wrapper can accept the intermediate value as its content.
            return cls.isInstance(decoded) ? decoded : convertSupplied(decoded, type);
        }
        final FieldList fields = field != null && !repeatedField ? field.getSubFields() : null;
        if (cls == Iterable.class && field != null && !repeatedField && LegacySQLTypeName.RECORD.equals(field.getType())) {
            // Encoding a positional record as JSON does not turn its fields into a repeated column.
            checkStructTarget(field, cls);
        }
        final boolean int64 = field != null && LegacySQLTypeName.INTEGER.equals(field.getType());
        if ((int64 || fields != null) && !cls.isInstance(value) && cls != byte[].class && isNumericArray(value) && isIntegralSequence(type)) {
            if (fields != null) {
                checkFieldCount(fields, Array.getLength(value));
            }
            return readNumericArray(field, fields, value, type);
        }
        if (fields != null && cls.isArray() && !type.isObjectArray()) {
            // A BYTES scalar needs no width check. A positional STRUCT must be
            // measured before binaryValue can turn an Iterable into an opaque byte[].
            if (value instanceof Object[] || value instanceof Iterable && !(value instanceof FieldValueList)) {
                return readSuppliedSequence(field, fields, type, new SuppliedPath(value, ancestors), false, true);
            }
            if (value.getClass().isArray()) {
                checkFieldCount(fields, Array.getLength(value));
                if (cls != byte[].class && !cls.isInstance(value)) {
                    return readJsonElement(value, type);
                }
            } else if (cls == byte[].class && value instanceof final ByteBuffer buffer) {
                checkFieldCount(fields, buffer.remaining());
            }
        }
        final Object binary = binaryValue(field, value, cls);
        if (binary != value) {
            return binary;
        }

        if (isTextType(type) && (repeatedField || position.isMember() && fields != null)) {
            // A structural field of a text-valued row (or a REPEATED subfield of a supplied bean)
            // is JSON. Match the SDK row shape, including named children in a map and positional
            // children in a list or array.
            final FieldValue cell = value instanceof final FieldValueList row ? listCell(field, row) : value instanceof final FieldValue fv ? fv : null;
            if (cell != null) {
                return readContainerElement(field, cell, type, position == SuppliedPosition.MAP_VALUE);
            }
            if (repeatedField && field.getSubFields() == null && (value instanceof Iterable || value.getClass().isArray())) {
                // Native buffers and primitive arrays inside a supplied list must reach the same
                // decoder as their equivalents inside an SDK repeated field.
                final FieldValue repeated = FieldValue.of(FieldValue.Attribute.REPEATED, repeatedItems(value));
                return readContainerElement(field, repeated, type, position == SuppliedPosition.MAP_VALUE);
            }
            if (isSuppliedRecord(value)) {
                final Type<?> shape = value instanceof Map ? Type.of(Map.class) : Type.of(List.class);
                final String json = jsonText(readSuppliedValue(field, value, shape, position, ancestors, null));
                return cls.isInstance(json) ? json : N.convert(json, type);
            }
        }
        if (cls == FieldValueList.class && value instanceof final List<?> items && (items instanceof FieldValueList || repeatedField)) {
            return repeatedPayload(field, items);
        }
        if (elementPlan != null) {
            final FieldValue cell = repeatedCell(value);
            if (cell != null && isRecordCell(cell)) {
                final FieldValueList record = (FieldValueList) cell.getValue();
                checkFieldCount(elementPlan.fields, record);
                return toEntity(elementPlan, record);
            }
        }
        if (value instanceof final FieldValueList list) {
            // An unwrapped list inside a record can be the payload of a REPEATED field.
            // An element of that field is itself a single record.
            return readTypedElement(field, listCell(repeatedElement ? null : field, list), type);
        }
        if (value instanceof final FieldValue supplied) {
            final FieldValue cell = typedCell(supplied, cls);
            // Within a supplied JSON object, a client cell can point back to any
            // enclosing map or list. Keep that path while unwrapping the cell.
            final Object raw = cell.getValue();
            if (ancestors != null) {
                ancestors.check(raw);
            }
            if (ancestors != null && field == null && !(raw instanceof FieldValueList) && isSuppliedRecord(raw)) {
                return readSuppliedValue(null, raw, type, position, ancestors, elementPlan);
            }
            if (fields != null && !isRecordCell(cell) || repeatedElement && isSuppliedDate(field, raw)) {
                return readSuppliedValue(field, raw, type, position, ancestors, elementPlan);
            }
            return readTypedElement(field, cell, type);
        }
        if (repeatedElement && field != null && LegacySQLTypeName.TIMESTAMP.equals(field.getType())) {
            // A supplied date or JSON number is already in Java units. A nested list may
            // also contain ISO text, while decimal strings still represent client seconds.
            if (isDateTimeClass(value.getClass()) || value instanceof Number) {
                if (isDateTimeClass(cls)) {
                    return cls.isInstance(value) ? value : N.convert(value, type);
                }
                if (isDateTimeSequence(type)) {
                    if (cls == Iterable.class) {
                        checkIterableValue(value);
                    }
                    return singletonOf(type, BigQueryExecutor::isDateTimeClass, target -> N.convert(value, target));
                }
            } else if (value instanceof final String text && isDateTimeClass(cls) && !NumberText.isDecimalLiteral(text)) {
                return readIsoTimestamp(text, type);
            }
        }
        // As above, a supplied date in a REPEATED DATE can stand for a nested list that holds only it.
        if (repeatedElement && isSuppliedDate(field, value)) {
            if (isDateClass(cls)) {
                return cls.cast(convertSuppliedDate(value, type));
            }
            if (isDateSequence(type)) {
                if (cls == Iterable.class) {
                    checkIterableValue(value);
                }
                return singletonOf(type, BigQueryExecutor::isDateClass, target -> target.javaType().cast(convertSuppliedDate(value, target)));
            }
        }
        if (value instanceof final String text && field != null) {
            if (isLongCell(field, type)) {
                // As for FieldValue.getLongValue(), without allocating a temporary cell.
                return Long.valueOf(text);
            }
            // Even a String target needs the SDK's canonical spelling for open RANGE bounds.
            if (elementPlan != null && text.stripLeading().startsWith("{")) {
                return elementPlan.readEncodedBean(StoredJson.parse(text), type);
            }
            final Object decoded = fields != null && repeatedElement ? readEncodedRecord(fields, text, type) : null;
            return decoded == null ? readTypedElement(field, FieldValue.of(FieldValue.Attribute.PRIMITIVE, value), type) : decoded;
        }

        if (value instanceof final Map<?, ?> map && (field == null || LegacySQLTypeName.JSON.equals(field.getType())) && isEntityBeanType(type)
                && !cls.isInstance(value)) {
            final SuppliedPath path = new SuppliedPath(value, ancestors);
            return JSON_READER.convertObject(map, type,
                    (member, memberType) -> readSuppliedValue(null, member, memberType, SuppliedPosition.PROPERTY, path, null));
        }
        final boolean sequence = isSequenceTarget(type);
        if (field == null && !cls.isInstance(value) && !(sequence && (value instanceof Iterable || value instanceof Object[]))
                && !(isMapType(type) && value instanceof Map)) {
            return readJsonElement(value, type);
        }

        // A member of a repeated field is itself a scalar. A boxed property needs the
        // same checked conversion as a primitive property or a typed map value.
        if (value instanceof final Number number && !repeatedField && int64) {
            if (isIntegralTarget(cls)) {
                final Number integer = exactInt64(number);
                return isInstanceOf(cls, value) ? value : N.convert(integer, type);
            }
            if (type.isCollection() || cls.isArray()) {
                final Object singleton = integerSingleton(number, type);
                if (singleton != null) {
                    return singleton;
                }
            }
        }
        // Preserve the other scalar conversions without building a singleton
        // JSON document for each integer.
        if (fields == null && field != null && !repeatedField && !isInstanceOf(cls, value) && !needsFieldDecoder(cls)) {
            if ((value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte)
                    && (type.isNumber() || isTextType(type))) {
                return N.convert(value, type);
            }
            if (value instanceof Number || value instanceof Boolean || value instanceof Character || value instanceof CharSequence
                    || (value.getClass().isArray() && !(value instanceof Object[])) || (isTextType(type) && isSuppliedRecord(value))) {
                return readJsonElement(value, type);
            }
        }

        final boolean bean = fields != null && isEntityBeanType(type) && !cls.isInstance(value) && isSuppliedRecord(value);
        // Primitive arrays have no Object[] view. Unwrap their REPEATED elements before
        // the same final array conversion as an SDK cell. A BYTES scalar stays atomic.
        final boolean primitiveArray = cls.isArray() && cls.componentType().isPrimitive() && !cls.isInstance(value)
                && (repeatedField || int64 && isIntegralTarget(cls.componentType()) && (value instanceof Object[] || value instanceof Iterable));
        if (!bean && !isMapType(type) && !sequence && !primitiveArray) {
            return cls.isPrimitive() ? convertSupplied(value, type) : cls.cast(value);
        }

        final SuppliedPath path = new SuppliedPath(value, ancestors);
        if (bean) {
            final BeanRowPlan plan = elementPlan != null ? elementPlan : new BeanRowPlan(ContainerTypes.beanInfo(type), fields);
            return readSuppliedBean(plan, value, path);
        }
        if (isMapType(type)) {
            return readSuppliedMap(fields, (Map<?, ?>) value, type, path, false);
        }

        return readSuppliedSequence(field, fields, type, path, untyped, primitiveArray);
    }

    /**
     * Reads a positional record when {@code fields} is present, or a homogeneous sequence otherwise.
     * Keeps an already compatible array or collection only if none of its elements needed conversion.
     */
    private static Object readSuppliedSequence(final Field field, final FieldList fields, final Type<?> type, final SuppliedPath path, final boolean untyped,
            final boolean primitiveArray) {
        final Object value = path.source;
        final Class<?> cls = type.javaType();
        // Object accepts the original array or collection even if it isn't a List.
        boolean changed = !untyped && !cls.isInstance(value);
        // Iterable is not a Collection, so its Abacus type has arguments but no elementType.
        final Type<?> memberType = cls == Iterable.class && !type.parameterTypes().isEmpty() ? type.parameterTypes().getFirst() : ContainerTypes.element(type);
        // Primitive arrays (double[], boolean[], etc.) cannot be cast to Iterable; box via repeatedItems.
        final Iterable<?> elements = value instanceof final Object[] array ? Arrays.asList(array)
                : value.getClass().isArray() ? repeatedItems(value) : (Iterable<?>) value;
        // An overlong positional input needs at most the schema width of scratch space.
        final int capacity = fields != null ? fields.size() : elements instanceof final Collection<?> c ? c.size() : 0;
        final List<Object> decoded = new ArrayList<>(capacity);
        final SuppliedPosition memberPosition = fields == null ? SuppliedPosition.REPEATED_ELEMENT
                : cls.isArray() ? SuppliedPosition.ARRAY_ELEMENT : SuppliedPosition.COLLECTION_ELEMENT;
        // Only an SDK field supplies native units and encoding. Nested JSON items have their own JSON kinds.
        final Field itemField = field != null && LegacySQLTypeName.JSON.equals(field.getType()) ? null : field;
        // Check both bounds in this pass. A one-shot record cannot be measured beforehand.
        for (final Object item : elements) {
            if (fields != null && decoded.size() == fields.size()) {
                throw new IllegalArgumentException("More values than fields in " + field.getName());
            }
            final Field member = fields == null ? itemField : fields.get(decoded.size());
            // The primitive array's codec consumes unwrapped scalars. Unlike a real
            // Object slot, a primitive slot cannot retain a wrapper around a cell.
            final Object raw = primitiveArray ? ValueWrappers.unwrap(item) : item;
            final Object input = primitiveArray && raw instanceof final FieldValue cell ? typedCell(cell, cls.componentType()) : raw;
            final Object converted = readSuppliedValue(member, input, memberType, memberPosition, path, null);
            decoded.add(primitiveArray && member != null && LegacySQLTypeName.INTEGER.equals(member.getType()) && isIntegralTarget(cls.componentType())
                    && ValueWrappers.unwrap(converted) instanceof final Number number ? exactInt64(number) : converted);
            changed |= converted != item;
        }
        if (fields != null) {
            checkFieldCount(fields, decoded.size());
        }

        // A bare Iterable may have just yielded its only iterator.
        if (!changed && elements instanceof Collection<?>) {
            return value;
        }
        if (primitiveArray) {
            if (cls == byte[].class) {
                return numericBytes(decoded);
            }
            return fields == null ? convertSupplied(decoded, type) : readJsonElement(decoded, type);
        }
        if (cls.isInstance(decoded)) {
            return decoded;
        }
        if (Set.class.isAssignableFrom(cls)) {
            // Sets compare even those raw elements that required no conversion.
            checkSuppliedPath(decoded, null, true);
        }
        return TypedJson.convertContainer(decoded, type, false, (item, ignored) -> item);
    }

    // N.convert can serialize an array, collection or map even when the target is a scalar.
    // In particular, formatting Optional<FieldValue> can re-enter the same array through
    // the SDK cell. Check before the codec runs, while references still have their identity.
    private static Object convertSupplied(final Object value, final Type<?> type) {
        checkConversionSource(value, type.javaType(), type);
        final java.sql.Date day = type.javaType() == java.sql.Date.class ? sqlDateOf(value) : null;
        return day == null ? N.convert(value, type) : day;
    }

    private static <T> T convertSupplied(final Object value, final Class<T> cls) {
        checkConversionSource(value, cls, null);
        final java.sql.Date day = cls == java.sql.Date.class ? sqlDateOf(value) : null;
        return day == null ? N.convert(value, cls) : cls.cast(day);
    }

    private static Object convertSuppliedDate(final Object value, final Type<?> type) {
        return type.javaType().isInstance(value) ? value : convertSupplied(value, type);
    }

    // A hand-built DATE can also hold a Java date or its epoch milliseconds.
    private static boolean isSuppliedDate(final Field field, final Object value) {
        return field != null && LegacySQLTypeName.DATE.equals(field.getType()) && value != null
                && (isDateTimeClass(value.getClass()) || value instanceof com.google.cloud.Date || value instanceof Long);
    }

    // The same calendar day, or null for any other value. The library applies a zone's local mean time to an old date,
    // so 1880-05-05 becomes 1880-05-04 in New York.
    private static java.sql.Date sqlDateOf(final Object value) {
        final java.time.LocalDate date = value instanceof final java.time.LocalDate local ? local
                : value instanceof final com.google.cloud.Date day ? java.time.LocalDate.of(day.getYear(), day.getMonth(), day.getDayOfMonth()) : null;
        // java.sql.Date has no year 0 and would silently hold the day of 1 BC.
        if (date == null || date.getYear() <= 0) {
            return null;
        }
        final java.sql.Date day = java.sql.Date.valueOf(date);
        // valueOf moves on to a later day if the zone (Pacific/Apia, 2011-12-30) or the Gregorian cutover (1582-10-10) skipped this one.
        if (!day.toLocalDate().equals(date)) {
            throw new IllegalArgumentException("java.sql.Date cannot hold " + date + " in the time zone " + java.util.TimeZone.getDefault().getID());
        }
        return day;
    }

    private static void checkConversionSource(final Object value, final Class<?> cls, final Type<?> type) {
        // A collection copied into Object[] or a map placed in a single Object
        // slot retains its references. Inspecting their contents can reject valid raw rows.
        if (cls == null || cls == Object.class || cls == Object[].class && (value instanceof Collection<?> || value instanceof Map<?, ?>)) {
            return;
        }
        if (value instanceof Map<?, ?> && (List.class.isAssignableFrom(cls) || cls == Collection.class)
                && (type == null || ContainerTypes.element(type).javaType() == Object.class)) {
            return;
        }
        checkSuppliedPath(value, null, false);
    }

    // Check only materialized values that a codec or a key lookup can traverse.
    // Never consume a one-shot Iterable before its actual conversion.
    private static void checkSuppliedPath(final Object value, final SuppliedPath ancestors, final boolean asKey) {
        if (value == null || value instanceof String || value instanceof Number) {
            return;
        }
        final Object content = ValueWrappers.unwrap(value);
        // Arrays hash by identity, and IdentityHashMap uses the identities of its
        // entries. JSON conversion walks their contents.
        if (asKey && (content instanceof Object[] || content instanceof IdentityHashMap<?, ?>)) {
            return;
        }
        if (content instanceof final FieldValue cell) {
            checkSuppliedPath(cell.getValue(), new SuppliedPath(cell, ancestors), asKey);
        } else if (content instanceof final Map<?, ?> map) {
            final SuppliedPath path = new SuppliedPath(map, ancestors);
            for (final var entry : map.entrySet()) {
                checkSuppliedPath(entry.getKey(), path, asKey);
                checkSuppliedPath(entry.getValue(), path, asKey);
            }
        } else if (content instanceof final Collection<?> items) {
            final SuppliedPath path = new SuppliedPath(items, ancestors);
            for (final Object item : items) {
                checkSuppliedPath(item, path, asKey);
            }
        } else if (content instanceof final Object[] items) {
            final SuppliedPath path = new SuppliedPath(items, ancestors);
            for (final Object item : items) {
                checkSuppliedPath(item, path, asKey);
            }
        }
    }

    private static String jsonText(final Object value) {
        checkSuppliedPath(value, null, false);
        return N.toJson(value);
    }

    // An item inside a supplied JSON container has no individual field schema. Retain
    // array-slot semantics (a numeric epoch differs from a quoted date) and reject an
    // unsupported target before a typed array could fail with ArrayStoreException.
    private static Object readJsonElement(final Object value, final Type<?> type) {
        final Object result;
        if (value instanceof final String text && type.isNumber()) {
            // Numeric strings already have the format the number codec expects.
            result = JSON_READER.decode(text, type);
        } else {
            // At the top level N.toJson returns a String without quoting it.
            checkSuppliedPath(value, null, false);
            final String json = N.toJson(Collections.singletonList(value));
            result = ((List<?>) JSON_READER.decode(json, ContainerTypes.listOf(type))).getFirst();
        }
        if (result != null && !isInstanceOf(type.javaType(), result)) {
            throw new IllegalArgumentException("Cannot decode JSON element as " + type.name());
        }
        return result;
    }

    private static boolean isSequenceTarget(final Type<?> type) {
        return type.javaType() == Iterable.class || type.isObjectArray() || type.isCollection();
    }

    // Keep compatible buffers intact. A general conversion from a byte array can return a
    // buffer positioned after the last byte. Text conversion can lose the bytes entirely.
    private static Object binaryValue(final Field field, final Object value, final Class<?> targetClass) {
        if (targetClass == ByteBuffer.class || targetClass == byte[].class) {
            final Object content = ValueWrappers.unwrap(value);
            if (content instanceof final byte[] bytes) {
                return targetClass == ByteBuffer.class ? ByteBuffer.wrap(bytes) : bytes;
            } else if (content instanceof final ByteBuffer buffer) {
                return targetClass == byte[].class ? remainingBytes(buffer) : buffer;
            } else if (targetClass == byte[].class && content != null && !(content instanceof FieldValueList)) {
                if (content instanceof final Iterable<?> items) {
                    return numericBytes(items);
                } else if (content.getClass().isArray()) {
                    final byte[] bytes = new byte[Array.getLength(content)];
                    for (int i = 0; i < bytes.length; i++) {
                        bytes[i] = numericByte(Array.get(content, i));
                    }
                    return bytes;
                }
            }
        } else if ((value instanceof ByteBuffer || value instanceof byte[]) && targetClass != null && CharSequence.class.isAssignableFrom(targetClass)) {
            final Object text = binaryText(field, value);
            return text instanceof String && !targetClass.isInstance(text) ? N.convert(text, targetClass) : text;
        }
        return value;
    }

    // The general buffer codec writes the prefix before position. BigQuery uses
    // readable buffers, so encode the remaining bytes and leave the position intact.
    private static Object binaryText(final Field field, final Object value) {
        if (value instanceof final ByteBuffer buffer) {
            return Strings.base64Encode(buffer.hasArray() && buffer.array().length == buffer.remaining() ? buffer.array() : remainingBytes(buffer));
        }
        // Numeric arrays retain their ordinary JSON representation outside a BYTES field.
        return value instanceof final byte[] bytes && field != null && LegacySQLTypeName.BYTES.equals(field.getType()) ? Strings.base64Encode(bytes) : value;
    }

    // Read each item once. In particular, do not probe an Iterable before decoding it or
    // stage every numeric member as a boxed value when the caller needs only the bytes.
    private static byte[] numericBytes(final Iterable<?> items) {
        // A concurrent collection may change between size() and iterator().
        // Use its size only as a hint, without padding missing values with zeroes.
        final int expected = items instanceof final Collection<?> collection ? collection.size() : 0;
        final Iterator<?> iterator = items.iterator();
        final byte[] bytes = expected == 0 ? N.EMPTY_BYTE_ARRAY : new byte[expected];
        int count = 0;
        while (count < expected && iterator.hasNext()) {
            bytes[count++] = numericByte(iterator.next());
        }
        if (!iterator.hasNext()) {
            return count == expected ? bytes : Arrays.copyOf(bytes, count);
        }

        final ByteList result = new ByteList(bytes);
        do {
            result.add(numericByte(iterator.next()));
        } while (iterator.hasNext());
        return result.toArray();
    }

    private static byte numericByte(final Object item) {
        final Object raw = ValueWrappers.unwrap(item);
        final Object value = raw instanceof final FieldValue cell ? ValueWrappers.unwrap(typedCell(cell, byte.class).getValue()) : raw;
        if (value instanceof Map || value instanceof Iterable || value instanceof Object[]) {
            // A nested sequence is not one byte. Its toString() could also recurse on a cycle.
            throw new IllegalArgumentException("Expected a single byte value");
        }

        // Check fractions before narrowing and read mutable accumulators once.
        return Numbers.toByte(value instanceof final Number number ? exactInt64(number) : value instanceof final Character ch ? (int) ch : value);
    }

    private static List<?> repeatedItems(final Object value) {
        if (value instanceof final List<?> list) {
            return list;
        } else if (value instanceof final Object[] array) {
            return Arrays.asList(array);
        } else if (value.getClass().isArray()) {
            final int length = Array.getLength(value);
            final List<Object> items = new ArrayList<>(length);
            for (int i = 0; i < length; i++) {
                items.add(Array.get(value, i));
            }
            return items;
        }

        final List<Object> items = new ArrayList<>(value instanceof final Collection<?> c ? c.size() : 0);
        ((Iterable<?>) value).forEach(items::add);
        return items;
    }

    private static boolean isSuppliedRecord(final Object value) {
        return value instanceof Map || value instanceof Iterable || value instanceof Object[];
    }

    // Text has to reach the same field decoder as an SDK cell. A general map-to-bean
    // conversion reads TIMESTAMP as ISO text and leaves a base64 ByteBuffer at its end.
    private static Object readSuppliedBean(final BeanRowPlan plan, final Object value, final SuppliedPath path) {
        final FieldList fields = plan.fields;
        final Object[] cells = new Object[fields.size()];
        if (value instanceof final Map<?, ?> map) {
            for (final var entry : map.entrySet()) {
                if (!(entry.getKey() instanceof final String name)) {
                    throw new IllegalArgumentException("A supplied STRUCT field must have a non-null String name");
                }
                final int index = fields.getIndex(name);
                if (cells[index] != null) {
                    throw new IllegalArgumentException("Duplicate field: " + entry.getKey());
                }
                cells[index] = suppliedBeanCell(plan, index, entry.getValue());
            }
        } else {
            final Iterable<?> items = value instanceof final Object[] array ? Arrays.asList(array) : (Iterable<?>) value;
            int index = 0;
            for (final Object item : items) {
                if (index == cells.length) {
                    throw new IllegalArgumentException("More values than fields in " + plan.entityInfo.clazz.getName());
                }
                cells[index] = suppliedBeanCell(plan, index, item);
                index++;
            }
            checkFieldCount(fields, index);
        }
        return toEntity(plan, Arrays.asList(cells), path);
    }

    private static Object suppliedBeanCell(final BeanRowPlan plan, final int index, final Object value) {
        final Field field = plan.fields.get(index);
        final PropInfo prop = plan.propInfos[index];
        if (prop != null && ValueWrappers.isObjectWrapper(value)) {
            final ColumnOptions option = plan.optionsAt(index);
            final Type<?> type = option != null && option.wrappedType != null ? option.wrappedType : prop.jsonXmlType;
            if (type.javaType() != Object.class) {
                // Wrapped cell text still needs the property's number or date format.
                // Keep empty wrappers and already decoded values on their usual path.
                final Object content = ValueWrappers.unwrap(value);
                if (content instanceof String || content instanceof FieldValue || content instanceof FieldValueList || content instanceof Range) {
                    return suppliedCell(field, content);
                }
            }
        }
        if (prop != null && value != null && !(value instanceof String || value instanceof FieldValue)
                && !(value instanceof Range || value instanceof FieldValueList) && isTextType(prop.jsonXmlType) && field.getSubFields() == null
                && field.getMode() != Field.Mode.REPEATED) {
            // A manually supplied scalar needs the same text conversion as a client cell.
            // A direct cast would reject enums and primitive optionals before the raw JSON rule runs.
            return FieldValue.of(FieldValue.Attribute.PRIMITIVE, value);
        }
        return suppliedCell(field, value);
    }

    private static Object suppliedCell(final Field field, final Object value) {
        if (value == null || value instanceof String) {
            return FieldValue.of(FieldValue.Attribute.PRIMITIVE, value);
        } else if (value instanceof Range) {
            return FieldValue.of(FieldValue.Attribute.RANGE, value);
        }
        return value instanceof final FieldValueList list ? listCell(field, list) : value;
    }

    private static FieldValue listCell(final Field field, final FieldValueList list) {
        return FieldValue.of(field != null && field.getMode() == Field.Mode.REPEATED ? FieldValue.Attribute.REPEATED : FieldValue.Attribute.RECORD, list);
    }

    private static FieldValueList repeatedPayload(final Field field, final List<?> values) {
        if (values instanceof final FieldValueList payload) {
            return payload;
        }
        // A hand-built repeated cell can hold a plain list. FieldValueList has no
        // public constructor, and a JSON round trip loses the cells' attributes.
        final List<FieldValue> cells = new ArrayList<>(values.size());
        for (final Object element : values) {
            if (!(suppliedCell(null, element) instanceof final FieldValue cell)) {
                throw new IllegalArgumentException("Expected a client cell at " + (field == null ? "" : field.getName()) + "[" + cells.size() + "]");
            }
            cells.add(cell);
        }
        return FieldValueList.of(cells);
    }

    // Field names may still require key conversion after the values have been decoded. Keep
    // the supplied map when both its keys and values already have the requested types.
    private static Object readSuppliedMap(final FieldList fields, final Map<?, ?> map, final Type<?> type, final SuppliedPath path, final boolean objectSlot) {
        final Class<?> cls = type.javaType();
        boolean changed = !cls.isInstance(map);
        final List<Type<?>> arguments = ContainerTypes.arguments(type);
        final Type<?> keyType = arguments.getFirst();
        final Type<?> valueType = arguments.getLast();
        final Map<Object, Object> entries = N.newLinkedHashMap(map.size());
        Map<Object, Field> fieldsByKey = null;
        boolean convertKeys = false;
        for (final var entry : map.entrySet()) {
            final Object key = entry.getKey();
            if (key != null && !keyType.javaType().isInstance(key)) {
                if (!(key instanceof String)) {
                    throw new IllegalArgumentException("Unexpected key type for " + type.name());
                }
                convertKeys = true;
            }
            // A caller's identity map can contain a key that recurses on hashCode.
            checkSuppliedPath(key, null, true);
            final Object original = entry.getValue();
            Field member = null;
            if (objectSlot) {
                // An Object may already contain a decoded map with unrelated keys.
                // Only replace recognized client cells, keeping the other entries opaque.
                if (original instanceof FieldValue || isSuppliedRecord(original)) {
                    if (fieldsByKey == null) {
                        fieldsByKey = indexSuppliedFields(fields, Type.of(String.class));
                    }
                    member = fieldsByKey.get(key);
                }
            } else if (fields != null && key instanceof final String name) {
                member = fields.get(name);
            } else if (fields != null && key != null && !keyType.javaType().isAssignableFrom(String.class) && needsSuppliedField(original, valueType)) {
                // A preconverted key still needs its schema for BYTES, TIMESTAMP units and nested
                // cells. Stringifying the key loses spellings such as "01" for the Long key 1.
                if (fieldsByKey == null) {
                    fieldsByKey = indexSuppliedFields(fields, keyType);
                }
                member = fieldsByKey.get(key);
                if (member == null) {
                    throw new IllegalArgumentException("No unique field for key " + key + " of " + type.name());
                }
            }
            final Object decoded = objectSlot && member == null ? original
                    : readSuppliedValue(member, original, valueType, SuppliedPosition.MAP_VALUE, path, null);
            changed |= decoded != original;
            entries.put(key, decoded);
        }
        if (entries.size() < map.size()) {
            throw new IllegalArgumentException("Duplicate field names for " + type.name());
        }
        if (!convertKeys && (!changed || cls.isInstance(entries))) {
            return changed ? entries : map;
        }
        return convertFieldMap(entries, type);
    }

    // Match readSuppliedValue's wrapper handling. A ready Optional<Instant> needs no lookup,
    // but an Optional containing a client timestamp still needs the field's timestamp decoder.
    private static boolean needsSuppliedField(Object value, Type<?> type) {
        while (type != null && isObjectWrapperClass(type.javaType())) {
            if (type.javaType().isInstance(value)) {
                value = ValueWrappers.contentOf(value);
            }
            type = type.elementType();
        }
        // A caller can supply a different wrapper than the one declared. An opaque
        // Object slot keeps that wrapper, but a typed member must see its cell metadata.
        if (type != null && type.javaType() != Object.class) {
            value = ValueWrappers.unwrap(value);
        }
        if (value instanceof Number && type != null && (isIntegralTarget(type.javaType()) || isIntegralSequence(type))) {
            // A numeric value which still needs conversion must be checked against
            // the schema. A BigInteger may fit the Java target but exceed INT64.
            return !type.javaType().isInstance(value) || value instanceof final BigInteger integer && integer.bitLength() > 63;
        }
        // A text target needs the field type to distinguish a Base64 scalar from a numeric array.
        return value instanceof final FieldValue cell ? !cell.isNull()
                : value instanceof String || isSuppliedRecord(value) || value instanceof byte[] && type != null && isTextType(type)
                        || isNumericArray(value) && type != null && !type.javaType().isInstance(value) && isIntegralSequence(type);
    }

    // Index once per supplied map. A null entry records a collision, reported only if
    // that key is used. Repeated occurrences of one name keep the last field as usual.
    private static Map<Object, Field> indexSuppliedFields(final FieldList fields, final Type<?> keyType) {
        final Map<Object, Field> result = HashMap.newHashMap(fields.size());
        for (final Field field : fields) {
            final Object key;
            try {
                key = keyType.javaType() == String.class ? field.getName() : JSON_READER.decode(field.getName(), keyType);
            } catch (final RuntimeException e) {
                // A partial record may omit a field whose name cannot be converted to this key type.
                continue;
            }
            if (result.containsKey(key)) {
                final Field previous = result.get(key);
                if (previous == null || !previous.getName().equals(field.getName())) {
                    result.put(key, null);
                    continue;
                }
            }
            result.put(key, field);
        }
        return result;
    }

    // List<Long> for Iterable<Long>, and a raw List for an untyped Iterable.
    private static Type<?> listTypeOf(final Type<?> iterableType) {
        if (iterableType.javaType() == Iterable.class && iterableType.parameterTypes().isEmpty()) {
            return Type.of(List.class);
        }
        final Type<?> element = iterableType.isCollection() ? ContainerTypes.element(iterableType) : iterableType.parameterTypes().getFirst();
        return ContainerTypes.listOf(element);
    }

    /**
     * Decodes plain cell values to {@code targetType} with its JSON codec.
     *
     * @param elementFieldName the name of the field the element at an index came from, used to name an element a
     *        collection target rejects (a map target names the entry's key, the STRUCT sub-field)
     * @throws IllegalArgumentException if the container of {@code targetType} rejects an element (a {@code null} one in an
     *         {@code ArrayBlockingQueue}, {@code ArrayDeque}, {@code TreeSet} or {@code ConcurrentLinkedQueue}, a {@code null} value in a
     *         {@code ConcurrentHashMap}, or one a {@code TreeSet} cannot compare), naming that element's field, with the
     *         container's exception as the cause (see addRowValue and nameRejectedElement). A rejection inside a nested
     *         container, or a codec failure with no element the container itself rejects, propagates the codec's exception as is
     *         (with the failed diagnosis, if any, suppressed)
     * @throws RuntimeException if a value cannot be converted to the target type, or the container cannot be constructed or populated
     */
    private static Object valueOfJson(final Type<?> targetType, final Object plain, final IntFunction<String> elementFieldName)
            throws IllegalArgumentException, RuntimeException {
        return decodeJson(targetType, jsonText(plain), elementFieldName);
    }

    // As valueOfJson, for text that already is JSON.
    private static Object decodeJson(final Type<?> targetType, final String json, final IntFunction<String> elementFieldName) {
        try {
            return JSON_READER.decode(json, targetType, elementFieldName);
        } catch (final NullPointerException | ClassCastException e) {
            // The ordinary codec exposes only the container exception, with no element index.
            throw nameRejectedElement(targetType, json, elementFieldName, e);
        }
    }

    /**
     * Names the element that made the JSON codec of the container type {@code targetType} fail with {@code e}: the elements of
     * {@code json} are decoded to their declared types into a {@code List} (or a {@code LinkedHashMap}), which accepts any
     * element, and added one by one to a new container of the property's class until one is rejected.
     *
     * @return an {@link IllegalArgumentException} naming the rejected element's field (a map entry's key), with {@code e} as the
     *         cause, in the form of addRowValue; or {@code e} itself if {@code targetType} is not a parameterized collection
     *         or map type or no element is rejected (the codec failed for another reason)
     */
    private static RuntimeException nameRejectedElement(final Type<?> targetType, final String json, final IntFunction<String> elementFieldName,
            final RuntimeException e) {
        if (!(targetType.isCollection() || isMapType(targetType))) {
            return e;
        }

        final List<Type<?>> parameterTypes = ContainerTypes.arguments(targetType);

        try {
            if (isMapType(targetType)) {
                final Type<?> entryType = N.typeOf("java.util.LinkedHashMap<" + parameterTypes.get(0).name() + ", " + parameterTypes.get(1).name() + ">");
                final Map<?, ?> entries = (Map<?, ?>) JSON_READER.decode(json, entryType);
                final Map<Object, Object> map = RowContainers.mapFactory(targetType.javaType()).apply(entries.size());

                for (final Map.Entry<?, ?> entry : entries.entrySet()) {
                    try {
                        map.put(entry.getKey(), entry.getValue());
                    } catch (final NullPointerException | ClassCastException rejected) {
                        return new IllegalArgumentException(
                                "Field (" + RowContainers.describeRejected(entry.getKey()) + ", " + RowContainers.describeRejected(entry.getValue())
                                        + ") is not accepted by the property map " + ClassUtil.getCanonicalClassName(map.getClass()),
                                e);
                    }
                }
            } else {
                final Collection<?> elements = (Collection<?>) JSON_READER.decode(json, listTypeOf(targetType));
                final Collection<Object> c = RowContainers.newCollection(targetType.javaType(), elements.size());
                int index = 0;

                for (final Object element : elements) {
                    try {
                        c.add(element);
                    } catch (final NullPointerException | ClassCastException rejected) {
                        return new IllegalArgumentException("Field (" + elementFieldName.apply(index) + ", " + RowContainers.describeRejected(element)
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
    // JSON codec, which would hand the raw cell text (base64, epoch seconds, fractional TIME, a DATE: see readDateText) to
    // the element type.
    // RECORD elements use the same bean test as readRow's STRUCT dispatch: Beans.isBeanClass alone also accepts value
    // types with bean accessors (GregorianCalendar, ByteBuffer), which toEntity would populate from same-named
    // sub-fields instead of failing. A generic element bean (e.g. G<Long>) is decoded too: it is mapped with its type
    // arguments (readBean), so its type-variable properties are converted (and TIMESTAMP/BYTES/TIME decoded) for them.
    // A wrapper's element is decoded for its content type before wrapping.
    private static boolean isDecodedElementClass(final Field field, final Type<?> elementType) {
        final LegacySQLTypeName fieldType = field == null ? null : field.getType();

        if (LegacySQLTypeName.RECORD.equals(fieldType)) {
            return isEntityBeanType(elementType);
        }

        // A hand-built column can mix native buffers and numeric arrays, even without
        // a schema. Decode each independently so the presence of one binary element
        // cannot change how another is read. This also avoids quoting JSON strings twice.
        final Class<?> elementClass = elementType.javaType();
        if (elementClass == byte[].class || elementClass == ByteBuffer.class) {
            return true;
        }
        return field != null && (elementClass == Number.class || (LegacySQLTypeName.TIMESTAMP.equals(fieldType) && isDateTimeClass(elementClass))
                || (LegacySQLTypeName.TIME.equals(fieldType) && elementClass == java.sql.Time.class)
                || (LegacySQLTypeName.DATE.equals(fieldType) && isDateClass(elementClass))
                || (LegacySQLTypeName.RANGE.equals(fieldType) && (elementClass == Range.class || CharSequence.class.isAssignableFrom(elementClass))));
    }

    /**
     * Decodes one element of a REPEATED field for {@code elementClass}. A STRUCT element is read for its full type
     * {@code elementType} with the element schema, so its fields are decoded natively and its type variables are bound.
     *
     * @throws RuntimeException if the element cannot be decoded, or a nested record cannot be mapped to {@code elementType}
     */
    private static Object decodeRepeatedElement(final Field field, final FieldValue element, final Class<?> elementClass, final Type<?> elementType)
            throws RuntimeException {
        if (isRecordCell(element)) {
            return readStructValue(field, (FieldValueList) element.getValue(), elementClass, elementType, null, -1);
        }
        if (elementClass == byte[].class && isRepeatedCell(element)) {
            return readRepeatedCell(field, (List<?>) element.getValue(), byte[].class);
        }

        final Object decoded = decodeClassValue(field, element, elementClass);
        // decodeTypedValue returns text for a text target (a RANGE element's literal is a String), which must still be converted to the
        // element class: a StringBuilder[] or List<StringBuilder> property cannot hold the String.
        return decoded == null || elementClass.isInstance(decoded) ? decoded : convertSupplied(decoded, elementType);
    }

    // Class-only targets have no property format. A bean property takes the native decoding below first,
    // then reads its own numeric format, which must see the original text (for example a grouped amount).
    private static Object decodeClassValue(final Field field, final FieldValue cell, final Class<?> targetClass) {
        final Object value = decodeTypedValue(field, typedCell(cell, targetClass), targetClass, null);
        if (value instanceof Map) {
            final Type<?> type = N.typeOf(targetClass);
            if (needsSuppliedConversion(field, value, type)) {
                return readSuppliedProperty(field, value, type);
            }
        } else if (value instanceof final String text && !targetClass.isInstance(text)) {
            if (targetClass == Number.class) {
                return NumberText.parse(text);
            }

            final boolean json = field != null && LegacySQLTypeName.JSON.equals(field.getType());
            final String trimmed = text.stripLeading();
            final boolean structured = trimmed.startsWith("[") || trimmed.startsWith("{");
            if (json || structured) {
                final Type<?> type = N.typeOf(targetClass);
                // N.convert makes the whole text the only element of a List or Object[]. A JSON column states that the text
                // is a document, so read it as a property of that type does: an array as its elements, any other value as
                // the only element. Text of any other column may only happen to start with a bracket.
                if (json && (type.isCollection() || type.isObjectArray())
                        || structured && (TypedJson.requiresTypedRead(type) || JsonBuffers.holdsByteBufferType(type))) {
                    return decodeJson(type, text, i -> field == null ? String.valueOf(i) : field.getName());
                }
            }
        }
        return value;
    }

    /**
     * Applies the BigQuery scalar conversions before the caller's ordinary type or property reader.
     * These include native BYTES, TIMESTAMP, TIME, DATE, RANGE and non-finite FLOAT64 values.
     * For a {@link ByteBuffer} target, Base64 text also works without a schema. In a JSON
     * column remove the scalar's quotes and escapes before decoding it. A supplied binary value
     * keeps its remaining bytes when switching between {@code byte[]} and {@link ByteBuffer}.
     * <p>
     * A typed wrapper passes its content class and wraps the result later. Text and Object
     * targets keep the cell's original text except for a RANGE literal normalized for a text
     * target. An untyped RANGE literal can be parsed even without a declared range element type.
     *
     * @param field column definition, or {@code null} for a schema-less result
     * @param fieldValue a scalar cell
     * @param targetClass the class to decode for
     * @param declaredType full declaration of the target, or {@code null} for a class-only read
     * @return the decoded scalar, or the original value for the caller's conversion
     * @throws RuntimeException if the input is malformed or cannot be converted to the requested type
     */
    private static Object decodeTypedValue(final Field field, final FieldValue fieldValue, final Class<?> targetClass, final Type<?> declaredType)
            throws RuntimeException {
        final Object value = fieldValue.getValue();
        final LegacySQLTypeName fieldType = field == null ? null : field.getType();
        if (value == null || targetClass == String.class && value instanceof String && !LegacySQLTypeName.RANGE.equals(fieldType)) {
            // The most common cells need no decoding. Skip the type tests below for them.
            return value;
        }
        if (LegacySQLTypeName.JSON.equals(fieldType) && isJsonNull(value) && isTypedJsonTarget(targetClass)) {
            return null;
        }
        if (targetClass == Iterable.class) {
            checkIterableValue(value);
        }

        // The client decodes a RANGE cell into a Range, whose toString() is AutoValue's debug text. Rebuild the literal
        // BigQuery sent for a text target.
        if (value instanceof final Range range && CharSequence.class.isAssignableFrom(targetClass)) {
            return rangeLiteral(range);
        }

        if (!(value instanceof String)) {
            if (value instanceof final Number number && LegacySQLTypeName.INTEGER.equals(fieldType)) {
                if (isIntegralTarget(targetClass)) {
                    return N.convert(exactInt64(number), targetClass);
                }
                if (targetClass.isArray() || Collection.class.isAssignableFrom(targetClass)) {
                    final Object result = integerSingleton(number, declaredType == null ? Type.of(targetClass) : declaredType);
                    if (result != null) {
                        return result;
                    }
                }
            }
            return binaryValue(field, value, targetClass);
        }

        checkBufferSource(fieldType, targetClass, declaredType);
        if (targetClass == BigInteger.class && LegacySQLTypeName.INTEGER.equals(fieldType) && !((String) value).isEmpty()) {
            // A wider Java destination does not expand the signed INT64 source range.
            // Leave empty text to the existing nullable and optional property codecs.
            return BigInteger.valueOf(new BigDecimal((String) value).longValueExact());
        }
        if (LegacySQLTypeName.INTEGER.equals(fieldType)
                && (targetClass.isArray() || targetClass == Iterable.class || Collection.class.isAssignableFrom(targetClass))) {
            final Type<?> type = declaredType == null ? Type.of(targetClass) : declaredType;
            if (isIntegralSequence(type)) {
                // Keep the original decimal tokens until each member has passed the INT64
                // and destination range checks. The ordinary container reader may narrow first.
                return readEncodedMember(field, StoredJson.parse((String) value), type, type, false);
            }
        }
        if (fieldType != null && (targetClass.isArray() || targetClass == Iterable.class || Collection.class.isAssignableFrom(targetClass))) {
            final Type<?> type = declaredType == null ? Type.of(targetClass) : declaredType;
            if (isTimestampSequence(field, type)) {
                return readTimestampText(field, fieldValue, type, null);
            }
            final Object sequence = readScalarSequence(field, (String) value, type);
            if (sequence != null) {
                return sequence;
            }
        }
        if (targetClass == Number.class && LegacySQLTypeName.FLOAT.equals(fieldType) && NumberText.isNonFiniteLiteral((String) value)) {
            // Only FLOAT64 admits these literals. Finite values still use the property's configured format.
            return fieldValue.getDoubleValue();
        } else if (LegacySQLTypeName.BYTES.equals(fieldType)) {
            if (targetClass == byte[].class) {
                return fieldValue.getBytesValue();
            } else if (targetClass == ByteBuffer.class) {
                return ByteBuffer.wrap(fieldValue.getBytesValue());
            }
        } else if (targetClass == ByteBuffer.class) {
            // JSON scalar strings include quotes and escapes. In a STRING column the
            // literal text "null" is valid Base64, whereas an unquoted JSON null is absent.
            final String text = (String) value;
            if (LegacySQLTypeName.JSON.equals(fieldType)) {
                final String literal = text.strip();
                if (literal.startsWith("\"")) {
                    return ByteBuffer.wrap(Strings.base64Decode(StoredJson.parse(literal).text()));
                }
            }
            return ByteBuffer.wrap(Strings.base64Decode(text));
        } else if (LegacySQLTypeName.TIMESTAMP.equals(fieldType) && isDateTimeClass(targetClass)) {
            final long micros = timestampMicros(fieldValue);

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
        } else if (LegacySQLTypeName.DATE.equals(fieldType) && isDateClass(targetClass)) {
            final Object date = readDateText((String) value, targetClass);
            return date == null ? value : date;
        } else if (LegacySQLTypeName.RANGE.equals(fieldType)) {
            // Inside REPEATED values the client has no schema and keeps a RANGE as its literal text. Parse it for a Range
            // target, and normalize NULL bounds to UNBOUNDED for a text target, to match top-level RANGE cells. The range
            // element type may be absent from the schema. Range.of splits the bounds without it.
            if (targetClass == Range.class) {
                return Range.of((String) value, field.getRangeElementType());
            } else if (CharSequence.class.isAssignableFrom(targetClass)) {
                return rangeLiteral(Range.of((String) value, field.getRangeElementType()));
            }
        }

        return value;
    }

    /**
     * Reads the text of one scalar cell into a container of dates or integers. The JSON codec would shift or keep the
     * text of a date (see readDateText), and store only the whole part of a decimal in a collection of integers.
     *
     * @return the container, or {@code null} if the codec can read the text
     */
    private static Object readScalarSequence(final Field field, final String text, final Type<?> type) {
        if (LegacySQLTypeName.DATE.equals(field.getType()) && isDateSequence(type)) {
            return text.isBlank() || isJsonNull(text) ? null : readEncodedMember(field, storedSequence(text), type, type, false);
        }
        if (!holdsWholeNumbers(field, type) || type.javaType() == byte[].class) {
            return null;
        }
        if (NumberText.isDecimalLiteral(text)) {
            final Type<?> sequence = type.javaType() == Iterable.class ? listTypeOf(type) : type;
            return singletonOf(sequence, BigQueryExecutor::isIntegralTarget, content -> wholeNumber(text, content));
        }
        // Preserve the original tokens until they have been converted at their declared depth.
        return hasDecimalNotation(text) ? readEncodedContainer(field, storedSequence(text), type, null) : null;
    }

    // The JSON codec reads 1.5,2 like [1.5,2].
    private static StoredJson storedSequence(final String text) {
        return StoredJson.parse(text.stripLeading().startsWith("[") ? text : "[" + text + "]");
    }

    // An INT64 has its own checks. JSON values and encoded STRUCTs keep the rules of the JSON reader.
    private static boolean holdsWholeNumbers(final Field field, final Type<?> type) {
        return isWholeNumberSource(field) && isIntegralSequence(type);
    }

    private static boolean isWholeNumberSource(final Field field) {
        return field.getSubFields() == null && !LegacySQLTypeName.INTEGER.equals(field.getType()) && !LegacySQLTypeName.JSON.equals(field.getType());
    }

    private static boolean hasDecimalNotation(final String text) {
        return text.indexOf('.') >= 0 || text.indexOf('e') >= 0 || text.indexOf('E') >= 0;
    }

    private static Object wholeNumber(final String literal, final Type<?> target) {
        final BigDecimal number = new BigDecimal(literal);
        if (number.stripTrailingZeros().scale() > 0) {
            throw new NumberFormatException("Not a whole number: " + literal);
        }
        // FLOAT64 needs at most 309 digits. Reject huge exponents before allocating an expanded BigInteger.
        if (number.signum() != 0 && number.scale() < -400) {
            throw new ArithmeticException("Integer out of range: " + literal);
        }
        return target.javaType() == BigInteger.class ? number.toBigIntegerExact() : N.convert(number.longValueExact(), target);
    }

    // The client's own type for a TIMESTAMP or DATE field.
    private static boolean isClientTime(final Field field, final Class<?> cls) {
        return cls == com.google.cloud.Timestamp.class && LegacySQLTypeName.TIMESTAMP.equals(field.getType())
                || cls == com.google.cloud.Date.class && LegacySQLTypeName.DATE.equals(field.getType());
    }

    private static boolean isDateClass(final Class<?> cls) {
        return cls == java.sql.Date.class || cls == com.google.cloud.Date.class;
    }

    // Returns null for text the ordinary codec must read. That codec has no conversion to the client type and would keep the
    // String. For java.sql.Date see sqlDateOf.
    private static Object readDateText(final String text, final Class<?> cls) {
        if (cls == com.google.cloud.Date.class) {
            return com.google.cloud.Date.parseDate(text);
        }
        if (text.length() == 10) {
            try {
                return sqlDateOf(java.time.LocalDate.parse(text));
            } catch (final java.time.format.DateTimeParseException e) {
                // Not yyyy-MM-dd, or no such day. Let the codec accept or reject it.
            }
        }
        return null;
    }

    // Timestamp text that is not a number of seconds. The JSON reader has no conversion to the client type and would return the text.
    private static Object readIsoTimestamp(final String text, final Type<?> type) {
        if (type.javaType() != com.google.cloud.Timestamp.class) {
            return JSON_READER.decode(text, type);
        }
        try {
            return text.isBlank() ? null : com.google.cloud.Timestamp.parseTimestamp(text);
        } catch (final RuntimeException e) {
            throw new IllegalArgumentException("Invalid timestamp: " + text, e);
        }
    }

    // Text, Object and untyped wrappers ask for the original JSON text.
    private static boolean isTypedJsonTarget(final Class<?> targetClass) {
        return targetClass != null && !targetClass.isAssignableFrom(String.class) && !CharSequence.class.isAssignableFrom(targetClass)
                && !isObjectWrapperClass(targetClass);
    }

    // A JSON null and the Base64 string "null" are distinct. Strip only whitespace
    // outside the JSON token. A quoted string keeps both delimiters here.
    private static boolean isJsonNull(final Object value) {
        return value instanceof final String text && text.strip().equals("null");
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
     * @param owner the bean that supplies class-level formats for the property
     * @param option the column's wrapper and format metadata, or {@code null} for an ordinary property
     * @throws RuntimeException if BigQuery decoding or the property's configured conversion fails
     */
    private static Object decodePropertyValue(final Field field, final FieldValue cell, final BeanInfo owner, final PropInfo propInfo,
            final ColumnOptions option) throws RuntimeException {
        final Type<?> wrappedType = option == null ? null : option.wrappedType;
        final boolean hasFormat = option != null && option.hasFormat;
        final boolean plainPropertyRead = option == null || option.plainPropertyRead;
        if (hasFormat && (wrappedType == null ? propInfo.clazz : wrappedType.javaType()) == BigInteger.class && cell.getValue() instanceof final String text
                && field != null && LegacySQLTypeName.INTEGER.equals(field.getType())) {
            // Apply a configured scale before the range check, just as for Long.
            return readPropertyText(field, owner, propInfo, wrappedType, text, true, plainPropertyRead);
        }
        final Type<?> content = wrappedType == null ? propInfo.jsonXmlType : wrappedType;
        final Object decoded;
        if (option != null && option.dateFormat != null && cell.getValue() instanceof String) {
            decoded = readTimestampText(field, cell, content, option.dateFormat);
        } else {
            // A cell without its field stays text, to which the property's own format applies below.
            final Field source = hasFormat && isFormattedText(field, content) ? null : field;
            decoded = decodeTypedValue(source, cell, wrappedType == null ? propInfo.clazz : wrappedType.javaType(), content);
        }
        final Object value = wrappedType == null ? decoded : wrapDecodedValue(cell, decoded, propInfo.jsonXmlType, wrappedType);

        // General N.convert ignores date/number formats, so read the text with the property's own reader after native
        // BigQuery decoding. Text properties use the row plan's raw JSON rule. Object properties keep raw text.
        return value instanceof String && !isInstanceOf(propInfo.clazz, value) && !isTextType(propInfo.jsonXmlType)
                ? readPropertyText(field, owner, propInfo, wrappedType, (String) value, hasFormat, plainPropertyRead)
                : value;
    }

    // The dates and integers which only an unformatted property decodes natively.
    private static boolean isFormattedText(final Field field, final Type<?> content) {
        return LegacySQLTypeName.DATE.equals(field.getType()) && (content.javaType() == java.sql.Date.class || isDateSequence(content))
                || holdsWholeNumbers(field, content);
    }

    // Share the decision between a property and a member of a typed container. A
    // changed reference means the native decoder ran. Do not feed that value into
    // the wrapper codec a second time. For a text target such as StringBuilder,
    // a normalized RANGE literal still needs conversion from String.
    private static Object wrapDecodedValue(final FieldValue cell, final Object decoded, final Type<?> wrapperType, final Type<?> contentType) {
        if (decoded == null) {
            return null;
        }
        final Class<?> contentClass = contentType.javaType();
        if (decoded != cell.getValue()) {
            return wrapValue(wrapperType, contentClass.isInstance(decoded) ? decoded : convertSupplied(decoded, contentType));
        }

        // Keep a native Range intact. Unchanged text still needs the caller's
        // property format, and untyped Object content uses the wrapper's own codec.
        return !(decoded instanceof String) && contentClass != Object.class && contentClass.isInstance(decoded) ? wrapValue(wrapperType, decoded) : decoded;
    }

    private static Object readPropertyText(final Field field, final BeanInfo owner, final PropInfo property, final Type<?> wrappedType, final String text,
            final boolean hasFormat, final boolean plainPropertyRead) {
        final Type<?> type = wrappedType == null ? property.jsonXmlType : wrappedType;
        if (hasFormat && LegacySQLTypeName.INTEGER.equals(field.getType()) && isIntegralTarget(type.javaType())) {
            // PropInfo can truncate a fractional result. Check the decimal value
            // before it becomes an integer, including after percent scaling.
            final Number parsed = TypedJson.parseNumberProperty(owner, property, text);
            if (parsed != null) {
                final Object value = N.convert(exactInt64(parsed), type);
                return wrappedType == null ? value : wrapValue(property.jsonXmlType, value);
            }
        }
        if (isEntityMapType(type)) {
            final Object decoded = decodeEntityMapJson(text, type);
            return wrappedType == null ? decoded : wrapValue(property.jsonXmlType, decoded);
        }
        return plainPropertyRead ? property.readPropValue(text) : JSON_READER.decodeProperty(owner, property, text);
    }

    // Keep a repeated property's date format on every textual element, even inside
    // a supplied wrapper. Already decoded Java values use the regular conversion.
    private static Object readFormattedTimestampElement(final Field field, final Object element, final Type<?> declared, final Type<?> content,
            final TimestampFormat format, final int index) {
        final Object supplied = ValueWrappers.unwrap(element);
        final FieldValue cell = supplied instanceof final FieldValue original ? typedCell(original, content.javaType())
                : supplied instanceof String ? FieldValue.of(FieldValue.Attribute.PRIMITIVE, supplied) : null;
        if (cell == null || !(cell.getValue() instanceof String)) {
            return readSuppliedElement(field, element, declared, index, null);
        }

        // Formatted text bypasses readSuppliedElement, so add the same field and index on failure.
        try {
            final Object value = readTimestampText(field, cell, content, format);
            if (value == null) {
                return declared.isOptionalOrNullable() ? declared.defaultValue() : null;
            }
            return declared == content ? value : wrapValue(declared, value);
        } catch (final RuntimeException e) {
            throw cannotDecodeElement(field, index, declared, e);
        }
    }

    private static Object readTimestampText(final Field field, final FieldValue cell, final Type<?> type, final TimestampFormat format) {
        final String literal = cell.getStringValue();
        if (type.javaType() == Iterable.class) {
            checkIterableValue(literal);
        }
        final String token = literal.stripLeading();
        if (token.isEmpty()) {
            return null;
        }
        if (token.startsWith("[") || token.startsWith("\"")) {
            // Keep the token kind through nested containers. A generic property reader
            // would interpret quoted decimal seconds as milliseconds.
            final TimestampFormat source = Boolean.TRUE.equals(cell.getUseInt64Timestamps())
                    ? format == null ? TimestampFormat.MICROSECONDS : new TimestampFormat(true, format.pattern, format.zone)
                    : format;
            return readEncodedMember(field, StoredJson.parse(literal), type, type, false, source);
        }
        final boolean scalar = isDateTimeClass(type.javaType());
        if (isJsonNull(literal)) {
            // SQL NULL has no container. The JSON token null is one element, whose
            // declared wrapper (e.g. Optional<Instant>) determines the absent value.
            return scalar ? null : readEncodedContainer(field, StoredJson.parse(literal), type, format);
        }
        // A REPEATED property already supplies the outer container. A scalar cell
        // mapped to nested containers needs one singleton at each remaining level.
        final Function<Type<?>, Object> decode = NumberText.isDecimalLiteral(literal) ? content -> decodeTypedValue(field, cell, content.javaType(), content)
                : content -> format == null ? readIsoTimestamp(literal, content) : format.parse(literal, content);
        return scalar ? decode.apply(type) : singletonOf(type, BigQueryExecutor::isDateTimeClass, decode);
    }

    // A quoted member no longer has its enclosing SDK cell or the property annotation.
    // Carry both down through arrays and wrappers without changing bare JSON numbers.
    private record TimestampFormat(boolean micros, String pattern, TimeZone zone) {
        private static final TimestampFormat MICROSECONDS = new TimestampFormat(true, null, null);

        // Resolve the pattern where hasFormat finds it. Reading only @JsonXmlField here would
        // leave a Jackson or fastjson2 pattern empty and reject every date it describes.
        static TimestampFormat of(final BeanInfo owner, final PropInfo property) {
            final TypedJson.DateFormat format = TypedJson.elementDateFormat(owner, property);
            return format == null ? null : new TimestampFormat(false, format.pattern(), format.timeZone());
        }

        Object parse(final String text, final Type<?> type) {
            if (pattern == null) {
                return readIsoTimestamp(text, type);
            }
            if ("long".equalsIgnoreCase(pattern)) {
                throw new IllegalArgumentException("Expected a numeric TIMESTAMP for date format long and " + type.name());
            }

            final Class<?> cls = type.javaType();
            if (cls == java.util.Date.class) {
                return Dates.parseToJUDate(text, pattern, zone);
            } else if (cls == java.sql.Timestamp.class) {
                return Dates.parseToTimestamp(text, pattern, zone);
            } else if (cls == java.sql.Date.class) {
                return Dates.parseToDate(text, pattern, zone);
            } else if (cls == java.sql.Time.class) {
                return Dates.parseToTime(text, pattern, zone);
            } else if (cls == java.util.Calendar.class) {
                return Dates.parseToCalendar(text, pattern, zone);
            } else if (cls == java.time.Instant.class) {
                return Dates.parseToInstant(text, pattern, zone);
            }
            throw new IllegalArgumentException("Unsupported TIMESTAMP element type for date format " + pattern + ": " + type.name());
        }
    }

    // The SDK narrows both representations with longValue(), which wraps overflowing epochs.
    // Match its rounding without expanding a large exponent into a huge power of ten.
    private static long timestampMicros(final FieldValue cell) {
        final String text = cell.getStringValue();
        if (Boolean.TRUE.equals(cell.getUseInt64Timestamps())) {
            return Long.parseLong(text);
        }

        final BigDecimal seconds = new BigDecimal(text);
        final long digits = (long) seconds.precision() - seconds.scale() + 6;
        if (seconds.signum() == 0 || digits < 0) {
            return 0;
        }
        if (digits > 19) {
            throw new ArithmeticException("TIMESTAMP outside signed 64-bit microsecond range");
        }
        return seconds.scaleByPowerOfTen(6).setScale(0, RoundingMode.HALF_UP).longValueExact();
    }

    // Beans.isBeanClass accepts GregorianCalendar, ByteBuffer and Holder, because they have getters and setters.
    // Type.isBean() cannot tell them from entities: it is also false for an entity class with a registered Type.
    private static boolean isValueClass(final Class<?> cls) {
        return java.util.Calendar.class.isAssignableFrom(cls) || ByteBuffer.class.isAssignableFrom(cls) || ValueWrappers.isObjectWrapperClass(cls);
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
     * schemas are taken from the parent {@link Field}'s {@code getSubFields()}). Each supplied map
     * may contain initial entries whose keys are distinct from all its field names under that map's
     * key comparison. Duplicate spellings of one field keep the last value.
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
     * @throws IllegalArgumentException if any argument is {@code null}, if the number of fields differs from the number of row values,
     *         if distinct names collide under the supplied map's key comparison, a field would replace an initial entry, or
     *         if a map from {@code mapSupplier} rejects a field value (a {@code NULL} value in a {@code ConcurrentHashMap} or
     *         {@code Hashtable}, for example), with the map's exception as the cause
     * @throws RuntimeException if {@code mapSupplier} throws while creating a result map
     * @throws NullPointerException if {@code mapSupplier} returns {@code null} and a row value must be inserted into that map
     * @see IntFunctions#ofMap()
     * @see IntFunctions#ofLinkedHashMap()
     */
    public static Map<String, Object> toMap(final FieldList fields, final FieldValueList fieldValueList,
            final IntFunction<? extends Map<String, Object>> mapSupplier) throws IllegalArgumentException, RuntimeException, NullPointerException {
        return readRowMap(fields, fieldValueList, mapSupplier, null);
    }

    // A caller-supplied map must be returned unchanged. A class-based read may use a mutable stand-in.
    // Finish it at every depth so an ImmutableMap row cannot expose a staging map through a STRUCT value.
    private static Map<String, Object> readRowMap(final FieldList fields, final FieldValueList fieldValueList,
            final IntFunction<? extends Map<String, Object>> mapSupplier, final Class<?> rowClass) {
        N.checkArgNotNull(fields, cs.fields);
        N.checkArgNotNull(fieldValueList, cs.fieldValueList);
        checkFieldCount(fields, fieldValueList);
        N.checkArgNotNull(mapSupplier, cs.mapSupplier);

        final Map<String, Object> map = mapSupplier.apply(fieldValueList.size());
        final int initialSize = map == null ? 0 : map.size();
        if (initialSize != 0) {
            // Check before inserting fields. A repeated field can replace an earlier value of
            // that field but must not overwrite an entry the supplier put there.
            for (final Field field : fields) {
                if (map.containsKey(field.getName())) {
                    throw new IllegalArgumentException("Row map already contains field '" + field.getName() + "'");
                }
            }
        }

        for (int i = 0, size = fieldValueList.size(); i < size; i++) {
            putRowValue(map, fields.get(i).getName(), toMapValue(fields.get(i), fieldValueList.get(i), mapSupplier, rowClass));
        }

        // A repeated field name keeps its last value. A comparator merging distinct names loses data.
        final int added = map == null ? 0 : map.size() - initialSize;
        if (added < fields.size() && added < fields.stream().map(Field::getName).distinct().count()) {
            throw new IllegalArgumentException("Distinct field names collide in row map " + ClassUtil.getCanonicalClassName(map.getClass()));
        }

        // Finishing changes the implementation while preserving the String keys and decoded values above.
        @SuppressWarnings("unchecked")
        final Map<String, Object> result = rowClass == null ? map : (Map<String, Object>) RowContainers.finish(map, rowClass);
        return result;
    }

    /**
     * Puts the value of the field {@code name} into the row (or {@code STRUCT}) map {@code map}.
     *
     * @throws IllegalArgumentException if hashing a bidirectional map value would traverse a cycle or if the map
     *         rejects the entry (a {@code NULL} value in a {@code ConcurrentHashMap} or
     *         {@code Hashtable}, for example), with the map's exception as the cause
     * @throws NullPointerException if {@code map} is {@code null}
     */
    private static void putRowValue(final Map<String, Object> map, final String name, final Object value)
            throws IllegalArgumentException, NullPointerException {
        if (map instanceof BiMap<?, ?>) {
            checkSuppliedPath(value, null, true);
        }
        try {
            map.put(name, value);
        } catch (final NullPointerException | ClassCastException | IllegalArgumentException e) {
            // BiMap rejects null and duplicate values with IllegalArgumentException. Preserve custom map errors.
            if (map == null || e instanceof IllegalArgumentException && !(map instanceof BiMap<?, ?>)) {
                throw e;
            }

            // The JDK exception does not say which field the requested map type rejected.
            throw new IllegalArgumentException("Field (" + name + ", " + RowContainers.describeRejected(value) + ") is not accepted by the map "
                    + ClassUtil.getCanonicalClassName(map.getClass()), e);
        }
    }

    private static <T> T finishCollection(final Collection<Object> values, final Class<T> targetClass) {
        // A copy-on-write set stages members in a list. It first compares them
        // for duplicates when the final set is built, after addRowValue returns.
        if (targetClass == CopyOnWriteArraySet.class && values.size() > 1) {
            checkSuppliedPath(values, null, true);
        }
        return RowContainers.finish(values, targetClass);
    }

    /**
     * Adds the value of the field {@code name} to a row or property collection.
     *
     * @param role the collection's role in a rejection message, either {@code row} or {@code property}
     * @throws IllegalArgumentException if hashing would traverse a cycle or the collection rejects a value, for example
     *         a {@code NULL} in an {@code ArrayBlockingQueue}, {@code ArrayDeque} or {@code TreeSet}. A collection
     *         rejection keeps the original exception as its cause.
     */
    private static void addRowValue(final Collection<Object> c, final String name, final Object value, final String role) throws IllegalArgumentException {
        if (c instanceof Set<?>) {
            // The set can recurse on hashCode even for a raw, already decoded member.
            checkSuppliedPath(value, null, true);
        }
        try {
            c.add(value);
        } catch (final NullPointerException | ClassCastException e) {
            // As in putRowValue, name the field that the collection rejected.
            throw new IllegalArgumentException("Field (" + name + ", " + RowContainers.describeRejected(value) + ") is not accepted by the " + role
                    + " collection " + ClassUtil.getCanonicalClassName(c.getClass()), e);
        }
    }

    /**
     * Verifies that an explicitly supplied schema has the same number of fields as the row. A
     * width mismatch would otherwise either omit trailing schema fields or fail later with an
     * unrelated index exception.
     * @throws IllegalArgumentException if the schema field count differs from the row value count
     */
    private static void checkFieldCount(final FieldList fields, final FieldValueList fieldValueList) throws IllegalArgumentException {
        checkFieldCount(fields, fieldValueList.size());
    }

    private static void checkFieldCount(final FieldList fields, final int size) {
        N.checkArgument(fields.size() == size, "Schema field count ({}) does not match row value count ({})", fields.size(), size);
    }

    /**
     * Unwraps a field value, recursively converting nested records to maps.
     *
     * @throws IllegalArgumentException if a nested record has no schema or its field count differs from the schema
     * @throws RuntimeException if the map supplier or a supplied map rejects a nested record or field value
     */
    private static Object toMapValue(final Field field, final FieldValue fieldValue, final IntFunction<? extends Map<String, Object>> mapSupplier,
            final Class<?> rowClass) throws IllegalArgumentException, RuntimeException {
        final Object value = fieldValue.getValue();

        if (isRecordCell(fieldValue)) {
            // Use the sub-schema already in hand rather than reading it reflectively off the nested row.
            return readRowMap(field.getSubFields(), (FieldValueList) value, mapSupplier, rowClass);
        }

        if (isRepeatedCell(fieldValue)) {
            final List<?> values = (List<?>) value;
            final List<Object> list = new ArrayList<>(values.size());
            final FieldList subFields = field.getSubFields();

            for (final Object element : values) {
                final FieldValue repeatedFieldValue = repeatedCell(element);
                if (repeatedFieldValue != null) {
                    final Object repeatedValue = repeatedFieldValue.getValue();
                    list.add(isRecordCell(repeatedFieldValue) ? readRowMap(subFields, (FieldValueList) repeatedValue, mapSupplier, rowClass) : repeatedValue);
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
     * Existing map entries are retained and must have keys distinct from all field names.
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
     *         from {@code fieldValueList}, if two distinct names collide or a field would replace an initial map entry,
     *         or if a map from {@code mapSupplier} rejects a field value (a {@code NULL} value in a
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
    private static <T> T readRow(final FieldList schema, final FieldValueList row, final Class<T> rowClass) throws IllegalArgumentException, RuntimeException {
        if (row == null) {
            return rowClass == null ? null : N.defaultValueOf(rowClass);
        }

        // A FieldValueList row class asks for the client's raw row, which is returned as is (see isRawRowClass).
        if (isRawRowClass(rowClass, row)) {
            return rowClass.cast(row);
        }

        final Type<?> rowType = rowClass == null ? null : N.typeOf(rowClass);
        final FieldList fields = schema == null ? getSchema(row) : schema;

        if (rowType == null || rowType.isObjectArray()) {
            final Class<T> arrayClass = arrayRowClass(rowClass);
            return arrayClass.cast(readArrayRow(fields, row, arrayClass.getComponentType()));
        } else if (isTypedContainer(rowType)) {
            return readTypedContainerRow(fields, row, rowClass, rowType);
        } else if (rowType.isCollection()) {
            return readCollectionRow(fields, row, rowClass);
        } else if (isMapType(rowType)) {
            return rowClass.cast(readRowMap(fields, row, RowContainers.mapFactory(rowClass), rowClass));
        } else if (isEntityBeanType(rowType)) {
            return toEntity(fields, row, rowClass);
        }

        checkScalarWidth(fields, row, rowClass);
        final Field field = fields.get(0);
        // Unwrap wrapped manual cells before testing RECORD/REPEATED attributes so a wrapped
        // STRUCT or REPEATED cell keeps its sub-schema and element decoding.
        final FieldValue cell = typedCell(row.get(0), rowClass);
        // Unlike a top-level single-value query, a nested row keeps a null scalar as null.
        if (isRepeatedCell(cell)) {
            return readRepeatedCell(field, (List<?>) cell.getValue(), rowClass);
        } else if (isRecordCell(cell) && !keepsRawRecord(rowClass, cell.getValue())) {
            return readRecordCell(field, (FieldValueList) cell.getValue(), rowClass);
        }

        final Object value = decodeClassValue(field, cell, rowClass);
        if (value == null) {
            return null;
        }

        return rowClass.isInstance(value) ? rowClass.cast(value) : convertSupplied(value, rowClass);
    }

    private static void checkScalarWidth(final FieldList fields, final FieldValueList row, final Class<?> rowClass) {
        if (fields != null) {
            checkFieldCount(fields, row);
        }

        if (row.size() != 1) {
            throw new IllegalArgumentException("Field count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + row.size() + " columns");
        }
    }

    private static <T> Class<T> arrayRowClass(final Class<T> rowClass) {
        if (rowClass != null) {
            return rowClass;
        }

        // A null row token selects Object[] by contract. It supplies no type information for T.
        @SuppressWarnings("unchecked")
        final Class<T> rawArray = (Class<T>) Object[].class;
        return rawArray;
    }

    private static Object[] readArrayRow(final FieldList fields, final FieldValueList row, final Class<?> componentType) {
        checkFieldCount(fields, row);
        final Object[] result = N.newArray(componentType, fields.size());

        for (int i = 0; i < result.length; i++) {
            result[i] = toArrayElement(fields.get(i), row.get(i), componentType);
        }

        return result;
    }

    // Whether a STRUCT cell's raw FieldValueList is returned as is for targetClass instead of being read with the column's
    // sub-schema. A FieldValueList is a List<FieldValue>, so an instance check alone would hand List and other Iterable
    // targets the FieldValue wrappers rather than the decoded values. Opaque targets (Object, Serializable) keep the
    // record. A FieldValueList target is tested first because it is itself Iterable.
    private static boolean keepsRawRecord(final Class<?> targetClass, final Object value) {
        return FieldValueList.class.isAssignableFrom(targetClass) ? targetClass.isInstance(value)
                : targetClass.isInstance(value) && !Iterable.class.isAssignableFrom(targetClass);
    }

    // Whether a row (or STRUCT value) of row class rowClass is the row itself. A FieldValueList is a List without a public
    // constructor, so the Collection branch could not create one. The whole row is returned, also for a row of one STRUCT
    // column, while queryForSingleValue(FieldValueList.class) reads the first cell and returns the STRUCT itself.
    private static boolean isRawRowClass(final Class<?> rowClass, final FieldValueList row) {
        return rowClass != null && FieldValueList.class.isAssignableFrom(rowClass) && rowClass.isInstance(row);
    }

    private static <T> T readTypedContainerRow(final FieldList fields, final FieldValueList row, final Class<T> rowClass, final Type<?> type) {
        checkFieldCount(fields, row);
        // A class such as Amounts extends ArrayList<BigDecimal> still carries its element type.
        // Use the STRUCT decoders here too, before raw SDK text can enter a typed collection.
        final Type<?> member = ContainerTypes.element(type);
        if (member.javaType() == Object.class) {
            // Only the map key is bound. Keep nested values in their ordinary row-map representation.
            return rowClass.cast(convertFieldMap(toMap(fields, row, IntFunctions.ofLinkedHashMap()), type));
        }
        return rowClass.cast(readTypedStructContainer(fields, row, type, member, "row"));
    }

    private static <T> T readCollectionRow(final FieldList fields, final FieldValueList row, final Class<T> rowClass) {
        checkFieldCount(fields, row);
        final Collection<Object> values = RowContainers.newCollection(rowClass, fields.size());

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

            addRowValue(values, fields.get(i).getName(), value, "row");
        }

        return finishCollection(values, rowClass);
    }

    /**
     * Converts one cell of an array row to the array's component type. An {@code Object[]} row keeps the raw cell values
     * (a nested STRUCT as an {@code Object[]}, a REPEATED value as a {@code List}). For any other component type each cell
     * is decoded and converted, since a typed array rejects the raw cell text.
     *
     * @throws RuntimeException if the cell cannot be decoded or converted to {@code componentType}
     */
    private static Object toArrayElement(final Field field, final FieldValue fieldValue, final Class<?> componentType) throws RuntimeException {
        final FieldValue cell = typedCell(fieldValue, componentType);
        final Object value = cell.getValue();

        if (isRecordCell(cell)) {
            // A FieldValueList[] row asks for the client's raw records.
            if (FieldValueList.class.isAssignableFrom(componentType) && componentType.isInstance(value)) {
                return value;
            }

            final Class<?> nestedRowClass = componentType.isAssignableFrom(Object[].class) ? Object[].class : componentType;
            // An Iterable[] / Path[] row (or element type) is rejected as a STRUCT cell of that type is (see checkStructTarget).
            return readRecordCell(field, (FieldValueList) value, nestedRowClass);
        } else if (isRepeatedCell(cell)) {
            // Decodes the elements by schema for a component such as Instant[] or byte[][]. Object receives the unwrapped List.
            return readRepeatedCell(field, (List<?>) value, componentType);
        } else if (value == null || componentType == Object.class) {
            return value;
        }

        final Object decoded = decodeClassValue(field, cell, componentType);
        return componentType.isInstance(decoded) ? decoded : convertSupplied(decoded, componentType);
    }

    /**
     * Converts a REPEATED cell to {@code targetClass} (an array-row element, a single-value query, a single-column row or a
     * one-field STRUCT read as a scalar). The elements are decoded as for a bean property of that type, then converted when
     * the result is not already an instance, as the unwrapped List for a {@code Set} or {@code String[]} target.
     *
     * @throws RuntimeException if an element cannot be decoded, or the elements cannot be converted to {@code targetClass}
     */
    private static <T> T readRepeatedCell(final Field field, final List<?> values, final Class<T> targetClass) throws RuntimeException {
        // A FieldValueList target gets the client's REPEATED payload, as a bean property of that type does.
        if (FieldValueList.class.isAssignableFrom(targetClass) && targetClass.isInstance(values)) {
            return targetClass.cast(values);
        }

        final Object converted = convertRepeatedValue(field, values, Type.of(targetClass));

        return targetClass.isInstance(converted) ? targetClass.cast(converted) : convertSupplied(converted, targetClass);
    }

    /**
     * Converts a STRUCT cell to {@code targetClass}, which the record is not already an instance of. Unlike N.convert's
     * registered converter, it reads the record with the sub-schema of the enclosing field, since a STRUCT inside a REPEATED
     * value has none attached. A NULL result is the default value of a primitive target.
     *
     * @throws RuntimeException if the record cannot be read or converted to {@code targetClass}
     */
    private static <T> T readRecordCell(final Field field, final FieldValueList struct, final Class<T> targetClass) throws RuntimeException {
        checkStructTarget(field, targetClass);

        // A single STRUCT value or typed array component may bind its element or key type in the class.
        // Keep the enclosing field for STRUCT-specific checks and codec fallback.
        if ((Map.class.isAssignableFrom(targetClass) || Collection.class.isAssignableFrom(targetClass))
                && !ContainerTypes.boundArguments(targetClass).isEmpty()) {
            return targetClass.cast(readStructValue(field, struct, targetClass, N.typeOf(targetClass), null, -1));
        }

        final T converted = readRow(subFieldsOf(field), struct, targetClass);

        return converted == null && targetClass.isPrimitive() ? N.defaultValueOf(targetClass) : converted;
    }

    /**
     * Converts a STRUCT cell to the row or value class {@code rowClass} of a scalar row mapper or single-value query. A null
     * result (a one-field STRUCT whose field is NULL) is the class's default value, as a NULL cell is there: the empty value
     * of a value wrapper or primitive optional class, the default of a primitive, {@code null} for any other class. A nested
     * STRUCT, an array element and a bean property are read by readRecordCell or readStructProperty without this default.
     *
     * @throws RuntimeException if the record cannot be read or converted to {@code rowClass}
     */
    private static <T> T readRecordValue(final Field field, final FieldValueList struct, final Class<T> rowClass) throws RuntimeException {
        final T value = readRecordCell(field, struct, rowClass);

        return value == null ? N.defaultValueOf(rowClass) : value;
    }

    /**
     * Rejects a {@code STRUCT} target type that is an {@link Iterable} but neither a {@link Collection} nor a bean. There is
     * no container to create for such a type, and the raw record would hand it FieldValue wrappers. Without this check the
     * type would be read as a single-value row and fail with a misleading field count or conversion message.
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

    // The JSON reader treats Iterable<T> as List<T>, accepting a scalar as a singleton. A
    // BigQuery scalar cannot supply an array dimension. Check before that distinction is lost.
    private static void checkIterableValue(final Object value) {
        if (value != null && !(value instanceof Iterable<?>) && !(value instanceof final String text && text.stripLeading().startsWith("["))) {
            throw scalarIterableError();
        }
    }

    private static IllegalArgumentException scalarIterableError() {
        return new IllegalArgumentException("A scalar value cannot be read into java.lang.Iterable");
    }

    // An Iterable type that is neither a Collection nor a bean (Iterable itself, an Iterable sub-interface, java.nio.file.Path):
    // it can hold only an Iterable value, and there is no container to create for it.
    private static boolean isBareIterableClass(final Class<?> cls) {
        return Iterable.class.isAssignableFrom(cls) && !Collection.class.isAssignableFrom(cls) && !N.typeOf(cls).isBean();
    }

    // Whether type declares such an Iterable (isBareIterableClass) as itself, as the content of a value wrapper, or as the
    // element (a map's value) of a collection, map or array, at any depth: Iterable<Object>, Optional<Iterable<Object>>,
    // List<Iterable<Object>>, Optional<Iterable<Long>>[]. Cached on the plan for a mapped property.
    private static boolean holdsBareIterable(Type<?> type) {
        Set<Class<?>> expanded = null;
        while (type != null) {
            final Class<?> cls = type.javaType();
            if (isBareIterableClass(cls)) {
                return true;
            }
            if ((type.isCollection() || isMapType(type)) && ContainerTypes.hasAdjustedArguments(type)) {
                // An inherited argument or a variable's bound can lead back to the same class.
                // Defer that case to matchesIterableTypes, which descends only as far as the actual stored values.
                if (expanded == null) {
                    expanded = new HashSet<>();
                }
                if (!expanded.add(cls)) {
                    return true;
                }
            }
            type = heldTypeOf(type);
        }
        return false;
    }

    // The class of the Iterable that is neither a Collection nor a bean which the elements (a map's values) of the container
    // type are, or which they wrap (List<Iterable<Long>>, Map<String, Optional<Iterable<Long>>>); null for any other type.
    private static Class<?> bareIterableHeldClassOf(final Type<?> containerType) {
        Type<?> heldType = heldTypeOf(containerType);

        while (heldType != null && isObjectWrapperClass(heldType.javaType())) {
            heldType = heldType.elementType();
        }

        return heldType != null && isBareIterableClass(heldType.javaType()) ? heldType.javaType() : null;
    }

    // The type of the values type holds: the content of a value wrapper, the component of an object array, the element of a
    // collection, the value of a map; null for any other type.
    private static Type<?> heldTypeOf(final Type<?> type) {
        if (isObjectWrapperClass(type.javaType())) {
            return type.elementType();
        }

        return type.isObjectArray() || type.isCollection() || isMapType(type) ? ContainerTypes.element(type) : null;
    }

    // A JSON reader can leave text inside a nested wrapper or collection if the declared
    // class has no scalar reader (for example, a cloud Date). Check before returning a bean.
    // A compatible caller-owned container also needs no copy. Never consume a bare iterator
    // to make that decision, and let the decoder handle inherited types that may be recursive.
    private static boolean matchesIterableTypes(final Type<?> type, final Object value, final boolean supplied) {
        if (value == null || type == null) {
            return !supplied || type == null || !type.isOptionalOrNullable();
        }

        final Class<?> cls = type.javaType();
        if (!isInstanceOf(cls, value) || supplied && value instanceof FieldValue) {
            return false;
        }

        if (isObjectWrapperClass(cls)) {
            return matchesIterableTypes(type.elementType(), ValueWrappers.contentOf(value), supplied);
        }
        if (supplied && (isMapType(type) || type.isCollection()) && !ContainerTypes.usesDeclaredArguments(cls)) {
            return false;
        }

        if (isMapType(type)) {
            final List<Type<?>> arguments = ContainerTypes.arguments(type);
            for (final var entry : ((Map<?, ?>) value).entrySet()) {
                if (!matchesIterableTypes(arguments.getFirst(), entry.getKey(), supplied)
                        || !matchesIterableTypes(arguments.getLast(), entry.getValue(), supplied)) {
                    return false;
                }
            }
            return true;
        }

        final boolean bare = isBareIterableClass(cls);
        if (bare && !(value instanceof Collection) && (supplied || !type.parameterTypes().isEmpty())) {
            // A List cannot implement an arbitrary subinterface of Iterable. Do not consume a
            // one-shot value for such a target and then hand back an exhausted iterator.
            return false;
        }

        final Type<?> held = bare && !type.parameterTypes().isEmpty() ? type.parameterTypes().getFirst() : heldTypeOf(type);
        if (held == null || !supplied && held.javaType() == Object.class) {
            return true;
        }

        if (value instanceof final Object[] array) {
            for (final Object element : array) {
                if (!matchesIterableTypes(held, element, supplied)) {
                    return false;
                }
            }
        } else {
            for (final Object element : (Iterable<?>) value) {
                if (!matchesIterableTypes(held, element, supplied)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static <T> Function<FieldValueList, T> createRowMapper(final Class<T> rowClass, final FieldList fields) {
        if (rowClass != null && FieldValueList.class.isAssignableFrom(rowClass)) {
            return rowClass::cast;
        }

        final Type<?> type = rowClass == null ? null : Type.of(rowClass);
        if (fields == null) {
            // A result can omit its schema while carrying one on each row. Resolve it at first use.
            // Publish one complete mapper so that an array mapper never sees a schema without its width.
            final boolean scalar = type != null && !type.isObjectArray() && !type.isCollection() && !Map.class.isAssignableFrom(rowClass) && !type.isBean();
            return new Function<>() {
                private volatile Function<FieldValueList, T> resolved;

                @Override
                public T apply(final FieldValueList row) {
                    Function<FieldValueList, T> mapper = resolved;
                    if (mapper == null) {
                        final FieldList schema = scalar ? tryGetSchema(row) : getSchema(row);
                        // Cache the schema-less scalar mapper too so tryGetSchema does not re-run reflectively on every row.
                        mapper = schema == null ? r -> {
                            // With no type information scalar reads retain the cell's raw representation.
                            checkScalarWidth(null, r, rowClass);
                            return readSingleValue(null, r.get(0), rowClass);
                        } : createRowMapper(rowClass, schema);
                        resolved = mapper;
                    }

                    return mapper.apply(row);
                }
            };
        }

        if (type == null || type.isObjectArray()) {
            final Class<T> arrayClass = arrayRowClass(rowClass);
            final Class<?> component = arrayClass.getComponentType();
            return row -> arrayClass.cast(readArrayRow(fields, row, component));
        } else if (isTypedContainer(type)) {
            return row -> readTypedContainerRow(fields, row, rowClass, type);
        } else if (type.isCollection()) {
            return row -> readCollectionRow(fields, row, rowClass);
        } else if (Map.class.isAssignableFrom(rowClass)) {
            // Factory and bean metadata errors belong to traversal. An empty stream constructs neither.
            return new Function<>() {
                private volatile IntFunction<? extends Map<String, Object>> supplier;

                @Override
                public T apply(final FieldValueList row) {
                    IntFunction<? extends Map<String, Object>> factory = supplier;
                    if (factory == null) {
                        factory = RowContainers.mapFactory(rowClass);
                        supplier = factory;
                    }

                    return rowClass.cast(readRowMap(fields, row, factory, rowClass));
                }
            };
        } else if (type.isBean()) {
            return new Function<>() {
                private volatile BeanRowPlan plan;

                @Override
                public T apply(final FieldValueList row) {
                    BeanRowPlan current = plan;
                    if (current == null) {
                        current = new BeanRowPlan(ContainerTypes.beanInfo(type), fields);
                        plan = current;
                    }

                    checkFieldCount(fields, row);
                    return toEntity(current, row);
                }
            };
        }

        return row -> {
            checkScalarWidth(fields, row, rowClass);
            return readSingleValue(fields.get(0), row.get(0), rowClass);
        };
    }

    /**
     * Materialises every row of a BigQuery {@link TableResult} into a {@link List}.
     * <p>
     * The row mapper used internally is chosen by {@code targetClass}:
     * <ul>
     *   <li>An entity bean class &rarr; each row is mapped via
     *       {@link #toEntity(FieldList, FieldValueList, Class)}.</li>
     *   <li>{@link Map} or a {@link Map} subclass &rarr; each row becomes a map of column-to-value. A subclass that fixes
     *       a key or value type converts column names or cells to that type. Distinct names must yield distinct keys.
     *       For untyped maps nested STRUCT values use the same map type, including immutable and sequenced maps. A bidirectional map requires distinct,
     *       non-null values. A map that rejects a
     *       value, such as a {@code ConcurrentHashMap} or {@code Hashtable} for a {@code NULL} cell, fails the row with
     *       {@link IllegalArgumentException} naming the column.</li>
     *   <li>An object-array class (e.g. {@code Object[].class}) or {@code null} &rarr; each row is
     *       returned as an object array sized to the row width. {@code Object[]} rows keep the raw cell values; a typed
     *       array class (e.g. {@code Long[].class}) converts each cell to its component type.</li>
     *   <li>{@link FieldValueList} &rarr; each row is returned as the client returned it, without decoding (for a row of one
     *       {@code STRUCT} column, the row itself, not the {@code STRUCT}).</li>
     *   <li>A {@link Collection} subclass &rarr; each row becomes a collection of values in column
     *       order, decoded to the element type if the class binds one. The collection's ordering, duplicate and null rules apply.
     *       A value it rejects, such as a {@code NULL}
     *       cell for an {@link ArrayBlockingQueue}, {@code ArrayDeque} or {@code TreeSet}, fails the row with
     *       {@link IllegalArgumentException} naming the column. An {@link ArrayBlockingQueue}
     *       has capacity for the row (at least one for an empty row). Copy-on-write lists and sets are populated in bulk.</li>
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
     *         {@code FieldValueList} rows), if distinct column names convert to the same map key,
     *         if a {@code Map} or {@code Collection} row of {@code targetClass} rejects a cell value (see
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
    private static final int MAX_PRESIZED_CELL_COUNT = 1 << 20;

    // For a DML statement the client can report the affected-row count as getTotalRows(), also on a result with a schema. It
    // may exceed the int range and says nothing about the rows held, so such a result has no known row count (-1).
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
     *       {@link #toEntity(FieldList, FieldValueList, Class)} resolves it. Exact property and column names precede
     *       lenient matches. A remaining name containing a period is resolved as a dotted path
     *       into nested bean properties at any depth (a column {@code address.zip} is typed by the {@code zip} property of
     *       the {@code address} bean, also through a collection property such as {@code List<Address> addresses}), so
     *       each non-null cell is the value the bean read would assign. A SQL {@code NULL} is always a {@code null} cell,
     *       for every column, also where the property is a primitive ({@code long}) that the bean read leaves at its
     *       default ({@code 0}): a Dataset keeps the distinction between {@code NULL} and {@code 0}. Columns without a matching property (including a dotted
     *       name whose path does not resolve, such as one through a {@code Map} property) are left unconverted, except that nested
     *       {@code STRUCT} values become {@code Object[]}. A column whose property {@code toEntity}
     *       ignores, including a computed property that an immutable bean does not accept, counts as a column
     *       without a matching property. Its cells are kept raw (the cell text, a {@code List} for {@code REPEATED}, an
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
    public static Dataset extractData(final TableResult tableResult, final Class<?> targetClass)
            throws IllegalArgumentException, ArithmeticException, RuntimeException {
        N.checkArgNotNull(tableResult, cs.tableResult);

        final Schema schema = tableResult.getSchema();

        if (schema == null) {
            return N.newEmptyDataset();
        }

        final FieldList fields = schema.getFields();
        final int fieldCount = fields.size();
        final int rowCount = resultRowCountOf(tableResult);
        final List<String> columnNameList = new ArrayList<>(fieldCount);
        final List<List<Object>> columnList = new ArrayList<>(fieldCount);

        if (rowCount == 0) {
            // Short-circuit empty results without building a BeanRowPlan or calling iterateAll().
            for (int i = 0; i < fieldCount; i++) {
                columnNameList.add(fields.get(i).getName());
                columnList.add(new ArrayList<>(0));
            }

            return RowDataset.fromOwnedColumns(columnNameList, columnList);
        }

        // A row estimate bounds the initial allocation for the whole Dataset, not each individual
        // column. A wide but short result would otherwise preallocate thousands of large arrays.
        final int capacity = Math.min(initialRowCapacity(rowCount), MAX_PRESIZED_CELL_COUNT / Math.max(fieldCount, 1));
        final boolean isMap = targetClass != null && Map.class.isAssignableFrom(targetClass);
        final Type<?> targetType = targetClass == null || isMap ? null : N.typeOf(targetClass);
        final BeanRowPlan plan = targetType != null && targetType.isBean() ? new BeanRowPlan(ContainerTypes.beanInfo(targetType), fields) : null;

        for (int i = 0; i < fieldCount; i++) {
            columnNameList.add(fields.get(i).getName());
            columnList.add(new ArrayList<>(capacity));
        }

        for (final FieldValueList row : tableResult.iterateAll()) {
            checkFieldCount(fields, row);

            for (int i = 0; i < fieldCount; i++) {
                final FieldValue cell = row.get(i);
                final PropInfo prop = plan == null ? null : plan.propInfos[i];
                final Object value;

                if (prop != null) {
                    // A Dataset has no setter to convert the final value. Keep null even for primitive properties.
                    value = toPropertyType(prop, plan.readProperty(i, cell, prop, plan.optionsAt(i)));
                } else if (isRecordCell(cell)) {
                    value = readRow(subFieldsOf(fields.get(i)), (FieldValueList) cell.getValue(), isMap ? Map.class : null);
                } else if (isRepeatedCell(cell)) {
                    value = unwrapRepeatedValue(fields.get(i), (List<?>) cell.getValue());
                } else {
                    value = cell.getValue();
                }

                columnList.get(i).add(value);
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
     * out like any other {@code null} property). An empty value wrapper, such as {@code Optional.empty()}, is not left out. It writes
     * a {@code NULL} of the property's declared content type. An {@code @Entity}-annotated {@code Map} subclass is inserted from its
     * entries (not its bean properties), into the table of its class; a {@code null} entry value is kept, and is rejected
     * as an untyped {@code null} parameter. An empty wrapper as an entry value has no declared type and binds a {@code STRING}
     * {@code NULL}.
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

        return execute(prepareInsert(entity));
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if {@code entity} cannot be mapped to insertable properties or its mapped property names are invalid
     * @throws RuntimeException if reading or converting an entity property fails while constructing the statement
     */
    private SP prepareInsert(final Object entity) throws IllegalArgumentException, RuntimeException {
        final Class<?> targetClass = entity.getClass();
        // Annotated Map entities are written from their entries. A plain Map or non-bean still goes through
        // the builder's validation because insert(Object) must derive a table from the class.
        if (entity instanceof Map || !Beans.isBeanClass(targetClass)) {
            return buildSql(sql.insert(entity), builder -> builder.into(targetClass));
        }

        // The SQL builder drops zero-valued ids as database-generated. BigQuery generates no ids, so keep
        // every non-null value. Reject an empty snapshot here to avoid evaluating the getters again.
        final Map<String, Object> props = nonNullProperties(entity, ParserUtil.getBeanInfo(targetClass), QueryUtil.insertPropNames(targetClass, null));
        N.checkArgument(!props.isEmpty(), "No insertable values remain after removing null/default bean properties");
        return prepareInsert(targetClass, props);
    }

    private static Map<String, Object> nonNullProperties(final Object entity, final BeanInfo entityInfo, final Collection<String> propNames) {
        final Map<String, Object> props = N.newLinkedHashMap(propNames.size());

        for (final String propName : propNames) {
            final Object propValue = entityInfo.getPropValue(entity, propName);

            if (propValue != null) {
                props.put(propName, ValueWrappers.unwrap(propValue) == null ? typedNull(entityInfo, propName, propValue) : propValue);
            }
        }

        return props;
    }

    // An empty Optional<Long> still writes a NULL, but the object does not say of which type, and BigQuery rejects a STRING NULL
    // for an INT64 column. Only the property's declaration names the type, for a type variable by its bound, as rows are read.
    private static Object typedNull(final BeanInfo entityInfo, final String propName, final Object emptyWrapper) {
        final BeanInfo declared = ContainerTypes.beanInfo(Type.of(entityInfo.clazz));
        final PropInfo prop = ContainerTypes.boundedProperty(declared, DottedPaths.property(declared, propName));
        final Type<?> contentType = prop == null ? null : wrappedValueTypeOf(prop.type);

        return contentType == null ? emptyWrapper : nullParameter(contentType);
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

        return execute(prepareInsert(targetClass, props));
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if the target type has no usable table mapping or {@code props} contains invalid property names
     */
    private SP prepareInsert(final Class<?> targetClass, final Map<String, Object> props) throws IllegalArgumentException {
        return buildSql(sql.insert(props), builder -> builder.into(targetClass));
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
     *               properties are excluded from the SET clause (mirroring insert semantics). To set a
     *               column to NULL explicitly, use {@link #update(Class, Map, Condition)} with a typed
     *               {@code QueryParameterValue}, or an empty value wrapper such as {@code Optional.empty()} as
     *               the property's value
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if entity is null or is neither a bean nor an {@code @Entity}-annotated {@code Map} subclass, if no
     *         primary key fields are found for the entity class, a key is null, empty or wrapped without a value,
     *         distinct properties map to the same column, or every non-key property is null or excluded from updates
     * @throws RuntimeException if an entity property accessor or parameter converter fails, BigQuery rejects the statement or query job, or the
     *         calling thread is interrupted while waiting for the job
     * @see #update(Object, Set)
     */
    public TableResult update(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        final List<String> keyNames = requiredKeyNames(entity.getClass());
        return execute(prepareUpdate(entity, keyNames));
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
     *               properties are excluded from the SET clause (mirroring insert semantics). To set a
     *               column to NULL explicitly, use {@link #update(Class, Map, Condition)} with a typed
     *               {@code QueryParameterValue}, or an empty value wrapper such as {@code Optional.empty()} as
     *               the property's value
     * @param primaryKeyNames the set of property or column names (an exact property name takes priority,
     *                        followed by an exact {@code @Column} spelling, then lenient matches)
     *                        to use as primary key fields in the WHERE clause, which names the resolved property's column (its
     *                        {@code @Column} name, or its name under the executor's naming policy). Each key property may be
     *                        named only once. The keys are left out of the SET clause.
     * @return the TableResult containing execution statistics including number of rows affected
     * @throws IllegalArgumentException if entity is null or is neither a bean nor an {@code @Entity}-annotated {@code Map} subclass, if
     *         primaryKeyNames is null or empty or contains a null or empty name or one that names no readable property, a key is
     *         null, empty or wrapped without a value, distinct properties map to the same column, or every non-key property is null or
     *         excluded from updates
     * @throws RuntimeException if an entity property accessor or parameter converter fails, BigQuery rejects the statement or query job, or the
     *         calling thread is interrupted while waiting for the job
     * @see #update(Class, Map, Condition)
     */
    public TableResult update(final Object entity, final Set<String> primaryKeyNames) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        return execute(prepareUpdate(entity, primaryKeyNames));
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if {@code primaryKeyNames} is null or empty or contains a null or empty name, a key value is null or
     *         empty, there are no non-null non-key properties, or a mapped property name is invalid
     * @throws RuntimeException if reading or converting an entity property fails while constructing the statement
     */
    private SP prepareUpdate(final Object entity, final Collection<String> primaryKeyNames) throws IllegalArgumentException, RuntimeException {
        N.checkArgument(N.notEmpty(primaryKeyNames), "primaryKeyNames cannot be null or empty");

        final Class<?> targetClass = entity.getClass();
        final BeanInfo entityInfo = ParserUtil.getBeanInfo(targetClass);
        // An @Entity-annotated Map subclass (a plain Map is rejected above) is read from its entries, as insert(entity) writes
        // it. A bean accessor could supply a key that was never inserted, and so update another row or none.
        final Map<?, ?> mapEntity = entity instanceof Map ? (Map<?, ?>) entity : null;
        final Map<String, String> column2PropNameMap = mapEntity == null ? QueryUtil.columnToPropNameMap(targetClass) : null;
        final List<Condition> conds = new ArrayList<>(primaryKeyNames.size());
        final Set<String> excludedPropNames = new HashSet<>(primaryKeyNames.size());

        for (final String keyName : primaryKeyNames) {
            N.checkArgument(Strings.isNotEmpty(keyName), "Key name in primaryKeyNames cannot be null or empty: {}", primaryKeyNames);

            final Object propVal;
            // Build the condition with the resolved property name. The SQL builder maps only exact property names to their
            // columns, so a lenient spelling ("customer_id" for customerId with @Column(name = "cust_no")) would name a column
            // that does not exist.
            String condPropName = keyName;

            if (mapEntity == null) {
                PropInfo keyProp = DottedPaths.property(entityInfo, keyName);
                String mappedPropName;

                // Resolve a key's column spelling before excluding its property from the SET clause.
                if (keyProp == null && (mappedPropName = column2PropNameMap.get(keyName)) != null) {
                    keyProp = entityInfo.getPropInfo(mappedPropName);
                }

                if (keyProp != null) {
                    condPropName = keyProp.name;
                }

                // Two spellings of a key must not produce two predicates, possibly with different getter values.
                N.checkArgument(excludedPropNames.add(condPropName), "Duplicate primary key property: {}", condPropName);
                propVal = keyProp == null ? entityInfo.getPropValue(entity, keyName) : keyProp.getPropValue(entity);
            } else {
                propVal = mapEntity.get(keyName);
                excludedPropNames.add(keyName);
            }

            conds.add(keyCondition(condPropName, propVal, primaryKeyNames));
        }

        // Bind exactly the values that passed the null filter. Re-reading a stateful getter while building
        // the SET clause could substitute another value or bind a null that BigQuery cannot type.
        final Map<String, Object> props;
        if (mapEntity == null) {
            props = nonNullProperties(entity, entityInfo, QueryUtil.updatePropNames(targetClass, excludedPropNames));
        } else {
            props = N.newLinkedHashMap(mapEntity.size());
            for (final Map.Entry<?, ?> entry : mapEntity.entrySet()) {
                final Object value = entry.getValue();

                if (value != null && !excludedPropNames.contains(entry.getKey())) {
                    N.checkArgument(entry.getKey() instanceof String, "Map entity keys must be strings");
                    props.put((String) entry.getKey(), value);
                }
            }
        }

        N.checkArgument(!props.isEmpty(), "No non-null non-key properties to update in the given entity");
        checkUpdateColumns(targetClass, excludedPropNames, props.keySet());
        return prepareUpdate(targetClass, props, Filters.and(conds));
    }

    private void checkUpdateColumns(final Class<?> targetClass, final Set<String> keys, final Set<String> assignments) {
        final NamingPolicy policy = sql.sqlDialect().namingPolicy();
        final Map<String, String> names = QueryUtil.propToColumnNameMap(targetClass, policy);
        final Set<String> columns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);

        // Property exclusion alone cannot protect a key. For example, @Column(name = "user_id") on id and
        // a non-key userId would put the same physical column in SET and WHERE under SNAKE_CASE.
        for (final Set<String> properties : List.of(keys, assignments)) {
            for (final String property : properties) {
                final String mapped = names.get(property);
                final String column = mapped == null ? QueryUtil.convertIdentifier(property, policy) : mapped;
                final String identity = column.indexOf('`') < 0 ? column : QUOTED_IDENTIFIER.matcher(column).replaceAll("$1$2");
                N.checkArgument(columns.add(identity), "Duplicate update column: {}", column);
            }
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

        return execute(prepareUpdate(targetClass, props, whereClause));
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if the target type has no usable table mapping, {@code props} contains invalid property names, or {@code
     *         whereClause} cannot be represented by the SQL builder
     */
    private SP prepareUpdate(final Class<?> targetClass, final Map<String, Object> props, final Condition whereClause) throws IllegalArgumentException {
        return buildSql(sql.update(targetClass), builder -> builder.set(props).where(whereClause));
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
     *         primary key fields are defined, or if a key is null, a typed SQL null, an empty wrapper or an empty string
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
     * @throws IllegalArgumentException if {@code targetClass} is null, {@code ids} is null or empty, an ID is null, a typed SQL null,
     *         an empty wrapper or an empty string, or the number of IDs differs from the primary key count
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see #delete(Class, Condition)
     */
    public TableResult delete(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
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
     *                    (a {@code null} condition is rejected with {@link IllegalArgumentException}).
     *                    An {@code and} without conditions matches every row, so it deletes all records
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

        return execute(prepareDelete(targetClass, whereClause));
    }

    /**
     * Builds a parameterized statement using the configured naming policy.
     *
     * @throws IllegalArgumentException if the target type has no usable table mapping or {@code whereClause} cannot be represented by the SQL
     *         builder
     */
    private SP prepareDelete(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException {
        return buildSql(sql.deleteFrom(targetClass), builder -> builder.where(whereClause));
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
     * @throws IllegalArgumentException if {@code targetClass} is null, {@code ids} is null or empty, an ID is null, a typed SQL null,
     *         an empty wrapper or an empty string, or the number of IDs differs from the primary key count
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see #exists(Class, Condition)
     */
    public boolean exists(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return exists(targetClass, idsToCondition(targetClass, ids));
    }

    private static List<String> requiredKeyNames(final Class<?> targetClass) {
        // QueryUtil already returns the immutable list from the class's bean metadata.
        final List<String> names = QueryUtil.idPropNames(targetClass);
        if (names.isEmpty()) {
            throw new IllegalArgumentException("No key names defined for entity class: " + targetClass.getSimpleName());
        }

        return names;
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
     * @throws IllegalArgumentException if {@code targetClass} is null, {@code ids} is null or empty, an ID is null, a typed SQL null,
     *         an empty wrapper or an empty string, or the number of IDs differs from the primary key count
     * @see #entityToCondition(Object)
     */
    static Condition idsToCondition(final Class<?> targetClass, final Object... ids) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotEmpty(ids, cs.ids);

        final List<String> keyNames = QueryUtil.idPropNames(targetClass);

        if (ids.length != keyNames.size()) {
            if (N.isEmpty(keyNames)) {
                throw new IllegalArgumentException("No @Id-annotated or id-named property found for class " + ClassUtil.getCanonicalClassName(targetClass)
                        + " (0 keys); can't build a key condition from the provided " + ids.length + " IDs");
            }

            throw new IllegalArgumentException("ID count mismatch: provided " + ids.length + " IDs but expected " + keyNames.size() + " keys "
                    + N.toString(keyNames) + " for class " + ClassUtil.getCanonicalClassName(targetClass));
        }

        for (final Object id : ids) {
            N.checkArgument(!missingKey(id), "A primary key value cannot be null or an empty string");
        }

        if (ids.length == 1) {
            return Filters.eq(keyNames.get(0), ids[0]);
        }

        final List<Condition> conds = new ArrayList<>(ids.length);
        for (int i = 0; i < ids.length; i++) {
            conds.add(Filters.eq(keyNames.get(i), ids[i]));
        }

        return Filters.and(conds);
    }

    /**
     * Converts an entity's primary key values into a Condition for WHERE clauses.
     *
     * <p>This utility method extracts primary key values from an entity and creates appropriate
     * conditions for database operations. For single primary key entities, it creates a simple
     * equality condition. For composite primary keys, it creates an AND condition with an
     * equality check for every key field. A key must have a value, including inside a wrapper such as
     * {@code Optional}. An empty {@code CharSequence} is invalid.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Customer customer = new Customer("CUST123", "Electronics");
     * Condition condition = BigQueryExecutor.entityToCondition(customer);
     * }</pre>
     *
     * @param entity the entity instance containing primary key values, must not be {@code null}
     * @return a Condition suitable for WHERE clauses based on the entity's key values
     * @throws IllegalArgumentException if entity is null, its class declares no key property, or any key property value is null, a typed SQL null or
     *         untyped {@link QueryParameterValue}, an empty wrapper or primitive optional, or an empty {@code CharSequence} after unwrapping
     * @throws RuntimeException if reading an entity's primary-key property fails
     * @see #idsToCondition(Class, Object...)
     */
    static Condition entityToCondition(final Object entity) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);

        final List<String> keyNames = requiredKeyNames(entity.getClass());

        if (keyNames.size() == 1) {
            final String key = keyNames.get(0);
            return keyCondition(key, keyValueOf(entity, key), keyNames);
        }

        final List<Condition> conds = new ArrayList<>(keyNames.size());
        for (final String key : keyNames) {
            conds.add(keyCondition(key, keyValueOf(entity, key), keyNames));
        }

        return Filters.and(conds);
    }

    private static Condition keyCondition(final String key, final Object value, final Collection<String> keys) {
        if (missingKey(value)) {
            throw new IllegalArgumentException("No property value specified in entity for key names: " + keys);
        }

        return Filters.eq(key, value);
    }

    private static boolean missingKey(final Object value) {
        final Object key = ValueWrappers.unwrap(value);

        if (key == null) {
            return true;
        } else if (key instanceof final CharSequence text) {
            return text.isEmpty();
        } else if (key instanceof final QueryParameterValue parameter) {
            // SQL null cannot match an equality predicate. Composite values use separate storage from scalar text.
            return switch (parameter.getType()) {
                case null -> true;
                case ARRAY -> parameter.getArrayValues() == null;
                case STRUCT -> parameter.getStructValues() == null;
                case RANGE -> parameter.getRangeValues() == null;
                case STRING -> Strings.isEmpty(parameter.getValue());
                default -> parameter.getValue() == null;
            };
        }

        return isEmptyPrimitiveOptional(key);
    }

    // Primitive optionals from both the JDK and Abacus are scalars to ValueWrappers.
    private static boolean isEmptyPrimitiveOptional(final Object value) {
        final Type<?> type = Type.of(value.getClass());
        return type.isOptionalOrNullable() && value.equals(type.defaultValue());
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
     * @throws IllegalArgumentException if {@code targetClass} is null or declares no key property and no selectable
     *         property; or if {@code whereClause} has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other
     *         non-predicate condition rejected by the SQL builder
     * @throws RuntimeException if a parameter converter fails, BigQuery rejects the statement or query job, or the calling thread is interrupted
     *         while waiting for the job
     * @see com.landawn.abacus.query.Filters
     */
    public boolean exists(final Class<?> targetClass, final Condition whereClause) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final List<String> keyNames = QueryUtil.idPropNames(targetClass);
        final SP sp = prepareQuery(targetClass, keyNames, whereClause, 1);
        final TableResult resultSet = execute(sp);

        final long rowCount = resultSet.getTotalRows();
        return rowCount > 0 || rowCount < 0 && firstAvailableRow(resultSet) != null;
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
     * @param valueClass the expected class of the returned value, used for type conversion; must not be {@code null}
     * @param propName the property/column name to select
     * @param whereClause the condition to filter records, or {@code null} to omit the WHERE clause
     * @return a <i>present</i> {@code Nullable<V>} holding the column value (possibly {@code null} for
     *         a BigQuery {@code NULL}) when at least one row is returned; {@code Nullable.empty()} when
     *         the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} or {@code valueClass} is {@code null}; if {@code propName} is null, empty, or blank; if
     *         {@code whereClause} has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition
     *         rejected by the SQL builder; or if a row is returned and the column value cannot be converted to {@code valueClass}
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if a row is returned and the column value overflows an integral {@code valueClass}
     * @see #queryForSingleValue(Class, String, Object...)
     * @see #queryForSingleNonNull(Class, Class, String, Condition)
     * @see #execute(String, Object...)
     */
    public <V> Nullable<V> queryForSingleValue(final Class<?> targetClass, final Class<V> valueClass, final String propName, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, ArithmeticException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(valueClass, cs.valueClass);

        final SP sp = prepareQuery(targetClass, N.asList(propName), whereClause, 1);

        return queryForSingleValue(execute(sp), valueClass);
    }

    /**
     * Executes a custom BigQuery SQL query with positional parameters and returns the value of the
     * first column of the first row, converted to {@code valueClass}.
     *
     * <p>Only the first column of the first row of the returned {@link TableResult} is read; any
     * remaining rows or columns are ignored. This method is designed for queries that return a single
     * scalar, such as {@code COUNT(*)}, {@code MAX(column)}, or single-field lookups. A {@code JSON} array
     * is read into a collection or object-array {@code valueClass} (e.g. {@code List.class}) as its elements, and any
     * other {@code JSON} value as the only element.</p>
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
     * @param valueClass the expected class of the returned value, used for type conversion; must not be {@code null}
     * @param query the BigQuery SQL query string with {@code ?} positional parameter placeholders
     * @param parameters the parameter values to bind to the query, in positional order
     * @return a <i>present</i> {@code Nullable<V>} holding the column value converted to
     *         {@code valueClass} (possibly {@code null} for a BigQuery {@code NULL}) when at least one
     *         row is returned; {@code Nullable.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code valueClass} is {@code null}, if {@code query} is null or empty, if any positional parameter is an
     *         untyped null (wrap SQL nulls in a typed {@code QueryParameterValue}), or if a row is returned and the column value cannot be
     *         converted to {@code valueClass}
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if a row is returned and the column value overflows an integral {@code valueClass}
     * @see #queryForSingleValue(Class, Class, String, Condition)
     * @see #queryForSingleNonNull(Class, String, Object...)
     * @see #execute(String, Object...)
     */
    public <V> Nullable<V> queryForSingleValue(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, ArithmeticException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        return queryForSingleValue(execute(query, parameters), valueClass);
    }

    private static <V> Nullable<V> queryForSingleValue(final TableResult tableResult, final Class<V> valueClass) {
        final FieldValueList row = firstRow(tableResult);
        return row == null ? Nullable.empty() : Nullable.of(readSingleValue(firstField(tableResult, row), row.get(0), valueClass));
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
     * via {@link Optional#of(Object)}, which does not accept a null payload, so if the column is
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
     * @param valueClass the expected class of the returned value, used for type conversion; must not be {@code null}
     * @param propName the property/column name to select
     * @param whereClause the condition to filter records, or {@code null} to omit the WHERE clause
     * @return a <i>present</i> {@code Optional<V>} holding the (non-null) column value when at least one
     *         row is returned with a non-null value; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} or {@code valueClass} is {@code null}; if {@code propName} is null, empty, or blank; if
     *         {@code whereClause} has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition
     *         rejected by the SQL builder; or if a row is returned and the column value cannot be converted to {@code valueClass}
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
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgNotNull(valueClass, cs.valueClass);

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
     * scalar, such as {@code COUNT(*)}, {@code MAX(column)}, or single-field lookups. A {@code JSON} array
     * is read into a collection or object-array {@code valueClass} (e.g. {@code List.class}) as its elements, and any
     * other {@code JSON} value as the only element.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows (including DML statements where BigQuery surfaces an affected-row count
     * but {@code getValues()} is empty). When a row is returned, the column value is wrapped via
     * {@link Optional#of(Object)}, which does not accept a null payload, so a {@code NULL} column value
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
     * @param valueClass the expected class of the returned value, used for type conversion; must not be {@code null}
     * @param query the BigQuery SQL query string with {@code ?} positional parameter placeholders
     * @param parameters the parameter values to bind to the query, in positional order
     * @return a <i>present</i> {@code Optional<V>} holding the (non-null) column value converted to
     *         {@code valueClass} when at least one row is returned with a non-null value;
     *         {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code valueClass} is {@code null}, if {@code query} is null or empty, if any positional parameter is an
     *         untyped null (wrap SQL nulls in a typed {@code QueryParameterValue}), or if a row is returned and the column value cannot be
     *         converted to {@code valueClass}
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the query or fetching a result page fails, the waiting thread is
     *         interrupted, or a returned value cannot be decoded or mapped to the requested Java type
     * @throws ArithmeticException if a row is returned and the column value overflows an integral {@code valueClass}
     * @throws NullPointerException if a row is returned but the column value (or its conversion) is {@code null}, because
     *         {@link Optional#of(Object)} rejects a null payload
     * @see #queryForSingleNonNull(Class, Class, String, Condition)
     * @see #queryForSingleValue(Class, String, Object...)
     * @see #execute(String, Object...)
     */
    public <V> Optional<V> queryForSingleNonNull(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, ArithmeticException, NullPointerException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        return queryForSingleNonNull(execute(query, parameters), valueClass);
    }

    private static <V> Optional<V> queryForSingleNonNull(final TableResult tableResult, final Class<V> valueClass) {
        final FieldValueList row = firstRow(tableResult);
        return row == null ? Optional.empty() : Optional.of(readSingleValue(firstField(tableResult, row), row.get(0), valueClass));
    }

    private static FieldValueList firstRow(final TableResult result) {
        // DML may report the affected-row count instead of a result count. A negative estimate is unknown.
        if (result.getNumDmlAffectedRows() == null && result.getTotalRows() == 0) {
            return null;
        }

        final FieldValueList row = firstAvailableRow(result);
        N.checkArgument(row == null || !row.isEmpty(), "A single-value query must return at least one column");
        return row;
    }

    private static FieldValueList firstAvailableRow(final TableResult result) {
        // getValues() covers only one page. An empty page may still have a continuation.
        for (TableResult page = result; page != null; page = page.getNextPage()) {
            final Iterator<FieldValueList> rows = page.getValues().iterator();
            if (rows.hasNext()) {
                return rows.next();
            }

            if (!page.hasNextPage()) {
                break;
            }
        }

        return null;
    }

    // Converts the first cell of a single-value query or row to valueClass. A STRUCT is read here with the column's
    // sub-schema: N.convert returns a source that already is an instance of the target unchanged, which would give a List
    // target the raw FieldValue wrappers. Object, Serializable and FieldValueList keep the record.
    private static <V> V readSingleValue(final Field field, final FieldValue fieldValue, final Class<V> valueClass) {
        final FieldValue cell = typedCell(fieldValue, valueClass);

        if (isRepeatedCell(cell)) {
            return readRepeatedCell(field, (List<?>) cell.getValue(), valueClass);
        } else if (isRecordCell(cell) && !keepsRawRecord(valueClass, cell.getValue())) {
            return readRecordValue(field, (FieldValueList) cell.getValue(), valueClass);
        }

        final Object decoded = decodeClassValue(field, cell, valueClass);
        return valueClass.isInstance(decoded) ? valueClass.cast(decoded) : convertSupplied(decoded, valueClass);
    }

    // The result's first column definition (drives BYTES/TIMESTAMP decoding), or, for a result without a schema, that of the
    // schema attached to the row, as in stream's scalar row mapper. Null when neither is available.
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
     * @param targetClass type hint used to choose per-column conversion (an entity bean class, a {@link Map} class, any other class,
     *                    or {@code null}; see {@link #extractData(TableResult, Class)})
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
    public Dataset query(final Class<?> targetClass, final String query, final Object... parameters)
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
     * @param targetClass selects the per-row mapping strategy (an entity bean class, a {@link Map} or {@link Collection} class, an object-array
     *                    class, {@link FieldValueList}, a single-column scalar class, or {@code null} for {@code Object[]} rows;
     *                    see {@link #toList(TableResult, Class)})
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
    public <T> List<T> list(final Class<T> targetClass, final String query, final Object... parameters)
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
     * @return a Stream containing all matching records converted to the target type; later page-fetch and row-conversion failures are raised
     *         during stream traversal (including an {@link IllegalArgumentException} for a row whose value count differs from the
     *         result schema's field count)
     * @throws IllegalArgumentException if {@code targetClass} is null or declares no selectable property, or if {@code whereClause} has a
     *         null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL builder
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the SQL or query job, or the calling thread is interrupted while waiting for the job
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
     * @return a Stream containing matching records for the selected columns converted to the target type; later page-fetch and
     *         row-conversion failures are raised during stream traversal (including an {@link IllegalArgumentException} for a row whose value count differs from the
     *         result schema's field count)
     * @throws IllegalArgumentException if {@code targetClass} is null; if {@code selectPropNames} contains a null, empty, or blank element;
     *         if {@code selectPropNames} is null or empty and {@code targetClass} declares no selectable property; or if {@code whereClause}
     *         has a null operator or is or contains a {@code Criteria}, SQL clause, JOIN, or other non-predicate condition rejected by the SQL
     *         builder
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the SQL or query job, or the calling thread is interrupted while waiting for the job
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
     * @param targetClass selects the per-row mapping strategy (an entity bean class, a {@link Map} or {@link Collection} class, an object-array
     *                    class, {@link FieldValueList}, a single-column scalar class, or {@code null} for {@code Object[]} rows;
     *                    see {@link #toList(TableResult, Class)})
     * @param query the SQL query string with ? parameter placeholders
     * @param parameters the parameter values to bind to the query
     * @return a Stream containing all query results converted to the target type; later page-fetch and row-conversion failures are raised
     *         during stream traversal (including an {@link IllegalArgumentException} for a row whose value count differs from the
     *         result schema's field count, except for {@code FieldValueList} rows)
     * @throws IllegalArgumentException if {@code query} is null or empty, or any positional parameter is an untyped null (wrap SQL nulls in a
     *         typed {@code QueryParameterValue})
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the SQL or query job, or the calling thread is interrupted while waiting for the job
     * @see #execute(String, Object...)
     * @see Stream
     */
    public <T> Stream<T> stream(final Class<T> targetClass, final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        return streamTableResult(execute(query, parameters), targetClass);
    }

    private static <T> Stream<T> streamTableResult(final TableResult tableResult, final Class<T> targetClass) {
        // Pass the result schema instead of null: the null path falls back to the reflective
        // FieldValueList.schema accessor, which is unavailable on some library versions.
        final Schema schema = tableResult.getSchema();
        final FieldList fields = schema == null ? null : schema.getFields();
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
     * @param targetClass selects the per-row mapping strategy (an entity bean class, a {@link Map} or {@link Collection} class, an object-array
     *                    class, {@link FieldValueList}, a single-column scalar class, or {@code null} for {@code Object[]} rows;
     *                    see {@link #toList(TableResult, Class)})
     * @param queryConfig the BigQuery QueryJobConfiguration with query and job settings; must not be {@code null}
     * @return a Stream containing all query results converted to the target type; later page-fetch and row-conversion failures are raised
     *         during stream traversal (including an {@link IllegalArgumentException} for a row whose value count differs from the
     *         result schema's field count, except for {@code FieldValueList} rows)
     * @throws IllegalArgumentException if {@code queryConfig} is {@code null}
     * @throws RuntimeException if BigQuery rejects {@code queryConfig} or its query job, the job fails or is cancelled, or the calling thread
     *         is interrupted while waiting for the job
     * @see QueryJobConfiguration
     * @see #stream(QueryJobConfiguration)
     */
    public <T> Stream<T> stream(final Class<T> targetClass, final QueryJobConfiguration queryConfig) throws IllegalArgumentException, RuntimeException {
        return streamTableResult(executeQuery(queryConfig), targetClass);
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
     * @return a Stream containing raw FieldValueList objects from the query results; later page-fetch failures are raised during stream traversal
     * @throws IllegalArgumentException if {@code queryConfig} is {@code null}
     * @throws RuntimeException if BigQuery rejects {@code queryConfig} or its query job, the job fails or is cancelled, or the calling thread
     *         is interrupted while waiting for the job
     * @see QueryJobConfiguration
     * @see FieldValueList
     * @see #stream(Class, QueryJobConfiguration)
     */
    public Stream<FieldValueList> stream(final QueryJobConfiguration queryConfig) throws IllegalArgumentException, RuntimeException {
        return Stream.of(executeQuery(queryConfig).iterateAll());
    }

    /**
     * Executes a generated statement and its positional parameters.
     *
     * @throws IllegalArgumentException if the SQL is empty or a parameter is an untyped null or has an unsupported value
     * @throws RuntimeException if parameter conversion fails, BigQuery rejects the SQL, the query job fails or is cancelled, or the calling thread
     *         is interrupted while waiting for its result
     */
    private TableResult execute(final SP sp) throws IllegalArgumentException, RuntimeException {
        N.checkArgument(Strings.isNotEmpty(sp.query()), "Provided query is null or empty");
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
    public TableResult execute(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        N.checkArgument(Strings.isNotEmpty(query), "Provided query is null or empty");
        return executeQuery(query, buildQueryParameterValue(parameters));
    }

    private TableResult executeQuery(final String query, final List<QueryParameterValue> values) throws IllegalArgumentException, RuntimeException {
        return executeQuery(QueryJobConfiguration.newBuilder(query).setPositionalParameters(values).build());
    }

    private TableResult executeQuery(final QueryJobConfiguration queryConfig) {
        N.checkArgNotNull(queryConfig, cs.queryConfig);

        if (logger.isDebugEnabled()) {
            logger.debug("Executing query: {}", queryConfig.getQuery());
        }

        try {
            return bigQuery.query(queryConfig);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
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
        final boolean hasSelectedProperties = N.notEmpty(selectPropNames);
        final SqlBuilder sqlBuilder = hasSelectedProperties ? sql.select(selectPropNames) : sql.selectFrom(targetClass);

        // The dialect uses BACKTICK for generated aliases. Caller-supplied expressions keep their own quotes.
        return buildSql(sqlBuilder, builder -> {
            if (hasSelectedProperties) {
                builder.from(targetClass);
            }

            if (whereClause != null) {
                builder.where(whereClause);
            }

            if (count > 0) {
                builder.limit(count);
            }
        });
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
        if (isBoundAsJson(Type.of(value.getClass()))) {
            return QueryParameterValue.json(N.toJson(value));
        } else {
            return QueryParameterValue.string(N.stringOf(value));
        }
    };

    private static boolean isBoundAsJson(final Type<?> type) {
        return type.isArray() || type.isCollection() || type.isMap() || type.isBean();
    }

    private static final Map<Class<?>, Function<Object, QueryParameterValue>> queryParameterMap = new HashMap<>();

    static {
        queryParameterMap.put(String.class, value -> QueryParameterValue.string((String) value));
        queryParameterMap.put(Boolean.class, value -> QueryParameterValue.bool((Boolean) value));
        queryParameterMap.put(Character.class, value -> QueryParameterValue.string(value.toString()));
        queryParameterMap.put(Byte.class, value -> QueryParameterValue.int64(((Number) value).intValue()));
        queryParameterMap.put(Short.class, value -> QueryParameterValue.int64(((Number) value).intValue()));
        queryParameterMap.put(Integer.class, value -> QueryParameterValue.int64((Integer) value));
        queryParameterMap.put(Long.class, value -> QueryParameterValue.int64((Long) value));
        queryParameterMap.put(Float.class, value -> QueryParameterValue.float64((Float) value));
        queryParameterMap.put(Double.class, value -> QueryParameterValue.float64((Double) value));
        queryParameterMap.put(BigDecimal.class, value -> QueryParameterValue.bigNumeric((BigDecimal) value));

        queryParameterMap.put(java.util.Date.class, value -> QueryParameterValue.timestamp(TimeUnit.MILLISECONDS.toMicros(((java.util.Date) value).getTime())));

        queryParameterMap.put(java.sql.Date.class, value -> QueryParameterValue.date(value.toString()));
        // java.sql.Time.toString() renders only HH:mm:ss; append the actual millisecond component
        // (floorMod guards pre-epoch values) instead of a hard-coded ".000000" that would discard it.
        // SQL parameter text requires ASCII digits even when the JVM's formatting locale uses another digit set.
        queryParameterMap.put(java.sql.Time.class,
                value -> QueryParameterValue.time(String.format(Locale.ROOT, "%s.%03d000", value, Math.floorMod(((java.sql.Time) value).getTime(), 1000L))));
        queryParameterMap.put(java.sql.Timestamp.class, value -> QueryParameterValue.timestamp(toMicros((java.sql.Timestamp) value)));

        // com.google.cloud.Date.toString() uses the JVM's formatting locale. Under one with other digits (ar-EG, fa-IR) it
        // renders non-ASCII digits, which QueryParameterValue.date rejects.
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
    }

    // The SQL type toQueryParameterValue gives a value of each class, for a NULL that has only a declared class. The values of a
    // Number or Iterable property decide their own type. A NULL of one takes the INT64 that BigQuery coerces to every numeric
    // column, or the JSON of a collection.
    private static final Map<Class<?>, StandardSQLTypeName> nullParameterTypes = new HashMap<>();

    static {
        for (final Class<?> cls : List.of(Byte.class, Short.class, Integer.class, Long.class, Number.class, java.util.OptionalInt.class,
                java.util.OptionalLong.class, u.OptionalByte.class, u.OptionalShort.class, u.OptionalInt.class, u.OptionalLong.class)) {
            nullParameterTypes.put(cls, StandardSQLTypeName.INT64);
        }

        for (final Class<?> cls : List.of(Float.class, Double.class, java.util.OptionalDouble.class, u.OptionalFloat.class, u.OptionalDouble.class)) {
            nullParameterTypes.put(cls, StandardSQLTypeName.FLOAT64);
        }

        for (final Class<?> cls : List.of(java.util.Date.class, java.util.Calendar.class, java.util.GregorianCalendar.class, java.sql.Timestamp.class,
                com.google.cloud.Timestamp.class)) {
            nullParameterTypes.put(cls, StandardSQLTypeName.TIMESTAMP);
        }

        nullParameterTypes.put(Boolean.class, StandardSQLTypeName.BOOL);
        nullParameterTypes.put(u.OptionalBoolean.class, StandardSQLTypeName.BOOL);
        nullParameterTypes.put(BigDecimal.class, StandardSQLTypeName.BIGNUMERIC);
        nullParameterTypes.put(java.sql.Date.class, StandardSQLTypeName.DATE);
        nullParameterTypes.put(com.google.cloud.Date.class, StandardSQLTypeName.DATE);
        nullParameterTypes.put(java.sql.Time.class, StandardSQLTypeName.TIME);
        nullParameterTypes.put(byte[].class, StandardSQLTypeName.BYTES);
        nullParameterTypes.put(Iterable.class, StandardSQLTypeName.JSON);
        // A RANGE parameter also needs its element type, which a Range class does not declare.
        nullParameterTypes.put(Range.class, StandardSQLTypeName.STRING);
    }

    /** Returns the SQL {@code NULL} of the parameter type that a value of {@code type} binds as. */
    private static QueryParameterValue nullParameter(final Type<?> type) {
        // Match the instanceof check for a present buffer, including a declared MappedByteBuffer.
        final StandardSQLTypeName sqlType = ByteBuffer.class.isAssignableFrom(type.javaType()) ? StandardSQLTypeName.BYTES
                : nullParameterTypes.get(type.javaType());

        return QueryParameterValue.of(null, sqlType != null ? sqlType : isBoundAsJson(type) ? StandardSQLTypeName.JSON : StandardSQLTypeName.STRING);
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
     *   <li>A value wrapper, such as {@code Optional} or {@code OptionalLong}, binds as its content does by these rules. An empty
     *       primitive optional binds a {@code NULL} of its own type, and any other empty wrapper a {@code STRING} {@code NULL}.</li>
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

        return buildQueryParameterValue(Arrays.asList(parameters));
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

    private static byte[] remainingBytes(final ByteBuffer buffer) {
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.get(buffer.position(), bytes);
        return bytes;
    }

    private static QueryParameterValue toQueryParameterValue(final Object param) {
        // BigQuery coerces a STRING parameter only to the date and time types, so the text of a wrapped number or boolean could
        // neither be written to its column nor compared with it. A wrapped value therefore binds as its content does.
        final Object content = ValueWrappers.unwrap(param);

        if (content == null) {
            return QueryParameterValue.string(null);
        }

        final Function<Object, QueryParameterValue> creator = queryParameterMap.get(content.getClass());

        if (creator != null) {
            return creator.apply(content);
        } else if (content instanceof final QueryParameterValue qpv) {
            return qpv;
        } else if (content instanceof final ByteBuffer buffer) {
            // Bind the remaining bytes without moving the caller's position. The runtime class (HeapByteBuffer etc.) is no
            // queryParameterMap key, and the abacus string form holds the bytes before the position, usually none.
            return QueryParameterValue.bytes(remainingBytes(buffer));
        } else if (content instanceof final byte[] bytes) {
            return QueryParameterValue.bytes(bytes);
        } else if (content instanceof final java.util.Calendar calendar) {
            // The runtime class (GregorianCalendar etc.) is no queryParameterMap key, and the text form ends in a
            // bracketed zone id that BigQuery cannot coerce to TIMESTAMP. Bind it as java.util.Date is bound.
            return QueryParameterValue.timestamp(TimeUnit.MILLISECONDS.toMicros(calendar.getTimeInMillis()));
        } else if (content instanceof final Range range) {
            // The runtime class is AutoValue_Range, which is no queryParameterMap key.
            return QueryParameterValue.range(range);
        }

        final Object primitive = ValueWrappers.primitiveOptionalValue(content);

        if (primitive == ValueWrappers.NOT_A_WRAPPER) {
            return defaultQueryParameterCreator.apply(content);
        }

        return primitive == null ? nullParameter(Type.of(content.getClass())) : queryParameterMap.get(primitive.getClass()).apply(primitive);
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
