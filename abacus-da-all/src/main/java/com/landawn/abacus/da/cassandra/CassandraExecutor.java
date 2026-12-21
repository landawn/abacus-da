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

import static com.landawn.abacus.da.ValueWrappers.isObjectWrapper;
import static com.landawn.abacus.da.ValueWrappers.isObjectWrapperClass;
import static com.landawn.abacus.da.ValueWrappers.wrapElement;
import static com.landawn.abacus.da.cassandra.CassandraContainers.asDeclaredContainer;
import static com.landawn.abacus.da.cassandra.CassandraContainers.checkMapSize;
import static com.landawn.abacus.da.cassandra.CassandraContainers.containerElementType;
import static com.landawn.abacus.da.cassandra.CassandraContainers.convertElements;
import static com.landawn.abacus.da.cassandra.CassandraContainers.convertEntries;
import static com.landawn.abacus.da.cassandra.CassandraContainers.hasElementType;
import static com.landawn.abacus.da.cassandra.CassandraContainers.isCollectionTarget;
import static com.landawn.abacus.da.cassandra.CassandraContainers.membersMatch;
import static com.landawn.abacus.da.cassandra.CassandraContainers.readDeclaredJson;
import static com.landawn.abacus.da.cassandra.CassandraContainers.readDeclaredText;
import static com.landawn.abacus.da.cassandra.CassandraContainers.singleElementType;
import static com.landawn.abacus.da.cassandra.CassandraValues.NOT_A_WRAPPER;
import static com.landawn.abacus.da.cassandra.CassandraValues.blobText;
import static com.landawn.abacus.da.cassandra.CassandraValues.convertBlob;
import static com.landawn.abacus.da.cassandra.CassandraValues.isBlobTextClass;
import static com.landawn.abacus.da.cassandra.CassandraValues.isBlobTextTarget;
import static com.landawn.abacus.da.cassandra.CassandraValues.isBuiltinClass;
import static com.landawn.abacus.da.cassandra.CassandraValues.isLossyEpochMillis;
import static com.landawn.abacus.da.cassandra.CassandraValues.isLossyNumberConversion;
import static com.landawn.abacus.da.cassandra.CassandraValues.isStructTextClass;
import static com.landawn.abacus.da.cassandra.CassandraValues.isTextTarget;
import static com.landawn.abacus.da.cassandra.CassandraValues.primitiveOptionalValue;
import static com.landawn.abacus.da.cassandra.CassandraValues.unwrappedType;

import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.IntFunction;

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.CqlDuration;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.data.TupleValue;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.metadata.token.Token;
import com.datastax.oss.driver.api.core.session.Session;
import com.datastax.oss.driver.api.core.type.ContainerType;
import com.datastax.oss.driver.api.core.type.CustomType;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.ListType;
import com.datastax.oss.driver.api.core.type.MapType;
import com.datastax.oss.driver.api.core.type.SetType;
import com.datastax.oss.driver.api.core.type.TupleType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.VectorType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.codec.registry.MutableCodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.landawn.abacus.da.ContainerTypes;
import com.landawn.abacus.da.NumberText;
import com.landawn.abacus.da.RowContainers;
import com.landawn.abacus.da.ValueWrappers;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolFactory;
import com.landawn.abacus.pool.Poolable;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

import lombok.Builder;
import lombok.Data;
import lombok.experimental.Accessors;

/**
 * Executes CQL through a driver 4.x {@link CqlSession}. Use {@link #async()} for asynchronous execution.
 *
 * <p>Queries accept positional values ({@code ?}) or named parameters ({@code :id} or {@code #{id}}).
 * {@link CassandraExecutorBase} describes bean mapping, generated statements and key selection.
 * {@link #toList(ResultSet, Class)} describes row conversion.</p>
 *
 * <h2>Prepared Statement Caching</h2>
 * <p>Parameterized queries are parsed once via {@link ParsedCql} (which also extracts {@code :name}
 * named-parameter positions) and prepared on first use. The {@link PreparedStatement} is pooled
 * (keyed by the resolved CQL text) up to {@code POOLABLE_LENGTH} characters of query text, so
 * subsequent identical CQL strings reuse the cached server-side preparation; a fresh
 * {@link BoundStatement} is created from the cached preparation on every call. Bind values are
 * positionally bound after parameter-name resolution and type conversion against the
 * prepared statement's metadata (see <i>Number and Blob Conversion</i> below for the conversions that are rejected).
 * For a {@code timestamp} column (driver type {@link java.time.Instant}) a
 * {@link java.time.LocalDateTime} is bound as the instant of its wall-clock time in the JVM default time zone (as the
 * driver 3 executor and a raw {@link CqlBuilder} literal store it), a {@link java.time.LocalDate} as the start of that day in
 * the JVM default time zone (as the driver 3 executor stores it), and a {@link java.time.ZonedDateTime} or
 * {@link java.time.OffsetDateTime} as the instant it denotes; a {@code timestamp} read into a {@code LocalDateTime},
 * {@code ZonedDateTime} or {@code OffsetDateTime} target or bean property is that instant expressed in the JVM default
 * time zone (use {@code withZoneSameInstant(ZoneOffset.UTC)}, or {@code withOffsetSameInstant} for an {@code OffsetDateTime}, for
 * UTC), as the driver 3 executor reads it, and one read into a {@code LocalDate}, {@code LocalTime} or {@code OffsetTime}
 * target or property is that instant's date or time of day in the JVM default time zone (the driver 3 executor reads a
 * {@code LocalDate} or {@code LocalTime} the same way). A {@code date} column read into a {@code LocalDateTime} target or
 * property is the start of that day, and one read into an {@code Instant}, {@code ZonedDateTime} or {@code OffsetDateTime}
 * the start of that day in the JVM default time zone (the instant a {@code Date} target receives). An {@code inet} column read
 * into a {@code String} target or property is the address text (for example {@code "127.0.0.1"}, not the
 * {@code "/127.0.0.1"} of {@code InetAddress.toString()}), as is an {@link java.net.InetAddress} bound to a {@code text}
 * column; so is one read into any other text target: a type a {@code String} is an instance of and the address is not
 * ({@code CharSequence}, {@code Comparable}), and a {@code StringBuilder} or {@code StringBuffer}, which receives that text as
 * such (a {@code Serializable} or {@code Object} target holds the {@code InetAddress} itself).</p>
 *
 * <h2>UDT and Tuple Values</h2>
 * <p>UDT fields use the same internal names and {@code @Column} mapping as result columns. For a bean property
 * such as {@code Address<Number>}, each UDT field is read using the property's complete generic binding.
 * Different bindings of the same bean class may occur side by side in one row. A field map uses exact
 * {@code String} equality even when its own key comparison ignores case or uses object identity.
 * Two distinct keys with the same string name make the field map ambiguous and are rejected.
 * Reading a UDT into a map also rejects a key comparison that merges distinct field names.</p>
 *
 * <p>A UDT or tuple value, alone or as an element, key or value of a {@code list}, {@code set} or {@code map} column or UDT
 * field, is read as {@link #toEntity(Row, Class)} describes: into a map as the UDT's field map, into a bean, or into a
 * {@code String}, {@code CharSequence}, {@code StringBuilder} or {@code StringBuffer} target as its CQL text (a tuple, which has
 * no field names, is rejected for a map or bean); so is a UDT or tuple column read as a single value
 * ({@code queryForSingleValue(Addr.class, ...)}, {@code queryForSingleValue(Map.class, ...)}) or into a typed array row
 * ({@code Map[]}, {@code Addr[]}). A {@code list}, {@code set} or {@code map} holding UDT or tuple values (as the driver decodes them)
 * read into a text target ({@code String}, {@code CharSequence}, {@code StringBuilder}, {@code StringBuffer}, alone or in an
 * {@code Optional}-like wrapper or as an element of a collection of text) is its CQL literal, for example
 * {@code [{street:'x',zip:9}]} or {@code {'k':(1,'a')}}. A UDT's field map binds back: a {@code Map} bound to a UDT column,
 * and the {@code Map} elements, keys and values bound for the UDTs of a {@code list}, {@code set} or {@code map} column, that
 * neither the column's codec nor a registered codec accepts, are written as that UDT, each field from the entry named exactly
 * after it and {@code null} without one (as a {@code UDTCodec<Map>} writes one, a nested UDT's {@code Map} included),
 * provided the {@code Map} has an entry named after at least one of the UDT's fields. Field names are matched exactly
 * (case-sensitively, by the field's internal name), entries naming no field are ignored, and a {@code Map} naming no field
 * at all (an empty one, a misspelled or differently cased name) is never written as a UDT of {@code null} fields: bound to the
 * column (or as an element, key or value of its collection) it is bound unchanged and rejected by the driver, and given for a
 * nested UDT at any depth (a UDT field of such a {@code Map}, or a UDT element, key or value of a collection field), as for
 * the value or a nested UDT of a {@code UDTCodec<Map>}, it fails with a {@link CodecNotFoundException} whose message
 * names the field by its path ({@code inn.street}). A UDT read into a {@code Map} names every field ({@code null} ones too, a
 * {@code null} nested UDT as {@code null}), so it is written back unchanged. To write a UDT whose fields are all
 * {@code null}, bind a {@code Map} with a field mapped to {@code null}, or a {@link UdtValue}. See
 * {@link #prepareStatement(String, Object...)} for a single {@code Map} parameter.</p>
 *
 * <h2>Vector Values</h2>
 * <p>A Cassandra 5 {@code vector<...>} column, which the driver decodes as a {@link CqlVector}, is read as the list of its
 * elements: into a collection or object-array property or target ({@code List<Float>}, {@code Float[]}, {@code Set<Float>},
 * {@code Optional<List<Float>>}, {@code List<String>}, a {@code List.class} single value), each element converted to the declared
 * element type as an element of a {@code list} column is; into a text target as the vector's text with each element's text
 * ({@code [1.5, 2.0, 3.25]}, a {@code blob} element as its base64 text, a UDT element as its CQL text), also where the vector is
 * an element, key or value of a {@code list}, {@code set} or {@code map} read into text; into a primitive array
 * ({@code float[]}, {@code int[]}) as the list of its elements is converted, as for a {@code list} column.
 * A {@code List}, {@code Set} or array (not a {@code byte[]}) bound to a {@code vector} column that no codec (a registered one
 * included) accepts is bound as a {@code CqlVector} of its elements, each converted to the vector's element type as a value bound
 * to a column of that type is (a lossy number is rejected); the driver checks the dimension. So is one given for a
 * {@code vector} field of a UDT (by a field {@code Map}, a bean of a {@code UDTCodec}) and for a {@code vector} element, key or
 * value of a {@code list}, {@code set} or {@code map} column or field. For a single vector marker, pass the flat collection or array
 * as one argument (cast a reference array to {@code Object} to avoid varargs expansion). A singleton containing the vector,
 * another collection or a non-byte array still supplies one positional parameter.</p>
 *
 * <h2>Boolean Conversion</h2>
 * <p>Column reads into {@code Boolean}/{@code boolean} targets and bind values for {@code boolean} columns follow the strict
 * rule described under <i>Boolean Conversion</i> in {@link CassandraExecutorBase}: only an {@code int}, {@code smallint} or
 * {@code tinyint} value {@code 1} (true), {@code 0} or {@code -1} (both false), and the text {@code 1}, {@code 0}, {@code -1},
 * {@code y}, {@code Y}, {@code n}, {@code N}, {@code true} or {@code false} (any case) convert. Text is read without its
 * leading and trailing padding ({@code " Y "} converts), and empty or whitespace-only text converts to {@code false} for a
 * {@code boolean} and a {@code Boolean} target alike. Any other value read, including
 * every {@code bigint}, {@code double} or {@code decimal} value and a {@code count(*)} result, throws
 * {@link IllegalArgumentException}; a bind value the rule rejects (a {@code Long 1L}, the text {@code "yes"}) is bound
 * unchanged and fails with a {@link CodecNotFoundException}.</p>
 *
 * <h2>Number and Blob Conversion</h2>
 * <p>A bind value converted to its column's type must keep its number: a number with a fractional part (for example a
 * {@code Double}, {@code Float} or {@code BigDecimal} {@code 1.5}, or an abacus {@code Fraction} {@code 3/2}) bound to an integer
 * column ({@code tinyint}, {@code smallint}, {@code int}, {@code bigint}, {@code varint} or {@code counter}), and a finite number
 * beyond the range of a {@code float} or {@code double} column (for example {@code 1e300} for a {@code float}), are rejected with
 * an {@link IllegalArgumentException} naming the parameter, the value and the column's CQL type, instead of being bound truncated
 * or as {@code Infinity}. So is a number bound to a {@code timestamp} column (epoch milliseconds) that is not a whole number
 * within the {@code long} range (a fractional, {@code NaN}, infinite or overflowing one, for example {@code 1.5}), which a
 * {@code timestamp} UDT field rejects too (with the driver's {@link CodecNotFoundException}); {@code Long.MIN_VALUE} and
 * {@code Long.MAX_VALUE} bind. The same rule applies to a number bound to a {@code date} or {@code time} column, which is
 * converted as epoch milliseconds in the JVM default time zone (its day, or its time of day): {@code 1.5} is rejected, while a
 * whole number of milliseconds within the {@code long} range binds, except that for a {@code date} column its day must lie in
 * the range a CQL {@code date} holds ({@code -5877641-06-23} to {@code +5881580-07-11}, the days an {@code int} counts from the
 * epoch). A value converted to a day outside that range (from a number such as {@code Long.MAX_VALUE}, an {@code Instant}, a
 * {@code Date} or text) is rejected too, as the driver would store another day (an {@code Instant} beyond the range of a
 * {@code LocalDate} itself, such as {@code Instant.MAX}, has no day to convert to: it is bound unchanged, and the driver rejects
 * it with a {@link CodecNotFoundException}), and so is a {@link java.time.LocalDate} outside
 * it that is bound as is: for a {@code date} column (bare or in an {@code Optional}-like wrapper), as an element, key or value
 * of a {@code list}, {@code set} or {@code map} of dates, or for a {@code date} field of a UDT written from a bean or
 * {@code Map}. An exact conversion is bound ({@code 2.0} to an
 * {@code int} column binds {@code 2}), as is a number rounded to the nearest {@code float} or {@code double} ({@code 0.1} to a
 * {@code float} column binds {@code 0.1f}), and a value out of the integer column's range, or a {@code NaN} or infinite value
 * for it or for a {@code decimal} column, fails with {@link ArithmeticException}. This
 * check applies to binding only: a column value read into a narrower target (a {@code double} column into an {@code int}
 * property) is converted as {@code N.convert} converts it.
 * A {@code String} (or a {@code StringBuilder} or {@code StringBuffer}) bound to a {@code blob} column (or to a custom-type
 * column, which the driver also binds from a
 * {@link ByteBuffer}, or written to a {@code blob} UDT field) is base64 text: it is decoded into the
 * blob's bytes, and text that is not valid base64 is rejected with an {@link IllegalArgumentException}. A {@code blob} read into a
 * {@code String} target or bean property (including a nested dotted column and a UDT field read into a bean) is the base64 text
 * of the buffer's remaining bytes; the driver's buffer is not consumed. {@code byte[]} and {@link ByteBuffer} targets receive the
 * blob's bytes, and a {@code ByteBuffer} bound to a {@code text} column is the base64 text of its remaining bytes, which a
 * {@code text} column read into a {@code ByteBuffer} target or property (alone, in an {@code Optional}-like wrapper or as an
 * element of a collection or array) decodes into a buffer of those bytes, positioned at 0. A {@code list}, {@code set} or
 * {@code map} column read into a text target ({@code String}, {@code CharSequence}, {@code StringBuilder}, {@code StringBuffer},
 * alone or in an {@code Optional}-like wrapper; not a {@code Comparable} or {@code Object}) is the text of the collection of each
 * element's text, as a {@code List<String>} (or {@code Map<String, String>}) target of the same column holds it: a blob's base64
 * text, an {@code inet}'s address text, a {@code timestamp}'s ISO-8601 text ({@code ["2020-01-02T03:04:05.678Z"]}), the text of
 * a {@code date}, {@code time}, {@code duration} or {@code uuid}; numbers and booleans are written as such ({@code [1, 2]}), and
 * one holding UDT or tuple values is its CQL literal (see <i>UDT and Tuple Values</i>). A {@code map} (a column, a UDT field or
 * an element) read into a collection or array of text ({@code List<String>}, {@code Set<String>}, {@code String[]}, also in an
 * {@code Optional}-like wrapper or as the value type of a UDT's field map) is that container of one element, the map's text as
 * a {@code String} target of it holds it (a {@code map<text, blob>} as one element of the form {@code {"k": "QUI="}}). A value of
 * another JDK or abacus class bound to a {@code blob} column (a {@code Boolean} or a number, for example), except a value wrapper (see
 * below), is bound unchanged, and the driver rejects it with a {@link CodecNotFoundException}; a value of an application class is
 * converted by {@code N.convert}, which
 * applies a converter registered for its class with {@code N.registerConverter}, and is bound unchanged (rejected by the driver) when
 * that conversion yields a buffer with bytes before its position and none after it, which has no content to bind: {@code N.convert}'s
 * base64 reading of the value's text when no converter is registered (a driver {@code CqlDuration} or a Guava {@code UnsignedLong},
 * for example); a converter's empty buffer (position 0) is bound as an empty blob. An empty {@code Optional}-like
 * value (an empty {@code Optional} or {@code OptionalInt}, a {@code Nullable} or {@code Holder} of {@code null}, ...) bound to a
 * {@code blob} (or custom-type) column binds {@code NULL}, as for an {@code int} or {@code text} column. A present one, bound to
 * any column, binds as its content would: content that the column's codec or a registered codec (a {@code TypeCodec} for its
 * class) accepts is bound as is, and other content is converted by these rules (for a {@code blob} column a {@code ByteBuffer}, a
 * {@code byte[]}, base64 text or an application value its converter turns into a buffer); content that has no form for the column
 * is bound unchanged in its wrapper and rejected by the driver. A {@code blob} read into a target or bean property
 * that a {@code String} is an instance of and the buffer is not ({@code CharSequence}, {@code Serializable}, ...) receives the
 * base64 text, and one read into a {@code StringBuilder} or {@code StringBuffer} receives that text as such; a target the buffer
 * already is ({@code Object}, {@code Comparable}) and a collection or {@code Object[]} target hold the buffer itself, and a bean
 * property declared as a collection of an element type holds the blob converted to that type ({@code List<byte[]>}: its bytes,
 * {@code List<String>}: its base64 text; {@code List<Long>} is rejected). A {@code blob} read into a {@code java.util.Optional},
 * an abacus {@code Optional} or {@code Nullable}, or a {@code Holder} is that wrapper of the blob converted to its declared element
 * type by these rules, so a wrapper bound to a {@code blob} column reads back ({@code Optional<ByteBuffer>}: the buffer,
 * {@code Nullable<byte[]>}: its bytes, {@code Optional<String>}: its base64 text; {@code Optional<Long>} is rejected); a target
 * that declares no element type (a single-value {@code Optional.class}) holds the buffer, and a {@code NULL} column is an empty
 * wrapper (in an entity or single value; an {@code extractData} {@code Dataset} keeps {@code null}). A {@code blob} has no
 * other form: one read into a target or bean property of another type (a number or other primitive, a date/time type,
 * {@code UUID}, {@code Map}, a primitive {@code Optional} such as {@code OptionalInt}, a {@code CharSequence} class abacus
 * does not build from text such as {@code CharBuffer}, or an array whose element type is not {@code byte}, {@code ByteBuffer}
 * or a supertype of it, such as {@code String[]}) is rejected with an
 * {@link IllegalArgumentException}, unless that type is an application class whose abacus {@code Type} is a class of the
 * application's own (registered with {@code TypeFactory.registerType(Class, Type)}), which converts the buffer; a {@code Type} that
 * {@code TypeFactory.registerType} builds from to/from-string functions converts a value from its text only and is rejected like a
 * built-in one. A {@code ByteBuffer} bound to a column of a type without a blob form is bound
 * unchanged, which the driver rejects with a {@link CodecNotFoundException}.</p>
 *
 * <h2>Row Conversion with {@code N.convert}</h2>
 * <p>Loading this class registers a converter with abacus-common for driver rows, so {@code N.convert(row, targetClass)} maps a
 * {@link Row} as {@link #toList(ResultSet, Class)} maps each row: to a bean, a {@code Map}, a collection, an object array, or (for
 * a one-column row) a single value. abacus-common looks converters up by class and superclass but not by interface, so the
 * converter is registered for {@code Row.class} and for the driver's row implementation class
 * ({@code com.datastax.oss.driver.internal.core.cql.DefaultRow}). A target the row already is an instance of (such as
 * {@code Row} or {@code Object}) returns the row itself.</p>
 * <p>For a target declared as {@link Number}, including a wrapped or collection element type, numeric text is parsed by
 * {@link NumberText#parseStored(String)}. A decimal that would lose significant digits as a {@code double} is read as a
 * {@link BigDecimal}. Map keys, inverse keys of bidirectional maps and set members use {@link NumberText#parseStoredKey(String)} to preserve
 * distinct decimal scales. For a UDT used in any of those positions, the rule also applies to its fields,
 * including nested containers and beans. Declare a concrete numeric type when the representation matters.</p>
 * <p>A property declared as {@code Iterable<T>} uses its declared element type for native and JSON
 * collections, including inherited bindings. Vector elements are converted when necessary, and scalar
 * and array values follow the collection rules.</p>
 * <p>When reading JSON objects and arrays from text, the declared type also governs nested numeric values
 * and map keys. Distinct JSON keys that convert to the same key cause an {@link IllegalArgumentException}.
 * A JSON bean's writable {@code ByteBuffer} properties decode from base64 into readable buffers.
 * This includes inherited and generic properties and beans nested in collections. Registered
 * {@code StringCodec} instances retain the JSON serializer's written-buffer convention. Use lists for
 * multiple written buffers because a set compares only the bytes remaining after the position.
 * Decoding fails if a set would merge distinct binary elements. A repeated scalar uses its decoded
 * text for comparison. A repeated composite must have identical serialized text, including whitespace.</p>
 *
 * <h2>Batch Semantics</h2>
 * <p>Batch helpers accept a {@link BatchType}: {@link BatchType#LOGGED LOGGED} (the default when
 * {@code type} is {@code null}) uses Cassandra's batch log for
 * atomicity across partitions at the cost of extra coordination; {@link BatchType#UNLOGGED UNLOGGED}
 * skips the batch log (recommended only for single-partition batches); {@link BatchType#COUNTER
 * COUNTER} is required for counter mutations. Batches do <i>not</i> provide ACID transactions.</p>
 *
 * <h2>Consistency Levels &amp; Statement Settings</h2>
 * <p>Default consistency, serial consistency, page size, per-statement timeout, and query tracing from
 * {@link StatementSettings} are applied to every prepared/bound statement this executor builds
 * (via {@code prepareStatement}/{@code bind}/{@code prepareBatch*}). Caller-supplied {@link Statement}
 * instances passed to {@code execute}/{@code stream} are used as-is (executor settings are not applied).
 * Driver 4.19 (through 4.19.4) ignores a batch statement's own timeout (its {@code getTimeout()} returns {@code null}), so
 * a {@code prepareBatch*} statement runs with its execution profile's request timeout; its other settings apply.</p>
 *
 * <h2>Lifecycle</h2>
 * <p>An executor can be shared across threads. Closing it closes the supplied session and releases
 * the prepared statement cache. Finish using all streams and
 * asynchronous results before closing the executor. The asynchronous view shares its lifetime.</p>
 *
 * <pre>{@code
 * try (CassandraExecutor executor = new CassandraExecutor(session)) {
 *     Optional<User> found = executor.findFirst(User.class,
 *             "SELECT * FROM users WHERE id = :id", Map.of("id", userId));
 *     executor.insert(user);
 * }
 * }</pre>
 *
 * <h2>CQL Builder Integration</h2>
 * <p>This executor integrates with the CqlBuilder for dynamic query construction:</p>
 * <pre>{@code
 * // Using CqlBuilder for dynamic queries
 * String cql = PSC.select("id", "name", "email")
 *                 .from("users")
 *                 .where(Filters.and(Filters.eq("status", "active"), Filters.gt("created_at", lastWeek)))
 *                 .orderBy("created_at")
 *                 .limit(100)
 *                 .build().query();
 *
 * List<User> recentUsers = executor.list(User.class, cql, "active", lastWeek);
 * }</pre>
 *
 * <p><b>Naming convention</b></p>
 * <p>This executor follows the Abacus conventions for condition-based queries. Reads include
 * {@code get}, {@code gett}, {@code findFirst}, {@code list}, {@code stream}, {@code exists} and
 * {@code count}. A {@code query} returns a {@code Dataset}. Writes use {@code insert}, {@code update}
 * and {@code delete}, with corresponding {@code batchInsert}, {@code batchUpdate} and {@code batchDelete} methods.</p>
 *
 * @see CqlBuilder
 * @see CqlMapper
 * @see CassandraExecutorBase
 * @see ParsedCql
 * @see com.datastax.oss.driver.api.core.CqlSession
 * @see com.landawn.abacus.query.Filters
 */
public final class CassandraExecutor extends CassandraExecutorBase<Row, ResultSet, Statement<?>, PreparedStatement, BatchType> implements AutoCloseable {

    static {
        final BiFunction<Row, Class<?>, Object> converter = (row, rowClass) -> readSingleRow(rowClass, row);

        N.registerConverter(Row.class, converter);
        // WHY: abacus-common looks a converter up by the value's exact class and then its superclasses, never its interfaces,
        // so the Row.class registration alone never fires: every row the driver returns is a DefaultRow, and N.convert(row,
        // Bean.class) or N.convert(row, Map.class) threw ParsingException while N.convert(row, Object[].class) gave [row].
        // Registering the driver's concrete row class too makes N.convert map a row as toList/findFirst do.
        registerRowConverter("com.datastax.oss.driver.internal.core.cql.DefaultRow", converter);
    }

    /**
     * Registers {@code converter} for the driver's row class {@code className}. The class is internal to the driver, so it is
     * resolved by name; a driver version without it (or without it as a {@link Row}) is skipped, keeping only the
     * {@code Row.class} registration. A class that already has a converter keeps it (abacus registration is first-wins).
     */
    private static void registerRowConverter(final String className, final BiFunction<Row, Class<?>, Object> converter) {
        final Class<?> rowClass;

        try {
            rowClass = Class.forName(className, false, Row.class.getClassLoader());
        } catch (final ClassNotFoundException | LinkageError e) {
            return;
        }

        if (Row.class.isAssignableFrom(rowClass)) {
            N.registerConverter(rowClass.asSubclass(Row.class), converter);
        }
    }

    private static Class<?> javaTypeOf(final DataType type) {
        if (type instanceof VectorType) {
            // VectorType extends CustomType (protocol code CUSTOM), so handle it before the CUSTOM -> ByteBuffer switch case.
            return CqlVector.class;
        }

        return switch (type.getProtocolCode()) {
            case ProtocolConstants.DataType.BOOLEAN -> Boolean.class;
            case ProtocolConstants.DataType.TINYINT -> Byte.class;
            case ProtocolConstants.DataType.SMALLINT -> Short.class;
            case ProtocolConstants.DataType.INT -> Integer.class;
            case ProtocolConstants.DataType.COUNTER, ProtocolConstants.DataType.BIGINT -> Long.class;
            case ProtocolConstants.DataType.FLOAT -> Float.class;
            case ProtocolConstants.DataType.DOUBLE -> Double.class;
            case ProtocolConstants.DataType.VARINT -> BigInteger.class;
            case ProtocolConstants.DataType.DECIMAL -> BigDecimal.class;
            case ProtocolConstants.DataType.DATE -> LocalDate.class;
            case ProtocolConstants.DataType.TIME -> LocalTime.class;
            case ProtocolConstants.DataType.TIMESTAMP -> Instant.class;
            case ProtocolConstants.DataType.ASCII, ProtocolConstants.DataType.VARCHAR -> String.class;
            case ProtocolConstants.DataType.INET -> InetAddress.class;
            case ProtocolConstants.DataType.UUID, ProtocolConstants.DataType.TIMEUUID -> UUID.class;
            case ProtocolConstants.DataType.LIST -> List.class;
            case ProtocolConstants.DataType.SET -> Set.class;
            case ProtocolConstants.DataType.MAP -> Map.class;
            case ProtocolConstants.DataType.TUPLE -> TupleValue.class;
            case ProtocolConstants.DataType.DURATION -> CqlDuration.class;
            case ProtocolConstants.DataType.UDT -> UdtValue.class;
            case ProtocolConstants.DataType.BLOB, ProtocolConstants.DataType.CUSTOM -> ByteBuffer.class;
            default -> null;
        };
    }

    private static final Logger logger = LoggerFactory.getLogger(CassandraExecutor.class);

    private record PreparedStatementKey(CqlIdentifier keyspace, String cql) {
    }

    private final KeyedObjectPool<Object, PoolableAdapter<PreparedStatement>> preparedStatementPool;

    private final CqlSession session;

    private final CodecRegistry codecRegistry;

    private final StatementSettings settings;

    private final AsyncCassandraExecutor asyncCassandraExecutor;

    /**
     * Creates a new CassandraExecutor with the specified Cassandra session.
     *
     * <p>This constructor initializes the executor with default settings and no CQL mapper.
     * The session should be properly configured with contact points, keyspace, and other
     * connection parameters before being passed to this constructor.</p>
     * <p>Prepared statements are scoped to the current session keyspace. Complete any
     * {@code USE} before issuing further requests. On older protocols the session selects the
     * server-side keyspace, so concurrent changes cannot be isolated per request.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CqlSession session = CqlSession.builder()
     *     .addContactPoint(new InetSocketAddress("127.0.0.1", 9042))
     *     .withLocalDatacenter("datacenter1")
     *     .withKeyspace("my_keyspace")
     *     .build();
     * CassandraExecutor executor = new CassandraExecutor(session); // ready to use; null session throws IllegalArgumentException
     * }</pre>
     *
     * @param session the Cassandra session to use for database operations
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @see CqlSession
     */
    public CassandraExecutor(final CqlSession session) throws IllegalArgumentException {
        this(session, null);
    }

    /**
     * Creates a new CassandraExecutor with the specified session and statement settings.
     *
     * <p>The statement settings configure defaults (consistency, timeout, page size, tracing)
     * applied to every prepared/bound statement this executor builds. Caller-supplied
     * {@link Statement} instances passed to {@code execute}/{@code stream} are not modified.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * StatementSettings settings = StatementSettings.builder()
     *     .consistency(ConsistencyLevel.QUORUM)
     *     .timeout(Duration.ofSeconds(30))
     *     .fetchSize(1000)
     *     .build();
     * CassandraExecutor executor = new CassandraExecutor(session, settings); // settings may be null (driver defaults are used)
     * }</pre>
     *
     * @param session the Cassandra session to use for database operations
     * @param settings default statement settings for statements this executor prepares/binds/batches, or null for defaults
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @see StatementSettings
     */
    public CassandraExecutor(final CqlSession session, final StatementSettings settings) throws IllegalArgumentException {
        this(session, settings, null);
    }

    /**
     * Creates a new CassandraExecutor with session, settings, and CQL mapper.
     *
     * <p>The CQL mapper provides access to pre-configured CQL statements stored in external
     * configuration files. This is useful for externalizing complex queries and maintaining
     * them separately from application code.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CqlMapper cqlMapper = CqlMapper.loadFrom("queries/user-queries.xml");
     * CassandraExecutor executor = new CassandraExecutor(session, settings, cqlMapper); // settings and cqlMapper may both be null
     * // Pass the mapper KEY (id) as the query; the executor resolves it via the CqlMapper:
     * ResultSet rs = executor.execute("findActiveUsers"); // "findActiveUsers" is looked up in cqlMapper
     * }</pre>
     *
     * @param session the Cassandra session to use for database operations
     * @param settings default statement settings, or null for defaults
     * @param cqlMapper CQL mapper containing pre-configured statements, or null if not needed
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @see CqlMapper
     */
    public CassandraExecutor(final CqlSession session, final StatementSettings settings, final CqlMapper cqlMapper) throws IllegalArgumentException {
        this(session, settings, cqlMapper, null);
    }

    /**
     * Creates a new CassandraExecutor with full configuration options.
     *
     * <p>This is the most comprehensive constructor, allowing full customization of executor
     * behavior. The naming policy controls how Java property names are mapped to Cassandra
     * column names, which is essential for entity-based operations.</p>
     *
     * <p>When {@code settings} is non-null it is defensively copied (so later mutations to the caller's
     * instance do not affect this executor). The {@link AsyncCassandraExecutor} returned by
     * {@link #async()} is created eagerly here and shares this executor's session, statement caches,
     * and codec registry.</p>
     *
     * <h4>Naming Policy Examples</h4>
     * <ul>
     * <li>{@link NamingPolicy#SNAKE_CASE}: {@code firstName} &rarr; {@code first_name}</li>
     * <li>{@link NamingPolicy#SCREAMING_SNAKE_CASE}: {@code firstName} &rarr; {@code FIRST_NAME}</li>
     * <li>{@link NamingPolicy#CAMEL_CASE}: {@code firstName} &rarr; {@code firstName}</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * StatementSettings settings = StatementSettings.builder().consistency(ConsistencyLevel.QUORUM).build();
     * CqlMapper cqlMapper = CqlMapper.loadFrom("queries/user-queries.xml");
     *
     * CassandraExecutor executor = new CassandraExecutor(
     *     session, settings, cqlMapper, NamingPolicy.SNAKE_CASE); // entity prop firstName maps to column first_name
     *
     * // All four arguments except session are optional:
     * CassandraExecutor plain = new CassandraExecutor(
     *     session, null, null, null);                             // no settings/mapper; null namingPolicy defaults to SNAKE_CASE
     * }</pre>
     *
     * @param session the Cassandra session to use for database operations
     * @param settings default statement settings to apply to every prepared/bound statement built by
     *                 this executor, or {@code null} to apply no defaults (copied defensively)
     * @param cqlMapper CQL mapper containing pre-configured statements, or {@code null} if not needed
     * @param namingPolicy policy for mapping Java property names to column names; when {@code null},
     *                     {@link NamingPolicy#SNAKE_CASE} is used
     * @throws IllegalArgumentException if {@code namingPolicy} is not {@code SNAKE_CASE},
     *         {@code SCREAMING_SNAKE_CASE} or {@code CAMEL_CASE} (checked before {@code session}), or
     *         {@code session} is {@code null}
     * @see NamingPolicy
     */
    public CassandraExecutor(final CqlSession session, final StatementSettings settings, final CqlMapper cqlMapper, final NamingPolicy namingPolicy)
            throws IllegalArgumentException {
        super(cqlMapper, namingPolicy);
        this.session = N.checkArgNotNull(session, cs.session);
        codecRegistry = this.session.getContext().getCodecRegistry();

        if (settings == null || (settings.consistency() == null && settings.serialConsistency() == null && settings.fetchSize() == null
                && settings.timeout() == null && settings.traceQuery() == null)) {
            this.settings = null;
        } else {
            this.settings = new StatementSettings().consistency(settings.consistency())
                    .serialConsistency(settings.serialConsistency())
                    .fetchSize(settings.fetchSize())
                    .timeout(settings.timeout())
                    .traceQuery(settings.traceQuery());
        }

        asyncCassandraExecutor = new AsyncCassandraExecutor(this);

        // The pool registers eviction and shutdown tasks. Allocate it last so failed session initialization
        // cannot leave an unreachable pool whose tasks keep it alive.
        preparedStatementPool = PoolFactory.createKeyedObjectPool(1024, 3000);
    }

    /**
     * Returns the underlying Cassandra session used by this executor.
     *
     * <p>This provides access to the raw Cassandra session for operations that are not
     * directly supported by this executor. Use with caution, as direct session usage
     * bypasses the executor's caching and optimization features.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CqlSession session = executor.session(); // returns the underlying CqlSession (never null)
     * Metadata metadata = session.getMetadata();
     * metadata.getKeyspaces().forEach((name, ks) -> System.out.println("Keyspace: " + name));
     * }</pre>
     *
     * @return the Cassandra session instance
     */
    public CqlSession session() {
        return session;
    }

    /**
     * Returns an asynchronous facade for this executor.
     *
     * <p>The same view is returned on each call. It shares this executor's session, statement cache, settings and
     * codec registry. Preparing and binding a statement can still block the caller. The driver executes it asynchronously,
     * and the returned {@code ContinuableFuture} maps results when requested.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async(); // returns the same facade on every call (executor.async() == executor.async())
     *
     * ContinuableFuture<List<User>> future = async.list(User.class,
     *     "SELECT * FROM users WHERE status = ?", "active"); // resolve with future.get()
     * }</pre>
     *
     * @return the {@link AsyncCassandraExecutor} bound to this executor's session
     */
    public AsyncCassandraExecutor async() {
        return asyncCassandraExecutor;
    }

    /**
     * Registers a custom type codec for the specified Java class.
     *
     * <p>This method registers a string-based codec that can serialize/deserialize
     * objects of the specified class to/from JSON strings. This is useful for storing
     * complex Java objects as text columns in Cassandra.</p>
     *
     * <p>The driver ignores a codec that collides with one it already has, logging a warning: registering a class that it
     * already maps to {@code text} (such as {@code String}), or the same class a second time, leaves the registry unchanged.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Register codec for custom class
     * executor.registerTypeCodec(Address.class); // Address now (de)serializes as a JSON TEXT column
     *
     * // Generated statements include a bean-valued property when it has a @Column annotation.
     * User user = new User();
     * user.setId(userId);
     * user.setAddress(new Address("123 Main St", "City", "12345"));
     * executor.insert(user);
     *
     * executor.registerTypeCodec(null); // throws IllegalArgumentException (null class)
     * }</pre>
     *
     * @param javaClazz the Java class for which to register a type codec
     * @throws IllegalStateException if the session exposes a read-only codec registry (checked before
     *         {@code javaClazz})
     * @throws IllegalArgumentException if {@code javaClazz} is {@code null} or a primitive type
     * @see #registerTypeCodec(MutableCodecRegistry, Class)
     */
    public void registerTypeCodec(final Class<?> javaClazz) throws IllegalStateException, IllegalArgumentException {
        if (!(codecRegistry instanceof final MutableCodecRegistry mutableCodecRegistry)) {
            throw new IllegalStateException("The session codec registry is not mutable; register the codec while building the driver context");
        }

        N.checkArgNotNull(javaClazz, cs.javaClazz);

        registerTypeCodec(mutableCodecRegistry, javaClazz);
    }

    /**
     * Registers a custom type codec for the specified Java class in the given codec registry.
     *
     * <p>This static utility method allows registration of type codecs in external codec
     * registries. The codec will handle automatic JSON serialization/deserialization for
     * the specified class type. A codec that collides with one the registry already has (a class it already maps to
     * {@code text}, such as {@code String}, or one registered before) is ignored by the driver, which logs a warning.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MutableCodecRegistry registry = (MutableCodecRegistry) session.getContext().getCodecRegistry();
     * CassandraExecutor.registerTypeCodec(registry, CustomAddress.class); // CustomAddress now (de)serializes as a JSON TEXT column
     *
     * CassandraExecutor.registerTypeCodec(registry, null);                                   // throws IllegalArgumentException (null class)
     * CassandraExecutor.registerTypeCodec((MutableCodecRegistry) null, CustomAddress.class); // throws IllegalArgumentException (null registry)
     * }</pre>
     *
     * @param codecRegistry the mutable codec registry to register the codec in
     * @param javaClazz the Java class for which to register a type codec
     * @throws IllegalArgumentException if {@code codecRegistry} or {@code javaClazz} is {@code null}, or {@code javaClazz} is a primitive type
     */
    public static void registerTypeCodec(final MutableCodecRegistry codecRegistry, final Class<?> javaClazz) throws IllegalArgumentException {
        N.checkArgNotNull(codecRegistry, cs.codecRegistry);
        N.checkArgNotNull(javaClazz, cs.javaClazz);

        codecRegistry.register(new StringCodec<>(javaClazz));
    }

    /**
     * Extracts all data from a Cassandra ResultSet into a Dataset.
     *
     * <p>This method converts a Cassandra ResultSet into an in-memory Dataset structure
     * that provides column-oriented access to the result data. This is useful for
     * analytical operations or when you need to work with result data in a tabular format.</p>
     *
     * <p>Column values retain their driver types, except nested {@link Row} values, which are
     * recursively flattened to {@code Object[]}.</p>
     *
     * <p>Remaining rows are decoded as pages are consumed, without first collecting the driver rows.
     * If decoding a row fails, that row has been consumed, but later rows are not drained.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, age FROM users");
     * Dataset dataset = CassandraExecutor.extractData(resultSet); // returns a Dataset with raw driver values, no type conversion
     * dataset.println();                                          // Print dataset in tabular format
     *
     * CassandraExecutor.extractData((ResultSet) null); // throws IllegalArgumentException (null result set)
     * }</pre>
     *
     * @param resultSet the Cassandra ResultSet to extract data from
     * @return a Dataset containing all rows and columns from the result set
     * @throws IllegalArgumentException if {@code resultSet} is {@code null}
     * @throws RuntimeException if fetching a remaining result page or decoding a column value fails
     * @see Dataset
     */
    public static Dataset extractData(final ResultSet resultSet) throws IllegalArgumentException, RuntimeException {
        return extractData(resultSet, null);
    }

    /**
     * Extracts data from a Cassandra ResultSet with type-aware column mapping.
     *
     * <p>This method extracts data from the ResultSet and attempts to perform type
     * conversion based on the target class. When a bean class is provided, each column value is converted to the declared type
     * of the property the column names (see below) by the rules {@link #toEntity(Row, Class)} applies to that property, so a
     * {@code Dataset} column holds what the entity's property would: the class-level read rules (for example a {@code blob} read
     * into a {@code String} is its base64 text), a parameterized collection, map, array or {@code Optional}-like property converted with its declared
     * element types, and a UDT or tuple value read as a field map, a bean or its CQL text. A {@code NULL} column stays
     * {@code null} (it is not an empty {@code Optional}-like value or a primitive default).</p>
     *
     * <p>When {@code targetClass} is {@code null}, {@code Map.class} (or any {@code Map} subtype), or
     * a non-bean type, scalar values retain their driver types. Nested {@link Row} values become maps
     * for a map target, or {@code Object[]} when no bean-property type is available.</p>
     *
     * <p>For a bean target, each column uses the property type resolved by {@link #toEntity(Row, Class)}.
     * A matching physical {@code @Column} name takes precedence over a different property's Java name.
     * Quoted column names retain their case. Property names and aliases, including {@code @JsonXmlField}
     * aliases, can resolve a column without a physical mapping. Unmatched columns keep their driver values.
     * Named statement parameters follow their own property lookup rules.</p>
     *
     * <p>Remaining rows are mapped as pages are consumed, without first collecting the driver rows.
     * If mapping a row fails, that row has been consumed, but later rows are not drained. The {@code Dataset}'s columns are those
     * of the result set's column definitions; a row whose own definitions have other columns, or the same ones in another order (a
     * page after a schema change), is read by column name: a column it lacks is {@code null}, and one the result set's definitions
     * do not have is left out.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, age FROM users");
     * Dataset dataset = CassandraExecutor.extractData(resultSet, User.class); // column values converted to User property types
     *
     * // With Map.class (or null) no per-column conversion is performed:
     * ResultSet rs2 = session.execute("SELECT id, name, age FROM users");
     * Dataset raw = CassandraExecutor.extractData(rs2, Map.class);            // raw driver values, no conversion
     *
     * // Edge case: a null result set throws IllegalArgumentException
     * CassandraExecutor.extractData((ResultSet) null, User.class); // throws IllegalArgumentException
     * }</pre>
     *
     * @param resultSet the Cassandra ResultSet to extract data from
     * @param targetClass the entity class used to determine target column types; a map class, other non-bean
     *                    class, or {@code null} keeps scalar driver values unchanged
     * @return a Dataset with type-converted data based on the target class
     * @throws IllegalArgumentException if {@code resultSet} is {@code null} or a result column has an ambiguous property mapping
     * @throws RuntimeException if the driver fails to fetch a remaining result page, decoding a column value fails, or a column value
     *         cannot be converted to the type of the matching {@code targetClass} property
     */
    public static Dataset extractData(final ResultSet resultSet, final Class<?> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(resultSet, cs.resultSet);

        final boolean isMap = targetClass != null && Map.class.isAssignableFrom(targetClass);
        // WHY: Beans.isBeanClass also accepts an @Entity-annotated Map subclass. Such a target is a map target, as for readRow and
        // toList: typing its columns by its Map getters (isEmpty() -> "empty") turned a nested row into an Object[] (or a single value
        // of the getter's type, failing strict Boolean conversion) instead of a map. Scalar values stayed raw either way (isMap).
        final boolean isEntity = !isMap && Beans.isBeanClass(targetClass);
        final ColumnDefinitions columnDefinitions = resultSet.getColumnDefinitions();
        final int columnCount = columnDefinitions.size();
        final int initialRowCapacity = initialRowCapacity(resultSet.getAvailableWithoutFetching(), columnCount);
        final List<String> columnNameList = new ArrayList<>(columnCount);
        final List<List<Object>> columnList = new ArrayList<>(columnCount);

        for (int i = 0; i < columnCount; i++) {
            columnNameList.add(columnDefinitions.get(i).getName().asInternal());
            columnList.add(new ArrayList<>(initialRowCapacity));
        }

        final Class<?>[] columnClasses = isEntity ? new Class<?>[columnCount] : null;
        final Type<?>[] columnTypes = isEntity ? datasetColumnTypes(targetClass, columnNameList, columnClasses) : null;
        final Class<?> nestedRowClass = isMap ? Map.class : null;

        // WHY: the columns were resolved by index from the result set's (first page's) definitions, but driver 4 builds new
        // definitions for every response that carries result metadata, so a later page (after a schema change, for example) may
        // hold other columns, or the same ones in another order: its values were read under the wrong names, or failed with
        // IndexOutOfBoundsException for fewer columns. Such a row is read by its own definitions, by column name (see
        // SameColumns, which compares a page's definitions once); a column it lacks is null, and a column the first page did not
        // have is not added. The index map is built once per distinct definitions instance.
        final SameColumns sameColumns = new SameColumns(columnDefinitions);
        ColumnDefinitions otherDefinitions = null;
        int[] otherIndexes = null;

        // Convert as pages are consumed so encoded driver rows are not retained alongside the entire Dataset.
        for (final Row row : resultSet) {
            final ColumnDefinitions rowDefinitions = row.getColumnDefinitions();
            int[] indexes = null;

            // A row without definitions (none to resolve its columns by) is read by position.
            if (rowDefinitions == null) {
                // Read by position.
            } else if (rowDefinitions == otherDefinitions) {
                // The differing definitions of the previous rows (of this page): already compared and mapped.
                indexes = otherIndexes;
            } else if (!sameColumns.test(rowDefinitions)) {
                otherIndexes = columnIndexes(columnDefinitions, rowDefinitions);
                otherDefinitions = rowDefinitions;
                indexes = otherIndexes;
            }

            for (int i = 0; i < columnCount; i++) {
                final Object value = indexes == null ? row.getObject(i) : indexes[i] < 0 ? null : row.getObject(indexes[i]);
                final Class<?> columnClass = isEntity ? columnClasses[i] : nestedRowClass;
                final List<Object> column = columnList.get(i);

                if (value instanceof final Row nested && (columnClass == null || !columnClass.isAssignableFrom(Row.class))) {
                    column.add(readSingleRow(columnClass, nested));
                } else if (value == null || !isEntity || columnClass == null) {
                    column.add(value);
                } else {
                    final Type<?> type = columnTypes[i];
                    // UDTs, tuples and generic containers need the same declared type as the bean mapper.
                    // A raw-class conversion would lose the element type and leave driver objects in the result.
                    if (((value instanceof UdtValue || value instanceof TupleValue) && !columnClass.isInstance(value)) || value instanceof Collection
                            || value instanceof Map || (type.isObjectArray() && !(value instanceof ByteBuffer))
                            || (isObjectWrapperClass(columnClass) && !columnClass.isInstance(value))
                            // A vector is already Iterable, but its elements may need conversion. A blob
                            // supplies one element just as it does in the bean mapper.
                            || (value instanceof ByteBuffer && isCollectionTarget(type))
                            || (columnClass == Iterable.class && value instanceof CqlVector<?> && hasElementType(type))
                            || (!type.parameterTypes().isEmpty() && !columnClass.isInstance(value) && !(value instanceof ByteBuffer))) {
                        column.add(toElementValue(type, value));
                    } else {
                        column.add(columnClass.isInstance(value) ? value : decodeValue(value, columnClass));
                    }
                }
            }
        }

        // The public constructor copies every column (abacus-common 8.1.0+), holding the whole result twice. These lists are
        // built here, one per column, and never exposed or changed afterwards, so the Dataset can adopt them.
        return RowDataset.fromOwnedColumns(columnNameList, columnList);
    }

    // For each column of expected, the index of the column of the same name (the first one, compared exactly) in actual, or -1.
    private static int[] columnIndexes(final ColumnDefinitions expected, final ColumnDefinitions actual) {
        final int[] indexes = new int[expected.size()];

        for (int i = 0; i < indexes.length; i++) {
            final ColumnDefinition column = expected.get(i);
            indexes[i] = column == null || column.getName() == null ? -1 : actual.firstIndexOf(column.getName());
        }

        return indexes;
    }

    /**
     * Converts a Cassandra ResultSet to a typed List of objects.
     *
     * <p>This method processes all rows in the ResultSet and converts each row to an instance
     * of the specified target class. The conversion supports various target types including
     * entity classes, Map.class, arrays, collections, and basic types.</p>
     *
     * <p>Supported target class types:</p>
     * <ul>
     * <li><strong>Entity classes:</strong> POJOs with getter/setter methods matching column names</li>
     * <li><strong>Map.class:</strong> Each row becomes a {@code Map<String, Object>}</li>
     * <li><strong>Row.class, Object.class, or another supertype of Row:</strong> Returns raw Cassandra Row objects</li>
     * <li><strong>Object array classes:</strong> Each row becomes an Object[] or a typed object array (e.g. {@code String[]}),
     *     one element per column</li>
     * <li><strong>Collection classes:</strong> Each row becomes a List, Set, etc.</li>
     * <li><strong>Basic types:</strong> For single-column results (String, Integer, etc.); a primitive array class such as
     *     {@code long[]} is one of these: the single column (for example a {@code list<bigint>}) is converted to the array</li>
     * </ul>
     *
     * <p>Sequenced collections and maps preserve column order. Sets keep each value once.
     * A bidirectional {@code ImmutableBiMap} rejects duplicate values. Immutable collections and
     * copy-on-write collections are constructed after all columns have been read.</p>
     * <p>In a map row, a nested {@link Row} uses the same map type, including immutable types.
     * Ordinary map and UDT cells retain their driver values. A repeated column name keeps the last
     * value in a standard map. A comparator that merges different names causes an {@link IllegalArgumentException}.</p>
     *
     * <p>For single-value targets, a {@code NULL} column maps to the default value of {@code targetClass}: the primitive
     * default for a primitive class token (for example, {@code 0} for {@code int.class}), an empty value for
     * {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and {@code null} for wrappers and other
     * reference types; use {@code Integer.class} instead of {@code int.class} to distinguish NULL from a stored zero.
     * An empty result set produces an empty list for either target type.</p>
     *
     * <p>Single-value conversion is applied independently to each row, including rows decoded by a custom codec.
     * An earlier value that already has the requested type does not change how later values or {@code NULL}s are mapped.</p>
     *
     * <p>For {@code Row.class}, the list returned by {@link ResultSet#all()} is returned unchanged. The driver's own result sets
     * return their immutable empty list ({@code Collections.emptyList()}) when no row remains, and otherwise a new mutable list of
     * the remaining rows; the result set into which the {@link AsyncCassandraExecutor} wraps each {@code AsyncResultSet} before
     * passing it here returns a new mutable list, also when empty.
     * Other targets get a new mutable list, even when empty. For {@code Object.class} or any other supertype of {@code Row},
     * the list holds the original rows, so changing that list cannot insert non-rows into a driver's row list.
     * Rows are mapped as pages are consumed, without first collecting the driver rows.
     * If mapping a row fails, that row has been consumed, but later rows are not drained.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email FROM users");
     *
     * // Convert to entity list
     * List<User> users = CassandraExecutor.toList(resultSet, User.class); // one User per row
     *
     * // Convert to map list (a ResultSet is single-pass, so re-execute rather than reuse 'resultSet')
     * ResultSet resultSet2 = session.execute("SELECT id, name, email FROM users");
     * List<Map> userMaps = CassandraExecutor.toList(resultSet2, Map.class); // one Map<String,Object> per row
     *
     * // Convert single column to value list
     * ResultSet names = session.execute("SELECT name FROM users");
     * List<String> nameList = CassandraExecutor.toList(names, String.class); // one String per row
     *
     * // Single-value type but multiple columns selected -> error
     * ResultSet multi = session.execute("SELECT id, name FROM users");
     * CassandraExecutor.toList(multi, String.class); // throws IllegalArgumentException (more than one column)
     *
     * // Edge case: a null result set throws IllegalArgumentException
     * CassandraExecutor.toList((ResultSet) null, User.class); // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of objects in the returned list
     * @param resultSet the Cassandra ResultSet to convert
     * @param targetClass the target type each row is converted to (entity class, {@code Map.class},
     *        {@code Row.class}, an object array class, a collection class, or a basic single-value type, including a primitive
     *        array class); must not be {@code null}
     * @return a List containing all rows converted to the specified type
     * @throws IllegalArgumentException if {@code resultSet} or {@code targetClass} is {@code null}, if {@code targetClass} is a single-value
     *         type but the result set does not have exactly one column, if a column has an ambiguous property mapping,
     *         if distinct column names collide in a map,
     *         or if a map or collection {@code targetClass} rejects a column value
     *         (a {@code NULL} column in a {@code ConcurrentHashMap} or an {@code ArrayBlockingQueue}, or values a {@code TreeSet} cannot
     *         compare, for example)
     * @throws RuntimeException if the driver fails to fetch a remaining result page, a column value cannot be converted
     *         to the requested Java type, a bean property cannot be read or written, or a bean cannot be created (see
     *         {@link #toEntity(Row, Class)})
     */
    public static <T> List<T> toList(final ResultSet resultSet, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(resultSet, cs.resultSet);
        N.checkArgNotNull(targetClass, cs.targetClass);

        if (targetClass == Row.class) {
            // Equality proves that T is exactly Row. Widening a shared List<Row> to List<Object> would let
            // callers store non-rows through the wider reference, so supertypes use the single-pass loop below.
            @SuppressWarnings("unchecked")
            final List<T> rows = (List<T>) resultSet.all();
            return rows;
        }

        final Function<Row, T> mapper = targetClass.isAssignableFrom(Row.class) ? targetClass::cast
                : createRowMapper(targetClass, resultSet.getColumnDefinitions());
        final List<T> resultList = new ArrayList<>(initialRowCapacity(resultSet.getAvailableWithoutFetching(), 1));

        // Avoid an intermediate all-rows list, which retains every page while the mapped result grows.
        for (final Row row : resultSet) {
            resultList.add(mapper.apply(row));
        }

        return resultList;
    }

    /**
     * Converts a single Cassandra Row to an entity object.
     *
     * <p>This method maps column values from a Cassandra Row to properties of the specified
     * entity class. The mapping is performed by matching column names to entity property names,
     * with support for nested property paths and automatic type conversion.</p>
     *
     * <p>The method handles:</p>
     * <ul>
     * <li><strong>Direct mapping.</strong> A Java property normally matches its own name. If {@code @Column}
     *     moves the property to another column and assigns its former name to a second property, the column
     *     now belongs to that second property. The same rule applies to positional binds by driver column name.
     *     Explicit named markers keep their Java property names. Quoted CQL identifiers match the driver's
     *     unquoted, case-sensitive internal names. For example, a property named {@code firstName} can read
     *     {@code first_name} while a different property declares {@code @Column(name = "\"firstName\"")}.
     *     Indistinguishable column declarations are rejected when a physical name is resolved.</li>
     * <li><strong>Name variants:</strong> a column name also matches a property case-insensitively or in its snake_case
     *     form (e.g., {@code first_name} to {@code firstName}), as the bean metadata resolves it, or by the property's
     *     declared {@code @Column} name (see {@link QueryUtil#columnToPropNameMap(Class)}); no executor naming policy is
     *     involved, since this method is static</li>
     * <li><strong>Nested properties.</strong> When a column such as {@code "address.city"} has no direct
     *     match, its value is converted for the final property of the path. Unknown and read-only destinations
     *     are ignored, including computed record getters without constructor arguments. Missing intermediate
     *     beans are created through no-argument constructors. A read-only intermediate must expose its stored
     *     instance. Each path through a collection updates its current first element or adds one if the
     *     collection is missing or empty. The element type may be fixed by a subclass such as
     *     {@code Addresses extends ArrayList<Address>}. An update can reorder a set or priority queue.
     *     Use a list when sibling columns must update the same member of a multi-element collection.
     *     Builders apply columns in order. A complete column replaces earlier dotted updates to that property.
     *     Subsequent dotted columns update the latest value, preserving the other collection members.</li>
     * <li><strong>Type conversion:</strong> Automatic conversion between compatible types (see the class documentation for
     *     the {@code timestamp}, {@code date}, {@code inet} and {@code blob} rules; a {@code blob} read into a {@code String}
     *     property is the base64 text of its bytes, one read into a property declared as a collection of an element type is that
     *     collection of the blob converted to the element type, one read into an {@code Optional}, {@code Nullable} or
     *     {@code Holder} property is that wrapper of the blob converted to its element type (an {@code Optional<ByteBuffer>} the
     *     buffer, a {@code Nullable<byte[]>} its bytes), and one read into a number, date/time, {@code UUID} or other property
     *     without a blob form, including an array property whose element type is not a {@code ByteBuffer} supertype, such as
     *     {@code String[]} (unlike a {@code List<String>}), fails
     *     the row with {@link IllegalArgumentException}), for top-level and nested properties alike. A collection or map column read
     *     into a property declared as a parameterized collection or map (for example {@code List<byte[]>} or
     *     {@code Map<String, String>}) or as an object array has each element, key and value converted by the same rules for the
     *     declared element type. This includes nested containers and arguments fixed or reordered by a subclass
     *     such as {@code Labels extends LinkedHashMap<Long, String>}. For example, a {@code list<timestamp>} can be
     *     read into a {@code List<LocalDateTime>} and a {@code set<inet>} into a {@code Set<String>}.
     *     The driver's collection is reused when its class and elements fit. Otherwise, the declared kind is populated
     *     in the driver's iteration order.
     *     A {@code vector} column (a {@link CqlVector}) is read element by element the same way, as a {@code list} column is (a
     *     {@code vector<float, 3>} into a {@code List<Float>}, {@code Float[]} or {@code Optional<List<Float>>}, and into a
     *     primitive array such as {@code int[]} as the list of its elements is converted), and into a text property as its text
     *     ({@code [1.5, 2.0, 3.25]}). A {@code map} read into a collection or object array of text or of maps is its only element,
     *     the map's text or the map converted to the element type.
     *     A single (non-collection) column other than a text, UDT or tuple one read into such a collection or object-array
     *     property is its only element, converted by the same rules (a {@code timestamp} into a {@code LocalDateTime[]} or
     *     {@code List<LocalDateTime>}, a {@code date} into a {@code LocalDateTime[]}, an {@code int} into a {@code List<String>});
     *     a text column is parsed as the container's text form. An element that cannot be converted fails the row as a
     *     top-level value would</li>
     * <li><strong>UDT and tuple values</strong> (a column, a UDT field or a collection element the driver decodes as a
     *     {@link UdtValue} or {@link TupleValue}): kept for a property of their own class or {@code Object}; otherwise a UDT read
     *     into a map property is its field map (field name to field value, in field order, each value converted to the map's value
     *     type), one read into a bean property is that bean, read as a {@link UDTCodec} for the bean class reads it, a UDT or
     *     tuple read into a {@code String} property is its CQL text, and one read into a parameterized collection or object-array
     *     property is the only element, converted by these rules ({@code List<Addr>}, {@code Map<String, Object>[]}); a tuple
     *     read into a map or bean property fails the row with {@code ParsingException} (it has no field names).
     *     {@link #extractData(ResultSet, Class)} converts them alike</li>
     * <li><strong>Null values:</strong> a {@code NULL} column sets the property to the default value of its type:
     *     {@code null} for a wrapper or other reference type, the primitive default for a primitive property (for example,
     *     {@code 0} for an {@code int}), and an empty value for an {@code Optional}-like property</li>
     * <li><strong>Read-only properties:</strong> a column matching a property that cannot be written (for example a
     *     getter-only property) is skipped, whatever its {@code @JsonXmlField} direction</li>
     * </ul>
     *
     * <p>A raw entity or UDT class retains its declared bounds. For example, a property of type {@code T extends List<Long>}
     * receives {@code Long} elements even when only the class is supplied.</p>
     *
     * <p>A UDT column of a type with a registered {@link UDTCodec} is decoded by that codec to its Java class; an unregistered
     * one is a {@link UdtValue}, converted to the property's type as above.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email FROM users WHERE id = ?", userId);
     * Row row = resultSet.one();
     *
     * if (row != null) {
     *     User user = CassandraExecutor.toEntity(row, User.class); // returns a populated User (never null for a non-null row)
     *     System.out.println("User: " + user.getName());
     * }
     *
     * // For nested properties (if supported by entity structure)
     * // Column 'address.street' maps to user.getAddress().setStreet(value)
     *
     * // Edge case: a null row throws IllegalArgumentException
     * CassandraExecutor.toEntity((Row) null, User.class); // throws IllegalArgumentException
     *
     * // Edge case: a null entity class is rejected as an illegal argument
     * CassandraExecutor.toEntity(row, (Class<User>) null); // throws IllegalArgumentException ('entityClass' cannot be null)
     * }</pre>
     *
     * @param <T> the type of the entity to create
     * @param row the Cassandra Row containing the data
     * @param entityClass the target entity class with getter/setter methods (must not be {@code null})
     * @return a new instance of the entity class populated with row data
     * @throws IllegalArgumentException if {@code row} or {@code entityClass} is {@code null}, a requested column has an ambiguous
     *         mapping, or {@code entityClass} is not a bean class (it has no property
     *         getter/setter methods or public fields, or it is a {@code Map} type, including an {@code @Entity}-annotated {@code Map} subclass;
     *         use {@link #toMap(Row, IntFunction)} for a map)
     * @throws RuntimeException if a column value cannot be converted to the requested Java type or a bean property cannot be read or written,
     *         or the entity cannot be created: an {@link UnsupportedOperationException} for a class with neither a no-argument constructor, a
     *         builder, nor a constructor taking all its properties, and an {@link IllegalArgumentException} for a dotted column whose
     *         intermediate property is unset and of a class without a no-argument constructor (such as a record)
     */
    public static <T> T toEntity(final Row row, final Class<T> entityClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(row, cs.row);
        N.checkArgNotNull(entityClass, cs.entityClass);

        if (Map.class.isAssignableFrom(entityClass)) {
            // WHY: Beans.isBeanClass (and so ParserUtil.getBeanInfo) also accepts an @Entity-annotated Map subclass, which is then built as
            // an immutable bean of its Map accessors (keySet, size, ...) and failed with a misleading UnsupportedOperationException ("No all
            // arguments constructor found"); getBeanInfo rejects a plain Map type (HashMap) with IllegalArgumentException. Reject every Map
            // type alike, as the DynamoDB and MongoDB toEntity do. The row readers (toList, findFirst, ...) fill a Map row type instead.
            throw new IllegalArgumentException("Not a bean class: " + ClassUtil.getCanonicalClassName(entityClass)
                    + " - a Map type is not an entity; use toMap(Row, IntFunction) to copy a Row into a Map");
        }

        final ColumnDefinitions columnDefinitions = row.getColumnDefinitions();
        return readEntity(row, entityClass, columnDefinitions.size(), i -> columnDefinitions.get(i).getName().asInternal(), CassandraExecutor::readProperty);
    }

    // Resolve the target before decoding. An ignored column may have an expensive or failing custom codec.
    private static Object readProperty(final PropInfo prop, final Row row, final int index) {
        final Object value = row.getObject(index);
        return value instanceof final Row nested && !prop.clazz.isInstance(nested) ? readSingleRow(prop.clazz, nested) : toPropValue(prop, value, false);
    }

    /**
     * Converts a Cassandra Row to a Map with column names as keys.
     *
     * <p>This method extracts all column values from a Cassandra Row and creates
     * a Map where the keys are column names and the values are the corresponding
     * column values. Nested Row objects are recursively converted to Maps.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email, address FROM users WHERE id = ?", userId);
     * Row row = resultSet.one();
     *
     * if (row != null) {
     *     Map<String, Object> userMap = CassandraExecutor.toMap(row); // returns a HashMap of column name -> value (column order NOT preserved)
     *     System.out.println("User ID: " + userMap.get("id"));
     *     System.out.println("Name: " + userMap.get("name"));
     *
     *     // Only nested Row values are recursively converted to nested Maps
     *     // (a UDT column surfaces as a UdtValue and is kept as-is).
     * }
     *
     * CassandraExecutor.toMap((Row) null); // throws IllegalArgumentException (null row)
     * }</pre>
     *
     * @param row the Cassandra Row to convert
     * @return a Map containing all column names and values from the row
     * @throws IllegalArgumentException if {@code row} is {@code null}
     * @throws RuntimeException if reading the row metadata or decoding a column value fails
     */
    public static Map<String, Object> toMap(final Row row) throws IllegalArgumentException, RuntimeException {
        return toMap(row, IntFunctions.ofMap());
    }

    /**
     * Converts a Cassandra Row to a Map using a custom Map supplier.
     *
     * <p>This method is similar to {@link #toMap(Row)} but allows you to specify
     * the type of Map implementation to use. This is useful when you need specific
     * Map characteristics like ordering (LinkedHashMap) or concurrent access (ConcurrentHashMap, which rejects a {@code NULL}
     * column with {@link IllegalArgumentException}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email FROM users WHERE id = ?", userId);
     * Row row = resultSet.one();
     *
     * if (row != null) {
     *     // Use LinkedHashMap to preserve column order
     *     Map<String, Object> orderedMap = CassandraExecutor.toMap(row, size -> new LinkedHashMap<>()); // column order preserved
     *
     *     // Use TreeMap for sorted keys
     *     Map<String, Object> sortedMap = CassandraExecutor.toMap(row, size -> new TreeMap<>());        // keys sorted
     *
     *     // Use specific initial capacity
     *     Map<String, Object> sizedMap = CassandraExecutor.toMap(row, HashMap::new);                    // HashMap sized to column count
     * }
     *
     * CassandraExecutor.toMap((Row) null, size -> new HashMap<>()); // throws IllegalArgumentException (null row)
     * }</pre>
     *
     * @param row the Cassandra Row to convert
     * @param supplier a function that creates a new Map instance with the specified initial capacity
     * @return a Map of the specified type containing all column names and values from the row
     * @throws IllegalArgumentException if {@code row} or {@code supplier} is {@code null}, if the supplied map treats distinct
     *         column names as equal, or if the supplied map rejects a column entry
     *         (a {@code NULL} column in a {@code ConcurrentHashMap} or {@code Hashtable}, for example), with the map's exception as the cause
     * @throws RuntimeException if reading the row metadata, creating a map with {@code supplier}, decoding a column value,
     *         or adding a column entry to the supplied map fails
     * @throws NullPointerException if {@code supplier} returns {@code null} for a nonempty row
     */
    public static Map<String, Object> toMap(final Row row, final IntFunction<? extends Map<String, Object>> supplier)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(row, cs.row);
        N.checkArgNotNull(supplier, cs.supplier);
        return readMap(row, supplier, null, null);
    }

    // Only class-based reads need to finish a mutable buffer. A custom supplier owns its map at every depth.
    private static Map<String, Object> readMap(final Row row, final IntFunction<? extends Map<String, Object>> supplier, final Class<?> rowClass,
            final String[] columnNames) {
        final ColumnDefinitions columnDefinitions = columnNames == null ? row.getColumnDefinitions() : null;
        final int columnCount = columnNames == null ? columnDefinitions.size() : columnNames.length;
        final Map<String, Object> map = supplier.apply(columnCount);
        final boolean prefilled = map != null && !map.isEmpty();

        for (int i = 0; i < columnCount; i++) {
            final String name = columnNames == null ? columnDefinitions.get(i).getName().asInternal() : columnNames[i];
            final Object value = row.getObject(i);

            if (value instanceof final Row nested) {
                final Map<String, Object> nestedMap = readMap(nested, supplier, rowClass, null);
                putRowValue(map, "Column", name, rowClass == null ? nestedMap : RowContainers.finish(nestedMap, rowClass));
            } else {
                putRowValue(map, "Column", name, value);
            }
        }

        if (map != null && (prefilled || map.size() < columnCount)) {
            checkRowMapNames(map, columnCount, i -> columnNames == null ? columnDefinitions.get(i).getName().asInternal() : columnNames[i]);
        }
        return map;
    }

    /**
     * Converts a driver-decoded (or caller-supplied bind) value to {@code targetClass}. The BLOB mapping between
     * {@link ByteBuffer} and {@code byte[]} is handled here because {@code N.convert} does not support it: it
     * converts a {@code ByteBuffer} to {@code null} for {@code byte[]}, and a {@code byte[]} to a
     * {@code ByteBuffer} whose position already equals its limit (so the driver would encode an empty blob).
     * A {@code ByteBuffer} converted to {@code String} is the base64 text of its remaining bytes, its position unchanged
     * ({@code N.convert} encodes only the bytes before the position, so a blob read into a {@code String} became {@code ""}); so is
     * one converted to another type that a {@code String} is an instance of and the buffer is not (a {@link CharSequence} or
     * {@code Serializable}), and a {@code StringBuilder} or {@code StringBuffer} (a {@code CharSequence} type abacus builds from
     * text) receives that text as such. A {@code ByteBuffer} converted to {@code java.util.Optional}, an abacus {@code Optional} or
     * {@code Nullable}, or a {@code Holder} is that wrapper of the buffer itself, since a class declares no element type (a value
     * for a declared wrapper type, such as a bean property, is converted to its element type instead: see
     * {@link #toWrapperValue(Class, Type, Object, boolean)}). A {@code ByteBuffer} converted to any other type
     * that it is not an instance of is rejected with {@link IllegalArgumentException} ({@code N.convert} converted the empty text before
     * its position, into {@code null}, a primitive default or an empty value), except a collection type or an array type whose element
     * type the buffer is, which holds the buffer as its only element, and a type whose abacus {@code Type} is a class of the
     * application's own (not one in {@code com.landawn.abacus.type}, which also holds the {@code Type} that
     * {@code TypeFactory.registerType} builds from to/from-string functions), which {@code N.convert} hands the buffer.
     * A {@link LocalTime} is converted to {@code java.sql.Time} here as well (keeping milliseconds), because
     * {@code N.convert} rejects one with a fractional second or on a whole minute. The {@code timestamp} mappings are decided
     * here too ({@code N.convert} rejects a {@code LocalDateTime} or {@code LocalDate} for an {@code Instant} and expresses an
     * {@code Instant} at offset UTC for the zoned targets; the others it converts alike): a {@link java.time.LocalDateTime} bound
     * to a {@code timestamp} column
     * (driver type {@link Instant}) is the instant of its wall-clock time in the JVM default time zone (the instant the driver 3
     * executor stores for the same value, and the one {@link CqlBuilder} inlines for a raw {@code LocalDateTime} literal), a
     * {@link java.time.ZonedDateTime} (any {@link java.time.chrono.ChronoZonedDateTime}) is its instant, a {@link LocalDate}
     * (bound to a {@code timestamp} column, or a {@code date} column read into an {@code Instant} target) is the start of that day in
     * the JVM default time zone (as the driver 3 executor stores it), and an {@code Instant}
     * read into a {@code LocalDateTime}, {@code ZonedDateTime} or {@link java.time.OffsetDateTime} target is that instant
     * expressed in the JVM default time zone ({@code N.convert} gave the zoned targets offset UTC, the accidental result of parsing
     * {@code Instant.toString()}; the driver 3 executor and abacus-common's own {@code Date} conversions use the default zone).
     * An {@link InetAddress} converted to {@code String}, or to another text target (see {@link CassandraValues#isTextTarget(Class, Object)}: a
     * {@code CharSequence} or {@code Comparable}, a {@code StringBuilder} or {@code StringBuffer}), is its
     * {@link InetAddress#getHostAddress() host address} ({@code N.convert} renders {@code InetAddress.toString()}, for example
     * {@code "/127.0.0.1"}). Text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}) converted to a
     * {@code ByteBuffer} is base64, decoded into a buffer positioned at 0 ({@code N.convert} leaves the buffer at its limit, with
     * nothing remaining).
     * Every other conversion is delegated to {@code N.convert}.
     * @throws IllegalArgumentException if {@code value} is a {@code ByteBuffer} and {@code targetClass} has no blob form (see above)
     * @throws RuntimeException if {@code value} cannot be converted to {@code targetClass}
     */
    static <T> T convertValue(final Object value, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        if (value instanceof final ByteBuffer buffer) {
            return convertBlob(buffer, targetClass);
        } else if (targetClass == Number.class && value instanceof final CharSequence text) {
            return targetClass.cast(NumberText.parseStored(text.toString()));
        } else if (targetClass == ByteBuffer.class && value instanceof final byte[] bytes) {
            return targetClass.cast(ByteBuffer.wrap(bytes));
        } else if (targetClass == ByteBuffer.class && value instanceof final CharSequence chars && isBlobTextClass(value.getClass())) {
            // N.convert leaves a decoded buffer at its limit. The driver reads from the current position.
            return targetClass.cast(ByteBuffer.wrap(Strings.base64Decode(chars.toString())));
        } else if (targetClass == java.sql.Time.class && value instanceof final LocalTime localTime) {
            return targetClass.cast(fromTimeOfDay(localTime, targetClass));
        } else if (targetClass == Instant.class && value instanceof final java.time.LocalDateTime localDateTime) {
            // WHY: N.convert(LocalDateTime, Instant.class) parses the zone-less toString() as an Instant and throws
            // DateTimeParseException, which the bind loop does not catch, so a LocalDateTime bound to a timestamp column failed.
            // Read in the JVM default zone: the instant the driver 3 executor stores for it (N.convert(localDateTime, Date.class))
            // and the one CqlBuilder inlines for a raw LocalDateTime literal.
            return targetClass.cast(localDateTime.atZone(java.time.ZoneId.systemDefault()).toInstant());
        } else if (targetClass == Instant.class && value instanceof final java.time.chrono.ChronoZonedDateTime<?> zonedDateTime) {
            // A zoned date-time already denotes an instant, so it is taken from the value itself, for every chronology, without
            // going through its "[region]"-suffixed text. (N.convert returns the same instant for a java.time.ZonedDateTime, as it
            // does for an OffsetDateTime, which converts through it.)
            return targetClass.cast(zonedDateTime.toInstant());
        } else if (targetClass == Instant.class && value instanceof final LocalDate localDate) {
            // WHY: N.convert(LocalDate, Instant.class) parses the date-only toString() as an Instant and throws DateTimeParseException,
            // which the bind loop does not catch, so a LocalDate bound to a timestamp column failed (and a date column could not be
            // read into an Instant). The start of that day in the JVM default zone: the instant the driver 3 executor stores for it
            // (N.convert(localDate, Date.class)), a LocalDateTime at midnight binds, and a Date target of a date column receives.
            return targetClass.cast(localDate.atStartOfDay(java.time.ZoneId.systemDefault()).toInstant());
        } else if (value instanceof final InetAddress inetAddress && isTextTarget(targetClass, inetAddress)) {
            // WHY: N.convert renders InetAddress.toString(), "hostname/address" ("/127.0.0.1" for an inet value the driver decodes),
            // which is not an address literal (Cassandra rejects it for an inet column). The host address is the value's text form,
            // the one CqlBuilder renders for an inet literal.
            // WHY: for every text target, not only String: a CharSequence or Comparable target or property, and a StringBuilder or
            // StringBuffer one, still received "/127.0.0.1" (the blob rule above already covers exactly these targets).
            final String hostAddress = inetAddress.getHostAddress();

            return targetClass.isAssignableFrom(String.class) ? targetClass.cast(hostAddress) : N.convert(hostAddress, targetClass);
        } else if (targetClass == java.time.LocalDateTime.class && value instanceof final Instant instant) {
            // The zone rule of a timestamp read into a LocalDateTime target or bean property, stated here with the other java.time
            // targets below: the JVM default zone, as the driver 3 executor reads a timestamp (a Date) into a LocalDateTime.
            // (N.convert(Instant, LocalDateTime.class) gives the same date-time.)
            return targetClass.cast(java.time.LocalDateTime.ofInstant(instant, java.time.ZoneId.systemDefault()));
        } else if (targetClass == java.time.ZonedDateTime.class && value instanceof final Instant instant) {
            // WHY: N.convert(Instant, ZonedDateTime.class) parses Instant.toString() and so yielded the accidental offset UTC ("Z").
            // The instant is preserved either way; one rule for every java.time target: zone-less and zoned targets are expressed in
            // the JVM default zone, consistent with the LocalDateTime read above, with the driver 3 executor (N.convert(Date,
            // ZonedDateTime.class) uses the default zone) and with abacus-common's own Date conversions. Callers wanting UTC use
            // withZoneSameInstant(ZoneOffset.UTC).
            return targetClass.cast(instant.atZone(java.time.ZoneId.systemDefault()));
        } else if (targetClass == java.time.OffsetDateTime.class && value instanceof final Instant instant) {
            // WHY: same as the ZonedDateTime branch; N.convert gave offset UTC rather than the JVM default zone's offset.
            return targetClass.cast(java.time.OffsetDateTime.ofInstant(instant, java.time.ZoneId.systemDefault()));
        }

        return N.convert(value, targetClass);
    }

    /**
     * Returns {@code value} wrapped in {@code wrapperClass} ({@code java.util.Optional}, abacus {@code Optional} or {@code Nullable},
     * or {@code Holder}), converting {@code value} to {@code elementType} via {@link #toElementValue(Type, Object)} when an element
     * type is declared.
     * @throws IllegalArgumentException if {@code value} is a blob and {@code elementType} has no blob form (an {@code Optional<Long>})
     * @throws RuntimeException if {@code value} cannot be converted to {@code elementType}
     */
    private static Object toWrapperValue(final Class<?> wrapperClass, final Type<?> elementType, final Object value, final boolean key)
            throws IllegalArgumentException, RuntimeException {
        final Object element = elementType == null ? value : toElementValue(elementType, value, key);

        return wrapElement(wrapperClass, element);
    }

    /**
     * Converts a bind value that the column's codec does not accept to the column's Java type {@code javaClass}, as
     * {@link #prepareStatement(String, Object...)} binds it; a value wrapper is unwrapped first (see
     * {@link #toParameterValue(Object, Class, DataType, ColumnDefinitions, Map, int)}). A {@code Collection} or an array other than
     * {@code byte[]} for a {@code vector} column is the {@link CqlVector} of its elements converted to the vector's element type
     * (see {@link #toVectorBindValue}), or, when they have no such form, is handled as any other value. For a {@code blob} (or
     * other custom-type) column,
     * text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}; see {@link CassandraValues#isBlobTextClass(Class)}) is base64-decoded
     * into a buffer positioned at 0, a {@code byte[]} is wrapped, any other value of a JDK or abacus class for such a column is returned
     * unchanged (the driver rejects it), and a value of an application class is converted (a converter registered for its class with
     * {@code N.registerConverter} applies), but returned unchanged when the conversion yields a buffer with bytes before its position
     * and none after it, which has no content to bind ({@code N.convert}'s base64 decoding of the value's text without a converter; a
     * converter's empty buffer, at position 0, is returned as an empty blob). Any other value is
     * converted by {@link #convertValue(Object, Class)}; a value that conversion rejects
     * with {@link ClassCastException}, {@link IllegalArgumentException}, {@link ParsingException} (text that is not a JSON object for a
     * {@code map} column) or {@link java.time.DateTimeException} (text that is not a date or time for a {@code timestamp},
     * {@code date} or {@code time} column) is returned unchanged, so the driver reports it (a {@link CodecNotFoundException}); empty
     * text converts to {@code null} for those columns (bound as {@code NULL}), as a {@code timestamp} UDT field sets it (see
     * {@link #setUdtField}). A conversion that would change a number is rejected instead of bound: a number with a
     * fractional part (see {@link CassandraValues#isLossyNumberConversion(Object, Object)}) for an integer column ({@code tinyint},
     * {@code smallint}, {@code int}, {@code bigint}, {@code varint} or {@code counter}), a finite number beyond the range of a
     * {@code float} or {@code double} column, and a number for a {@code timestamp} column (epoch milliseconds) that is not a whole
     * number within the {@code long} range (see {@link CassandraValues#isLossyEpochMillis(Object, long)}), as a {@code timestamp} UDT field rejects it,
     * and likewise for a {@code date} or {@code time} column, whose number is read the same way (epoch milliseconds, in the JVM
     * default time zone). A value converted for a {@code date} column (a number, an {@code Instant}, a {@code Date}, text, ...) to a
     * day outside the range a CQL {@code date} holds ({@code -5877641-06-23} to {@code +5881580-07-11}: an {@code int} count of
     * days since the epoch, which the driver's codec would wrap) is rejected the same way; an {@code Instant} beyond the range of
     * a {@code LocalDate} itself ({@code Instant.MAX}) is one of the values the conversion rejects ({@code DateTimeException}), so
     * it is returned unchanged for the driver to report. (A {@code LocalDate} bound without
     * conversion never gets here; {@link #bind(PreparedStatement, Object...)} checks it, see {@link #checkDateRange}.)
     *
     * @throws IllegalArgumentException if the conversion would change a number or a day as described above, or text bound to a {@code blob}
     *         column is not valid base64; the message names the parameter, the value or problem, and the column's CQL type
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the conversion fails otherwise
     */
    private static Object toBindValue(final Object value, final Class<?> javaClass, final DataType colType, final ColumnDefinitions variables,
            final Map<Integer, String> namedParameters, final int index) throws IllegalArgumentException, ArithmeticException, RuntimeException {
        if (colType instanceof final VectorType vectorType) {
            if (value instanceof Collection || isNonByteArray(value)) {
                // WHY: a vector column's Java type is a CqlVector, which only the driver builds; a List<Float> (the form a vector column
                // is read into), a Float[] or a float[] bound to it was rejected by the driver (CodecNotFoundException), so an entity
                // read with such a property could not be written back. It is bound as the vector of its elements, each converted to the
                // element type as a value of a column of that type is.
                final Object vector = toVectorBindValue(value, vectorType, variables, namedParameters, index);

                if (vector != null) {
                    return vector;
                }
            }

            // Never fall through to N.convert(..., CqlVector.class) or blob/base64 conversion for non-collection/unconvertible vector values.
            return value;
        }

        if (javaClass == ByteBuffer.class && value instanceof final CharSequence chars && isBlobTextClass(value.getClass())) {
            // WHY: N.convert(String, ByteBuffer.class) base64-decodes the text but returns the buffer positioned at its limit, so the
            // driver bound an EMPTY blob; and text that is not base64 failed inside that conversion, was bound unchanged and surfaced
            // only as the driver's CodecNotFoundException. Decode into a buffer positioned at 0 (the text form a blob read into a
            // String has, see convertValue), and reject invalid text here, outside the keep-the-original fallback below. A
            // StringBuilder or StringBuffer is text the same way: a blob reads into one as its base64 text, so it binds back.
            final String text = chars.toString();

            try {
                return ByteBuffer.wrap(Strings.base64Decode(text));
            } catch (final IllegalArgumentException e) {
                throw new IllegalArgumentException("Cannot bind text to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                        + colType.asCql(false, true) + ": the text is not valid base64 (" + e.getMessage() + ")", e);
            }
        } else if (javaClass == ByteBuffer.class && !(value instanceof byte[]) && isBuiltinClass(value.getClass())) {
            // WHY: N.convert(value, ByteBuffer.class) base64-decodes the value's text (toString()) into a buffer positioned at its limit,
            // so a value whose text happens to be valid base64 (Boolean true, the number 1234) was bound as an EMPTY blob, while any
            // other value failed that conversion and was bound unchanged. Of the built-in classes only a byte[] (wrapped by
            // convertValue) and text (decoded above) have a blob form: bind any other one unchanged, so the driver rejects it
            // (CodecNotFoundException). A value of an application class still goes through convertValue: abacus applies a converter
            // registered for its class (N.registerConverter, which refuses built-in classes) before that text conversion.
            return value;
        }

        if (((javaClass == List.class || javaClass == Set.class) && value instanceof Map) || (javaClass == Map.class && value instanceof Collection)) {
            // Never coerce a Map into a 1-element List/Set or a Collection into a Map: return unchanged
            // so the driver reports CodecNotFoundException rather than silently wrapping [map].
            return value;
        }

        final Object converted;

        try {
            converted = convertValue(value, javaClass);
        } catch (final ClassCastException | IllegalArgumentException | ParsingException | java.time.DateTimeException e) {
            // Type conversion failed, keep original value. ParsingException: N.convert reads a value bound to a map column as JSON
            // text, and text that is not a JSON object (for example "abc") fails with it, not with IllegalArgumentException.
            // WHY: DateTimeException (DateTimeParseException) too: N.convert parses text for a timestamp, date or time column
            // (Instant, LocalDate, LocalTime), so "abc" or "  " failed the bind with DateTimeParseException instead of the
            // documented CodecNotFoundException, while a timestamp UDT field (setUdtField) already kept the value for the driver.
            if (logger.isDebugEnabled()) {
                logger.debug("Failed to convert parameter at index {} from {} to {}; keeping original value", index, value.getClass().getName(),
                        javaClass.getName(), e);
            }

            return value;
        }

        if (javaClass == ByteBuffer.class && converted instanceof final ByteBuffer buffer && buffer.position() > 0 && !buffer.hasRemaining()) {
            // WHY: an application value without a registered converter reaches N.convert's text conversion, which
            // base64-decodes its text into a buffer positioned at its limit (no remaining bytes), so a CqlDuration "1h", a Guava
            // UnsignedLong or a BSON ObjectId was bound as an EMPTY blob. A buffer with bytes before its position and none after it
            // has no blob content the driver would write (a converter's unflipped buffer looks the same): bind the value unchanged,
            // so the driver rejects it (CodecNotFoundException) as it does a JDK value without a blob form.
            return value;
        }

        // WHY: N.convert truncates a fractional number for an integer type (1.5 -> 1) and turns a finite number beyond the float or
        // double range into Infinity, so a value other than the one bound was silently stored (the driver's own codecs reject the
        // original value). Thrown here, outside the catch above, so the bind fails with this message rather than the original value
        // being bound and rejected as a CodecNotFoundException.
        // WHY: the same for a number bound to a timestamp column (javaClass Instant, epoch milliseconds), which N.convert reads
        // through longValue(): 1.5 was bound as 1 ms, NaN as the epoch, a double beyond the long range (or Infinity) as
        // Long.MIN/MAX_VALUE ms and a huge BigInteger or BigDecimal wrapped around. A timestamp UDT field (setUdtField) rejects the
        // same numbers.
        // WHY: N.convert reads a number bound to a date or time column (javaClass LocalDate or LocalTime) the same way, as epoch
        // milliseconds in the JVM default zone, so 1.5 was bound as the day or time of day of 1 ms (1969-12-31 or 16:00:00.001
        // west of UTC), and NaN or a number beyond the long range as that of the epoch or of a saturated or wrapped value.
        if (isLossyNumberConversion(value, converted)
                || (value instanceof Number && converted instanceof final Instant instant && isLossyEpochMillis(value, instant.toEpochMilli()))
                || ((converted instanceof LocalDate || converted instanceof LocalTime) && value instanceof final Number number
                        && isLossyEpochMillis(number, number.longValue()))) {
            throw new IllegalArgumentException(
                    "Cannot bind " + valueClassName(value) + " value " + value + " to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                            + colType.asCql(false, true) + " without changing it: it would be bound as " + converted);
        }

        // WHY: the driver's date codec writes a day as an int count of days since the epoch and casts a day outside the int range
        // to int, so a day converted from a whole number beyond it (Long.MAX_VALUE ms is +292278994-08-17), from an Instant or a
        // Date that far out, or from text such as "+9999999-01-01" was stored as another day (-1701532-04-06), silently.
        // A LocalDate bound as is (not converted here) is checked by bind (see checkDateRange).
        if (converted instanceof final LocalDate date && isOutOfDateRange(date)) {
            throw dateOutOfRange(value, date, true, describeParameter(variables, namedParameters, index), colType);
        }

        return converted;
    }

    /**
     * Returns {@code value}, a {@code Collection} or an array other than {@code byte[]} bound to a column of the vector type
     * {@code vectorType}, as the {@link CqlVector} of its elements, each converted by {@link #toBindValue} to the Java type of the
     * vector's element type (a {@code Float} for {@code vector<float, n>}); or {@code null} (the value is then bound as it is and the
     * driver rejects it) when the element type is a collection, UDT or tuple type, or an element is {@code null} or has no form for
     * the element type. The dimension is the driver's to check.
     *
     * @throws IllegalArgumentException if an element's conversion would change it (see {@link #toBindValue})
     * @throws ArithmeticException if an element is out of the range of an integer element type; the message names the parameter
     *         (for a vector field of a UDT, setUdtField names the field)
     */
    private static Object toVectorBindValue(final Object value, final VectorType vectorType, final ColumnDefinitions variables,
            final Map<Integer, String> namedParameters, final int index) throws IllegalArgumentException, ArithmeticException {
        final DataType elementType = vectorType.getElementType();
        final Class<?> elementClass = elementType == null ? null : javaTypeOf(elementType);

        if (elementClass == null || elementClass == List.class || elementClass == Set.class || elementClass == Map.class || elementClass == UdtValue.class
                || elementClass == TupleValue.class) {
            return null;
        }

        final List<Object> elements = value instanceof final Collection<?> collection ? new ArrayList<>(collection) : arrayElements(value);

        for (int i = 0, size = elements.size(); i < size; i++) {
            final Object element = elements.get(i);

            if (element == null) {
                return null;
            }

            final Object converted;

            try {
                converted = toBindValue(element, elementClass, elementType, variables, namedParameters, index);
            } catch (final ArithmeticException overflow) {
                if (variables == null && namedParameters == null) {
                    throw overflow; // a vector field of a UDT: setUdtField names the field
                }

                // WHY: the conversion's own exception ("int overflow: 9223372036854775807") named neither the parameter nor the
                // vector, where a lossy element's IllegalArgumentException names both. Same exception type, the original as cause.
                final ArithmeticException named = new ArithmeticException("Cannot bind " + valueClassName(value) + " value to "
                        + describeParameter(variables, namedParameters, index) + " of CQL type " + vectorType.asCql(false, true)
                        + ": an element is out of the range of " + elementType.asCql(false, true) + " (" + overflow.getMessage() + ")");
                named.initCause(overflow);
                throw named;
            }

            if (!elementClass.isInstance(converted)) {
                return null;
            }

            elements.set(i, converted);
        }

        return CqlVector.newInstance(elements);
    }

    // Whether the day is outside the range of a CQL date, an int count of days since the epoch (-5877641-06-23 to +5881580-07-11).
    private static boolean isOutOfDateRange(final LocalDate date) {
        final long epochDay = date.toEpochDay();

        return epochDay < Integer.MIN_VALUE || epochDay > Integer.MAX_VALUE;
    }

    // target: describeParameter's text for a parameter ("parameter 'day' (index 0)"), or "UDT field 'day' (index 0)" (a
    // UdtFieldValueException, which names the field's path and the parameter once passed up, see setUdtFieldNamed).
    private static IllegalArgumentException dateOutOfRange(final Object value, final LocalDate date, final boolean parameter, final String target,
            final DataType cqlType) {
        final String message = "Cannot " + (parameter ? "bind " : "set ") + valueClassName(value) + " value " + value + " to " + target + " of CQL type "
                + cqlType.asCql(false, true) + " without changing it: its day " + date + " is outside the range of a CQL date ("
                + LocalDate.ofEpochDay(Integer.MIN_VALUE) + " to " + LocalDate.ofEpochDay(Integer.MAX_VALUE) + ")";

        return parameter ? new IllegalArgumentException(message) : new UdtFieldValueException(message, null);
    }

    /**
     * Rejects a {@link LocalDate} outside the range of a CQL {@code date} that is about to be encoded as one: {@code value} itself
     * for a {@code date} type, and the elements, keys and values (at any depth) of a {@code Collection}, {@code CqlVector},
     * {@code Object[]} or {@code Map} for a {@code list}, {@code set}, {@code vector} or {@code map} type that holds a {@code date}. Any other value is ignored (a
     * {@code UdtValue} or {@code TupleValue} holds its fields already encoded).
     *
     * @param target the parameter or UDT field the value is for, as the message names it; asked only on failure
     * @throws IllegalArgumentException if such a day is out of range; the message names the target, the day and the CQL type
     */
    private static void checkDateRange(final DataType cqlType, final Object value, final DataType targetType, final boolean parameter,
            final java.util.function.Supplier<String> target) throws IllegalArgumentException {
        // WHY: the driver's date codec writes a day as an int count of days since the epoch and casts a day outside the int range
        // to int, so LocalDate.ofEpochDay(2147483648L) was stored (and read back) as epoch day -2147483648, silently. toBindValue
        // rejects such a day converted from another value, but a LocalDate is the column's own Java type and is bound without
        // conversion (bare, as a wrapper's content, as a UDT field, or as an element of a list, set or map of dates, which the
        // collection codecs encode with the same date codec), so the check was bypassed. No codec can store such a day in a CQL
        // date, so it is rejected whichever codec would encode it.
        if (value == null || cqlType == null) {
            return;
        } else if (isObjectWrapper(value) && containsDate(cqlType)) {
            // WHY: a wrapper is normally unwrapped before it gets here, but one a registered codec accepts
            // (ExtraTypeCodecs.optionalOf(TypeCodecs.DATE)) is bound as is, and that codec encodes its content with the date codec.
            checkDateRange(cqlType, ValueWrappers.unwrap(value), targetType, parameter, target);
        } else if (value instanceof final LocalDate date) {
            if (cqlType.getProtocolCode() == ProtocolConstants.DataType.DATE && isOutOfDateRange(date)) {
                throw dateOutOfRange(value, date, parameter, target.get(), targetType);
            }
        } else if (cqlType instanceof final MapType mapType) {
            if (value instanceof final Map<?, ?> map && !map.isEmpty() && (containsDate(mapType.getKeyType()) || containsDate(mapType.getValueType()))) {
                for (final Map.Entry<?, ?> entry : map.entrySet()) {
                    checkDateRange(mapType.getKeyType(), entry.getKey(), targetType, parameter, target);
                    checkDateRange(mapType.getValueType(), entry.getValue(), targetType, parameter, target);
                }
            }
        } else if (cqlType instanceof final ContainerType container) {
            // WHY a vector too: a vector<date, n> is encoded element by element with the same date codec, so a day outside the int
            // range was stored wrapped around (epoch day 2147483648 as -2147483648), as in a list of dates before the check.
            final DataType elementType = container.getElementType();

            if (value instanceof Collection || value instanceof CqlVector) {
                if (containsDate(elementType)) {
                    for (final Object element : (Iterable<?>) value) {
                        checkDateRange(elementType, element, targetType, parameter, target);
                    }
                }
            } else if (value instanceof final Object[] array && array.length > 0 && containsDate(elementType)) {
                // An array a registered codec encodes as the list (ExtraTypeCodecs.listToArrayOf(TypeCodecs.DATE)).
                for (final Object element : array) {
                    checkDateRange(elementType, element, targetType, parameter, target);
                }
            }
        }
    }

    // Whether value can be, or hold, a LocalDate that checkDateRange looks at.
    private static boolean mayHoldDate(final Object value) {
        return value instanceof LocalDate || value instanceof Collection || value instanceof Map || value instanceof Object[] || value instanceof CqlVector
                || isObjectWrapper(value);
    }

    // Whether cqlType is date or a list, set, map or vector type holding one at any depth (not inside a UDT or tuple: see
    // checkDateRange).
    private static boolean containsDate(final DataType cqlType) {
        if (cqlType instanceof final ContainerType container) {
            return containsDate(container.getElementType());
        } else if (cqlType instanceof final MapType mapType) {
            return containsDate(mapType.getKeyType()) || containsDate(mapType.getValueType());
        }

        return cqlType != null && cqlType.getProtocolCode() == ProtocolConstants.DataType.DATE;
    }

    // "parameter 'name' (index i)", or "parameter at index i" when no name is known, for bind error messages. A ParsedCql marker name
    // (":name" or "#{name}") is preferred; otherwise the prepared statement's variable name (the bound column) is used.
    private static String describeParameter(final ColumnDefinitions variables, final Map<Integer, String> namedParameters, final int index) {
        if (variables == null && namedParameters == null) {
            // An element of a vector field of a UDT (see setUdtField), which no parameter holds directly.
            return "a vector element";
        }

        String name = namedParameters == null ? null : namedParameters.get(index);

        if (Strings.isEmpty(name)) {
            final ColumnDefinition variable = variables.get(index);
            final CqlIdentifier id = variable == null ? null : variable.getName();
            name = id == null ? null : id.asInternal();
        }

        return Strings.isEmpty(name) ? "parameter at index " + index : "parameter '" + name + "' (index " + index + ")";
    }

    /**
     * Converts a driver-decoded column or field value to {@code targetClass}. A CQL time, which the driver decodes as a
     * {@link LocalTime}, becomes a value of each supported date/time type (see {@link #fromTimeOfDay(LocalTime, Class)});
     * {@code N.convert} parses the LocalTime's text and rejects it for those types.
     * A CQL timestamp, decoded as an {@link Instant}, read into a {@link LocalDate}, {@link LocalTime} or
     * {@link java.time.OffsetTime} target is that instant's date or time of day in the JVM default time zone, and a CQL date,
     * decoded as a {@link LocalDate}, read into a {@link java.time.LocalDateTime}, {@link java.time.ZonedDateTime} or
     * {@link java.time.OffsetDateTime} target is the start of that day (in the JVM default time zone for the zoned targets);
     * {@code N.convert} parses the value's text and rejects these pairs, except a timestamp into a {@code LocalDate} or
     * {@code LocalTime}, which it converts in the default zone too.
     * A {@code byte[]} (a blob a registered codec decoded) read into a text target (see {@link CassandraValues#isBlobTextTarget(Class)}) is read
     * as a blob decoded as a {@code ByteBuffer} is: the base64 text of its bytes ({@code N.convert} renders the array text
     * {@code "[65, 66]"}), or, for a {@code Comparable} target, which a {@code ByteBuffer} is an instance of, a buffer of its bytes.
     * A UDT or tuple value read into a text target ({@code String}, {@code CharSequence}, {@code StringBuilder},
     * {@code StringBuffer}), a map or a bean is converted as a property of that class converts it (see
     * {@link #toStructValue(Type, Object)}): its CQL text, the UDT's field map, the UDT read as that bean; a tuple, which has no
     * field names, is rejected for a map or bean target. So is one read into an object array ({@code queryForSingleValue(Map[].class)},
     * an array of beans): the array of the one value so converted. A collection or map holding such driver values read into a text
     * target is its CQL literal, and any other collection or map read into one is the text of its elements' texts (see
     * {@link #textElements(Object)}); a map read into an array of text or of maps ({@code String[]}, {@code Map[]}) is the array of
     * the one element, the map's text or the map converted (see {@link #toElementValue(Type, Object)}). A {@code vector} value (a
     * {@link CqlVector}) read into a text target
     * is the vector's text with each element's text ({@code [1.5, 2.0, 3.25]}; a blob element as its base64 text), and one read into
     * a collection or array class it is not an instance of is the list of its elements, converted to that class.
     * Every other value is converted by {@link #convertValue(Object, Class)}. A null value becomes the default value of
     * {@code targetClass}: the primitive default, an empty value for Optional/Nullable/OptionalInt-like types, and null
     * for wrappers and other reference types.
     * @throws RuntimeException if {@code value} cannot be converted to {@code targetClass}
     */
    private static <T> T decodeValue(final Object value, final Class<T> targetClass) throws RuntimeException {
        if (value != null && targetClass.isInstance(value)) {
            return targetClass.cast(value);
        }

        final Object fromJson = readDeclaredText(targetClass, value);
        if (fromJson != NOT_A_WRAPPER) {
            return targetClass.cast(fromJson);
        }

        if (value != null && !(value instanceof CharSequence)
                && (Collection.class.isAssignableFrom(targetClass) || value instanceof Map && Map.class.isAssignableFrom(targetClass))
                && !ContainerTypes.boundArguments(targetClass).isEmpty()) {
            // A single column can have fixed generic arguments even when requested by class alone.
            return targetClass.cast(toElementValue(N.typeOf(targetClass), value));
        }

        if (value instanceof final LocalTime localTime && isTimeOfDayTarget(targetClass)) {
            return targetClass.cast(fromTimeOfDay(localTime, targetClass));
        } else if (value instanceof final Instant instant
                && (targetClass == LocalDate.class || targetClass == LocalTime.class || targetClass == java.time.OffsetTime.class)) {
            // WHY: N.convert fails for an OffsetTime target (IllegalArgumentException), so a timestamp column could not be read into
            // one although the driver 3 executor reads a timestamp (a Date) into a LocalDate or LocalTime in the JVM default zone.
            // The zone rule of all three targets is stated here: the same zone as the LocalDateTime read (convertValue), so each
            // agrees with LocalDateTime.ofInstant(instant, systemDefault()). (N.convert gives the same LocalDate and LocalTime.)
            final java.time.ZonedDateTime zoned = instant.atZone(java.time.ZoneId.systemDefault());

            return targetClass.cast(targetClass == LocalDate.class ? zoned.toLocalDate()
                    : targetClass == LocalTime.class ? zoned.toLocalTime() : zoned.toOffsetDateTime().toOffsetTime());
        } else if (value instanceof final LocalDate localDate && (targetClass == java.time.LocalDateTime.class || targetClass == java.time.ZonedDateTime.class
                || targetClass == java.time.OffsetDateTime.class)) {
            // WHY: N.convert parses the date-only toString() as a date-time and throws DateTimeParseException, so a date column could
            // not be read into these targets, while a Date, Timestamp or Calendar target receives the start of that day in the JVM
            // default zone (N.convert's LocalDate conversion); the zoned targets get that same instant (as an Instant target does).
            if (targetClass == java.time.LocalDateTime.class) {
                return targetClass.cast(localDate.atStartOfDay());
            }

            final java.time.ZonedDateTime startOfDay = localDate.atStartOfDay(java.time.ZoneId.systemDefault());

            return targetClass.cast(targetClass == java.time.ZonedDateTime.class ? startOfDay : startOfDay.toOffsetDateTime());
        } else if (value instanceof final byte[] bytes && isBlobTextTarget(targetClass)) {
            // WHY: a byte[] read here is a blob a registered codec decoded (the elements of a list<blob> codec to List<byte[]>, a
            // custom type's codec); N.convert rendered it as its array text ("[65, 66]") for a String, Optional<String> or
            // List<String> target, where the same blob decoded as the driver's ByteBuffer reads as its base64 text ("QUI="). Read
            // it by that blob rule. Only reads: a byte[] bound to a text column keeps N.convert's text (convertValue).
            return convertValue(ByteBuffer.wrap(bytes), targetClass);
        } else if ((value instanceof UdtValue || value instanceof TupleValue) && !targetClass.isInstance(value)
                && (isStructTextClass(targetClass) || Map.class.isAssignableFrom(targetClass) || isStructBeanClass(targetClass)
                        || (targetClass.isArray() && !targetClass.getComponentType().isPrimitive()))) {
            // WHY: a UDT or tuple value read into a text target without a declared type (a single-value String.class row, a
            // String[] row) reached N.convert, which reads the driver objects through their getters and fails (ParsingException),
            // and one read into a Map or bean class (queryForSingleValue(Addr.class), a Map[] or Addr[] row) was silently read as
            // the map {type=UDT(...)} or an EMPTY bean. A property of that class holds the CQL text, the UDT's field map or the
            // bean (toStructValue), and so does this target; a tuple is rejected for a map or bean there, as everywhere. So does an
            // object array of them (queryForSingleValue(Map[].class)): the array of the one value so converted.
            return targetClass.cast(toElementValue(N.typeOf(targetClass), value));
        } else if ((value instanceof Collection || value instanceof Map || value instanceof CqlVector) && isStructTextClass(targetClass)) {
            // WHY: a list, set or map holding UDT or tuple values read into a text target without a declared type reached
            // N.convert and failed the same way; a property of that type holds the CQL literal (toElementValue), and so does this
            // target. Every collection, map or vector takes that route, for its other text rules (see textElements).
            return targetClass.cast(toElementValue(N.typeOf(targetClass), value));
        } else if (value instanceof Map && targetClass.isArray() && isMapAsOneElementOf(N.typeOf(targetClass), value)) {
            // A map read into String[] or Map[] (a single-value row class): the map as the one element, as for a property of that type.
            return targetClass.cast(toElementValue(N.typeOf(targetClass), value));
        } else if (value instanceof final CqlVector<?> vector && !targetClass.isInstance(value)
                && (Collection.class.isAssignableFrom(targetClass) || targetClass.isArray())) {
            // WHY: N.convert does not iterate a vector (an Iterable, not a Collection) for a collection class: a vector column read
            // into a List.class target was a list of ONE element, the vector. It is read as the list of its elements, converted to a
            // declared element type by the rules of a collection element (a Float[] or LocalDateTime[] target), or via
            // asDeclaredContainer for raw Collection/SequencedCollection/SequencedSet targets.
            final Type<?> type = N.typeOf(targetClass);

            if (isArrayContainerOf(type, value)) {
                return targetClass.cast(toElementValue(type, value));
            }

            final List<Object> elements = arrayElements(vector);
            return Collection.class.isAssignableFrom(targetClass) ? targetClass.cast(asDeclaredContainer(type, elements)) : convertValue(elements, targetClass);
        }

        // Keep null on the conversion path: it supplies the target's default (primitive default, empty Optional-like, or null).
        return convertValue(value, targetClass);
    }

    // The date/time types a time column or UDT field is read into. A LocalTime, Date, or Calendar bound to time reads back
    // its time of day; the java.time date-time types, which this executor does not bind to time, receive it on 1970-01-01.
    private static boolean isTimeOfDayTarget(final Class<?> targetClass) {
        return targetClass == LocalTime.class || Date.class.isAssignableFrom(targetClass) || Calendar.class.isAssignableFrom(targetClass)
                || targetClass == Instant.class || targetClass == java.time.LocalDateTime.class || targetClass == java.time.OffsetDateTime.class
                || targetClass == java.time.ZonedDateTime.class || targetClass == java.time.OffsetTime.class;
    }

    /**
     * Converts a CQL time of day to a date/time target: the time itself for {@code LocalTime}, and otherwise that time of day on
     * 1970-01-01 in the current JVM default zone, the date a {@code java.sql.Time} carries. A {@code Date} or {@code Calendar}
     * bound to a time column or field therefore reads back with the same local time of day while the JVM default zone is
     * unchanged (a Date is bound in the zone captured when Abacus initialized); the date part is not stored. A
     * {@code java.sql.Time} keeps milliseconds and a {@code Timestamp} nanoseconds.
     */
    private static Object fromTimeOfDay(final LocalTime localTime, final Class<?> targetClass) {
        if (targetClass == LocalTime.class) {
            return localTime;
        } else if (targetClass == java.sql.Time.class) {
            // N.convert parses the LocalTime's text and rejects both a fractional second ("01:02:03.456", usual for a CQL time,
            // which has nanosecond precision) and a whole minute ("01:02", e.g. midnight "00:00"). Same local time of day on
            // 1970-01-01 as the standard conversion gives for whole seconds, plus the milliseconds.
            final java.sql.Time time = java.sql.Time.valueOf(localTime);
            time.setTime(time.getTime() + localTime.getNano() / 1_000_000);

            return time;
        }

        final java.time.LocalDateTime dateTime = LocalDate.EPOCH.atTime(localTime);

        if (targetClass == java.time.LocalDateTime.class) {
            return dateTime;
        } else if (targetClass == java.time.OffsetTime.class) {
            return localTime.atOffset(java.time.ZoneId.systemDefault().getRules().getOffset(dateTime));
        }

        final java.time.ZonedDateTime zonedDateTime = dateTime.atZone(java.time.ZoneId.systemDefault());

        if (targetClass == java.time.ZonedDateTime.class) {
            return zonedDateTime;
        } else if (targetClass == java.time.OffsetDateTime.class) {
            return zonedDateTime.toOffsetDateTime();
        } else if (targetClass == Instant.class) {
            return zonedDateTime.toInstant();
        }

        // Date (including java.sql.Timestamp) and Calendar: N.convert reads a LocalDateTime in the current default zone.
        return N.convert(dateTime, targetClass);
    }

    /**
     * Converts a driver-decoded value for {@link PropInfo#setPropValue(Object, Object)} where that method's own conversion
     * fails: it turns a BLOB {@link ByteBuffer} into {@code null} for a {@code byte[]} property, rejects a {@link LocalTime}
     * for a {@code java.sql.Time} or other date/time property (see {@link #fromTimeOfDay(LocalTime, Class)}), rejects a
     * {@code timestamp} {@link Instant} for a {@link java.time.OffsetTime} property and would express it at offset UTC for a
     * {@link java.time.ZonedDateTime}/{@link java.time.OffsetDateTime} property (a {@link java.time.LocalDateTime},
     * {@link LocalDate} or {@link LocalTime} property is routed here as well, so that one zone rule covers every
     * {@code java.time} target), rejects a {@code date} {@link LocalDate} for an
     * {@code Instant}, {@code LocalDateTime}, {@code ZonedDateTime} or {@code OffsetDateTime} property (see
     * {@link #decodeValue(Object, Class)} and {@link #convertValue(Object, Class)}: the JVM default zone is used), renders an
     * {@code inet} {@link InetAddress} as {@code "/address"} for a {@code String} or other text property (see
     * {@link CassandraValues#isTextTarget(Class, Object)}), decodes base64 text for a {@code ByteBuffer} property into a buffer with no remaining
     * bytes (here it is positioned at 0), turns a BLOB {@code ByteBuffer} into
     * {@code ""} for a {@code String} property (here it becomes the base64 text of the buffer's remaining bytes), and into
     * {@code null}, a primitive default or an empty value for a property of a type without a blob form, such as a number, date/time,
     * {@code UUID} or {@code Map} (here it is rejected, see {@link #convertValue(Object, Class)}), and turns a {@code byte[]} (a
     * blob a registered codec decoded: a codec for a custom type, or a collection codec whose elements are {@code byte[]}; the
     * driver always decodes a {@code blob} column or field itself, as a {@code ByteBuffer}) into a buffer with no remaining bytes for
     * a {@code ByteBuffer} property (here it is a buffer of those bytes at position 0) and into its array text ({@code "[65, 66]"})
     * for a {@code String} or other text property (here it is the base64 text of the bytes, as for a {@code ByteBuffer}). Any other
     * value, and a {@code ByteBuffer} for a collection property (see {@link #toPropValue(PropInfo, Object, boolean)}), is returned unchanged.
     * @throws RuntimeException if {@code value} cannot be converted to {@code propClass}
     */
    private static Object toPropValue(final Class<?> propClass, final Object value) throws RuntimeException {
        // WHY: PropInfo.setPropValue converts through N.convert, which fails for Instant -> OffsetTime and throws
        // DateTimeParseException for LocalDate -> Instant or a java.time date-time, yields offset UTC for Instant ->
        // ZonedDateTime/OffsetDateTime, renders InetAddress.toString() for a String, and encodes only the bytes before a ByteBuffer's
        // position ("" for a blob) for a String; route those pairs through decodeValue like the other driver values it cannot map
        // (and Instant -> LocalDateTime, LocalDate or LocalTime with them, whose default-zone rule decodeValue states).
        // A ByteBuffer for any other non-collection property was converted from that same empty text (a Long or UUID property
        // silently became null, an int 0); decodeValue rejects such a target instead.
        // WHY: a byte[] (a blob a registered codec decoded: a custom type's codec, or the elements of a collection
        // codec such as one for list<blob> <-> List<byte[]>; ExtraTypeCodecs.BLOB_TO_ARRAY never applies to a blob column or field,
        // whose driver codec the registry returns first) for a ByteBuffer property: N.convert's buffer was positioned at its limit
        // (no remaining bytes), where extractData's decodeValue wraps the bytes (position 0, remaining = length). WHY: and
        // for a text property, which N.convert gave the array text "[65, 66]": decodeValue reads it by the blob text rule (base64).
        // WHY: an InetAddress for every text property (see isTextTarget), not only a String one: a CharSequence, Comparable,
        // StringBuilder or StringBuffer property still received N.convert's "/127.0.0.1"; and text for a ByteBuffer property (the
        // base64 text a ByteBuffer bound to a text column is stored as), which N.convert decoded into a buffer positioned at its
        // limit, with nothing remaining (convertValue decodes it positioned at 0).
        return (value instanceof ByteBuffer && !propClass.isInstance(value) && !Collection.class.isAssignableFrom(propClass))
                || (value instanceof byte[] && (propClass == ByteBuffer.class || isBlobTextTarget(propClass)))
                || (propClass == Number.class && value instanceof CharSequence)
                || (value instanceof CharSequence && propClass == ByteBuffer.class && isBlobTextClass(value.getClass()))
                || (value instanceof LocalTime && propClass != LocalTime.class && isTimeOfDayTarget(propClass))
                || (value instanceof Instant && (propClass == java.time.LocalDateTime.class || propClass == java.time.ZonedDateTime.class
                        || propClass == java.time.OffsetDateTime.class || propClass == LocalDate.class || propClass == LocalTime.class
                        || propClass == java.time.OffsetTime.class))
                || (value instanceof LocalDate && (propClass == Instant.class || propClass == java.time.LocalDateTime.class
                        || propClass == java.time.ZonedDateTime.class || propClass == java.time.OffsetDateTime.class))
                || (value instanceof InetAddress && isTextTarget(propClass, value)) ? decodeValue(value, propClass) : value;
    }

    /**
     * Converts a driver-decoded value for {@code propInfo}, as {@link PropInfo#setPropValue(Object, Object)} then stores it. A UDT
     * or tuple value that is not already of the property's class is converted by {@link #toElementValue(Type, Object)} (see
     * {@link #toStructValue(Type, Object)}). A collection or map for a property declared as a parameterized collection or map, or as an object array, has its elements
     * (keys and values) converted to the declared element types (see {@link #toContainerValue(Type, Object, boolean)}); every non-null value
     * that is not already an instance of an {@code Optional}, {@code Nullable} or {@code Holder} property's class (a temporal,
     * inet, blob or container driver value, not only a {@code ByteBuffer}) becomes that wrapper of the value converted to the
     * declared element type, and a {@code ByteBuffer} (a blob), or any other single value except text, a UDT or a tuple value, for a
     * parameterized collection or an object-array property a container of that single element converted to the element type,
     * except an array other than {@code byte[]}: that is converted element by element as a driver collection is (an {@code int[]}
     * into a {@code List<Integer>} is {@code [1, 2]}) unless the property's element type is that array's type (an {@code int[]} into
     * a {@code List<int[]>} is its one element), while a {@code byte[]} is always the one element (all by
     * {@link #toElementValue(Type, Object)}). A {@code vector} ({@link CqlVector}) is converted element by element as such an
     * array is, is its text for a text property, and is the list of its elements for a primitive-array property (converted by
     * {@code PropInfo.setPropValue} as a {@code list} column's list is); a map for a collection or array of text or of maps is its
     * one element (see {@link #isMapAsOneElementOf(Type, Object)}); any other value is converted as
     * {@link #toPropValue(Class, Object)} converts it.
     * @throws RuntimeException if {@code value}, or one of its elements, cannot be converted to the property's (element) type
     */
    private static Object toPropValue(final PropInfo propInfo, final Object value, final boolean key) throws RuntimeException {
        if (key && Number.class.equals(propInfo.clazz) && value instanceof final CharSequence text) {
            return NumberText.parseStoredKey(text.toString());
        }

        if ((value instanceof UdtValue || value instanceof TupleValue) && !propInfo.clazz.isInstance(value)) {
            // WHY: a UDT or tuple value gets the struct rules (toStructValue), for a column and a nested UDT field, on this path
            // and the Dataset path alike: PropInfo.setPropValue's N.convert read the value's getters, so a Map property held
            // {type=...} and a bean property an empty bean, and a List<Addr>, List<String> or Map<String, Object>[] property failed
            // with ParsingException.
            return toElementValue(propInfo.type, value, key);
        }

        if ((value != null && isObjectWrapperClass(propInfo.clazz) && !propInfo.clazz.isInstance(value))
                || (value instanceof ByteBuffer && isCollectionTarget(propInfo.type))) {
            // Route non-null values for Optional/Nullable/Holder properties (and blobs for collection properties) through
            // toElementValue so temporal/inet/blob/container driver values convert to the wrapper's declared element type instead of
            // failing inside PropInfo.setPropValue's raw N.convert (e.g. Instant -> Optional<LocalDateTime> or InetAddress -> Optional<String>).
            return toElementValue(propInfo.type, value, key);
        }

        if (isSingleElementOf(propInfo.type, value) || isArrayContainerOf(propInfo.type, value)) {
            // WHY: PropInfo.setPropValue's N.convert failed (ParsingException) for a timestamp's Instant into a
            // LocalDateTime[] or List<LocalDateTime> and (DateTimeParseException) for a date into a LocalDateTime[]; the one element
            // now gets the conversion a scalar property of the element type gets, as the Dataset path does (toElementValue). An
            // array (not byte[]) is converted as the collection of its elements (see isArrayContainerOf).
            return toElementValue(propInfo.type, value, key);
        }

        if (value instanceof Collection || value instanceof Map || value instanceof CqlVector) {
            if (isStructTextClass(propInfo.clazz) || isMapAsOneElementOf(propInfo.type, value)) {
                // A collection, map or vector for a text property: its text by the rules of toElementValue (the CQL literal of one
                // that holds UDT or tuple values, else the text of its elements' texts: see textElements); a map for a collection or
                // array of text or of maps: that container of the one element, the map converted (see isMapAsOneElementOf).
                return toElementValue(propInfo.type, value, key);
            } else if (value instanceof CqlVector) {
                if (Collection.class.isAssignableFrom(propInfo.clazz) && !propInfo.clazz.isInstance(value)) {
                    // Unpack a CqlVector into raw Collection / SequencedCollection / SequencedSet / List / Set
                    // properties instead of letting PropInfo.setPropValue wrap the vector as a single element.
                    return asDeclaredContainer(propInfo.type, arrayElements(value));
                }

                // WHY: for a primitive array (an int[] for a vector<float>), the list of the elements, as a list<float> column
                // reaches PropInfo.setPropValue's N.convert (which truncates 1.5 to 1); N.convert failed for the vector itself
                // (NumberFormatException, "1.5" as an int). Any other property it is no container of (Object, CqlVector, Iterable)
                // keeps the vector, for PropInfo.setPropValue.
                return propInfo.clazz.isArray() ? arrayElements(value) : value;
            }

            // WHY: PropInfo.setPropValue stores a driver collection or map as is when the property's raw class accepts it (a List
            // property, an ArrayList), so a List<byte[]> or List<String> property of a list<blob> column held ByteBuffers, a
            // List<LocalDateTime> of a list<timestamp> held Instants and a Set<String> of a set<inet> held InetAddresses: heap
            // pollution that failed with ClassCastException where the elements were used. The elements now get the conversions a
            // top-level value of the element type gets. A container whose elements all fit is stored as before (no copy).
            final Object converted = toContainerValue(propInfo.type, value, key);

            return converted == value && !(isCollectionTarget(propInfo.type) || propInfo.type.isMap()) ? value : asDeclaredContainer(propInfo.type, converted);
        }

        final Object fromText = readDeclaredText(propInfo.type, value, key);
        if (fromText != NOT_A_WRAPPER) {
            return fromText;
        }

        return toPropValue(propInfo.clazz, value);
    }

    // value, a driver-decoded collection or map about to be converted to text, with each element, key and value in it (at any
    // collection depth) that N.convert does not write as its text replaced by its text, as an element of a List<String> (a value
    // of a Map<String, String>) target of the same column holds it (toElementValue): a blob (a ByteBuffer, or a byte[] a
    // registered codec decoded) its base64 text, an inet its address text, a timestamp its ISO-8601 text, a date, time, duration
    // or uuid its text, a vector its own text with each element's text in it ("[QUI=, Qw==]"), a UDT or tuple value (in a vector)
    // its CQL text. Text, numbers and booleans are kept (N.convert writes them as their text: a list<int> reads as
    // "[1, 2]"), and so is a bean a registered codec decoded (written as its JSON object, as before); an array other than a
    // byte[] (a collection a registered codec decoded) is walked as a collection. A copy (an ArrayList, also for an array, a
    // LinkedHashSet for a Set, a LinkedHashMap, in the driver's order), or value itself when nothing in it changes. Same rule as
    // the driver 3 executor.
    // WHY: the text conversion of a list<blob> read into a String target or property rendered each buffer by N.convert, which
    // encodes only the bytes before the buffer's position: ["", ""] for the blobs the driver decodes; that of a list of inet or
    // duration values failed the row (ParsingException), and that of a list<timestamp> held epoch milliseconds
    // ([1577934245678]), where a List<String> target holds each element's text.
    private static Object textElements(final Object value) {
        if (value == null || value instanceof CharSequence || value instanceof Number || value instanceof Boolean) {
            return value;
        } else if (value instanceof final ByteBuffer byteBuffer) {
            return blobText(byteBuffer);
        } else if (value instanceof final byte[] bytes) {
            return Strings.base64Encode(bytes);
        } else if (value instanceof final Collection<?> collection) {
            return convertElements(collection, value instanceof Set, CassandraExecutor::textElements);
        } else if (value instanceof final Map<?, ?> map) {
            return convertEntries(map, CassandraExecutor::textElements, CassandraExecutor::textElements);
        } else if (value instanceof final CqlVector<?> vector) {
            // WHY: a vector (a Cassandra 5 vector<...> column or element) is written as its own text ("[1.5, 2.0, 3.25]"), which
            // wrote a blob element as the buffer's toString(); its elements take these rules and the result is the vector's text
            // with each element's text in it, also as an element of a collection or map (N.convert cannot write a CqlVector nested
            // in one: ParsingException).
            final List<Object> converted = new ArrayList<>(vector.size());
            boolean changed = false;

            for (final Object element : vector) {
                final Object textElement = textElements(element);
                changed |= textElement != element;
                converted.add(textElement);
            }

            return N.convert(changed ? CqlVector.newInstance(converted) : value, String.class);
        } else if (value instanceof UdtValue || value instanceof TupleValue) {
            // A UDT or tuple value (an element of a vector, whose text a collection's CQL literal does not cover): its CQL text.
            return toStructValue(STRING_TYPE, value);
        } else if (value.getClass().isArray()) {
            // WHY: an array other than a blob's byte[] is the collection a registered codec decoded (ExtraTypeCodecs
            // INT_LIST_TO_ARRAY or listToArrayOf: an int[], double[] or String[]); as an element's text it was the text of the
            // array, quoted ("[\"[1, 2]\"]" where the same column without that codec reads as [[1, 2]]). Its elements take these
            // rules, and it is written as N.convert writes an array (as a list): the text does not depend on the codec.
            final int length = java.lang.reflect.Array.getLength(value);
            final List<Object> converted = new ArrayList<>(length);
            boolean changed = false;

            for (int i = 0; i < length; i++) {
                final Object element = java.lang.reflect.Array.get(value, i);
                final Object textElement = textElements(element);
                changed |= textElement != element;
                converted.add(textElement);
            }

            return changed ? converted : value;
        } else if (isStructBeanClass(value.getClass())) {
            return value;
        }

        return toElementValue(STRING_TYPE, value);
    }

    private static final Type<String> STRING_TYPE = N.typeOf(String.class);

    /**
     * Converts the elements of a driver-decoded collection (for a collection or object-array {@code type}) or the keys and values of
     * a map (for a map {@code type}) to the element types {@code type} declares, by {@link #toElementValue(Type, Object)}. Returns
     * {@code value} itself when every element already fits (or {@code type} declares no element types); otherwise a new
     * {@link ArrayList} (a {@link LinkedHashSet} for a set type, or a {@code Set} value of a type that a {@code LinkedHashSet}
     * satisfies) or {@code LinkedHashMap} of the converted elements, in the driver's iteration order, which the caller converts to
     * the declared container class if it is not one already.
     * @throws RuntimeException if an element cannot be converted to its declared type
     */
    private static Object toContainerValue(final Type<?> type, final Object value, final boolean key) throws RuntimeException {
        if (value instanceof final Collection<?> collection && (isCollectionTarget(type) || type.isObjectArray())) {
            final Type<?> elementType = containerElementType(type);

            if (elementType == null) {
                return value;
            }

            final boolean asSet = type.isSet() || collection instanceof Set && type.javaType().isAssignableFrom(LinkedHashSet.class);
            return convertElements(collection, asSet, element -> toElementValue(elementType, element, key || asSet));
        } else if (value instanceof final Map<?, ?> map && type.isMap()) {
            final List<Type<?>> parameterTypes = ContainerTypes.arguments(type);

            if (parameterTypes.size() != 2) {
                return value;
            }

            final Type<?> keyType = parameterTypes.get(0);
            final Type<?> valueType = parameterTypes.get(1);
            final boolean inverseKey = key || RowContainers.isBiMap(type.javaType());
            return convertEntries(map, mapKey -> toElementValue(keyType, mapKey, true), entryValue -> toElementValue(valueType, entryValue, inverseKey));
        }

        return value;
    }

    /**
     * Converts one element (or map key or value) of a driver-decoded collection or map to {@code type}, as a top-level column value
     * of that type is converted ({@link #decodeValue(Object, Class)}): for example a {@code blob} to {@code byte[]} or base64 text, a
     * {@code timestamp} to a {@code LocalDateTime} in the JVM default zone, an {@code inet} to its address text. A nested
     * collection or map, and an array other than {@code byte[]} for a parameterized collection or an object-array {@code type}
     * (unless {@code type}'s element type is that array's type, which makes the array the one element; a {@code byte[]} is always
     * the one element), is converted element by element ({@link #toContainerValue(Type, Object, boolean)}) and then to {@code type}'s
     * container class (for example a {@code String[]}) if it is not one already; a value for an {@code Optional}, {@code Nullable} or
     * {@code Holder} type becomes that wrapper of the value converted to the declared element type (see
     * {@link #toWrapperValue(Class, Type, Object, boolean)}); a single value other than text for a parameterized collection or an
     * object-array {@code type} becomes that container of the value converted to the element type, as above (a {@code timestamp}
     * for a {@code LocalDateTime[]} is its date-time in the JVM default zone); text, and a single value for a map or other
     * parameterized {@code type}, is converted by {@code N.convert} to that type, type arguments included, except a blob, which for
     * a collection type becomes that
     * collection of the blob converted to the element type and is otherwise converted by {@link #decodeValue(Object, Class)}. Returns
     * {@code value} itself when it already is a {@code type} (a nested container: when its elements also fit), and keeps a
     * {@code null}; a UDT or tuple value of another type is converted by {@link #toStructValue(Type, Object)}, and a collection or
     * map holding driver UDT or tuple values (at any depth) for a text {@code type} ({@code String}, {@code CharSequence},
     * {@code StringBuilder}, {@code StringBuffer}) is its CQL literal (see {@link #cqlLiteral(Object)}). A map for a collection or
     * array of text ({@code List<String>}, {@code String[]}, also inside an {@code Optional}-like wrapper) is that container of the
     * one element, the map's text as a text target holds it, and for a collection or array of maps that container of the one
     * element, the map converted to the element type (see {@link #isMapAsOneElementOf(Type, Object)}). A {@code vector}
     * value ({@link CqlVector}) is converted as an array is, and for a text {@code type} is the vector's text with each element's
     * text (see {@link #textElements(Object)}). Text converted to a
     * collection or array {@code type} holding {@code ByteBuffer}s has those buffers, decoded from base64, positioned at 0.
     * @throws RuntimeException if {@code value} cannot be converted to {@code type}
     */
    private static Object toElementValue(final Type<?> type, final Object value) throws RuntimeException {
        return toElementValue(type, value, false);
    }

    // Keep the key context through wrappers and nested containers. Otherwise, two text keys
    // such as [1.00] and [1.000] become equal before the destination map or set sees them.
    private static Object toElementValue(final Type<?> type, final Object value, final boolean key) throws RuntimeException {
        if (value == null) {
            return null;
        }

        final Class<?> cls = type.javaType();

        if (isObjectWrapperClass(cls)) {
            return cls.isInstance(value) ? value : toWrapperValue(cls, type.elementType(), value, key);
        } else if (key && cls == Number.class && value instanceof final CharSequence text) {
            return NumberText.parseStoredKey(text.toString());
        }

        if (isMapAsOneElementOf(type, value)) {
            // WHY: a map (a map column, UDT field or element) read into a collection or array of text (List<String>, String[],
            // Optional<List<String>>, a Map<String, List<String>> field map's value) reached N.convert, which holds the map as the
            // one element in its JSON text without the text rules of a String target: a blob value as "" (the bytes before the
            // buffer's position), a timestamp as epoch milliseconds, an inet or a UDT value failing the row (ParsingException).
            // The one element is the map's text as a text target of the same column holds it ({"k": "QUI="}, {'k':{a:1}}).
            // WHY: and a map read into a collection or array of maps (List<Map<String, String>>) held the one element N.convert
            // made of it, without the rules of a map property ({k=""} for a blob value); it is the map as such a property holds it.
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(singleElementType(type), value, key || type.isSet()));

            return asDeclaredContainer(type, single);
        }

        if (value instanceof Collection || value instanceof Map) {
            if (isStructTextClass(cls) && holdsDriverStruct(value)) {
                // WHY: a list, set or map of driver UDT or tuple values for a text type (a String, CharSequence or StringBuilder
                // property, the content of an Optional<String>, an element of a List<String>, extractData's column) reached
                // N.convert, which reads the driver objects through their getters and fails (ParsingException). It is its CQL
                // literal ("[{street:'x',zip:9}]", "{'k':(1,'a')}"), as a bare UDT or tuple is its CQL text and as a UDT field map
                // of text values holds such a field. A collection whose UDTs a registered codec decoded (beans, maps) holds no
                // driver value and keeps the ordinary text conversion.
                final String literal = cqlLiteral(value);

                return cls.isInstance(literal) ? literal : N.convert(literal, type);
            }

            // A collection for a text type: the text of the collection of each element's text (see textElements), a blob's base64
            // text, an inet's address text, a timestamp's ISO-8601 text, ...
            final Object textForm = isStructTextClass(cls) ? textElements(value) : value;
            final Object converted = toContainerValue(type, textForm, key);

            return asDeclaredContainer(type, converted);
        }

        if (acceptsWithoutElementConversion(type, value)) {
            return value;
        }

        if (isArrayContainerOf(type, value)) {
            if (cls == Iterable.class && value instanceof final CqlVector<?> vector) {
                final Type<?> elementType = containerElementType(type);
                return CassandraContainers.convertOrderedElements(vector, vector.size(), element -> toElementValue(elementType, element, key));
            }

            // An array (or a vector) is converted as the driver collection of its elements (see isArrayContainerOf).
            final Object converted = toContainerValue(type, arrayElements(value), key);

            return asDeclaredContainer(type, converted);
        }

        if (value instanceof CqlVector && cls.isArray() && cls.getComponentType().isPrimitive()) {
            // WHY: a vector for a primitive array (an int[] for a vector<float>) is the list of its elements converted, as a list
            // column's list is (N.convert truncates 1.5 to 1); N.convert of the vector itself failed (NumberFormatException).
            return decodeValue(value, cls);
        }

        if (value instanceof CqlVector && isStructTextClass(cls)) {
            // WHY: a vector for a text type is the vector's own text ("[1.5, 2.0, 3.25]", as N.convert writes it), but N.convert
            // wrote each blob element of a vector<blob> as the buffer's toString(); each element is now its text, as an element of a
            // List<String> target of the same column holds it (see textElements, which gives the vector's text).
            final Object text = textElements(value);

            return cls.isInstance(text) ? text : N.convert(text, type);
        }

        if (value instanceof UdtValue || value instanceof TupleValue) {
            return toStructValue(type, value, key);
        }

        if (value instanceof final ByteBuffer byteBuffer && isCollectionTarget(type)) {
            // WHY: N.convert converted a blob (ByteBuffer) for a parameterized collection type from the buffer's empty text, so a
            // List<byte[]>, List<String> or Set<String> property read from a blob column (top-level, dotted or a UDT field) became
            // null, and such an element of a list<blob> became [null]. As N.convert holds any other single value for a collection
            // type, the result is that collection of the one blob, converted to the element type by the top-level blob rules
            // (List<byte[]>: its bytes, List<String>: its base64 text, List<ByteBuffer>: the buffer, List<Long>: rejected).
            final Type<?> elementType = singleElementType(type);
            final List<Object> single = new ArrayList<>(1);
            single.add(elementType == null ? byteBuffer : toElementValue(elementType, byteBuffer, key || type.isSet()));

            return asDeclaredContainer(type, single);
        }

        if (isSingleElementOf(type, value)) {
            // WHY: N.convert converted a single value for a collection or object-array type without the driver-value rules: a
            // timestamp's Instant into a LocalDateTime[] or List<LocalDateTime> failed with ParsingException and a date's LocalDate
            // into a LocalDateTime[] with DateTimeParseException. As N.convert holds any other single value for such a type, the
            // result is that container of the one value, converted to the element type as a scalar property of that type is
            // (decodeValue: an Instant in the JVM default zone, a LocalDate as the start of that day, an inet as its address text).
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(singleElementType(type), value, key || type.isSet()));

            return asDeclaredContainer(type, single);
        }

        final Object fromText = readDeclaredText(type, value, key);
        if (fromText != NOT_A_WRAPPER) {
            return fromText;
        }

        // Keep the declared element type for nested collections. Blobs and inet values follow
        // the driver's conversion rules even when the declared target is parameterized.
        return !type.parameterTypes().isEmpty() && !(value instanceof ByteBuffer) && !(value instanceof InetAddress && isTextTarget(cls, value))
                ? N.convert(value, type)
                : decodeValue(value, cls);
    }

    /**
     * Converts a UDT or tuple value (one the driver decodes, not of {@code type}'s class) to {@code type}, for a column, a UDT field
     * and a collection element alike, on the {@code extractData} and {@code toEntity} paths:
     * <ul>
     * <li>a parameterized collection or an object array ({@code List<Addr>}, {@code Object[]}, {@code Map<String, Object>[]}) is
     *     that container of the value converted to its element type by these rules;</li>
     * <li>a map is a UDT's field map, keyed by (internal) field name in field order, with each field value converted to the map's
     *     value type as a collection element is; for an {@code Object} (or undeclared) value type a UDT anywhere in a field (a
     *     nested UDT at any depth, or an element, key or value of a list, set or map field; not one inside a tuple field, which is
     *     kept as the {@code TupleValue}) is its own field map (a
     *     {@code LinkedHashMap}), such a collection field being copied; for a {@code CharSequence} value type ({@code String},
     *     {@code StringBuilder}, ...), or an {@code Optional}-like wrapper of one ({@code Optional<String>},
     *     {@code Holder<String>}), a collection or map field holding a driver UDT or tuple value is its CQL literal
     *     ({@code [{a:9}]}, {@code [(1,'x')]}), formatted with the UDT value's own codec registry;</li>
     * <li>a bean is a UDT read as a {@link UDTCodec} for that class reads it (fields matched to properties by name or
     *     {@code @Column} name, each converted as a column is); a value type that merely has getters and setters (a
     *     {@code GregorianCalendar}, a {@code ByteBuffer}) is no bean here (see {@link #isStructBeanClass(Class)});</li>
     * <li>a {@code String} or {@code CharSequence} is the value's CQL text ({@code getFormattedContents()}, such as
     *     {@code {a:1,b:'x'}} or {@code (1,'x')}), and another {@code CharSequence} type ({@code StringBuilder},
     *     {@code StringBuffer}) that text converted to it;</li>
     * <li>any other type is converted by {@code N.convert}, as {@code PropInfo.setPropValue} converts it.</li>
     * </ul>
     * A tuple has no field names, so a map or bean target rejects it, as the driver 3 executor does; it reads as a
     * {@code TupleValue} (or {@code Object}) or as its CQL text.
     * @throws ParsingException if {@code value} is a tuple and {@code type} is a map or bean type
     * @throws RuntimeException if a field value cannot be converted to its declared type
     */
    private static Object toStructValue(final Type<?> type, final Object value) throws RuntimeException {
        return toStructValue(type, value, false);
    }

    // A frozen UDT can itself be a map key or a set member. Every field then contributes
    // to its identity, including values nested inside a bean, a map or a singleton container.
    private static Object toStructValue(final Type<?> type, final Object value, final boolean key) throws RuntimeException {
        // WHY: N.convert reads a driver-4 UdtValue or TupleValue through its getters, so a Map property held {type=...} (on both
        // paths), a bean property an empty bean, a String property "DefaultUdtValue@..." and a List<Addr>, List<String> or
        // Map<String, Object>[] property failed with ParsingException in toEntity, while extractData kept the bare value in those
        // and in an Object[] property. Both paths now convert it here, from the field values.
        final Class<?> cls = type.javaType();

        if (hasElementType(type)) {
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(singleElementType(type), value, key || type.isSet()));

            return asDeclaredContainer(type, single);
        }

        if (value instanceof final UdtValue udtValue) {
            if (Map.class.isAssignableFrom(cls)) {
                final List<Type<?>> parameterTypes = ContainerTypes.arguments(type);
                final Type<?> keyType = parameterTypes.size() == 2 ? parameterTypes.get(0) : null;
                final Type<?> valueType = parameterTypes.size() == 2 ? parameterTypes.get(1) : null;
                final List<CqlIdentifier> fieldNames = udtValue.getType().getFieldNames();
                final Map<Object, Object> map = N.newLinkedHashMap(fieldNames.size());

                // WHY: for an untyped (Object) map value a nested UDT, also one inside a collection field, is its own field
                // map (untypedStructValue), as a Map<String, Object> bean property of that UDT is; left a raw UdtValue it differed from
                // the bean path and from the driver 3 executor.
                final boolean untypedValues = valueType == null || valueType.javaType() == Object.class;
                final boolean inverseKey = key || RowContainers.isBiMap(cls);
                // WHY: for a text map value a collection field holding UDTs reached the String conversion with its raw
                // UdtValue elements and failed (ParsingException); it is its CQL literal ("[{a:9},{a:8}]"), as a nested UDT field is
                // ("{a:9}"). Same rule as the driver 3 executor. WHY: tuple elements (list<frozen<tuple<int, text>>>) failed
                // the same way and are formatted too ("[(1,'x')]"); the literal is formatted with the codec the value's own registry
                // has for it (CodecRegistry.DEFAULT has no codec registered by the application, so it cast the elements a
                // registered UDTCodec<Addr> decoded to UdtValue: ClassCastException), and only when the value holds a driver
                // UdtValue or TupleValue. Elements a registered codec decoded (Addr beans) take the ordinary text conversion.
                // WHY: any CharSequence value type (a StringBuilder too, as the driver 3 executor's), not only String and
                // CharSequence: a Map<String, StringBuilder> failed (ParsingException) for such a field.
                // WHY: and a wrapper of text (Optional<String>, Nullable<String>, Holder<String>, at any wrapping depth), whose
                // content is converted as a text value is: a Map<String, Optional<String>> failed the same way for such a field.
                final boolean textValues = !untypedValues && CharSequence.class.isAssignableFrom(unwrappedType(valueType).javaType());
                final List<DataType> fieldTypes = udtValue.getType().getFieldTypes();

                // Positional, as the UDTCodec map branch reads a UDT (see there).
                for (int i = 0, size = fieldNames.size(); i < size; i++) {
                    final String fieldName = fieldNames.get(i).asInternal();
                    final Object rawFieldValue = udtValue.getObject(i);
                    final Object fieldValue = untypedValues ? untypedStructValue(rawFieldValue, fieldTypes.get(i))
                            : textValues && (rawFieldValue instanceof Collection || rawFieldValue instanceof Map) && holdsDriverStruct(rawFieldValue)
                                    ? cqlLiteral(udtValue, fieldTypes.get(i), rawFieldValue)
                                    : rawFieldValue;
                    map.put(keyType == null ? fieldName : toElementValue(keyType, fieldName, true),
                            valueType == null ? fieldValue : toElementValue(valueType, fieldValue, inverseKey));
                }

                checkMapSize(map, fieldNames.size());
                return asDeclaredContainer(type, map);
            } else if (isStructBeanClass(cls)) {
                // The bounded declaration: the declared one types the B of a Box<List<Long>, ?> (Box<A, B extends A>) Object.
                return readUdtBean(udtValue, udtValue.getType(), ContainerTypes.boundedBeanType(type), key);
            }
        } else if (Map.class.isAssignableFrom(cls) || isStructBeanClass(cls)) {
            throw new ParsingException(
                    "Cannot convert the tuple value " + ((TupleValue) value).getFormattedContents() + " to " + ClassUtil.getCanonicalClassName(cls)
                            + ": a tuple has no field names (read it as a TupleValue or Object, or as its CQL text into a String)");
        }

        if (cls == String.class || cls == CharSequence.class) {
            return value instanceof final UdtValue udtValue ? udtValue.getFormattedContents() : ((TupleValue) value).getFormattedContents();
        } else if (CharSequence.class.isAssignableFrom(cls)) {
            // WHY: a StringBuilder or StringBuffer target read the value through its getters (ParsingException), where the
            // driver 3 executor gives the CQL text; it is that text, converted to the target as text is.
            return N.convert(value instanceof final UdtValue udtValue ? udtValue.getFormattedContents() : ((TupleValue) value).getFormattedContents(), type);
        }

        return N.convert(value, type);
    }

    // An untyped (Object) value of a UDT field map with no raw UdtValue anywhere in it: a UDT is its field map (whose own untyped
    // fields are converted alike, so a UDT nested at any depth is one), and a collection or map whose CQL type holds a UDT (a
    // list<frozen<udt>>, set<...>, map<text, frozen<udt>>, nested collections) is a copy with its UDT elements, keys and values so
    // converted (an ArrayList, a LinkedHashSet for a set, a LinkedHashMap, in the driver's order). Any other value, including a
    // collection whose CQL type holds no UDT (not walked) and a tuple, is returned unchanged. Same rule as the driver 3 executor.
    private static Object untypedStructValue(final Object value, final DataType cqlType) {
        if (value instanceof UdtValue) {
            return toStructValue(STRUCT_FIELD_MAP_TYPE, value);
        } else if (!(value instanceof Collection || value instanceof Map) || cqlType == null || !containsUdt(cqlType)) {
            return value;
        } else if (value instanceof final Collection<?> collection) {
            final DataType elementType = cqlType instanceof final ContainerType container ? container.getElementType() : null;
            final List<Object> converted = new ArrayList<>(collection.size());

            for (final Object element : collection) {
                converted.add(untypedStructValue(element, elementType));
            }

            return value instanceof Set ? new LinkedHashSet<>(converted) : converted;
        }

        final Map<?, ?> map = (Map<?, ?>) value;
        final MapType mapType = cqlType instanceof final MapType m ? m : null;
        final Map<Object, Object> converted = N.newLinkedHashMap(map.size());

        for (final Map.Entry<?, ?> entry : map.entrySet()) {
            converted.put(untypedStructValue(entry.getKey(), mapType == null ? null : mapType.getKeyType()),
                    untypedStructValue(entry.getValue(), mapType == null ? null : mapType.getValueType()));
        }

        return converted;
    }

    // Whether the driver-decoded collection or map value holds a driver UdtValue or TupleValue element, key or value at any depth
    // (a nested collection is walked; a UDT or tuple is not).
    private static boolean holdsDriverStruct(final Object value) {
        if (value instanceof UdtValue || value instanceof TupleValue) {
            return true;
        } else if (value instanceof final Collection<?> collection) {
            for (final Object element : collection) {
                if (holdsDriverStruct(element)) {
                    return true;
                }
            }
        } else if (value instanceof final Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (holdsDriverStruct(entry.getKey()) || holdsDriverStruct(entry.getValue())) {
                    return true;
                }
            }
        }

        return false;
    }

    // The CQL literal of the driver-decoded field value of the UDT value owner: formatted by the codec that owner's registry (the one
    // that decoded it; CodecRegistry.DEFAULT when it has none) has for the field type and the value's own element classes.
    private static String cqlLiteral(final UdtValue owner, final DataType cqlType, final Object value) {
        final CodecRegistry registry = owner.codecRegistry() == null ? CodecRegistry.DEFAULT : owner.codecRegistry();

        return registry.codecFor(cqlType, value).format(value);
    }

    // The CQL literal of value, a driver-decoded collection or map that holds a driver UdtValue or TupleValue (see
    // holdsDriverStruct) and whose CQL type is not at hand (a column, a collection element): written as the driver's list, set and
    // map codecs write one ("[a,b]", "{a,b}", "{k:v}"), each UDT or tuple value as its own CQL text and any other element as the
    // codec formats it that the registry of the first UDT or tuple value (the one that decoded it; CodecRegistry.DEFAULT when it
    // has none) selects for that element.
    private static String cqlLiteral(final Object value) {
        final Object struct = firstDriverStruct(value);
        CodecRegistry registry = struct instanceof final UdtValue udtValue ? udtValue.codecRegistry()
                : struct instanceof final TupleValue tupleValue ? tupleValue.codecRegistry() : null;

        if (registry == null) {
            registry = CodecRegistry.DEFAULT;
        }

        final StringBuilder sb = new StringBuilder();
        appendCqlLiteral(sb, value, registry);

        return sb.toString();
    }

    // WHY: the whole value used to be formatted by the codec the registry infers for it (codecFor(value)). The registry infers a
    // collection's codec from its FIRST element, and an empty one tells it nothing (it assumes a list of booleans), so a
    // list<frozen<list<frozen<udt>>>> whose first inner list is empty ([[], [{a:2}]]), or a map whose first value is an empty list,
    // failed with ClassCastException (a UdtValue cast to Boolean). Nothing is inferred for a collection now: its syntax depends on
    // its kind only, a UDT or tuple value carries its own type, and a scalar's class decides its literal form.
    private static void appendCqlLiteral(final StringBuilder sb, final Object value, final CodecRegistry registry) {
        if (value == null) {
            sb.append("NULL");
        } else if (value instanceof final UdtValue udtValue) {
            sb.append(udtValue.getFormattedContents());
        } else if (value instanceof final TupleValue tupleValue) {
            sb.append(tupleValue.getFormattedContents());
        } else if (value instanceof final Map<?, ?> map) {
            sb.append('{');
            boolean first = true;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (first) {
                    first = false;
                } else {
                    sb.append(',');
                }

                appendCqlLiteral(sb, entry.getKey(), registry);
                sb.append(':');
                appendCqlLiteral(sb, entry.getValue(), registry);
            }

            sb.append('}');
        } else if (value instanceof final Collection<?> collection) {
            sb.append(value instanceof Set ? '{' : '[');
            boolean first = true;

            for (final Object element : collection) {
                if (first) {
                    first = false;
                } else {
                    sb.append(',');
                }

                appendCqlLiteral(sb, element, registry);
            }

            sb.append(value instanceof Set ? '}' : ']');
        } else {
            sb.append(registry.codecFor(value).format(value));
        }
    }

    // The first driver UdtValue or TupleValue in value (see holdsDriverStruct), or null when it holds none.
    private static Object firstDriverStruct(final Object value) {
        if (value instanceof UdtValue || value instanceof TupleValue) {
            return value;
        } else if (value instanceof final Collection<?> collection) {
            for (final Object element : collection) {
                final Object struct = firstDriverStruct(element);

                if (struct != null) {
                    return struct;
                }
            }
        } else if (value instanceof final Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                Object struct = firstDriverStruct(entry.getKey());

                if (struct == null) {
                    struct = firstDriverStruct(entry.getValue());
                }

                if (struct != null) {
                    return struct;
                }
            }
        }

        return null;
    }

    // Whether cqlType is a UDT or a collection holding one (at any depth). A tuple is not walked: its values stay as decoded.
    private static boolean containsUdt(final DataType cqlType) {
        if (cqlType instanceof UserDefinedType) {
            return true;
        } else if (cqlType instanceof ListType || cqlType instanceof SetType) {
            return containsUdt(((ContainerType) cqlType).getElementType());
        } else if (cqlType instanceof final MapType mapType) {
            return containsUdt(mapType.getKeyType()) || containsUdt(mapType.getValueType());
        }

        return false;
    }

    private static final Type<?> STRUCT_FIELD_MAP_TYPE = com.landawn.abacus.type.TypeFactory.getType("Map<String, Object>");

    private static List<String> udtFieldNames(final UserDefinedType type) {
        return type.getFieldNames().stream().map(CqlIdentifier::asInternal).toList();
    }

    private static Object readUdtBean(final UdtValue value, final UserDefinedType type, final java.lang.reflect.Type beanType, final boolean key) {
        final UdtBeanBinding binding = udtBeanBinding(beanType, type, CassandraExecutor::udtFieldNames);
        final Object target = binding.beanInfo().createBeanResult();

        // Position preserves quoted fields that differ only by case. A string lookup folds unquoted names.
        for (int i = 0; i < binding.size(); i++) {
            final PropInfo property = binding.property(i);

            if (property != null && !property.isSkippedOnWrite()) {
                property.setPropValue(target, toPropValue(property, value.getObject(i), key));
            }
        }

        return binding.beanInfo().finishBeanResult(target);
    }

    // Whether value is a single driver value that toElementValue converts as the one element of type, a parameterized collection or
    // an object array: not a container, a blob (which keeps the blob rules), text (which N.convert parses as the container's text
    // form, a text column holding "[1, 2]" into a List<Integer>) or a UDT or tuple value (toStructValue, which applies the same rule).
    // WHY: nor an array that is a container of type's elements (see isArrayContainerOf). A byte[] (a blob a registered codec
    // decoded to byte[]: a custom type's codec, or the elements of a collection codec; the driver decodes a blob column or field
    // itself, as a ByteBuffer) stays the one element, as a ByteBuffer blob is: List<byte[]> [[1, 2]], List<ByteBuffer> [its
    // buffer], List<String> [its base64 text] (see decodeValue); so does an array of the element type itself (an int[] for a
    // List<int[]>: [[1, 2]]). A vector is a container too (see isArrayContainerOf).
    private static boolean isSingleElementOf(final Type<?> type, final Object value) {
        return value != null && hasElementType(type) && !(value instanceof Collection) && !(value instanceof Map) && !(value instanceof CharSequence)
                && !(value instanceof ByteBuffer) && !(value instanceof UdtValue) && !(value instanceof TupleValue) && !isArrayContainerOf(type, value)
                && !acceptsWithoutElementConversion(type, value);
    }

    // A CqlVector implements Iterable but its raw assignability says nothing about T.
    // Check the elements of a vector<float> requested as Iterable<Double>, for example.
    private static boolean acceptsWithoutElementConversion(final Type<?> type, final Object value) {
        return type.javaType() == Iterable.class && value instanceof CqlVector ? !hasElementType(type) : type.javaType().isInstance(value);
    }

    // Whether value is an array (a driver value a registered array codec decoded, such as an int[] or String[] for a list<int> or
    // list<text> column, ExtraTypeCodecs.INT_LIST_TO_ARRAY) that toElementValue converts as the container it is, for type, a
    // parameterized collection or an object array it is not already an instance of. A byte[] is a blob (see isSingleElementOf).
    // WHY: such an array was taken for the one element of the collection (an int[] {1, 2} into a List<Integer> became the
    // element "[1, 2]", NumberFormatException; a String[] into a List<String> became [[a, b]]); converted by N.convert alone, as earlier versions
    // did, its elements would miss the CQL element rules a driver collection gets (an Instant[] of timestamps into a
    // List<LocalDateTime> failed with ParsingException where a list<timestamp> converts in the JVM default zone). It is boxed to a
    // List (arrayElements) and converted as a driver collection is (toContainerValue): [1, 2], [a, b], the local date-times.
    // WHY: not when the element type is itself an array type the value is an instance of (an int[] for a List<int[]>, a
    // String[] for a List<String[]>): that array is the one element (isSingleElementOf), [[1, 2]], not split into [[1], [2]]. A
    // non-array element type the array happens to be an instance of (Object, for a List<Object>) keeps the element-wise rule: [a, b].
    // WHY: a vector (CqlVector, the driver's value of a Cassandra 5 vector<...> column) is a container the same way. It is an
    // Iterable but no Collection, so it was taken for the one element: a vector<float, 3> into a List<Float>, Float[],
    // Set<Float> or Optional<List<Float>> failed with NumberFormatException ("[1.5, 2.0, 3.25]" as a Float) and a List<String>
    // held that text as its one element, where earlier versions (PropInfo.setPropValue's N.convert, which iterates it) read its
    // elements. An element type that is itself a vector or an Iterable the vector is an instance of keeps it as the one element.
    private static boolean isArrayContainerOf(final Type<?> type, final Object value) {
        if (!(isNonByteArray(value) || value instanceof CqlVector) || !hasElementType(type) || acceptsWithoutElementConversion(type, value)) {
            return false;
        }

        final Type<?> element = containerElementType(type);
        return element != null
                && !((element.javaType().isArray() || Iterable.class.isAssignableFrom(element.javaType())) && element.javaType().isInstance(value));
    }

    private static boolean isNonByteArray(final Object value) {
        return value != null && value.getClass().isArray() && !(value instanceof byte[]);
    }

    // Whether value is a map (a map column, UDT field, element, key or value) that toElementValue reads into type as the one
    // element of that container, converted to the element type: type is a parameterized collection or an object array whose
    // element type, with its Optional-like wrappers removed (see unwrappedType), is a text class (List<String>, Set<CharSequence>,
    // String[], List<Optional<String>>) or a map type (List<Map<String, String>>, Map[]). That is the shape N.convert gave such a
    // target (the map as its one element), now with the map's own rules: its text as a text target holds it (a blob value's
    // base64 text, a timestamp's ISO-8601 text; see textElements), or the map as a map property of that type holds it.
    private static boolean isMapAsOneElementOf(final Type<?> type, final Object value) {
        if (!(value instanceof Map) || !hasElementType(type)) {
            return false;
        }

        final Type<?> elementType = unwrappedType(containerElementType(type));

        return isStructTextClass(elementType.javaType()) || elementType.isMap();
    }

    // The elements of an array, primitive ones boxed, or of a vector, as a new List.
    private static List<Object> arrayElements(final Object array) {
        if (array instanceof final CqlVector<?> vector) {
            final List<Object> elements = new ArrayList<>(vector.size());

            for (final Object element : vector) {
                elements.add(element);
            }

            return elements;
        }

        final int length = java.lang.reflect.Array.getLength(array);
        final List<Object> elements = new ArrayList<>(length);

        for (int i = 0; i < length; i++) {
            elements.add(java.lang.reflect.Array.get(array, i));
        }

        return elements;
    }

    /**
     * Converts a column value for storage in an array row whose component type is {@code componentType}. A typed array
     * (e.g. {@code String[]}) otherwise rejects a driver value of another type with {@link ArrayStoreException}.
     * @throws RuntimeException if {@code value} cannot be converted to {@code componentType}
     */
    private static Object toArrayElement(final Object value, final Class<?> componentType) throws RuntimeException {
        return value == null || componentType.isInstance(value) ? value : decodeValue(value, componentType);
    }

    private static Object toArrayElement(final Row row, final Class<?> componentType) throws RuntimeException {
        if (componentType != Object.class && componentType.isInstance(row)) {
            return row;
        }

        // Object[] retains the established nested-row flattening; typed arrays require their own component type.
        if (componentType == Object.class) {
            return readSingleRow(Object[].class, row);
        }

        return readSingleRow(componentType, row);
    }

    /**
     * @throws IllegalArgumentException if {@code rowClass} is a single-value type and the row does not have exactly one column
     * @throws RuntimeException if reading or converting a column, creating the target object, or assigning a bean property fails
     */
    private static <T> T readSingleRow(final Class<T> rowClass, final Row row) throws IllegalArgumentException, RuntimeException {
        if (row == null) {
            return rowClass == null ? null : N.defaultValueOf(rowClass);
        }

        // The same raw-row rule as toList applies before checking the number of columns. Otherwise a one-column
        // row would yield its value and a wider row would fail the single-column check.
        if (rowClass != null && rowClass.isAssignableFrom(Row.class)) {
            return rowClass.cast(row);
        }

        final Type<?> rowType = rowClass == null ? null : N.typeOf(rowClass);
        final ColumnDefinitions columnDefinitions = row.getColumnDefinitions();
        final int columnCount = columnDefinitions.size();

        if (rowType == null || rowType.isObjectArray()) {
            final Class<?> componentType = rowClass == null ? Object.class : rowClass.getComponentType();
            return readArrayRow(row, rowClass, componentType, columnCount);
        } else if (rowType.isCollection()) {
            final Collection<Object> c = newRowCollection(rowClass, columnCount);

            for (int i = 0; i < columnCount; i++) {
                final Object value = row.getObject(i);

                // A nested row is added as its List through addRowValue too: a sorted row class (TreeSet) rejects that List
                // with a bare ClassCastException that did not name the column.
                addRowValue(c, "Column", columnDefinitions.get(i).getName().asInternal(),
                        value instanceof final Row nested ? readSingleRow(List.class, nested) : value);
            }

            return RowContainers.finish(c, rowClass);
        } else if (rowType.isMap()) {
            return RowContainers.finish(readMap(row, RowContainers.mapFactory(rowClass), rowClass, null), rowClass);
        } else if (rowType.isBean()) {
            return toEntity(row, rowClass);
        } else if (columnCount == 1) {
            final Object value = row.getObject(0);
            // Class.cast rejects boxed values for primitive tokens. Let decodeValue handle them and NULL defaults.
            return rowClass.isInstance(value) ? rowClass.cast(value) : decodeValue(value, rowClass);
        } else {
            throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + columnCount + " columns");
        }
    }

    private static <T> T readArrayRow(final Row row, final Class<T> rowClass, final Class<?> componentType, final int columnCount) {
        final Object[] values = N.newArray(componentType, columnCount);
        for (int i = 0; i < columnCount; i++) {
            final Object value = row.getObject(i);
            values[i] = value instanceof final Row nested ? toArrayElement(nested, componentType) : toArrayElement(value, componentType);
        }

        if (rowClass == null) {
            // An untyped nested row requests Object[]. Only this internal case lacks a Class<T> to check.
            @SuppressWarnings("unchecked")
            final T untyped = (T) values;
            return untyped;
        }

        return rowClass.cast(values);
    }

    /**
     * Whether a row's {@link ColumnDefinitions} have the columns a row mapper (or {@link #extractData(ResultSet, Class)}) resolved
     * from {@code columnDefinitions}: the same instance, or one with the same column names and types in the same order.
     *
     * <p>WHY: driver 4 builds new definitions for every response that carries result metadata
     * ({@code Conversions.getResultDefinitions}), so each later page of a non-prepared statement (and of a prepared one after a
     * schema change) holds an equal but distinct instance, and an identity check alone sent every row of page 2 onwards to the
     * slower per-row path. A distinct instance is compared once and remembered while its rows follow, so a page costs one
     * comparison, not one per row. The remembered instance is a plain field: a mapper shared across threads at worst compares a
     * page again (a reference write is atomic, and the definitions are immutable).</p>
     */
    private static final class SameColumns {
        private final ColumnDefinitions columnDefinitions;
        private ColumnDefinitions lastEquivalent;

        SameColumns(final ColumnDefinitions columnDefinitions) {
            this.columnDefinitions = columnDefinitions;
        }

        boolean test(final ColumnDefinitions other) {
            if (other == columnDefinitions || other == lastEquivalent) {
                return true;
            } else if (other == null) {
                return false;
            }

            final int size = columnDefinitions.size();

            if (other.size() != size) {
                return false;
            }

            for (int i = 0; i < size; i++) {
                final ColumnDefinition expected = columnDefinitions.get(i);
                final ColumnDefinition actual = other.get(i);

                if (expected == null || actual == null || !N.equals(expected.getName(), actual.getName()) || !N.equals(expected.getType(), actual.getType())) {
                    return false;
                }
            }

            lastEquivalent = other;

            return true;
        }
    }

    /**
     * @throws IllegalArgumentException if {@code rowClass} is a single-value type and the result does not have exactly one column
     */
    private static <T> Function<Row, T> createRowMapper(final Class<T> rowClass, final ColumnDefinitions columnDefinitions) throws IllegalArgumentException {
        // A raw-row class (Row.class, Object.class or another supertype of Row) maps a row to itself: see readSingleRow.
        if (rowClass != null && rowClass.isAssignableFrom(Row.class)) {
            return row -> {
                N.checkArgNotNull(row, cs.row);
                return rowClass.cast(row);
            };
        }

        final Type<?> rowType = rowClass == null ? null : N.typeOf(rowClass);
        final int columnCount = columnDefinitions.size();
        // Every branch below resolves its columns (count, names, properties) once from these definitions; a row whose own
        // definitions have other columns is read by the per-row path instead (see SameColumns).
        final SameColumns sameColumns = new SameColumns(columnDefinitions);

        if (rowType == null || rowType.isObjectArray()) {
            final Class<?> componentType = rowClass == null ? Object.class : rowClass.getComponentType();

            return row -> {
                N.checkArgNotNull(row, cs.row);

                // WHY: columnCount comes from the first row's ColumnDefinitions; a row with other columns (see the Map branch)
                // and fewer of them failed with IndexOutOfBoundsException, and one with more lost its trailing columns. Such a row
                // is read by readSingleRow from its own definitions.
                if (!sameColumns.test(row.getColumnDefinitions())) {
                    return readSingleRow(rowClass, row);
                }

                return readArrayRow(row, rowClass, componentType, columnCount);
            };

        } else if (rowType.isCollection()) {
            final String[] columnNames = new String[columnCount];

            for (int i = 0; i < columnCount; i++) {
                columnNames[i] = columnDefinitions.get(i).getName().asInternal();
            }

            return row -> {
                N.checkArgNotNull(row, cs.row);

                // Other columns: read by its own definitions (see the object-array branch).
                if (!sameColumns.test(row.getColumnDefinitions())) {
                    return readSingleRow(rowClass, row);
                }

                final Collection<Object> c = newRowCollection(rowClass, columnCount);

                for (int i = 0; i < columnCount; i++) {
                    final Object value = row.getObject(i);

                    // A nested row's List goes through addRowValue as well (see readSingleRow).
                    addRowValue(c, "Column", columnNames[i], value instanceof final Row nested ? readSingleRow(List.class, nested) : value);
                }

                return RowContainers.finish(c, rowClass);
            };
        } else if (rowType.isMap()) {
            final IntFunction<Map<String, Object>> mapSupplier = lazyMapSupplier(rowClass);
            final String[] columnNames = new String[columnCount];

            for (int i = 0; i < columnCount; i++) {
                columnNames[i] = columnDefinitions.get(i).getName().asInternal();
            }

            return row -> {
                N.checkArgNotNull(row, cs.row);

                // A later page may reorder or change its columns. Only reuse the cached names for matching metadata.
                final String[] names = sameColumns.test(row.getColumnDefinitions()) ? columnNames : null;
                return RowContainers.finish(readMap(row, mapSupplier, rowClass, names), rowClass);
            };
        } else if (rowType.isBean()) {
            final java.util.function.Function<Row, T> readEntity = entityMapper(rowClass, columnCount, i -> columnDefinitions.get(i).getName().asInternal(),
                    CassandraExecutor::readProperty);
            return row -> {
                N.checkArgNotNull(row, cs.row);
                // A later page may have reordered, added or dropped columns. Resolve those rows by name.
                return sameColumns.test(row.getColumnDefinitions()) ? readEntity.apply(row) : toEntity(row, rowClass);
            };
        } else if (columnCount == 1) {
            return row -> {
                N.checkArgNotNull(row, cs.row);

                // Other columns (see the object-array branch): readSingleRow checks the row's own column count, so a wider row fails
                // with IllegalArgumentException instead of being read as its first column.
                if (!sameColumns.test(row.getColumnDefinitions())) {
                    return readSingleRow(rowClass, row);
                }

                final Object value = row.getObject(0);
                // Codec results may vary by row. In particular, NULL still needs the target's default after an
                // assignable Optional-like value; caching the first value's assignability bypassed that conversion.
                return rowClass.isInstance(value) ? rowClass.cast(value) : decodeValue(value, rowClass);
            };
        } else {
            throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + columnCount + " columns");
        }
    }

    /**
     * Retrieves at most one entity matching the given WHERE condition (the "get-typed" contract).
     *
     * <p>Builds a {@code SELECT} that requests the matching row with {@code LIMIT 2} (so a duplicate
     * match can be detected) and maps the result to an instance of {@code targetClass}. If no row
     * matches, returns {@code null}. If two or more rows match, a {@link DuplicateResultException}
     * is thrown.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Find user by email (selecting all properties)
     * User user = executor.gett(User.class, null, Filters.eq("email", email)); // returns the single matching User, or null if none
     *
     * // Select only specific properties
     * User partial = executor.gett(User.class, Arrays.asList("id", "name"), Filters.eq("id", userId)); // only id and name populated
     *
     * // If more than one row matches the condition:
     * executor.gett(User.class, null, Filters.eq("status", "active")); // throws DuplicateResultException when >1 match
     * }</pre>
     *
     * @param <T> the type of the entity to retrieve
     * @param targetClass the entity class to map the result row to
     * @param selectPropNames the property names to select, or {@code null} to select all entity properties
     * @param whereClause the WHERE condition
     * @return an instance of {@code targetClass} populated with data from the single matching row,
     *         or {@code null} when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped, {@code whereClause}
     *         contains a relation unsupported by CQL, or a condition value is rejected when converted to its column's type, or is a date
     *         (bare, wrapped, or in a list, set or map of dates) outside the range of a CQL {@code date} (see <i>Number and
     *         Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one row matches the WHERE condition
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (this method appends its own {@code LIMIT 2};
     *         see <i>Row Limits</i> in {@link CassandraExecutorBase})
     */
    @Override
    public <T> T gett(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        final SP cp = prepareQuery(targetClass, selectPropNames, whereClause, 2);
        final ResultSet resultSet = execute(cp);
        return fetchOnlyOne(targetClass, resultSet);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row converted to
     * {@code valueClass}.
     *
     * <p>This method is designed for queries that return a single column and a single row, such as
     * aggregate functions ({@code COUNT}, {@code SUM}, {@code MAX}, ...) or lookup queries that are
     * expected to return at most one value. Parameters bind as described under <i>Parameter Binding</i> in {@link CassandraExecutorBase};
     * only the first column of the first row of the {@code ResultSet} is consumed.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, a wrapper or other reference
     * {@code valueClass} yields a <i>present-but-null</i> {@code Nullable} ({@code Nullable.of(null)}).
     * A primitive class token yields the primitive default (for example, {@code int.class} yields
     * {@code Nullable.of(0)}), and a type whose default is not {@code null}, such as {@code Optional},
     * {@code Nullable} or {@code OptionalInt}, yields its empty value (for example, {@code Optional.class} yields
     * {@code Nullable.of(Optional.empty())}). Use a wrapper class such as {@code Integer.class} to preserve {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Long> userCount = executor.queryForSingleValue(
     *     Long.class, "SELECT count(*) FROM users"); // present Nullable holding the count
     *
     * // No rows matched -> Nullable.empty()
     * Nullable<String> userName = executor.queryForSingleValue(
     *     String.class, "SELECT name FROM users WHERE id = ?", unknownId); // returns Nullable.empty() when no row matches
     *
     * // Row matched but column is NULL -> present-but-null (NOT empty)
     * Nullable<String> nick = executor.queryForSingleValue(
     *     String.class, "SELECT nickname FROM users WHERE id = ?", userId); // Nullable.of(null) when the row exists but column is NULL
     * }</pre>
     *
     * @param <V> the type of the single result value to be returned
     * @param valueClass the Java class the column value is converted to (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Nullable<V>} holding the converted column value (for a {@code NULL} column, the default
     *         value of {@code valueClass}: the primitive default, the empty value of an {@code Optional}-like type, or {@code null})
     *         when at least one row is returned; {@code Nullable.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForSingleNonNull(Class, String, Object...)
     */
    @Override
    public <V> Nullable<V> queryForSingleValue(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        final ResultSet resultSet = execute(query, parameters);
        final Row row = resultSet.one();

        // Mapped outside the positional-SP scope (see withoutPositionalSpParameters): a codec, converter or setter calling this
        // executor binds its own parameters as usual.
        return row == null ? Nullable.empty() : Nullable.of(withoutPositionalSpParameters(() -> readFirstColumn(row, valueClass)));
    }

    /**
     * Executes the given CQL query and returns the first column of the first row converted to
     * {@code valueClass}, wrapped in an {@link Optional} that is guaranteed to be non-null when present.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in {@link CassandraExecutorBase}.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is returned, the converted column value is wrapped in the
     * {@code Optional} via {@link Optional#of(Object)}, which does not accept a null payload. If
     * conversion to {@code valueClass} yields {@code null},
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
     *     Long.class, "SELECT count(*) FROM users WHERE status = 'active'"); // present Optional holding the count
     *
     * Optional<String> email = executor.queryForSingleNonNull(
     *     String.class, "SELECT email FROM users WHERE id = ?", userId); // present Optional holding the email
     *
     * // No rows matched -> Optional.empty()
     * Optional<String> none = executor.queryForSingleNonNull(
     *     String.class, "SELECT email FROM users WHERE id = ?", unknownId); // returns Optional.empty() when no row matches
     *
     * // Row matched but column is NULL -> throws (Optional cannot hold null)
     * executor.queryForSingleNonNull(String.class,
     *     "SELECT nickname FROM users WHERE id = ?", userId); // throws NullPointerException when the matched value is NULL
     * }</pre>
     *
     * @param <V> the type of the single result value to be returned
     * @param valueClass the Java class the column value is converted to (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Optional<V>} holding the converted non-null value when at least
     *         one row is returned; {@code Optional.empty()} when the query
     *         returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws NullPointerException if a row is returned but the converted column value is
     *         {@code null}, because {@link Optional#of(Object)} rejects a null payload
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Override
    public <V> Optional<V> queryForSingleNonNull(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        final ResultSet resultSet = execute(query, parameters);
        final Row row = resultSet.one();

        // Mapped outside the positional-SP scope (see queryForSingleValue).
        return row == null ? Optional.empty() : Optional.of(withoutPositionalSpParameters(() -> readFirstColumn(row, valueClass)));
    }

    /**
     * Executes the given CQL query and returns the first row mapped to an instance of {@code targetClass}.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored. Parameters bind as
     * described under <i>Parameter Binding</i> in {@link CassandraExecutorBase}.</p>
     *
     * <p>{@code targetClass} can be:</p>
     * <ul>
     * <li><strong>Entity class:</strong> A POJO with getter/setter methods matching column names</li>
     * <li><strong>{@code Map.class}:</strong> Results mapped to a {@code Map<String, Object>}</li>
     * <li><strong>Collection class:</strong> Results mapped to {@code List}, {@code Set}, ...</li>
     * <li><strong>Object array class:</strong> Results mapped to {@code Object[]} or typed object arrays, one element per
     *     column (a primitive array class such as {@code long[]} is a single-value type read from one column)</li>
     * <li><strong>Raw-row class:</strong> {@link Row}, {@code Object} or another supertype of {@code Row}: the driver's row
     *     itself, whatever its column count</li>
     * <li><strong>Single-value type:</strong> any other type ({@code String}, {@code Long}, {@code long[]}, ...): the value of a
     *     one-column row, converted to that type</li>
     * </ul>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is found, the mapped value is returned as a <i>present</i>
     * {@code Optional}. Because {@code Optional} cannot carry a {@code null} payload, the mapped value
     * itself must be non-null. For a single-value {@code targetClass}, a {@code NULL} column maps to the default
     * value of that type: the primitive default for a primitive class token (for example, {@code int.class} yields
     * {@code Optional.of(0)}), an empty value for a type whose default is not {@code null} such as {@code Optional},
     * {@code Nullable} or {@code OptionalInt} (for example, {@code Optional.class} yields {@code Optional.of(Optional.empty())}),
     * and {@code null} for a wrapper or other reference type, which causes the {@link NullPointerException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<User> user = executor.findFirst(User.class,
     *     "SELECT * FROM users WHERE email = ? LIMIT 1", email); // present Optional with the first matching User
     *
     * // No rows matched -> Optional.empty()
     * Optional<User> none = executor.findFirst(User.class,
     *     "SELECT * FROM users WHERE email = ?", unknownEmail); // returns Optional.empty() when no row matches
     *
     * Optional<Map> userData = executor.findFirst(Map.class,
     *     "SELECT name, email FROM users WHERE id = ?", userId); // present Optional holding a Map of the row
     *
     * Optional<Object[]> row = executor.findFirst(Object[].class,
     *     "SELECT count(*), max(created_at) FROM events"); // present Optional holding an Object[] of the columns
     * }</pre>
     *
     * @param <T> the type to map the result row to
     * @param targetClass an entity class with getter/setter methods, {@code Map.class}, a collection, an object
     *        array class, a raw-row class ({@code Row}, {@code Object}, ...), or a single-value type (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Optional<T>} holding the first mapped row when at least one row is
     *         returned; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed parameter
     *         markers, the supplied parameter count or names do not match the prepared statement, a parameter value is rejected when
     *         converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the range of a CQL
     *         {@code date} (see <i>Number and Blob Conversion</i> in the class documentation), {@code targetClass} is a
     *         single-value type but the first row does not have exactly one column, or a map or collection {@code targetClass} rejects a
     *         column value (a {@code NULL} column in a {@code ConcurrentHashMap} or an {@code ArrayBlockingQueue}, or values a
     *         {@code TreeSet} cannot compare, for example)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws NullPointerException if the first row maps to a null value, which {@link Optional#of(Object)} cannot contain
     * @see #findFirst(String, Object...)
     * @see #findFirst(Class, Condition)
     */
    @Override
    public <T> Optional<T> findFirst(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final ResultSet resultSet = execute(query, parameters);
        final Row row = resultSet.one();

        // Mapped outside the positional-SP scope (see queryForSingleValue).
        return row == null ? Optional.empty() : Optional.of(withoutPositionalSpParameters(() -> readRow(targetClass, row)));
    }

    /**
     * Executes a CQL query and returns a Stream with a custom row mapper.
     *
     * <p>Executes the query immediately. The returned stream consumes and maps rows lazily.
     * The mapper receives each row's own column definitions. Close the stream before closing the executor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Custom mapping with column inspection
     * BiFunction<ColumnDefinitions, Row, UserSummary> mapper = (columns, row) -> {
     *     UserSummary summary = new UserSummary();
     *
     *     for (int i = 0; i < columns.size(); i++) {
     *         String columnName = columns.get(i).getName().asInternal();
     *         Object value = row.getObject(i);
     *
     *         // Custom logic based on column names and values
     *         switch (columnName) {
     *             case "full_name" -> summary.setDisplayName((String) value);
     *             case "created_at" -> summary.setAge(calculateAge((Instant) value));
     *             case "status" -> summary.setActive("active".equals(value));
     *         }
     *     }
     *     return summary;
     * };
     *
     * try (Stream<UserSummary> summaries = executor.stream(
     *         "SELECT full_name, created_at, status FROM users WHERE department = ?",
     *         mapper, "engineering")) {
     *
     *     List<UserSummary> activeSummaries = summaries
     *         .filter(UserSummary::isActive)
     *         .toList();
     * }
     *
     * // A null rowMapper is rejected eagerly
     * executor.stream("SELECT * FROM users", (BiFunction<ColumnDefinitions, Row, User>) null); // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of objects in the returned stream
     * @param query the CQL query string
     * @param rowMapper a function that maps column definitions and rows to result objects
     * @param parameters the query parameters
     * @return a Stream of mapped objects
     * @throws IllegalArgumentException if {@code query} or {@code rowMapper} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @see #stream(Class, String, Object...)
     */
    public <T> Stream<T> stream(final String query, final BiFunction<ColumnDefinitions, Row, T> rowMapper, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return Stream.of(execute(query, parameters).iterator()).map(createRowMapper(rowMapper));
    }

    /**
     * Executes a pre-configured CQL Statement and returns a Stream with a custom row mapper.
     *
     * <p>This method is similar to {@link #stream(String, BiFunction, Object...)} but accepts
     * a pre-configured Statement object instead of a query string. This is useful when you need
     * fine-grained control over statement configuration (consistency levels, timeouts, etc.)
     * or when working with complex prepared statements.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create a custom statement with specific settings
     * PreparedStatement preparedStatement = session.prepare(
     *     "SELECT id, name, last_login FROM users WHERE status = ?");
     *
     * BoundStatement statement = preparedStatement.bind("active")
     *     .setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM)
     *     .setTimeout(Duration.ofSeconds(30));
     *
     * // Custom mapper for user activity analysis
     * BiFunction<ColumnDefinitions, Row, UserActivity> mapper = (columns, row) -> {
     *     UUID id = row.getUuid("id");
     *     String name = row.getString("name");
     *     Instant lastLogin = row.getInstant("last_login");
     *
     *     return new UserActivity(id, name,
     *         lastLogin != null ? Duration.between(lastLogin, Instant.now()) : null);
     * };
     *
     * try (Stream<UserActivity> activities = executor.stream(statement, mapper)) {
     *     activities.filter(activity -> activity.getDaysSinceLogin() > 30)
     *              .forEach(System.out::println);
     * }
     *
     * // A null rowMapper is rejected eagerly
     * executor.stream(statement, (BiFunction<ColumnDefinitions, Row, UserActivity>) null); // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of objects in the returned stream
     * @param statement the configured CQL Statement to execute
     * @param rowMapper a function that maps column definitions and rows to result objects
     * @return a Stream of mapped objects
     * @throws IllegalArgumentException if {@code statement} or {@code rowMapper} is {@code null}
     * @throws RuntimeException if the session is closed or the driver rejects request submission or statement execution
     */
    public <T> Stream<T> stream(final Statement<?> statement, final BiFunction<ColumnDefinitions, Row, T> rowMapper)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(statement, cs.statement);
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return Stream.of(execute(statement).iterator()).map(createRowMapper(rowMapper));
    }

    /**
     * Executes a CQL statement without parameters and returns the raw ResultSet.
     *
     * <p>This method executes the provided CQL statement and returns the raw Cassandra
     * ResultSet. This is useful for DDL operations, simple queries without parameters,
     * or when you need direct access to the ResultSet for custom processing.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create table
     * executor.execute("CREATE TABLE IF NOT EXISTS users (id UUID PRIMARY KEY, name TEXT)");
     *
     * // Simple query
     * ResultSet results = executor.execute("SELECT * FROM users LIMIT 10");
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
     * @return the raw ResultSet from Cassandra
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, or the resolved query contains bind markers
     * @throws AllNodesFailedException if every node tried by the driver fails to execute the request
     * @throws RuntimeException if the driver rejects CQL, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query) throws IllegalArgumentException, AllNodesFailedException, RuntimeException {
        return session.execute(prepareStatement(query));
    }

    /**
     * Executes a parameterized CQL statement and returns the raw ResultSet.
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
     *     "active", yesterday);
     *
     * // Named parameters with map
     * Map<String, Object> params = new HashMap<>();
     * params.put("email", "john@example.com");
     * params.put("status", "active");
     * ResultSet result = executor.execute(
     *     "SELECT * FROM users WHERE email = :email AND status = :status", params);
     *
     * // Entity parameters
     * User searchCriteria = new User();
     * searchCriteria.setStatus("active");
     * searchCriteria.setDepartment("engineering");
     * ResultSet engineeringUsers = executor.execute(
     *     "SELECT * FROM users WHERE status = :status AND department = :department",
     *     searchCriteria);
     * }</pre>
     *
     * @param query the parameterized CQL statement
     * @param parameters the parameter values (can be individual values, arrays, collections, maps, or entities)
     * @return the raw ResultSet from Cassandra
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws AllNodesFailedException if every node tried by the driver fails to execute the request
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query, final Object... parameters) throws IllegalArgumentException, AllNodesFailedException, RuntimeException {
        return session.execute(prepareStatement(query, parameters));
    }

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
     * @param query the parameterized CQL statement
     * @param parameters the query parameters
     * @return the raw ResultSet from Cassandra
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws AllNodesFailedException if every node tried by the driver fails to execute the request
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query, final Map<String, Object> parameters)
            throws IllegalArgumentException, AllNodesFailedException, RuntimeException {
        // Do not pass a null Map into varargs prepareStatement(String, Object...) as new Object[] { null },
        // which would bind CQL NULL to a 1-marker query instead of rejecting missing parameters.
        return session.execute(parameters == null ? prepareStatement(query) : prepareStatement(query, (Object) parameters));
    }

    /**
     * Executes a pre-configured CQL Statement and returns the raw ResultSet.
     *
     * <p>This method executes any type of Cassandra Statement object, including
     * BoundStatement, BatchStatement, or SimpleStatement. This provides maximum
     * flexibility when you need fine-grained control over statement configuration
     * such as consistency levels, timeouts, or the execution profile. (In driver 4.x the retry
     * policy is configured per execution profile, not on the statement.)</p>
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
     * @return the raw ResultSet from Cassandra
     * @throws IllegalArgumentException if {@code statement} is {@code null}
     * @throws AllNodesFailedException if every node tried by the driver fails to execute the request
     * @throws RuntimeException if the session is closed or the driver rejects request submission or statement execution
     */
    @Override
    public ResultSet execute(final Statement<?> statement) throws IllegalArgumentException, AllNodesFailedException, RuntimeException {
        N.checkArgNotNull(statement, cs.statement);

        return session.execute(statement);
    }

    /**
     * Closes this executor and releases all associated resources.
     *
     * <p>This method closes the underlying Cassandra session and releases all cached
     * prepared statements. Bound statements are created fresh and are not cached. After calling this method, the executor
     * should not be used for further database operations.</p>
     *
     * <pre>{@code
     * try (CassandraExecutor executor = new CassandraExecutor(session)) {
     *     executor.insert(user);
     * }
     * }</pre>
     *
     * @throws RuntimeException if the driver rejects closing the session (for example, when called on a driver I/O
     *         thread) or closing it fails; the prepared-statement cache is released in either case
     */
    @Override
    public void close() throws RuntimeException {
        // WHY: a try/finally let a prepared-statement pool close failure replace a session close failure, which was lost.
        // Both resources are still closed after an earlier failure; the first failure is thrown, a later one suppressed into it.
        Throwable failure = null;

        try {
            if (!session.isClosed()) {
                session.close();
            }
        } catch (final RuntimeException | Error e) {
            failure = e;
        }

        try {
            preparedStatementPool.close();
        } catch (final RuntimeException | Error e) {
            if (failure == null) {
                failure = e;
            } else if (failure != e) {
                failure.addSuppressed(e);
            }
        }

        if (failure instanceof final Error error) {
            throw error;
        } else if (failure != null) {
            throw (RuntimeException) failure;
        }
    }

    // All five batch INSERT/UPDATE methods below accumulate statements in a builder: BatchStatement.add
    // copies all prior entries on each call, while the builder accumulates them in linear time.
    // Apply configStatement after build(); initializing a builder from a configured template copies settings
    // through driver getters, and getTimeout is broken in driver 4.19 (through 4.19.4).

    /**
     * Builds a {@link BatchStatement} containing one {@code INSERT} per entity.
     *
     * <p>Each element of {@code entities} is converted to a parameterized INSERT via
     * {@code prepareInsert(entity)} and added to a new batch of the given {@code type}.
     * The batch is not executed by this method.</p>
     *
     * @param entities the entities to insert; must be non-null, non-empty, and contain no {@code null}
     * @param type the batch type ({@link BatchType#LOGGED}, {@code UNLOGGED}, or {@code COUNTER});
     *        {@code null} is treated as {@code LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code entities} is null, empty, or contains a {@code null} element, or an
     *         entity is not a supported bean or exposes no insertable properties, or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside the range of a
     *         CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchInsertStatement(final Collection<?> entities, final BatchType type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        checkBatchRows(entities, "entities");

        final List<SP> statements = new ArrayList<>(entities.size());

        for (final Object entity : entities) {
            statements.add(prepareInsert(entity));
        }

        return buildPositionalSpBatch(statements, type);
    }

    /**
     * Builds a {@link BatchStatement} containing one {@code INSERT} per property map.
     *
     * <p>Each element of {@code propsList} (a property-name &rarr; value map) is converted
     * to a parameterized INSERT for {@code targetClass} via {@code prepareInsert(targetClass, props)}
     * and added to a new batch of the given {@code type}.</p>
     *
     * @param targetClass the entity class whose table/columns are targeted
     * @param propsList property-name &rarr; value maps, one per INSERT;
     *        must be non-null, non-empty, and contain no {@code null} elements
     * @param type the batch type; {@code null} is treated as {@link BatchType#LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propsList} is null, empty, or
     *         contains a {@code null} element, or a map in {@code propsList} is empty, or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside the range of a
     *         CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchInsertStatement(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList,
            final BatchType type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        checkBatchRows(propsList, "propsList");

        final List<SP> statements = new ArrayList<>(propsList.size());

        for (final Map<String, Object> props : propsList) {
            statements.add(prepareInsert(targetClass, props));
        }

        return buildPositionalSpBatch(statements, type);
    }

    /**
     * Builds a {@link BatchStatement} containing one {@code UPDATE} per entity, restricted
     * to the columns named by {@code propNamesToUpdate}.
     *
     * <p>For each entity, an UPDATE is prepared via {@code prepareUpdate(entity, propNamesToUpdate)}
     * and added to a new batch of the given {@code type}. The WHERE clause is derived from
     * the entity's primary-key properties.</p>
     *
     * @param entities the entities to update; must be non-null, non-empty, and contain no {@code null}
     * @param propNamesToUpdate the property names to include in each UPDATE; must be non-null and non-empty
     * @param type the batch type; {@code null} is treated as {@link BatchType#LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code entities} is null or empty or contains a {@code null} element,
     *         if {@code propNamesToUpdate} is null or empty, if an entity's class is not a bean class, if
     *         {@code propNamesToUpdate} contains a key property, if an entity has no declared key or a null/empty
     *         key value, or if a name in {@code propNamesToUpdate} is not a property of an entity's class, or a value is rejected when
     *         it is bound (see {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside
     *         the range of a CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchUpdateStatement(final Collection<?> entities, final Collection<String> propNamesToUpdate, final BatchType type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        checkBatchRows(entities, "entities");
        N.checkArgument(N.notEmpty(propNamesToUpdate), "'propNamesToUpdate' can't be null or empty");

        final List<SP> statements = new ArrayList<>(entities.size());

        for (final Object entity : entities) {
            statements.add(prepareUpdate(entity, propNamesToUpdate));
        }

        return buildPositionalSpBatch(statements, type);
    }

    /**
     * Builds a {@link BatchStatement} containing one {@code UPDATE} per property map.
     *
     * <p>For each map in {@code propsList}, the entry of each primary-key property of {@code targetClass} (a key registered or
     * annotated for it, see {@code getKeyNameSet(targetClass)}) is removed to form an equality WHERE clause, and the remaining
     * entries become the SET assignments (see {@link #prepareBatchMapUpdate(Class, Map)}). A key's entry is the one named exactly
     * as the key; without one, an entry whose name is the key property's canonical name or that the entity's {@code BeanInfo}
     * resolves to the key property (for example an entry {@code "url"} for the key property {@code URL} of {@code getURL()}), the
     * first in the map's iteration order. Each resulting UPDATE is added to a new batch of the given {@code type}. Every map must
     * therefore contain values for all primary-key columns of {@code targetClass}.</p>
     *
     * @param targetClass the entity class whose table/columns are targeted
     * @param propsList property-name &rarr; value maps, one per UPDATE; each map must include
     *        all primary-key values for {@code targetClass}. Must be non-null, non-empty,
     *        and contain no {@code null} elements
     * @param type the batch type; {@code null} is treated as {@link BatchType#LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; {@code propsList} is null, empty, or
     *         contains a {@code null} element; {@code targetClass} declares no key; or a map lacks a key value, has a
     *         null/empty key value, or has no non-key property; or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside the range of a
     *         CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchUpdateStatement(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList,
            final BatchType type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        checkBatchRows(propsList, "propsList");

        final List<SP> statements = new ArrayList<>(propsList.size());

        for (final Map<String, Object> props : propsList) {
            statements.add(prepareBatchMapUpdate(targetClass, props));
        }

        return buildPositionalSpBatch(statements, type);
    }

    // WHY: the batch builders bound each generated SP through prepareStatement(String, Object...) outside
    // withPositionalSpParameters, so a statement with a single marker whose value is a Map, Collection, array or bean (an entity
    // with one list or map column to write) had that value unpacked as the parameter container instead of bound to its column;
    // and every statement was parsed and its prepared statement looked up again. SP parameters already correspond 1-to-1 to the
    // generated markers: they are bound positionally (bindValues), and the parsed CQL, PreparedStatement and
    // variable definitions are reused across consecutive statements of the same template.
    private BatchStatement buildPositionalSpBatch(final List<SP> statements, final BatchType type) {
        final BatchStatementBuilder stmt = BatchStatement.builder(type == null ? BatchType.LOGGED : type);
        String lastQuery = null;
        PreparedStatement lastPreStmt = null;
        ColumnDefinitions lastColDefs = null;
        Map<Integer, String> lastNamedParameters = null;

        // The private ArrayList holds generated statements so that a bad row fails before any driver calls.
        // Release each one as it is consumed, while the driver's bound batch is still growing.
        for (int i = 0, size = statements.size(); i < size; i++) {
            final SP cp = statements.set(i, null);
            final String query = cp.query();

            // Reuse the parsed CQL, PreparedStatement, and ColumnDefinitions across consecutive identical generated templates.
            if (!query.equals(lastQuery)) {
                final ParsedCql parseCql = parseCql(query);
                lastPreStmt = getOrPrepareStatement(parseCql.parameterizedCql());
                lastColDefs = lastPreStmt.getVariableDefinitions();
                lastNamedParameters = parseCql.namedParameters();
                lastQuery = query;
            }

            stmt.addStatement(bindValues(lastPreStmt, lastColDefs, query, lastNamedParameters, cp.parameters().toArray(), true));
        }

        return configStatement(stmt.build());
    }

    // Generated SP values are already positional. All paths use the same conversion and count checks
    // after resolving any map, bean or collection supplied as a parameter bundle.
    private BoundStatement bindValues(final PreparedStatement preStmt, final ColumnDefinitions columnDefinitions, final String query,
            final Map<Integer, String> namedParameters, final Object[] supplied, final boolean owned) {
        final int parameterCount = columnDefinitions.size();

        if (parameterCount == 0) {
            if (supplied.length == 0) {
                return bind(preStmt);
            }

            throw new IllegalArgumentException("Too many parameters for parameterless query: expected 0 but got " + supplied.length + " for query: " + query);
        }

        if (supplied.length != parameterCount) {
            throw new IllegalArgumentException((supplied.length < parameterCount ? "Not enough" : "Too many") + " parameters for parameterized query: expected "
                    + parameterCount + " but got " + supplied.length + " for query: " + query);
        }

        Object[] values = supplied;

        for (int i = 0; i < parameterCount; i++) {
            final Object original = supplied[i];

            // A token is encoded by the driver itself (see bind); no codec accepts it and no conversion applies, so skip the
            // failing codec lookup and conversion attempt that left it unchanged anyway.
            if (original == null || original instanceof Token) {
                continue;
            }

            final DataType colType = columnDefinitions.get(i).getType();
            final Class<?> javaClass = javaTypeOf(colType);
            Object value = toStructBindValue(colType, original, columnDefinitions, namedParameters, i);

            if (value != null && javaClass != null && !javaClass.isInstance(value) && !(value instanceof NativeParameter)
                    && !acceptsBindValue(colType, value)) {
                value = toParameterValue(value, javaClass, colType, columnDefinitions, namedParameters, i);
            }

            if (value != original) {
                if (!owned && values == supplied) {
                    // The caller can supply a typed array (Integer[] for a bigint column). Clone would
                    // preserve its component type, so the first Long conversion would fail on assignment.
                    values = java.util.Arrays.copyOf(supplied, parameterCount, Object[].class);
                }

                values[i] = value;
            }
        }

        return bind(preStmt, values);
    }

    /**
     * Builds a {@link BatchStatement} that runs the same CQL {@code query} once per element
     * of {@code parametersList}, each with its own parameter binding.
     *
     * <p>Each element of {@code parametersList} is forwarded as the {@code parameters} argument
     * to {@link #prepareStatement(String, Object...)}, so it may itself be an {@code Object[]},
     * a {@link Collection}, a {@link Map} (for named parameters), or a bean.</p>
     *
     * @param query the CQL statement to execute; must be non-null
     * @param parametersList parameter bundles, one per execution; must be non-null, non-empty,
     *        and contain no {@code null} elements
     * @param type the batch type; {@code null} is treated as {@link BatchType#LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code query} is {@code null}; {@code parametersList} is null, empty, or
     *         contains a {@code null} element; the CQL contains malformed or mixed parameter markers; an element's
     *         values do not match the prepared statement's parameter count or names; or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside the range of a
     *         CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchUpdateStatement(final String query, final Collection<?> parametersList, final BatchType type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgNotNull(query, cs.query);
        checkBatchRows(parametersList, "parametersList");

        final ParsedCql parseCql = parseCql(query);
        final PreparedStatement preStmt = getOrPrepareStatement(parseCql.parameterizedCql());
        final ColumnDefinitions columnDefinitions = preStmt.getVariableDefinitions();
        final BatchStatementBuilder stmt = BatchStatement.builder(type == null ? BatchType.LOGGED : type);

        for (final Object params : parametersList) {
            stmt.addStatement(bindStatement(query, parseCql, preStmt, columnDefinitions, false, params));
        }

        return configStatement(stmt.build());
    }

    /**
     * Creates a new, empty {@link BatchStatement} of the given type and applies this
     * executor's {@link StatementSettings} via {@link #configStatement(Statement)}.
     *
     * <p>The batch helpers above do not use this method: they accumulate statements with
     * {@link BatchStatement#builder(BatchType)} and configure the built batch. It is kept to fulfill the
     * {@code CassandraExecutorBase} contract.</p>
     *
     * @param type the batch type ({@link BatchType#LOGGED}, {@code UNLOGGED}, or {@code COUNTER});
     *        {@code null} is treated as {@code LOGGED}
     * @return a configured, empty {@link BatchStatement}
     */
    @Override
    protected BatchStatement prepareBatchStatement(final BatchType type) {
        final BatchStatement stmt = BatchStatement.newInstance(type == null ? BatchType.LOGGED : type);

        return configStatement(stmt);
    }

    /**
     * Creates a fresh bound statement for a parameterless query. Only the immutable prepared form is cached,
     * keyed by the resolved CQL text rather than a possible {@link CqlMapper} identifier.
     *
     * @param query the CQL text or mapper identifier
     * @return a newly bound, configured statement
     * @throws IllegalArgumentException if {@code query} is {@code null}, an unmapped query contains malformed or mixed
     *         parameter markers, or the resolved query contains bind markers
     * @throws RuntimeException if the driver fails to prepare the resolved CQL or the session is closed
     */
    @Override
    protected BoundStatement prepareStatement(final String query) throws IllegalArgumentException, RuntimeException {
        consumePositionalSpParameters();
        N.checkArgNotNull(query, cs.query);

        final ParsedCql parseCql = parseCql(query);
        final String cql = parseCql.parameterizedCql();
        final int parameterCount = parseCql.parameterCount();

        if (parameterCount > 0) {
            throw new IllegalArgumentException("No parameters supplied for parameterized query: expected " + parameterCount + " for query: " + query);
        }

        return bind(getOrPrepareStatement(cql));
    }

    /**
     * Resolves, prepares, and binds a parameterized query. Prepared statements are cached by resolved CQL text;
     * positional arrays and collections must contain exactly one value per driver bind marker.
     *
     * <p>A codec registered for a scalar or bean value takes precedence over expanding bean properties or
     * coercing it to the column's default Java type. Positional collections and named maps retain their
     * usual parameter-container behavior; in particular, a Map keyed by the name of a query's single named
     * marker is always read as the named-parameter container, even when that marker's column is itself a map
     * type. For a query with a single positional {@code ?} marker, a single parameter is read as follows: a Map that contains
     * the marker's column name as a key is the named-parameter container (its value under that name is bound) unless the column's
     * codec, or for a {@code map} column a codec registered for its type and the Map, accepts the whole Map as the column value;
     * a Map without that name (or without the name of a single named marker) is bound whole when its class or a registered codec
     * makes it the column value, and, for a UDT column, is written as that UDT when it has an entry named after one of the
     * UDT's fields (a Map naming neither the marker nor a field is a named-parameter container missing its parameter); a
     * collection the column's codec accepts is the column value, and otherwise
     * a single-element collection, a {@code Set} as well as a {@code List}, is unwrapped to its element when the column's codec (or
     * Java type) accepts that element, also for a {@code list}, {@code set} or {@code map} column (so {@code List.of(List.of(1, 2))}
     * binds {@code [1, 2]} to a {@code list<int>} column). If neither collection can be encoded directly, a single
     * extra collection around a {@code list} or {@code set} value is treated as the positional container. For example,
     * a list of UDT field maps can be bound directly or supplied as the only element of another list. If an inferred
     * codec accepts an empty first child, the first populated sibling determines how many collection levels to keep.
     * When all siblings are empty, an accepted outer collection retains priority over its single element.
     * A collection of numbers representing a vector belongs to the vector, even when it has just one element.
     * For a single {@code vector} marker, a flat collection or array
     * supplied as one argument holds the vector's elements, even for dimension one. A singleton holding {@code null}, a
     * wrapper, a vector, another collection, a non-byte array or a value accepted by a vector codec supplies that parameter.
     * A bean's properties are matched to parameter names by property name (naming-policy variants
     * included) or by the column name declared with {@code @Column}, and read through their getters or, for a property backed
     * only by a public field, that field. A name that names a field-only property, such as {@code isActive}, or is its
     * {@code @Column} name reads that field even when a getter-backed property answers it only through a get/set/is/has-prefixed
     * spelling (or, for a name naming the field-only property exactly, such as {@code ID} beside {@code getId()} or {@code url}
     * beside {@code getURL()}, only by ignoring case), while a getter-backed property is not matched
     * through an {@code @JsonXmlField} name or alias, so such a name is a missing parameter. A single value of a type
     * that abacus handles as a value although it has getters and setters (e.g. a {@code Calendar} or {@code ByteBuffer}) is one positional value,
     * not a bean, and so is a driver {@link Token} (the value of a {@code token(...)} marker, which the driver encodes).
     * A single empty map, collection, or array supplies no values, so it is accepted for a query without
     * bind markers.</p>
     *
     * <p>A value (a collection, map or array among the unpacked values included) that neither the column's codec nor a codec
     * registered for the column type and the value accepts is converted to the column's Java type. An array, or a collection
     * of another kind (a {@code Set} for a {@code list} column), bound to a {@code list} or {@code set} column is given, like any
     * other value, to the codec the registry selects for the column type and the value (such as
     * {@code ExtraTypeCodecs.INT_LIST_TO_ARRAY} for an {@code int[]}, whichever other codecs are registered for the same CQL
     * type), and is converted into the column's collection only when no registered codec accepts it. Native values
     * keep their driver representation unless a registered codec overrides it. An unsupported member such as a
     * {@code Long} in a {@code list<int>} still fails without a suitable codec. Field maps have an additional
     * conversion. A {@code Map} for a UDT column, and each {@code Map} among the
     * elements, keys and values for the UDTs of a {@code list}, {@code set} or {@code map} column, that no codec accepts and
     * that has an entry named after at least one of the UDT's fields is written as that UDT, each field from the entry named
     * exactly after it (case-sensitively, by the field's internal name) and {@code null} without one, its other entries being
     * ignored (the form a UDT column read into a {@code Map<String, Object>} property has, so such an entity is written back;
     * a {@code Map} for a nested UDT field of such a {@code Map} takes the same rule). A {@code Map} naming no field of the UDT,
     * an empty one included, is not converted: for the column (or an element, key or value of its collection) it is bound
     * unchanged and the driver rejects it, and for a nested UDT field, at any depth, the bind fails with a
     * {@code CodecNotFoundException} naming the parameter and the field (a UDT of {@code null} fields is written from a
     * {@code Map} with a field mapped to {@code null}). A value of the wrong type for its field fails with a
     * {@code CodecNotFoundException}, and a value a field rejects (text that is not base64 for a {@code blob} field, a day outside
     * the range of a CQL {@code date}) with an {@code IllegalArgumentException}, each naming the parameter and the field by its path
     * from the column's UDT ({@code inn.street}). The field maps for a {@code list} column (or field) are written as a list of as
     * many UDTs, also when given in a {@code Set}; for a {@code set} the UDTs they write are a set (two maps writing equal UDTs are
     * one element), and two {@code map} keys writing equal UDTs are rejected with an {@code IllegalArgumentException} naming the
     * parameter, as one entry would be lost. A collection or map of another
     * kind than its column (a {@code List} for a tuple, UDT or
     * {@code map} column) fails with a {@code CodecNotFoundException} too. A value the conversion rejects
     * (text that is not a date for a {@code date} or {@code timestamp} column, for example) is bound unchanged, and the driver then
     * fails with a {@link CodecNotFoundException}; empty text binds {@code NULL} to a {@code date}, {@code time} or
     * {@code timestamp} column. A conversion that would change a number is
     * rejected (see <i>Number and Blob Conversion</i> in the class documentation): a number with a fractional part (such as a
     * {@code Double}, {@code Float}, {@code BigDecimal} or {@code Fraction}) for an integer column, a finite number beyond the
     * range of a {@code float} or {@code double} column, and a number for a {@code timestamp}, {@code date} or {@code time} column
     * (epoch milliseconds) that is not a whole number within the {@code long} range; so is a value converted to a day outside the
     * range of a CQL {@code date} for a {@code date} column, and a {@code java.time.LocalDate} outside it bound as is (also as an
     * element, key or value of a {@code list}, {@code set} or {@code map} of dates). A {@code String}, {@code StringBuilder} or
     * {@code StringBuffer} for a {@code blob} column is decoded as base64, and any other
     * value of a JDK or abacus class for it except a {@code byte[]} is bound unchanged. An empty wrapper binds {@code NULL}.
     * At each nesting level a registered codec takes precedence. Cyclic wrappers without a matching codec are rejected.</p>
     *
     * <p>Lists, sets and maps may mix native values with values handled by registered codecs. A codec for the
     * complete collection takes precedence when its declared members match. A raw {@code List} match for
     * {@code List<Address>} does not claim a list of driver {@code UdtValue}s or their one-parameter bundle.
     * Otherwise each member uses the driver's value-specific choice before the field-map and numeric-vector
     * defaults. Built-in scalar codecs retain priority, so a {@code Number} codec used for one {@code Integer}
     * in a {@code list<bigint>} cannot change a native {@code Long} in the same list. An unsupported member
     * rejected by a codec's {@code accepts(Object)} check fails the write. Nested lists and sets use the declared
     * CQL kind. A codec may write {@code NULL} for a whole column or UDT field. Collection elements, map
     * keys and map values must encode to non-null values, including nested collections. Equal converted set
     * elements are stored once and equal converted map keys are rejected. Mapping a sequence to a map
     * or a map to a sequence requires a codec that accepts the members. Collections that can be passed
     * directly to the driver retain the driver's own codec errors.</p>
     *
     * @param query the CQL text or mapper identifier
     * @param parameters positional values, a single positional array/collection, or a named map/bean
     * @return a newly bound, configured statement
     * @throws IllegalArgumentException if {@code query} is {@code null}, an unmapped query contains malformed or mixed
     *         parameter markers, named values cannot be resolved, the positional value count does not match, a value's
     *         conversion to its column's type would change the number, a value converted for a {@code date} column, or a
     *         {@code java.time.LocalDate} bound as is (bare, in an {@code Optional}-like wrapper, or in a list, set or map of dates),
     *         is a day outside the range of a CQL {@code date}, text for a {@code blob} column is not valid base64, a UDT field
     *         rejects its value, a member converts to CQL {@code NULL}, or distinct map keys convert to the same key
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare the resolved CQL or the session is closed, a bean property
     *         getter fails, or the driver rejects a bound value (a {@link CodecNotFoundException}, also for a collection or map
     *         of another kind than its column, such as a {@code List} for a tuple or UDT column)
     */
    @Override
    protected BoundStatement prepareStatement(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        final boolean positionalSp = consumePositionalSpParameters();
        N.checkArgNotNull(query, cs.query);

        if (N.isEmpty(parameters)) {
            return prepareStatement(query);
        }

        final ParsedCql parseCql = parseCql(query);
        final PreparedStatement preStmt = getOrPrepareStatement(parseCql.parameterizedCql());

        return bindStatement(query, parseCql, preStmt, preStmt.getVariableDefinitions(), positionalSp, parameters);
    }

    private BoundStatement bindStatement(final String query, final ParsedCql parseCql, final PreparedStatement preStmt,
            final ColumnDefinitions columnDefinitions, final boolean positionalSp, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        final int parameterCount = columnDefinitions.size();

        if (parameterCount == 0) {
            // A single empty Map/Collection/array supplies zero parameters (e.g. execute(query, emptyMap)): it must not be
            // counted as one value, except when SP.parameters() explicitly supplied one positional value.
            if (!positionalSp && parameters.length == 1 && (parameters[0] instanceof final Map<?, ?> m && m.isEmpty()
                    || parameters[0] instanceof final Collection<?> c && c.isEmpty() || parameters[0] instanceof final Object[] a && a.length == 0)) {
                return bind(preStmt);
            }

            throw new IllegalArgumentException("Too many parameters for parameterless query: expected 0 but got " + parameters.length + " for query: " + query);
        } else if (N.isEmpty(parameters)) {
            throw new IllegalArgumentException("Null or empty parameters for parameterized query: " + query);
        }

        final Map<Integer, String> namedParameters = parseCql.namedParameters();

        if (positionalSp || parameters.length != 1) {
            return bindValues(preStmt, columnDefinitions, query, namedParameters, parameters, false);
        }

        final Object single = parameters[0];

        if (single instanceof Token) {
            // WHY: a driver token is the value of a token(...) marker, which the driver encodes itself (see bind); it is never a
            // parameter container. As the only parameter it was taken for a bean (a driver token has a getter and a constructor
            // taking its value), so its "properties" were looked up as the named parameters and the bind failed with a missing
            // parameter, while the same token beside another parameter was bound. One positional value: bindValues checks the count.
            return bindValues(preStmt, columnDefinitions, query, namedParameters, parameters, false);
        }

        if (parameterCount == 1) {
            if (single == null) {
                return bind(preStmt, parameters);
            }

            // A Map keyed by the name of the query's single marker (":name"/"#{name}", or a positional "?" marker's column name
            // when the column codec does not accept the outer Map directly as the column value) is the named-parameter container,
            // not the column value itself.
            if (single instanceof final Map<?, ?> m) {
                if (N.notEmpty(namedParameters)) {
                    if (!containsKeySafely(m, namedParameters.get(0))) {
                        final DataType colType = columnDefinitions.get(0).getType();
                        final Class<?> javaClass = javaTypeOf(colType);

                        // A map without the marker name may be the column value, including a UDT field map.
                        if (javaClass == null || javaClass.isInstance(m) || acceptsBindValue(colType, m) || isUdtFieldMap(colType, m)) {
                            return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                        }
                    }
                } else {
                    final DataType colType = columnDefinitions.get(0).getType();
                    final Class<?> javaClass = javaTypeOf(colType);
                    final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

                    // WHY: only the column's default codec was asked, so with a codec registered for the whole Map of a map
                    // column (a map<text, timestamp> column "ts" and ExtraTypeCodecs.TIMESTAMP_MILLIS_SYSTEM) Map.of("ts", 1000L)
                    // was read as the named-parameter container and 1000L was bound, although a registered codec accepting the
                    // value takes precedence (and earlier versions bound the whole Map to a map column). For a column of another
                    // type a Map keyed by its name stays the named-parameter container even when a codec registered for that type
                    // accepts any Map (a MappingCodec<String, Map> for text): named maps keep their container behavior.
                    if (acceptsMarkerValue(colType, m, defaultCodec, javaClass == Map.class)) {
                        return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                    }

                    final String col0Name = columnName(columnDefinitions, 0);
                    final boolean isMapParamContainer = col0Name != null && containsKeySafely(m, col0Name)
                            && (defaultCodec != null || javaClass != Map.class || m.get(col0Name) instanceof Map);

                    // A map with no marker name can be the column value. Only recognize a UDT field map
                    // when a key actually names a field, so typos still report the missing parameter.
                    if (!isMapParamContainer && (javaClass == null || javaClass.isInstance(m) || acceptsBindValue(colType, m) || isUdtFieldMap(colType, m))) {
                        return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                    }
                }
            } else {
                final DataType colType = columnDefinitions.get(0).getType();
                final Class<?> javaClass = javaTypeOf(colType);

                if (colType instanceof VectorType && (single instanceof Collection || single instanceof Object[])) {
                    // A flat vector is one value. Unpacking it as positional parameters loses the vector
                    // even for dimension one. Preserve explicit bundles and registered codecs for either shape.
                    if (acceptsBindValue(colType, single)) {
                        return bind(preStmt, parameters);
                    }

                    if (single instanceof final Collection<?> collection ? collection.size() == 1 : ((Object[]) single).length == 1) {
                        final Object only = single instanceof final Collection<?> c ? c.iterator().next() : ((Object[]) single)[0];
                        if (only == null || only instanceof CqlVector || only instanceof Collection || isNonByteArray(only) || isObjectWrapper(only)) {
                            return bindValues(preStmt, columnDefinitions, query, namedParameters, new Object[] { only }, true);
                        } else if (acceptsBindValue(colType, only)) {
                            return bind(preStmt, only);
                        }
                    }

                    return bind(preStmt, toParameterValue(single, javaClass, colType, columnDefinitions, namedParameters, 0));
                }

                // A list, set or map column's Java type (List, Set, Map) does not decide here: it says nothing about the elements,
                // and a single Collection is either the column value or a one-value positional container, which the column's codec
                // decides below (List.of(List.of(1, 2)) for a list<int> column is the container of [1, 2], List.of(1, 2) the value).
                if (javaClass != null && javaClass != List.class && javaClass != Set.class && javaClass != Map.class && javaClass.isInstance(single)) {
                    return bind(preStmt, parameters);
                } else if (single instanceof final Collection<?> c) {
                    final boolean collectionColumn = colType instanceof ListType || colType instanceof SetType;
                    if (collectionColumn && c.size() != 1) {
                        // No positional ambiguity. Avoid inspecting nested empty groups on the ordinary bind path.
                        return bindValues(preStmt, columnDefinitions, query, namedParameters, parameters, false);
                    }

                    final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

                    if (acceptsMarkerValue(colType, c, defaultCodec, collectionColumn)) {
                        return bind(preStmt, toStructBindValue(colType, c, columnDefinitions, namedParameters, 0));
                    } else if (c.size() == 1) {
                        final Object tmp = c.iterator().next();

                        // Likewise the one element is the column value by its class only for a scalar column; for a list, set or
                        // map column the codec decides (a List<Long> element is no list<int> value), as for the whole Collection.
                        if (tmp == null
                                || (javaClass != null && javaClass != List.class && javaClass != Set.class && javaClass != Map.class
                                        && javaClass.isInstance(tmp))
                                || (defaultCodec != null ? acceptsMarkerValue(colType, tmp, defaultCodec, true)
                                        : (javaClass == null || javaClass.isInstance(tmp)))) {
                            return bind(preStmt, tmp == null ? null : toStructBindValue(colType, tmp, columnDefinitions, namedParameters, 0));
                        } else if (collectionColumn) {
                            final DataType elementType = ((ContainerType) colType).getElementType();
                            if ((tmp instanceof Collection && collectionDepth(colType, tmp, false).reachesLeaf())
                                    || ((isObjectWrapper(tmp) || (!(elementType instanceof VectorType) && isNonByteArray(tmp)))
                                            && !acceptsBindValue(elementType, tmp))) {
                                // A nested field map, vector, wrapper (e.g. Optional<List<T>>), or non-byte array can prevent
                                // *both* codec matches. Unpack the positional layer before converting the column's value,
                                // including a List supplied for a Set.
                                return bindValues(preStmt, columnDefinitions, query, namedParameters, new Object[] { tmp }, true);
                            }
                        }
                    }

                    if (javaClass == null || javaClass.isInstance(c)) {
                        // The column value; its Map elements for a column holding UDTs are written as those UDTs.
                        return bind(preStmt, toStructBindValue(colType, c, columnDefinitions, namedParameters, 0));
                    } else if (collectionColumn) {
                        // Preserve the outer collection through the same kind conversion as a multi-marker bind.
                        return bindValues(preStmt, columnDefinitions, query, namedParameters, parameters, false);
                    }
                } else if (javaClass == null || acceptsParameter(colType, single)) {
                    return bind(preStmt, parameters);
                }
            }
        }

        if (single instanceof Map || single != null && isStructBeanClass(single.getClass())) {
            final Object[] values = namedParameterValues(single, parameterCount, N.notEmpty(namedParameters),
                    N.isEmpty(namedParameters) ? i -> columnName(columnDefinitions, i) : namedParameters::get);
            return bindValues(preStmt, columnDefinitions, query, namedParameters, values, true);
        } else if (single instanceof final Collection<?> collection) {
            return bindValues(preStmt, columnDefinitions, query, namedParameters, collection.toArray(), true);
        }

        final Object[] values = single instanceof final Object[] array ? array : parameters;
        return bindValues(preStmt, columnDefinitions, query, namedParameters, values, false);
    }

    private enum CollectionDepth {
        MATCH, MISMATCH, EMPTY, SHALLOW_EMPTY;

        boolean reachesLeaf() {
            // With neither codec accepting the shape, an empty Set can be an empty list<int>,
            // but cannot supply both list levels in list<list<int>>.
            return this == MATCH || this == EMPTY;
        }
    }

    // The driver infers a collection codec from the first child, even when that child is empty.
    // Only a later nonempty sibling then tells us whether a singleton is the column or a positional
    // bundle. If all siblings are empty, keep the original codec decision. Never traverse maps/UDTs.
    private CollectionDepth collectionDepth(final DataType type, final Object value, final boolean inferred) {
        if ((type instanceof ListType || type instanceof SetType) && value instanceof final Collection<?> collection) {
            final DataType memberType = ((ContainerType) type).getElementType();
            final boolean nested = memberType instanceof ListType || memberType instanceof SetType;
            if (collection.isEmpty()) {
                // A run of empty groups should not allocate an iterator for each one.
                return nested ? CollectionDepth.SHALLOW_EMPTY : CollectionDepth.EMPTY;
            } else if (inferred && !nested) {
                return CollectionDepth.MATCH;
            }

            final List<?> registered = nested && codecRegistry != null ? RegisteredCodecs.of(codecRegistry) : List.of();
            final boolean inspectGroups = registered == null || !registered.isEmpty();
            CollectionDepth empty = nested ? CollectionDepth.SHALLOW_EMPTY : CollectionDepth.EMPTY;
            boolean first = inferred;
            for (final Object member : collection) {
                if (inspectGroups && member instanceof final Collection<?> group && !group.isEmpty() && !hasNoRegisteredCodec(registered, memberType, group)) {
                    // An inferred List codec can delegate accepts(Object) to a registered List<List<T>>
                    // codec. Its raw List match tells us nothing about the number or types of the leaves.
                    final TypeCodec<?> selected = registeredCodec(codecRegistry, memberType, group);
                    if (selected != null && isWholeContainerCodec(registered, selected)) {
                        if (hasCompatibleGroupCodec(registered, selected, memberType, group)) {
                            return CollectionDepth.MATCH;
                        }
                        first = false;
                    }
                }

                final CollectionDepth depth = collectionDepth(memberType, member, first);
                if (depth == CollectionDepth.MATCH || depth == CollectionDepth.MISMATCH) {
                    return depth;
                } else if (depth == CollectionDepth.EMPTY) {
                    empty = depth;
                }
                first = false;
            }
            return empty;
        }

        if (inferred) {
            return CollectionDepth.MATCH;
        } else if (value == null) {
            return CollectionDepth.MISMATCH; // Leave the original invalid shape intact for the driver's diagnostic.
        }

        if (type instanceof VectorType) {
            // A list of numbers is one vector. A list of lists, arrays or registered vector values
            // holds multiple vectors instead, even for a vector with one component.
            if (value instanceof CqlVector || isNonByteArray(value)) {
                return CollectionDepth.MATCH;
            } else if (value instanceof final Collection<?> components && !components.isEmpty()) {
                final Object first = components.iterator().next();
                if (!(first instanceof Collection || first instanceof CqlVector || isNonByteArray(first) || acceptsRegisteredMember(type, first))) {
                    return CollectionDepth.MATCH;
                }
            }
        } else {
            // The only element can be a registered value with fewer Java levels than the CQL type.
            // An empty first group does not make its later application objects valid native leaves.
            final Class<?> nativeClass = javaTypeOf(type);
            if (nativeClass == null || nativeClass.isInstance(value) || type instanceof UserDefinedType && value instanceof Map) {
                return CollectionDepth.MATCH;
            }
        }

        return acceptsRegisteredMember(type, value) ? CollectionDepth.MATCH : CollectionDepth.MISMATCH;
    }

    private boolean acceptsRegisteredMember(final DataType type, final Object value) {
        return value != null && codecRegistry != null && !hasNoRegisteredCodec(RegisteredCodecs.of(codecRegistry), type, value)
                && registeredCodec(codecRegistry, type, value) != null;
    }

    // A one-marker value can itself be wrapped in a one-element positional bundle. A generic
    // collection codec often accepts both by raw class. Inspect its actual members before deciding.
    private boolean acceptsMarkerValue(final DataType type, final Object value, final TypeCodec<?> defaultCodec, final boolean byValue) {
        TypeCodec<?> selected = defaultCodec;
        if (selected == null || !codecAccepts(selected, value)) {
            if (!byValue || codecRegistry == null) {
                return false;
            }
            if (!collectionType(type)) {
                return acceptsScalarCodec(type, value);
            }
            final List<?> registered = RegisteredCodecs.of(codecRegistry);
            if (registered != null && registered.isEmpty()) {
                return false; // A failed lookup for a field map or vector list would only build an exception.
            }
            selected = registeredCodec(codecRegistry, type, value);
            if (selected == null) {
                return false;
            }
        }

        if (!collectionType(type)) {
            return true;
        }

        final List<?> registered = RegisteredCodecs.of(codecRegistry);
        if (isWholeContainerCodec(registered, selected)) {
            if (hasCompatibleGroupCodec(registered, selected, type, value)) {
                return true;
            } else if (!codecAccepts(CodecRegistry.DEFAULT.codecFor(type), value)) {
                return false;
            }
        }
        return collectionDepth(type, value, true) != CollectionDepth.MISMATCH;
    }

    private static String columnName(final ColumnDefinitions columns, final int index) {
        final ColumnDefinition definition = columns.get(index);
        final CqlIdentifier name = definition == null ? null : definition.getName();
        return name == null ? null : name.asInternal();
    }

    /**
     * Converts a non-null bind value that neither the column's codec nor a registered codec accepts (see
     * {@link #acceptsBindValue(DataType, Object)}), as {@link #prepareStatement(String, Object...)} binds it.
     * {@link ValueWrappers} unwraps nested object wrappers until a codec accepts one or the content is reached.
     * {@link CassandraValues#primitiveOptionalValue(Object)} extracts a primitive optional's boxed value.
     * Empty wrappers bind {@code NULL} and cyclic wrapper chains are rejected.
     * The content follows the usual binding rules, including {@link #toStructBindValue} for UDT field maps.
     * If conversion leaves unsupported content unchanged, the original wrapper is passed to the driver to report the error.
     *
     * Other values are converted by {@link #toBindValue}.
     *
     * @throws IllegalArgumentException if the value or the wrapper's content cannot be bound without changing it (see
     *         {@link #toBindValue})
     * @throws ArithmeticException if the value or the wrapper's content is out of the range of its column (see {@link #toBindValue})
     * @throws RuntimeException if a codec lookup or the conversion fails otherwise
     */
    private Object toParameterValue(final Object value, final Class<?> javaClass, final DataType colType, final ColumnDefinitions variables,
            final Map<Integer, String> namedParameters, final int index) throws IllegalArgumentException, ArithmeticException, RuntimeException {
        // Look up codecs for intermediate wrappers before peeling them. Only the final scalar or primitive
        // optional takes the normal conversion path, regardless of the number of surrounding object wrappers.
        final Object content;
        if (isObjectWrapper(value)) {
            try {
                content = ValueWrappers.unwrap(value, nested -> isObjectWrapper(nested) && acceptsBindValue(colType, nested));
            } catch (final ValueWrappers.CyclicWrapperException cycle) {
                throw new IllegalArgumentException(cycle.getMessage() + " for " + describeParameter(variables, namedParameters, index), cycle);
            }

            if (isObjectWrapper(content)) {
                return content;
            }
        } else {
            content = primitiveOptionalValue(value);
        }

        if (content == null) {
            return null;
        } else if (content != NOT_A_WRAPPER) {
            // Convert field maps before checking the column's Java type, including maps nested inside a collection.
            final Object structContent = toStructBindValue(colType, content, variables, namedParameters, index);

            if (javaClass.isInstance(structContent) || structContent instanceof NativeParameter || acceptsBindValue(colType, structContent)) {
                return structContent;
            }

            final Object bound = toParameterValue(structContent, javaClass, colType, variables, namedParameters, index);
            return bound == content ? value : bound;
        }

        final Object bound = toBindValue(value, javaClass, colType, variables, namedParameters, index);

        // Arrays and other collection kinds can become lists or sets only after conversion.
        // Normalize any UDT field maps in the resulting collection before binding it.
        return bound == value || !(value instanceof Collection || value instanceof Object[]) ? bound
                : toStructBindValue(colType, bound, variables, namedParameters, index);
    }

    /**
     * Returns the non-null bind value {@code value} of a column of CQL type {@code colType} in the form the driver encodes when it
     * is, or holds, a UDT's field map (the form a UDT column read into a {@code Map} property has, see
     * {@link #toStructValue(Type, Object)}): a {@code Map} for a UDT column that neither the column's codec nor a registered
     * codec accepts (see {@link #acceptsBindValue(DataType, Object)}), and a {@code Collection} or {@code Map} for a
     * {@code list}, {@code set} or {@code map} column holding a UDT that has a {@code Map} where the column has a UDT, is
     * converted by {@link #toDriverStructValue} with its column rule: a {@code Map} is written as the
     * UDT only if it is the UDT's field map, that is, has an entry named exactly (case-sensitively, by the field's internal
     * name) after at least one of the UDT's fields; its other entries are ignored, and a field without an entry is
     * {@code null}. Any other value is returned unchanged, including a {@code Map} that names no field of the UDT (an empty one
     * too) and a {@code List} for a UDT column, which the driver then rejects. A {@code Map} for a nested UDT field (at any depth)
     * must name a field of its UDT too. A collection containing UDTs or vectors can mix Java representations. When its
     * inferred codec fits only some members, {@link #toDriverStructValue} normalizes them in one pass, using a registered
     * codec for each non-native member before falling back to a field map or a list or array of vector elements.
     * A {@link NativeParameter} marks a converted collection whose members could otherwise be encoded twice.
     *
     * @throws CodecNotFoundException if no codec supports a container conversion or UDT field, or a {@code Map} for
     *         a nested UDT field names no field of it. A field error names the parameter and field path (for example, {@code inn.street})
     * @throws IllegalArgumentException if a UDT field rejects its value (text that is not base64 for a {@code blob} field, a day
     *         outside the range of a CQL {@code date} for a {@code date} field), a member converts to CQL {@code NULL},
     *         or distinct map keys convert to the same key. The message names the parameter and, for a field, its path
     * @throws RuntimeException if a codec lookup fails, a field value cannot be set otherwise, or a registered codec fails to
     *         encode a {@code Map}
     */
    private Object toStructBindValue(final DataType colType, final Object value, final ColumnDefinitions variables, final Map<Integer, String> namedParameters,
            final int index) throws RuntimeException {
        boolean checkNative = false;
        if (colType instanceof UserDefinedType) {
            if (!(value instanceof Map) || acceptsBindValue(colType, value)) {
                return value;
            }
        } else if (!(value instanceof Map || value instanceof Collection) || !collectionType(colType)) {
            return value;
        } else {
            // Ask for the codec the driver selects by value. The default list codec may accept field maps
            // even though the driver cannot infer a list of a UDT from maps when it binds the statement.
            final List<?> registered = codecRegistry == null ? List.of() : RegisteredCodecs.of(codecRegistry);
            if (!requiresMemberCheck(colType, registered)) {
                // Without a matching codec a Map cannot supply a list, even when empty.
                // General conversion would wrap it as the list's only element.
                if (!matchesContainerKind(colType, value)) {
                    throw new CodecNotFoundException(colType, GenericType.of(value.getClass()));
                }
                return value;
            }

            final TypeCodec<Object> selected = registered != null && registered.isEmpty() || hasNoCodec(codecRegistry, colType, value) ? null
                    : registeredCodec(codecRegistry, colType, value);

            checkNative = overridesNativeMembers(colType, registered);
            if (!requiresNativeValues(codecRegistry, registered, selected, colType, value, checkNative)) {
                return value;
            }
        }

        try {
            // A registered wrapper can encode a LocalDate to an already-wrapped 32-bit day count.
            // Check the original members while the out-of-range date is still visible.
            if (containsDate(colType)) {
                checkDateRange(colType, value, colType, true, () -> describeParameter(variables, namedParameters, index));
            }
            final Object converted = toDriverStructValue(value, colType,
                    new StructBinding(session.getContext(), null, true, variables, namedParameters, index, checkNative));
            return checkNative && javaTypeOf(colType).isInstance(converted) ? new NativeParameter(converted) : converted;
        } catch (final UdtFieldCodecNotFoundException e) {
            // WHY: the driver's exception for a value of the wrong type for its field ("[INT <-> java.lang.Long]") named neither the
            // parameter nor the field. Same exception type, CQL type and Java type, with the original as the cause.
            throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                    + colType.asCql(false, true) + ": ");
        } catch (final UdtFieldValueException e) {
            // WHY: a value a UDT field rejects (base64 text, a day out of the date range) and two map keys written as the same UDT
            // named neither the parameter nor (below the column UDT's own fields) the field's path.
            throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                    + colType.asCql(false, true) + ": ");
        } catch (final UdtFieldArithmeticException e) {
            // An element of a vector field out of the range of its integer type: named the same way.
            throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                    + colType.asCql(false, true) + ": ");
        }
    }

    private static boolean collectionType(final DataType type) {
        return type instanceof ListType || type instanceof SetType || type instanceof MapType;
    }

    // Used only for list, set and map types. A list and a set can exchange members.
    private static boolean matchesContainerKind(final DataType type, final Object value) {
        return type instanceof MapType ? value instanceof Map : value instanceof Collection;
    }

    private static boolean structuredMember(final DataType type) {
        return type instanceof UserDefinedType || type instanceof VectorType || collectionType(type);
    }

    private static boolean hasStructuredMember(final DataType type) {
        if (type instanceof final MapType map) {
            return structuredMember(map.getKeyType()) || structuredMember(map.getValueType());
        }

        return type instanceof final ContainerType container && structuredMember(container.getElementType());
    }

    // Flat scalar collections with the stock registry can go straight to the driver. A nested collection
    // may need a list/set conversion even when all its leaves are already native.
    private static boolean requiresMemberCheck(final DataType type, final List<?> registered) {
        final DataType key = type instanceof final MapType map ? map.getKeyType() : null;
        final DataType member = type instanceof final MapType map ? map.getValueType() : ((ContainerType) type).getElementType();
        if (structuredMember(key) || structuredMember(member) || registered == null) {
            return true;
        }

        // Do not walk a large, flat list of ordinary values because an unrelated codec was registered.
        for (final Object entry : registered) {
            if (!(entry instanceof final TypeCodec<?> codec) || codec.accepts(type) || codec.accepts(member) || key != null && codec.accepts(key)) {
                return true;
            }
        }
        return false;
    }

    // Only a collection already normalized by value needs to bypass driver inference. A direct
    // bind of the very same Java type can still require the registry's application codecs.
    private record NativeParameter(Object value) {
    }

    // The driver can infer a broad codec from the Java type of a native member even if accepts(Object)
    // rejects it. This also applies to nested groups. Dispatch by value and write the converted members
    // with a native container codec so an inferred mapping cannot run twice.
    private static boolean overridesNativeMembers(final DataType type, final List<?> registered) {
        if (registered == null) {
            // A custom registry can even replace the primitive codecs. Consult it for each member.
            return true;
        } else if (registered.isEmpty()) {
            return false;
        }
        if (type instanceof final MapType map) {
            return overridesNativeMember(map.getKeyType(), registered) || overridesNativeMember(map.getValueType(), registered);
        }
        return overridesNativeMember(((ContainerType) type).getElementType(), registered);
    }

    private static boolean overridesNativeMember(final DataType type, final List<?> registered) {
        final boolean group = collectionType(type);
        if (!group && !(type instanceof UserDefinedType || type instanceof VectorType || type instanceof TupleType || type instanceof CustomType)) {
            return false; // The driver tries built-in scalar codecs first.
        }
        final Class<?> nativeType = javaTypeOf(type);
        for (final Object entry : registered) {
            if (entry instanceof final TypeCodec<?> codec && codec.accepts(type)
                    && (group || codec.getJavaType() != null && codec.getJavaType().getRawType().isAssignableFrom(nativeType))) {
                return true;
            }
        }
        return group && overridesNativeMembers(type, registered);
    }

    // The driver infers one codec per collection slot from its first member. An explicitly registered
    // container codec owns the input only if its generic arguments also accept the actual members.
    private static boolean requiresNativeValues(final CodecRegistry registry, final List<?> registered, final TypeCodec<?> selected, final DataType type,
            final Object value, final boolean checkNative) {
        if (selected != null && (registered == null || !registered.isEmpty())) {
            if (isWholeContainerCodec(registered, selected)) {
                return !hasCompatibleGroupCodec(registered, selected, type, value);
            }

            if (selected.getJavaType() != null) {
                return checkNative || mismatchedMember(registry, type, value, selected.getJavaType().getType());
            }
        }

        return checkNative || mismatchedMember(registry, type, value, null);
    }

    private static boolean isWholeContainerCodec(final List<?> registered, final TypeCodec<?> selected) {
        if (registered == null) {
            // An application TypeCodec can expose the same Java interface as an inferred codec.
            // Recognize the driver's own implementations via its public factories when the
            // registry cannot enumerate its registrations.
            return !RegisteredCodecs.DRIVER_CONTAINERS.contains(selected.getClass());
        }
        for (final Object codec : registered) {
            if (codec == selected) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasCompatibleGroupCodec(final List<?> registered, final TypeCodec<?> selected, final DataType type, final Object value) {
        return !incompatibleGroup(selected, value) || alternativeCodec(registered, selected, type, value) != null;
    }

    private static boolean incompatibleGroup(final TypeCodec<?> codec, final Object value) {
        return codec.getJavaType() != null && codec.getJavaType().getType() instanceof final ParameterizedType group && !membersMatch(group, value);
    }

    // Two codecs for List<A> and List<B> may both report a raw List match. When the first cannot encode
    // the members, keep registration order among those that can. A custom registry may hide this list.
    private static TypeCodec<Object> alternativeCodec(final List<?> registered, final TypeCodec<?> selected, final DataType type, final Object value) {
        if (registered != null) {
            for (final Object candidate : registered) {
                if (candidate instanceof final TypeCodec<?> codec && codec != selected && codec.accepts(type) && codecAccepts(codec, value)
                        && !incompatibleGroup(codec, value)) {
                    // The registry erases the Java argument. Only the exact value checked above is passed to this codec.
                    @SuppressWarnings("unchecked")
                    final TypeCodec<Object> accepted = (TypeCodec<Object>) codec;
                    return accepted;
                }
            }
        }
        return null;
    }

    private static TypeCodec<Object> explicitCodec(final List<?> registered, final TypeCodec<?> selected, final DataType type, final Object value) {
        if (selected == null || !isWholeContainerCodec(registered, selected) || !incompatibleGroup(selected, value)) {
            return null;
        }

        final TypeCodec<Object> alternative = alternativeCodec(registered, selected, type, value);
        if (alternative != null) {
            return alternative;
        }

        // A registered List<A> can target a CQL map. If it rejects the actual members,
        // handing that same list to the native map codec would fail inside its bridge cast.
        if (!javaTypeOf(type).isInstance(value)) {
            throw new CodecNotFoundException(type, GenericType.of(value.getClass()));
        }
        return CodecRegistry.DEFAULT.codecFor(type);
    }

    private static boolean mismatchedMember(final CodecRegistry registry, final DataType type, final Object value, final java.lang.reflect.Type expected) {
        if (value == null || type == null) {
            return false;
        }

        final java.lang.reflect.Type raw = expected instanceof final ParameterizedType parameterized ? parameterized.getRawType() : expected;
        if (raw instanceof final Class<?> javaClass && !javaClass.isInstance(value)) {
            return true;
        }

        if (!collectionType(type)) {
            final Class<?> nativeClass = javaTypeOf(type);
            final boolean nativeValue = nativeClass == null || nativeClass.isInstance(value);
            if (expected == null) {
                return !nativeValue;
            } else if (nativeValue) {
                // A Number codec sampled from an Integer must yield to the built-in BIGINT codec for a Long.
                return nativeClass != null && raw != nativeClass;
            }

            // A codec may also restrict accepts(Object) by value, even for instances of its own Java class.
            final TypeCodec<?> codec = registeredCodec(registry, type, value);
            return codec == null || codec.getJavaType() == null || !expected.equals(codec.getJavaType().getType());
        }

        final java.lang.reflect.Type[] arguments = expected instanceof final ParameterizedType parameterized ? parameterized.getActualTypeArguments() : null;
        if (value instanceof final Collection<?> collection && (type instanceof ListType || type instanceof SetType)) {
            if (type instanceof ListType && !(value instanceof List) || type instanceof SetType && !(value instanceof Set)) {
                return true;
            }

            final DataType elementType = ((ContainerType) type).getElementType();
            // As for map keys, compare set members after conversion. A single custom codec can collapse two values.
            final boolean checkCollisions = type instanceof SetType && collection.size() > 1;
            final java.lang.reflect.Type element = !checkCollisions && arguments != null && arguments.length == 1 ? arguments[0] : null;
            for (final Object member : collection) {
                if (mismatchedMember(registry, elementType, member, element)) {
                    return true;
                }
            }
        } else if (value instanceof final Map<?, ?> map && type instanceof final MapType mapType) {
            // A single registered key codec can write two distinct Java keys as the same CQL value.
            // Require native keys in multi-entry maps, including every component of a frozen collection key.
            final boolean checkCollisions = map.size() > 1;
            final java.lang.reflect.Type key = !checkCollisions && arguments != null && arguments.length == 2 ? arguments[0] : null;
            final java.lang.reflect.Type item = arguments != null && arguments.length == 2 ? arguments[1] : null;
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (mismatchedMember(registry, mapType.getKeyType(), entry.getKey(), key)
                        || mismatchedMember(registry, mapType.getValueType(), entry.getValue(), item)) {
                    return true;
                }
            }
        } else {
            // An application value or a different container kind requires its own registered codec.
            return true;
        }

        return false;
    }

    // Whether map is a field map of the UDT type colType: a Map with an entry named exactly (case-sensitively, by the internal
    // field name) after at least one of the UDT's fields. Only such a Map is written as the UDT where a column takes one (a UDT
    // column, or a UDT of a collection column): see toStructBindValue. An empty Map, a Map of other keys (a field name in another
    // case, a typo) and a Map that cannot hold String keys are none.
    private static boolean isUdtFieldMap(final DataType colType, final Map<?, ?> map) {
        return colType instanceof final UserDefinedType userType && !map.isEmpty() && hasUdtField(userType, exactUdtFields(map));
    }

    private static boolean hasUdtField(final UserDefinedType userType, final Map<?, ?> exactFields) {
        if (!exactFields.isEmpty()) {
            for (final CqlIdentifier fieldName : userType.getFieldNames()) {
                if (exactFields.containsKey(fieldName.asInternal())) {
                    return true;
                }
            }
        }

        return false;
    }

    // The CodecNotFoundException for a value that cannot be written as a UDT value: a field value of a type no codec writes for
    // the field (the driver's exception, its cause), or a Map that names none of the fields of the UDT it is given for (see
    // noFieldMap). It carries the CQL and Java type of its cause, and a message that names the field by its path from the UDT
    // being written ("inn.street" for the field street of the nested UDT field inn) and, once toStructBindValue has caught it, the
    // parameter.
    private static final class UdtFieldCodecNotFoundException extends CodecNotFoundException {
        private static final long serialVersionUID = 1L;

        private final String fieldPath; // null: the value of a UDT itself, not yet a field's
        private final String detail;
        private final String message;

        private UdtFieldCodecNotFoundException(final String fieldPath, final String detail, final String message, final CodecNotFoundException cause) {
            super(cause, cause.getCqlType(), cause.getJavaType());
            this.fieldPath = fieldPath;
            this.detail = detail;
            this.message = message;
        }

        // e, thrown for the value of the field fieldName of the UDT whose CQL text is udtCql, as that field's exception.
        static UdtFieldCodecNotFoundException ofField(final String fieldName, final String udtCql, final CodecNotFoundException e) {
            if (e instanceof final UdtFieldCodecNotFoundException inner) {
                final String path = inner.fieldPath == null ? fieldName : fieldName + "." + inner.fieldPath;

                return new UdtFieldCodecNotFoundException(path, inner.detail, "the value of UDT field '" + path + "' of " + udtCql + " " + inner.detail,
                        (CodecNotFoundException) inner.getCause());
            }

            final String detail = "has no codec (" + e.getMessage() + ")";

            return new UdtFieldCodecNotFoundException(fieldName, detail, "the value of UDT field '" + fieldName + "' of " + udtCql + " " + detail, e);
        }

        // The exception for map, given as a value of the UDT udt (whose CQL text is udtCql), which names none of its fields.
        static UdtFieldCodecNotFoundException noFieldMap(final DataType udt, final String udtCql, final Map<?, ?> map) {
            final String detail = "is a Map that names no field of " + udtCql
                    + " (field names are matched exactly; a UDT of null fields is written from a Map with a field mapped to null)";

            return new UdtFieldCodecNotFoundException(null, detail, "the value " + detail, new CodecNotFoundException(udt, GenericType.of(map.getClass())));
        }

        // This exception with prefix (the bind parameter it was thrown for) before its message.
        UdtFieldCodecNotFoundException withPrefix(final String prefix) {
            return new UdtFieldCodecNotFoundException(fieldPath, detail, prefix + message, (CodecNotFoundException) getCause());
        }

        @Override
        public String getMessage() {
            return message;
        }
    }

    // The IllegalArgumentException for a value a UDT field rejects (text that is not base64 for a blob field, a day outside the
    // range of a CQL date for a date field) or for two map keys written as the same key: thrown with the rejection's own message
    // (which names the field and its index in its UDT), then, passed up through each enclosing UDT field (setUdtFieldNamed), named
    // by the field's path from the UDT being written ("w.d"), and, once toStructBindValue has caught it, by the parameter.
    private static final class UdtFieldValueException extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        private final String fieldPath; // null: the rejection itself, not yet a field's
        private final String detail; // the rejection's own message
        private final String message;

        UdtFieldValueException(final String message, final Throwable cause) {
            this(null, message, message, cause);
        }

        private UdtFieldValueException(final String fieldPath, final String detail, final String message, final Throwable cause) {
            super(message, cause);
            this.fieldPath = fieldPath;
            this.detail = detail;
            this.message = message;
        }

        // e, thrown for the value of the field fieldName of the UDT whose CQL text is udtCql, as that field's exception.
        static UdtFieldValueException ofField(final String fieldName, final String udtCql, final UdtFieldValueException e) {
            final String path = e.fieldPath == null ? fieldName : fieldName + "." + e.fieldPath;

            return new UdtFieldValueException(path, e.detail, "the value of UDT field '" + path + "' of " + udtCql + " is rejected: " + e.detail, e.getCause());
        }

        // This exception with prefix (the bind parameter it was thrown for) before its message.
        UdtFieldValueException withPrefix(final String prefix) {
            return new UdtFieldValueException(fieldPath, detail, prefix + message, getCause());
        }

        @Override
        public String getMessage() {
            return message;
        }
    }

    // The ArithmeticException for an element of a vector field of a UDT out of the range of its integer element type, named as a
    // UdtFieldValueException is: by the field, then by its path from the UDT being written, then by the parameter.
    private static final class UdtFieldArithmeticException extends ArithmeticException {
        private static final long serialVersionUID = 1L;

        private final String fieldPath; // null: the rejection itself, not yet a field's
        private final String detail; // the rejection's own message
        private final String message;

        UdtFieldArithmeticException(final String message, final Throwable cause) {
            this(null, message, message, cause);
        }

        private UdtFieldArithmeticException(final String fieldPath, final String detail, final String message, final Throwable cause) {
            super(message);
            this.fieldPath = fieldPath;
            this.detail = detail;
            this.message = message;
            initCause(cause);
        }

        // This exception, thrown for the value of the field fieldName of the UDT whose CQL text is udtCql, as that field's.
        UdtFieldArithmeticException ofField(final String fieldName, final String udtCql) {
            final String path = fieldPath == null ? fieldName : fieldName + "." + fieldPath;

            return new UdtFieldArithmeticException(path, detail, "the value of UDT field '" + path + "' of " + udtCql + " is rejected: " + detail, getCause());
        }

        // This exception with prefix (the bind parameter it was thrown for) before its message.
        UdtFieldArithmeticException withPrefix(final String prefix) {
            return new UdtFieldArithmeticException(fieldPath, detail, prefix + message, getCause());
        }

        @Override
        public String getMessage() {
            return message;
        }
    }

    // Whether registry.codecFor(cqlType, value) certainly finds no codec that accepts value, decided without that lookup: value is
    // a Map for a UDT type, a non-empty collection whose first element is a non-empty Map for a list or set of a UDT, or a map
    // whose first key or value is a non-empty Map where its map type has a UDT (the field-map forms a UDT is read into: a Map
    // property, a UDTCodec<Map>), and no codec registered in registry accepts cqlType
    // and value. For such a value the registry's own codec inference always fails (it reads a Map at a UDT position as a CQL map,
    // a ClassCastException) or yields a codec that does not accept it, so its answer depends on the registered codecs alone, which
    // are asked here in its order. False when that cannot be decided (any other value, a registry of another class, registered
    // codecs that cannot be read, or one whose accepts check fails): the caller asks the registry, as before.
    // Avoid building a lookup exception for every nested field map. Results cannot be cached because a codec
    // may inspect the actual contents of the map or may have been registered since the previous lookup.
    private static boolean hasNoCodec(final CodecRegistry registry, final DataType cqlType, final Object value) {
        if (cqlType instanceof UserDefinedType) {
            if (!(value instanceof Map)) {
                return false;
            }
        } else if (cqlType instanceof ListType || cqlType instanceof SetType) {
            if (!(((ContainerType) cqlType).getElementType() instanceof UserDefinedType) || !(value instanceof final Collection<?> collection)
                    || collection.isEmpty() || !(collection.iterator().next() instanceof final Map<?, ?> first) || first.isEmpty()) {
                return false;
            }
        } else if (cqlType instanceof final MapType mapType) {
            // The registry infers a map's codec from its first entry: a non-empty Map as its key or value where the map type has
            // a UDT is read as a CQL map there (ClassCastException), whatever the other one is.
            if (!(value instanceof final Map<?, ?> map) || map.isEmpty()) {
                return false;
            }

            final Map.Entry<?, ?> first = map.entrySet().iterator().next();

            if (!(mapType.getKeyType() instanceof UserDefinedType && first.getKey() instanceof final Map<?, ?> key && !key.isEmpty())
                    && !(mapType.getValueType() instanceof UserDefinedType && first.getValue() instanceof final Map<?, ?> entryValue
                            && !entryValue.isEmpty())) {
                return false;
            }
        } else {
            return false;
        }

        return hasNoRegisteredCodec(RegisteredCodecs.of(registry), cqlType, value);
    }

    private static boolean hasNoRegisteredCodec(final List<?> registered, final DataType cqlType, final Object value) {
        if (registered == null) {
            return false;
        }

        try {
            for (final Object entry : registered) {
                // A different driver version may store wrappers. In that case rely on the registry itself.
                if (!(entry instanceof final TypeCodec<?> codec) || codec.accepts(cqlType) && codec.accepts(value)) {
                    return false;
                }
            }
        } catch (final RuntimeException e) {
            return false; // the registry's own lookup meets (and reports) the same failure
        }

        return true;
    }

    // Read access to the codecs registered in the driver's DefaultCodecRegistry (its userCodecs list, which its lookups check in
    // order before inferring a codec), for hasNoCodec. The fields are resolved once; where they cannot be (another driver version,
    // a security manager), and for a registry of any other class, a subclass that overrides a part of the lookup (which may look
    // codecs up otherwise), or one built with other built-in (primitive) codecs than the driver's own (which the lookup checks
    // first, by the CQL type's protocol code), of(...) is null and every lookup is left to the registry. (CodecRegistry.DEFAULT,
    // the registry of a detached type, is a subclass that only refuses register.)
    private static final class RegisteredCodecs {
        private static final Class<?> DEFAULT_REGISTRY_CLASS = classOrNull("com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry");
        private static final java.lang.reflect.Field USER_CODECS = cachingRegistryField("userCodecs", List.class);
        private static final java.lang.reflect.Field PRIMITIVE_CODECS = cachingRegistryField("primitiveCodecs", TypeCodec[].class);
        private static final Object[] DRIVER_PRIMITIVE_CODECS = driverPrimitiveCodecs();
        private static final Set<Class<?>> DRIVER_CONTAINERS = Set.of(TypeCodecs.listOf(TypeCodecs.INT).getClass(), TypeCodecs.setOf(TypeCodecs.INT).getClass(),
                TypeCodecs.mapOf(TypeCodecs.INT, TypeCodecs.INT).getClass());
        private static final Set<String> LOOKUP_METHOD_NAMES = Set.of("codecFor", "inspectType", "inferJavaTypeFromCqlType", "inferCqlTypeFromValue",
                "createCodec", "getCachedCodec", "matches");

        // Whether a registry class looks codecs up as DefaultCodecRegistry does: that class, or a subclass declaring none of the
        // methods of the lookup. Decided once per class.
        private static final ClassValue<Boolean> STOCK_LOOKUP = new ClassValue<>() {
            @Override
            protected Boolean computeValue(final Class<?> type) {
                if (DEFAULT_REGISTRY_CLASS == null || !DEFAULT_REGISTRY_CLASS.isAssignableFrom(type)) {
                    return Boolean.FALSE;
                }

                try {
                    for (Class<?> cls = type; cls != DEFAULT_REGISTRY_CLASS; cls = cls.getSuperclass()) {
                        for (final Method method : cls.getDeclaredMethods()) {
                            if (LOOKUP_METHOD_NAMES.contains(method.getName())) {
                                return Boolean.FALSE;
                            }
                        }
                    }
                } catch (final RuntimeException | LinkageError e) {
                    return Boolean.FALSE;
                }

                return Boolean.TRUE;
            }
        };

        private static Class<?> classOrNull(final String className) {
            try {
                return Class.forName(className, false, CodecRegistry.class.getClassLoader());
            } catch (final ClassNotFoundException | LinkageError | RuntimeException e) {
                return null;
            }
        }

        // The field name of CachingCodecRegistry, made accessible, or null when it is not there with a type assignable to type.
        private static java.lang.reflect.Field cachingRegistryField(final String name, final Class<?> type) {
            try {
                final Class<?> cachingRegistry = classOrNull("com.datastax.oss.driver.internal.core.type.codec.registry.CachingCodecRegistry");

                if (DEFAULT_REGISTRY_CLASS == null || cachingRegistry == null || !cachingRegistry.isAssignableFrom(DEFAULT_REGISTRY_CLASS)) {
                    return null;
                }

                final java.lang.reflect.Field field = cachingRegistry.getDeclaredField(name);

                if (!type.isAssignableFrom(field.getType())) {
                    return null;
                }

                field.setAccessible(true);

                return field;
            } catch (final NoSuchFieldException | RuntimeException e) {
                logger.debug("The codecs of the driver's codec registry are not readable; every codec lookup asks the registry", e);
                return null;
            }
        }

        // The driver's own built-in codecs (CodecRegistryConstants.PRIMITIVE_CODECS), with which a DefaultCodecRegistry is built by
        // default, or null when they cannot be read.
        private static Object[] driverPrimitiveCodecs() {
            try {
                final Class<?> constants = classOrNull("com.datastax.oss.driver.internal.core.type.codec.registry.CodecRegistryConstants");

                return constants == null ? null : (Object[]) constants.getField("PRIMITIVE_CODECS").get(null);
            } catch (final ReflectiveOperationException | RuntimeException e) {
                return null;
            }
        }

        // The registered codecs of registry, or null when they cannot be read or the registry looks codecs up otherwise (see
        // above). The live list: read, never changed.
        static List<?> of(final CodecRegistry registry) {
            if (registry == CodecRegistry.DEFAULT) {
                return List.of(); // The read-only registry of a detached type has no application codecs.
            }
            if (USER_CODECS == null || PRIMITIVE_CODECS == null || DRIVER_PRIMITIVE_CODECS == null || registry == null
                    || !STOCK_LOOKUP.get(registry.getClass())) {
                return null;
            }

            try {
                final Object[] primitiveCodecs = (Object[]) PRIMITIVE_CODECS.get(registry);

                // A registry built with other built-in codecs (new DefaultCodecRegistry(name, codecs...)) may have one for a UDT,
                // list or set type that its lookup checks before the registered ones.
                if (primitiveCodecs != DRIVER_PRIMITIVE_CODECS && !java.util.Arrays.equals(primitiveCodecs, DRIVER_PRIMITIVE_CODECS)) {
                    return null;
                }

                return (List<?>) USER_CODECS.get(registry);
            } catch (final IllegalAccessException | RuntimeException e) {
                return null;
            }
        }
    }

    /**
     * Returns whether the default codec, or a registered scalar/bean codec, accepts a non-null single parameter without conversion,
     * for the single-parameter disambiguation of {@code bindStatement}: a container (a {@code Collection}, {@code Map} or array) is
     * offered to the column's default codec only, as it may be a positional or named parameter bundle. A value already unpacked
     * as one column's value is checked by {@link #acceptsBindValue(DataType, Object)} instead.
     *
     * @throws RuntimeException if the default codec cannot be resolved, or codec lookup or an acceptance callback fails
     *         other than because no value-specific codec is registered
     */
    private boolean acceptsParameter(final DataType colType, final Object value) throws RuntimeException {
        final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

        if (defaultCodec != null && codecAccepts(defaultCodec, value)) {
            return true;
        }

        // Containers can represent positional or named parameter bundles; do not infer a scalar codec for them.
        if (value instanceof Collection || value instanceof Map || value.getClass().isArray()) {
            return false;
        }

        return acceptsScalarCodec(colType, value);
    }

    /**
     * Returns whether a non-null value that is one column's value (an unpacked positional or named value, an SP parameter, or a
     * value wrapper's content) is bound without conversion: the column's default codec or a codec registered for the column type
     * and the value accepts it ({@code codecFor(colType, value)}, as the driver selects the codec when it binds the value), a
     * {@code Collection}, {@code Map} or array included, for a {@code list} or {@code set} column as for any other: only a value
     * no registered codec accepts is converted (an array, or a {@code Set} for a {@code list} column, into the column's
     * collection).
     *
     * @throws RuntimeException if the default codec cannot be resolved, or codec lookup or an acceptance callback fails
     *         other than because no value-specific codec is registered
     */
    private boolean acceptsBindValue(final DataType colType, final Object value) throws RuntimeException {
        // WHY: acceptsParameter never offers a container to a registered codec (it may be a parameter bundle there), so a
        // Map or List bound to a text column with a registered MappingCodec<String, Map> was converted to abacus's JSON text
        // instead, although a codec registered for the value takes precedence over that conversion (see prepareStatement).
        final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

        if (defaultCodec != null && codecAccepts(defaultCodec, value)) {
            return true;
        }

        // WHY: the registry is asked for every value, a container (array, Collection, Map) included, on every bind. Failed
        // container lookups used to be remembered per value shape (its class and its first element's class) to save the
        // exception the registry builds for a miss, which made a bind depend on the binds before it: a codec whose
        // accepts(Object) looks at more than that shape (a text codec accepting a List only if every element is a String) was
        // skipped for ["a", "b"] after a miss for ["a", 1], and a codec registered after a miss was not used. A value is
        // accepted or converted the same way whatever was bound before.
        // Even for a list or set, a later registration can accept the original array or collection.
        // Converting it after only a by-type lookup would bypass that codec.
        return acceptsScalarCodec(colType, value);
    }

    // codec.accepts(value), with a collection or map value whose first element (key or value) is null not accepted: a collection
    // codec passes that element to its element codec's accepts(Object), which may reject a null with NullPointerException (the
    // driver 3 codecs all do). Such a value has no element to match a codec by.
    private static boolean codecAccepts(final TypeCodec<?> codec, final Object value) {
        try {
            return codec.accepts(value);
        } catch (final NullPointerException e) {
            if (value instanceof Collection || value instanceof Map) {
                return false;
            }

            throw e;
        }
    }

    private boolean acceptsScalarCodec(final DataType colType, final Object value) {
        if (codecRegistry == null) {
            return false;
        }

        try {
            if (hasNoCodec(codecRegistry, colType, value)) {
                // A UDT's field map (or a list or set of them) no codec is registered for: no lookup, which builds an exception.
                return false;
            }

            // WHY: the codec must accept the value itself. For an EMPTY collection or map the registry infers the Java type from
            // the column's CQL type and returns the column's own codec without checking the value's class, so an empty Set for a
            // list<text> column, an empty List for a set<text> one, or an empty Map for a set, list, UDT or tuple column was bound
            // raw and failed when encoded (ClassCastException) instead of being converted to the column's type.
            final TypeCodec<Object> codec = codecRegistry.codecFor(colType, value);

            return codec != null && codecAccepts(codec, value);
        } catch (final CodecNotFoundException e) {
            return false;
        } catch (final IllegalArgumentException | ClassCastException | NullPointerException e) {
            // WHY: for a collection or map value no registered codec accepts, the registry infers the codec from its first
            // element (key and value): it rejects a null one (IllegalArgumentException "Can't infer list codec because the first
            // element is null"), and casts the column type to the container type it expects (ClassCastException for a List bound
            // to a text column). Such a value has no codec of its own; it is converted (or reported by the driver) like any other.
            if (value instanceof Collection || value instanceof Map) {
                return false;
            }

            throw e;
        }
    }

    /**
     * Returns the cached prepared statement for {@code cql}, preparing (and caching) it on a miss. A closed cache is
     * treated as a miss: the statement is prepared without being cached. Any other {@link IllegalStateException} raised by
     * the cache propagates.
     *
     * @throws RuntimeException if the driver cannot prepare the CQL or the session is closed
     * @throws IllegalStateException if the statement cache fails for a reason other than being closed
     */
    private PreparedStatement getOrPrepareStatement(final String cql) throws RuntimeException {
        // The cache is only an optimization. The pool also closes itself from its own JVM shutdown hook, after which get/put
        // throw IllegalStateException; CQL executed by an application's shutdown hook must still run (uncached) then.
        // WHY: only a CLOSED cache is a miss. Swallowing every IllegalStateException hid any other cache failure (the driver 3
        // executor's getCachedStatement/cacheStatement rethrow unless the pool is closed); the two executors now agree.
        final boolean cacheable = cql.length() <= POOLABLE_LENGTH;
        // Capture the keyspace once for both caches, even when the query bypasses our length-limited pool.
        final CqlIdentifier keyspace = currentKeyspace();
        final Object cacheKey = cacheable && keyspace != null ? new PreparedStatementKey(keyspace, cql) : cql;
        PreparedStatement preStmt = null;

        if (cacheable && !preparedStatementPool.isClosed()) {
            try {
                final PoolableAdapter<PreparedStatement> wrapper = preparedStatementPool.get(cacheKey);

                if (wrapper != null) {
                    preStmt = wrapper.value();
                }
            } catch (final IllegalStateException e) {
                if (!preparedStatementPool.isClosed()) {
                    throw e;
                }

                // Closed concurrently: a cache miss.
            }
        }

        if (preStmt == null) {
            preStmt = prepare(cql, keyspace);

            if (cacheable && !preparedStatementPool.isClosed()) {
                try {
                    preparedStatementPool.put(cacheKey, Poolable.wrap(preStmt));
                } catch (final IllegalStateException e) {
                    if (!preparedStatementPool.isClosed()) {
                        throw e;
                    }

                    // Closed concurrently: use the statement uncached.
                }
            }
        }

        return preStmt;
    }

    /**
     * @throws IllegalArgumentException if {@code query} is null
     * @throws RuntimeException if the session is closed or the driver cannot prepare {@code query}
     */
    @Override
    protected PreparedStatement prepare(final String query) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);

        return prepare(query, currentKeyspace());
    }

    private CqlIdentifier currentKeyspace() {
        final java.util.Optional<CqlIdentifier> keyspace = session.getKeyspace();
        return keyspace == null ? null : keyspace.orElse(null);
    }

    private PreparedStatement prepare(final String query, final CqlIdentifier keyspace) {
        if (logger.isDebugEnabled()) {
            logger.debug("Preparing CQL: {}", query);
        }

        if (keyspace == null) {
            return session.prepare(query);
        }

        // The driver's own cache keys prepare(String) by query alone. Include the keyspace in the statement
        // so a USE cannot reuse the previous keyspace's prepared id. Older protocols only support routing
        // metadata, which also distinguishes cache entries while the session selects the server-side keyspace.
        final ProtocolVersion version = session.getContext().getProtocolVersion();
        final var statement = SimpleStatement.builder(query);
        if (version == ProtocolVersion.V5 || version == ProtocolVersion.V6) {
            statement.setKeyspace(keyspace);
        } else {
            statement.setRoutingKeyspace(keyspace);
        }

        return session.prepare(statement.build());
    }

    /**
     * Binds the values as they are (no conversion), after rejecting a {@link LocalDate} outside the range of a CQL {@code date}
     * ({@code -5877641-06-23} to {@code +5881580-07-11}) for a {@code date} column, or among the elements, keys or values of a
     * {@code Collection}, {@code Object[]} or {@code Map} for a {@code list}, {@code set} or {@code map} of dates, which the
     * driver's date codec would store as another day.
     *
     * @throws IllegalArgumentException if {@code preStmt} is null, or a {@code LocalDate} for a {@code date} is out of that range
     * @throws CodecNotFoundException if no codec accepts the supplied container kind and member types. When the
     *         driver's codec inference throws a {@code ClassCastException} for the wrong kind, it is kept as the cause
     * @throws RuntimeException if encoding fails or the driver rejects the configured statement settings
     */
    @Override
    protected BoundStatement bind(final PreparedStatement preStmt, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(preStmt, cs.preStmt);

        // WHY: every bind path ends here (positional, named, bean and Map parameters, SP and batch rows), with each value in the
        // form the driver encodes, so this is where a LocalDate bound without conversion is range-checked (see checkDateRange).
        Map<Integer, TypeCodec<Object>> overrides = null;
        ColumnDefinitions variables = null;
        if (parameters != null) {

            for (int i = 0; i < parameters.length; i++) {
                final Object supplied = parameters[i];
                final Object parameter = supplied instanceof final NativeParameter normalized ? normalized.value() : supplied;

                if (mayHoldDate(parameter)) {
                    if (variables == null && (variables = preStmt.getVariableDefinitions()) == null) {
                        break;
                    }

                    if (i >= variables.size()) {
                        break;
                    }

                    final ColumnDefinition variable = variables.get(i);
                    final DataType colType = variable == null ? null : variable.getType();
                    final ColumnDefinitions vars = variables;
                    final int index = i;

                    checkDateRange(colType, parameter, colType, true, () -> describeParameter(vars, null, index));
                    if ((parameter instanceof Map || parameter instanceof Collection) && collectionType(colType)) {
                        final TypeCodec<Object> override;
                        if (supplied instanceof NativeParameter) {
                            // Only the executor's own arrays contain this marker. bindValues copies a caller's array on change.
                            parameters[i] = parameter;
                            override = CodecRegistry.DEFAULT.codecFor(colType);
                        } else {
                            override = parameterCodecOverride(colType, parameter);
                        }
                        if (override != null) {
                            if (overrides == null) {
                                overrides = new HashMap<>();
                            }
                            overrides.put(i, override);
                        }
                    }
                }
            }
        }

        final BoundStatement stmt;

        try {
            stmt = overrides == null ? (parameters == null ? preStmt.bind() : preStmt.bind(parameters))
                    : bindExplicit(preStmt, variables, parameters, overrides);
        } catch (final ClassCastException e) {
            throw containerCodecNotFound(preStmt, parameters, overrides, e);
        }

        return configStatement(stmt);
    }

    private TypeCodec<Object> parameterCodecOverride(final DataType type, final Object value) {
        if (codecRegistry == null) {
            return null;
        }

        final List<?> registered = RegisteredCodecs.of(codecRegistry);
        final TypeCodec<Object> selected = hasNoRegisteredCodec(registered, type, value) ? null : registeredCodec(codecRegistry, type, value);
        return explicitCodec(registered, selected, type, value);
    }

    // Binding null as a placeholder would still call the default codec's encode(null), which may fail or
    // have side effects. Set the values once on a builder and apply statement settings to its immutable result.
    private BoundStatement bindExplicit(final PreparedStatement prepared, final ColumnDefinitions variables, final Object[] parameters,
            final Map<Integer, TypeCodec<Object>> overrides) {
        if (parameters.length > variables.size()) {
            throw new IllegalArgumentException(
                    "Too many variables for bound statement: expected at most " + variables.size() + " but got " + parameters.length);
        }

        final BoundStatementBuilder builder = prepared.boundStatementBuilder();
        for (int i = 0; i < parameters.length; i++) {
            final Object parameter = parameters[i];
            if (parameter instanceof final Token token) {
                builder.setToken(i, token);
                continue;
            }

            TypeCodec<Object> codec = overrides.get(i);
            if (codec == null) {
                final DataType type = variables.get(i).getType();
                codec = parameter == null ? codecRegistry.codecFor(type) : codecRegistry.codecFor(type, parameter);
            }
            builder.set(i, parameter, codec);
        }
        return builder.build();
    }

    // The exception to throw for a ClassCastException raised by the driver's bind: a CodecNotFoundException (with that exception as
    // its cause) naming the Collection or Map parameter whose codec LOOKUP failed with it, or whose inferred codec does not accept
    // it and failed to encode it, or e itself when it has another origin.
    // WHY: for a Collection or Map value no codec accepts, the driver infers a codec from the value's kind and casts the column
    // type to the container type it expects, so a List bound to a tuple, UDT or map column, or a Map to a UDT column that it is
    // no field map of or to an int column, failed with a bare ClassCastException that named neither the column type nor the
    // value, where the documented failure of a value the driver cannot encode is its CodecNotFoundException (which the driver 3
    // executor's driver throws for the same values, and a UDT field reports: see udtFieldCodec).
    // WHY: the driver's steps are repeated in its order (for each value: look its codec up, then encode it), and the walk ends at
    // the first value that fails either step, which is where the driver failed. Looking only for a Collection or Map whose lookup
    // fails blamed a later Map parameter for the ClassCastException that a registered codec's encode had thrown for an earlier
    // one; such an exception (a codec's own failure) is rethrown as it is.
    private RuntimeException containerCodecNotFound(final PreparedStatement preStmt, final Object[] parameters, final Map<Integer, TypeCodec<Object>> overrides,
            final ClassCastException e) {
        final ColumnDefinitions variables = codecRegistry == null || parameters == null ? null : preStmt.getVariableDefinitions();

        if (variables != null) {
            final com.datastax.oss.driver.api.core.context.DriverContext context = session.getContext();
            final ProtocolVersion contextVersion = context == null ? null : context.getProtocolVersion();
            final ProtocolVersion protocolVersion = contextVersion == null ? ProtocolVersion.DEFAULT : contextVersion;

            for (int i = 0, size = Math.min(parameters.length, variables.size()); i < size; i++) {
                final Object parameter = parameters[i];
                final ColumnDefinition variable = variables.get(i);

                if (parameter == null || parameter instanceof Token) {
                    // Encoded without a codec lookup by the value (the column's default codec; a token's own codec).
                    continue;
                } else if (variable == null || variable.getType() == null) {
                    return e;
                }

                final TypeCodec<Object> codec;

                try {
                    final TypeCodec<Object> override = overrides == null ? null : overrides.get(i);
                    codec = override == null ? codecRegistry.codecFor(variable.getType(), parameter) : override;
                } catch (final ClassCastException lookupFailure) {
                    return parameter instanceof Collection || parameter instanceof Map
                            ? new CodecNotFoundException(e, variable.getType(), GenericType.of(parameter.getClass()))
                            : e;
                } catch (final RuntimeException lookupFailure) {
                    return e;
                }

                try {
                    codec.encode(parameter, protocolVersion);
                } catch (final ClassCastException encodeFailure) {
                    // WHY: for an EMPTY Collection or Map (an empty Map for a UDT column) the driver infers the column type's own
                    // codec (an empty value tells it nothing) without asking whether that codec accepts the value, and the codec's
                    // cast fails: the driver has no codec for the value, as for a Map that names no field of the UDT, which fails
                    // the lookup. A codec that accepts the value and fails itself is rethrown as it is.
                    return (parameter instanceof Collection || parameter instanceof Map) && !acceptsSafely(codec, parameter)
                            ? new CodecNotFoundException(e, variable.getType(), GenericType.of(parameter.getClass()))
                            : e;
                } catch (final RuntimeException encodeFailure) {
                    return e;
                }
            }
        }

        return e;
    }

    // codec.accepts(value), with a codec that fails to answer (its element codec's accepts rejecting an element) read as not
    // accepting the value.
    private static boolean acceptsSafely(final TypeCodec<?> codec, final Object value) {
        try {
            return codec.accepts(value);
        } catch (final RuntimeException e) {
            return false;
        }
    }

    /**
     * Applies this executor's {@code StatementSettings} to the supplied statement and returns the
     * configured statement.
     *
     * <p>Only settings that were explicitly supplied are applied; each unset setting leaves the
     * driver default in place. Because driver 4.x statements are immutable, every {@code setXxx}
     * returns a new instance — hence the result must be used in place of the argument rather than
     * relying on mutation.</p>
     *
     * @param <T> the concrete driver statement type
     * @param stmt the statement to configure; may be null when no setting is applied
     * @return the configured statement, which may be a different instance than {@code stmt}
     * @throws IllegalArgumentException if {@code stmt} is null and at least one setting is configured
     */
    protected <T extends Statement<T>> T configStatement(T stmt) throws IllegalArgumentException {
        if (settings != null) {
            N.checkArgNotNull(stmt, cs.stmt);

            if (settings.consistency() != null) {
                stmt = stmt.setConsistencyLevel(settings.consistency());
            }

            if (settings.serialConsistency() != null) {
                stmt = stmt.setSerialConsistencyLevel(settings.serialConsistency());
            }

            if (settings.fetchSize() != null) {
                stmt = stmt.setPageSize(settings.fetchSize());
            }

            if (settings.timeout() != null) {
                stmt = stmt.setTimeout(settings.timeout());
            }

            if (settings.traceQuery() != null) {
                stmt = stmt.setTracing(settings.traceQuery());
            }
        }

        return stmt;
    }

    /**
     * @throws IllegalArgumentException if {@code targetClass} or {@code rs} is null, or a single-value target does not match the result column
     *         count
     * @throws RuntimeException if fetching rows, converting columns, or assigning bean properties fails
     */
    @Override
    protected <T> List<T> toList(final Class<T> targetClass, final ResultSet rs) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return toList(rs, targetClass);
    }

    /**
     * @throws IllegalArgumentException if {@code rs} is null
     * @throws RuntimeException if fetching rows or converting a column to a target property type fails
     */
    @Override
    protected Dataset extractData(final Class<?> targetClass, final ResultSet rs) throws IllegalArgumentException, RuntimeException {
        return extractData(rs, targetClass);
    }

    @Override
    protected <T> T readRow(final Class<T> targetClass, final Row row) throws IllegalArgumentException, RuntimeException {
        return readSingleRow(targetClass, row);
    }

    @Override
    protected <T> Function<Row, T> createRowMapper(final Class<T> rowClass) {
        // A raw-row class (Row.class, Object.class or another supertype of Row) maps a row to itself, as toList returns it, so
        // findFirst/stream/list(Object.class, ...) give the Row, not a one-column row's value (see readSingleRow).
        if (rowClass != null && rowClass.isAssignableFrom(Row.class)) {
            return row -> {
                N.checkArgNotNull(row, cs.row);
                return rowClass.cast(row);
            };
        }

        return new Function<>() {
            private volatile Function<Row, T> mapper;

            /**
             * @throws RuntimeException if the row does not match the target type, a column cannot be read or converted, or a mapped bean cannot
             *         be populated
             */
            @Override
            public T apply(final Row row) throws RuntimeException {
                N.checkArgNotNull(row, cs.row);
                Function<Row, T> current = mapper;

                if (current == null) {
                    current = createRowMapper(rowClass, row.getColumnDefinitions());
                    mapper = current;
                }

                return current.apply(row);
            }
        };
    }

    /**
     * Adapts a {@code (ColumnDefinitions, Row)} mapper to a plain {@code Function<Row, T>} that passes each row's own column
     * definitions ({@link Row#getColumnDefinitions()}) with it.
     *
     * <p>The rows of one result set do not always share their definitions: driver 4 builds new ones for every response that
     * carries result metadata, so a later page (after a schema change, for example) may have other columns or the same ones in
     * another order (see {@code SameColumns}). The returned function keeps no state and may be shared.</p>
     *
     * @param <T> the mapped result type
     * @param rowMapper the mapper invoked with each row's column definitions and the row
     * @return a row-only function that supplies the column definitions on the mapper's behalf
     * @throws IllegalArgumentException if {@code rowMapper} is {@code null}
     */
    protected <T> Function<Row, T> createRowMapper(final BiFunction<ColumnDefinitions, Row, T> rowMapper) throws IllegalArgumentException {
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return row -> {
            N.checkArgNotNull(row, cs.row);
            return rowMapper.apply(row.getColumnDefinitions(), row);
        };
    }

    /**
     * @return the converted first column; a {@code NULL} column becomes the default value of {@code targetClass}: the
     *         primitive default, an empty value for Optional/Nullable/OptionalInt-like types, or {@code null} for a
     *         wrapper or other reference type
     * @throws IllegalArgumentException if {@code row} or {@code targetClass} is null
     * @throws RuntimeException if the first column cannot be read or converted to {@code targetClass}
     */
    @Override
    protected <T> T readFirstColumn(final Row row, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(row, cs.row);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return decodeValue(row.getObject(0), targetClass);
    }

    /**
     * Reads the only row and maps it to the requested Java type.
     *
     * @param targetClass the Java type for the row
     * @param resultSet the rows to consume
     * @return the mapped row, or {@code null} when there are no rows; for a single-value {@code targetClass}, a
     *         {@code NULL} column yields the default value of {@code targetClass} (the primitive default for a primitive class
     *         token, an empty value for Optional/Nullable/OptionalInt-like types, or {@code null} for a wrapper or other
     *         reference type)
     * @throws IllegalArgumentException if {@code resultSet} is null
     * @throws RuntimeException if fetching a row fails or its columns cannot be mapped to {@code targetClass}
     * @throws DuplicateResultException if {@code resultSet} contains more than one row
     */
    @Override
    protected <T> T fetchOnlyOne(final Class<T> targetClass, final ResultSet resultSet)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        N.checkArgNotNull(resultSet, cs.resultSet);

        final Iterator<Row> iter = resultSet.iterator();

        if (!iter.hasNext()) {
            return null;
        }

        final Row row = iter.next();

        if (iter.hasNext()) {
            throw new DuplicateResultException();
        }

        return readRow(targetClass, row);
    }

    // setUdtField, with a UdtFieldCodecNotFoundException or UdtFieldValueException for the field's value (a Map below it naming no
    // field of its UDT, a value a field below it rejects) reported as that field's, its path from cqlType extended by the field (see
    // ofField); with namePath (a value bound to a column) so is any other CodecNotFoundException, at every depth below the column.
    // Without it the driver's or a registered codec's own CodecNotFoundException propagates unchanged, as a UDTCodec documents it.
    // WHY: the driver's exception for a value of the wrong type for its field ("[INT <-> java.lang.Long]") named neither the
    // parameter nor the field, and the rejection of a Map for a nested UDT not the path to it.
    // WHY: namePath reaches every nested UDT (setUdtField passes it through toDriverStructValue), not only the column UDT's own
    // fields: a value of the wrong type for inn.street was reported as field 'inn', and a value a field rejects (text that is not
    // base64, a day out of the date range) named neither the path nor the parameter.
    private static void setUdtFieldNamed(final UserDefinedType cqlType, final UdtValue udtValue, final int index, final Object value, final boolean namePath,
            final AttachmentPoint inherited) throws IllegalArgumentException, RuntimeException {
        try {
            if (inherited == null) {
                setUdtField(cqlType, udtValue, index, value, namePath);
            } else {
                writeUdtField(cqlType, udtValue, index, value, namePath, inherited);
            }
        } catch (final CodecNotFoundException e) {
            if (!namePath && !(e instanceof UdtFieldCodecNotFoundException)) {
                throw e;
            }

            throw UdtFieldCodecNotFoundException.ofField(cqlType.getFieldNames().get(index).asInternal(), cqlType.asCql(false, true), e);
        } catch (final ValueWrappers.CyclicWrapperException cycle) {
            throw UdtFieldValueException.ofField(cqlType.getFieldNames().get(index).asInternal(), cqlType.asCql(false, true),
                    new UdtFieldValueException(cycle.getMessage(), cycle));
        } catch (final UdtFieldValueException e) {
            throw UdtFieldValueException.ofField(cqlType.getFieldNames().get(index).asInternal(), cqlType.asCql(false, true), e);
        } catch (final UdtFieldArithmeticException e) {
            throw e.ofField(cqlType.getFieldNames().get(index).asInternal(), cqlType.asCql(false, true));
        }
    }

    /**
     * Sets one UDT field, with the same fallbacks as ordinary binding when no registered codec accepts the value: a {@code byte[]}
     * or base64 text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}) for a BLOB field, a {@link Date}/{@link Calendar}
     * for a TIME field, and for a TIMESTAMP field any value that
     * {@link #convertValue(Object, Class)} turns into an {@link Instant}: a {@link java.time.LocalDateTime} (in the JVM default
     * time zone), a {@link LocalDate} (the start of that day in the JVM default time zone), a {@link java.time.ZonedDateTime} or
     * {@link java.time.OffsetDateTime}, and also a {@code Date},
     * {@code java.sql.Timestamp}, {@code Calendar} or {@code Long} (epoch milliseconds), as the same value bound to a
     * {@code timestamp} column is converted. Empty text sets the field to {@code null}, as it binds {@code NULL} to a
     * {@code timestamp} column. A value the conversion rejects (other text that is not an instant, whitespace-only text included)
     * and a number that is not a whole number
     * of milliseconds within the {@code long} range (see {@link CassandraValues#isLossyEpochMillis(Object, long)}; a {@code timestamp} column
     * rejects the same numbers) fail with the driver's original {@link CodecNotFoundException}. A wrapper value
     * ({@code Optional}, {@code Nullable}, {@code Holder}, ...) that no registered codec accepts is set as its content. A
     * {@code Map} for a nested UDT field that no codec accepts, and the {@code Map} elements, keys and values for a UDT of a
     * collection field, are written as that UDT (see {@link #toDriverStructValue}): encoded by a codec the UDT's
     * registry holds for the {@code Map}, or else field by field from the entries named after the fields, as a
     * {@code UDTCodec<Map>} writes one, provided the {@code Map} names at least one field of that UDT; one that names none (an
     * empty {@code Map} too) fails with a {@code CodecNotFoundException} (see
     * {@link #toDriverStructValue}). Any
     * other {@code Collection} or {@code Map} (also a wrapper's content) that no codec accepts, an empty one of the wrong kind
     * included (an empty {@code Set} for a {@code list<text>} field, an empty {@code Map} for a {@code list} field), fails with a
     * {@code CodecNotFoundException} too (see {@link #udtFieldCodec(CodecRegistry, DataType, Object)}); a collection of the other
     * kind for a {@code list} or {@code set} of a UDT ({@code Set} of {@code UdtValue}s for a {@code list<frozen<udt>>} field) is
     * copied into the field's kind. A {@code List}, {@code Set} or array (not {@code byte[]}) for a {@code vector} field, or for a
     * {@code vector} element, key or value of a collection field, is written as the {@code CqlVector} of its elements converted to
     * the element type (see {@link #toVectorBindValue}); a lossy element is rejected with an {@code IllegalArgumentException}.
     *
     * @param namePath whether a {@code CodecNotFoundException} for the value of a field of a nested UDT is reported with the field's
     *        path (a value bound to a column, see {@link #setUdtFieldNamed})
     * @throws IllegalArgumentException if text for a BLOB field is not valid base64, or a {@link LocalDate} for a DATE field (or in
     *         a list, set or map of dates) is outside the range of a CQL {@code date} (see {@link #checkDateRange}),
     *         a member converts to CQL {@code NULL}, or distinct map keys convert to the same key
     * @throws ArithmeticException if an element of a {@code vector} field is out of the range of its integer element type (the
     *         message names the field, and below this field its path)
     * @throws RuntimeException if no codec supports the field value, the value cannot be encoded, or the field index is invalid
     */
    private static void setUdtField(final UserDefinedType cqlType, final UdtValue udtValue, final int index, final Object value, final boolean namePath)
            throws IllegalArgumentException, RuntimeException {
        writeUdtField(cqlType, udtValue, index, value, namePath, cqlType.getAttachmentPoint());
    }

    private static void writeUdtField(final UserDefinedType cqlType, final UdtValue udtValue, final int index, final Object value, final boolean namePath,
            final AttachmentPoint point) throws IllegalArgumentException, RuntimeException {
        if (value == null) {
            udtValue.setToNull(index);
        } else {
            final DataType fieldType = cqlType.getFieldTypes().get(index);
            final CodecRegistry registry = point.getCodecRegistry();
            final boolean container = value instanceof Collection || value instanceof Map;

            // Avoid constructing a codec lookup exception for ordinary UDT field maps with no registration.
            if (hasNoCodec(registry, fieldType, value) && tryStructuredField(cqlType, udtValue, index, fieldType, value, namePath, point)) {
                return;
            }

            TypeCodec<Object> fieldCodec;

            try {
                fieldCodec = udtFieldCodec(registry, fieldType, value);
            } catch (final CodecNotFoundException e) {
                final Object unwrapped = isObjectWrapper(value)
                        ? ValueWrappers.unwrap(value,
                                nested -> isObjectWrapper(nested) && writeWrappedField(cqlType, udtValue, index, fieldType, registry, nested))
                        : primitiveOptionalValue(value);

                if (unwrapped != NOT_A_WRAPPER) {
                    // The stopping predicate has already encoded an accepted intermediate wrapper exactly once.
                    if (!isObjectWrapper(unwrapped)) {
                        writeUdtField(cqlType, udtValue, index, unwrapped, namePath, point);
                    }

                    return;
                }

                if ((container
                        && (fieldType instanceof UserDefinedType || collectionType(fieldType) && requiresMemberCheck(fieldType, RegisteredCodecs.of(registry))
                                && (hasStructuredMember(fieldType) || javaTypeOf(fieldType).isInstance(value)))
                        || (container || isNonByteArray(value)) && fieldType instanceof VectorType)
                        && tryStructuredField(cqlType, udtValue, index, fieldType, value, namePath, point)) {
                    return;
                }

                final int protocolCode = fieldType.getProtocolCode();

                if (value instanceof final byte[] bytes && protocolCode == ProtocolConstants.DataType.BLOB) {
                    // Preserve any registered byte[] codec; otherwise use the driver's native BLOB representation.
                    udtValue.setByteBuffer(index, ByteBuffer.wrap(bytes));
                    return;
                } else if (value instanceof final CharSequence chars && isBlobTextClass(value.getClass()) && protocolCode == ProtocolConstants.DataType.BLOB) {
                    // WHY: the same rule as text bound to a blob column (toBindValue): a String, StringBuilder or StringBuffer is base64,
                    // decoded into a buffer positioned at 0, and text that is not base64 is rejected with a message naming the field
                    // (this failed with CodecNotFoundException, while the column path bound an empty blob).
                    final byte[] bytes;

                    try {
                        bytes = Strings.base64Decode(chars.toString());
                    } catch (final IllegalArgumentException decodeFailure) {
                        throw new UdtFieldValueException("Cannot set text to UDT field '" + cqlType.getFieldNames().get(index).asInternal() + "' (index "
                                + index + ") of CQL type blob: the text is not valid base64 (" + decodeFailure.getMessage() + ")", decodeFailure);
                    }

                    udtValue.setByteBuffer(index, ByteBuffer.wrap(bytes));
                    return;
                } else if ((value instanceof Date || value instanceof Calendar) && protocolCode == ProtocolConstants.DataType.TIME) {
                    // Match ordinary TIME binding for legacy temporal values after registered codec lookup fails.
                    // Serialization stays outside this catch so a registered codec's failure is never replaced by a fallback.
                    udtValue.setLocalTime(index, convertValue(value, LocalTime.class));
                    return;
                } else if (protocolCode == ProtocolConstants.DataType.TIMESTAMP) {
                    // WHY: match ordinary TIMESTAMP binding (convertValue) for every value the driver has no codec for: the java.time
                    // date-time types, and also Date, java.sql.Timestamp, Calendar and Long (epoch milliseconds), which bound to a
                    // timestamp column convert but as a UDT field failed with CodecNotFoundException. Reject ByteBuffer and a number
                    // that is not a whole number of milliseconds within the long range (fractional, NaN, infinite or overflowing:
                    // see isLossyEpochMillis; toBindValue rejects the same numbers for a timestamp column) with the driver's original
                    // CodecNotFoundException.
                    final Instant instant;

                    try {
                        instant = convertValue(value, Instant.class);
                    } catch (final ClassCastException | IllegalArgumentException | ArithmeticException | ParsingException
                            | java.time.DateTimeException conversionFailure) {
                        e.addSuppressed(conversionFailure);
                        throw e;
                    }

                    if (instant == null) {
                        // WHY: empty text converts to null; it was rejected here (CodecNotFoundException) while the same text
                        // bound to a timestamp column binds NULL, as such a field also did in earlier versions. Set the field to null.
                        udtValue.setToNull(index);
                        return;
                    } else if (value instanceof Number && isLossyEpochMillis(value, instant.toEpochMilli())) {
                        throw e;
                    }

                    udtValue.setInstant(index, instant);
                    return;
                }

                throw e;
            }

            // A successful lookup can still describe just the first element. Preserve an explicit
            // whole-container codec, but normalize mixed values before an inferred codec sees them.
            if (container && collectionType(fieldType)) {
                final List<?> registered = RegisteredCodecs.of(registry);
                if (requiresMemberCheck(fieldType, registered)) {
                    if (requiresNativeValues(registry, registered, fieldCodec, fieldType, value, overridesNativeMembers(fieldType, registered))
                            && tryStructuredField(cqlType, udtValue, index, fieldType, value, namePath, point)) {
                        return;
                    }

                    final TypeCodec<Object> override = explicitCodec(registered, fieldCodec, fieldType, value);
                    if (override != null) {
                        fieldCodec = override;
                    }
                }
            }

            // WHY: a LocalDate for a date field (or in a list, set or map of dates) is encoded by the driver's date codec, which
            // wraps a day outside the int range; reject it as a date column does (see checkDateRange).
            if (mayHoldDate(value)) {
                checkDateRange(fieldType, value, fieldType, false,
                        () -> "UDT field '" + cqlType.getFieldNames().get(index).asInternal() + "' (index " + index + ")");
            }

            udtValue.set(index, value, fieldCodec);
        }
    }

    private static Object toVectorFieldValue(final UserDefinedType cqlType, final int index, final VectorType vectorType, final Object value) {
        final DataType fieldType = cqlType.getFieldTypes().get(index);
        try {
            return toVectorBindValue(value, vectorType, null, null, index);
        } catch (final IllegalArgumentException conversionFailure) {
            throw new UdtFieldValueException("Cannot set " + valueClassName(value) + " value to UDT field '" + cqlType.getFieldNames().get(index).asInternal()
                    + "' (index " + index + ") of CQL type " + fieldType.asCql(false, true) + ": " + conversionFailure.getMessage(), conversionFailure);
        } catch (final ArithmeticException overflow) {
            // An element out of the range of an integer element type: named by the field (and, passed up, its path and the
            // parameter), as a lossy element is; still an ArithmeticException, as for an integer column.
            throw new UdtFieldArithmeticException(
                    "Cannot set " + valueClassName(value) + " value to UDT field '" + cqlType.getFieldNames().get(index).asInternal() + "' (index " + index
                            + ") of CQL type " + fieldType.asCql(false, true) + ": an element is out of the range of its type (" + overflow.getMessage() + ")",
                    overflow);
        }
    }

    private static boolean writeWrappedField(final UserDefinedType cqlType, final UdtValue udtValue, final int index, final DataType fieldType,
            final CodecRegistry registry, final Object value) {
        final TypeCodec<Object> codec;
        try {
            codec = udtFieldCodec(registry, fieldType, value);
        } catch (final CodecNotFoundException e) {
            return false;
        }

        // Keep encoding outside the lookup catch. An exception from a registered serializer is not a codec miss.
        checkDateRange(fieldType, value, fieldType, false, () -> "UDT field '" + cqlType.getFieldNames().get(index).asInternal() + "' (index " + index + ")");
        udtValue.set(index, value, codec);
        return true;
    }

    // A detached UDT builder has no session. Carry the enclosing registry and protocol into its children
    // without attaching or otherwise mutating caller-owned schema objects. A null owner denotes a column.
    private record StructBinding(AttachmentPoint point, UserDefinedType owner, boolean namePath, ColumnDefinitions variables,
            Map<Integer, String> namedParameters, int index, boolean checkNative) {

        Object vector(final VectorType type, final Object value) {
            final Object result = owner == null ? toVectorBindValue(value, type, variables, namedParameters, index)
                    : toVectorFieldValue(owner, index, type, value);
            return result == null ? value : result;
        }
    }

    private static boolean tryStructuredField(final UserDefinedType owner, final UdtValue target, final int index, final DataType fieldType, final Object value,
            final boolean namePath, final AttachmentPoint point) {
        if (containsDate(fieldType)) {
            checkDateRange(fieldType, value, fieldType, false, () -> "UDT field '" + owner.getFieldNames().get(index).asInternal() + "' (index " + index + ")");
        }
        final boolean checkNative = collectionType(fieldType) && overridesNativeMembers(fieldType, RegisteredCodecs.of(point.getCodecRegistry()));
        final Object converted = toDriverStructValue(value, fieldType, new StructBinding(point, owner, namePath, null, null, index, checkNative));
        if (checkNative) {
            final TypeCodec<Object> nativeCodec = CodecRegistry.DEFAULT.codecFor(fieldType);
            target.set(index, converted, nativeCodec);
            return true;
        } else if (converted == value) {
            return false;
        }

        writeUdtField(owner, target, index, converted, namePath, point);
        return true;
    }

    // Use a registered codec's bytes, even for a subgroup inside a mixed collection. For example, validating
    // UDT map keys must not bypass the codec for each list of UDTs on the value side of that map.
    private static Object registeredStructValue(final AttachmentPoint point, final DataType type, final Object value, final boolean hasFallback) {
        final CodecRegistry registry = point.getCodecRegistry();
        final List<?> registered = RegisteredCodecs.of(registry);
        // A registry can contain unrelated codecs. Avoid constructing a lookup exception for each
        // ordinary vector array or nested group when none of those codecs accepts it.
        TypeCodec<Object> codec = registry == null || hasNoRegisteredCodec(registered, type, value) ? null : registeredCodec(registry, type, value);
        if (codec != null && collectionType(type)) {
            if (!isWholeContainerCodec(registered, codec)) {
                return value;
            }
            if (incompatibleGroup(codec, value)) {
                codec = alternativeCodec(registered, codec, type, value);
            }
        }
        if (codec == null) {
            // The driver can infer a codec by class even after its accepts(Object) rejected this member.
            // Only pass the value on if it is native or the caller knows how to convert it.
            if (!hasFallback) {
                throw new CodecNotFoundException(type, GenericType.of(value.getClass()));
            }
            return value;
        }

        final TypeCodec<?> nativeCodec = type instanceof final UserDefinedType udt ? TypeCodecs.udtOf(udt) : CodecRegistry.DEFAULT.codecFor(type);
        if (codec == nativeCodec) {
            return value;
        }
        final ProtocolVersion version = point.getProtocolVersion();
        final ProtocolVersion protocol = version == null ? ProtocolVersion.DEFAULT : version;
        // A native collection codec decodes CQL NULL as an empty collection. Preserve the distinction
        // until the caller can tell whether this value occupies a nullable field or a required member.
        final ByteBuffer bytes = codec.encode(value, protocol);
        return bytes == null ? null : nativeCodec.decode(bytes, protocol);
    }

    private static Object toDriverMember(final Object value, final DataType type, final StructBinding binding) {
        final Object member = toDriverStructValue(value, type, binding);
        // Leave actual null inputs to the driver's usual diagnostics. For a non-null application
        // value, report the codec failure before a set or map can silently merge its result.
        if (member == null && value != null) {
            throw new UdtFieldValueException("a collection member of type " + type.asCql(false, true) + " cannot encode to CQL NULL", null);
        }
        // Reject a non-null UDT or vector collection member that neither a codec nor field-map/vector
        // conversion turned into its native driver value; leaving it unencoded lets the driver infer
        // a container codec from the first valid element and fail with a raw ClassCastException later.
        if (member != null
                && ((type instanceof UserDefinedType && !(member instanceof UdtValue)) || (type instanceof VectorType && !(member instanceof CqlVector)))) {
            throw new CodecNotFoundException(type, GenericType.of(member.getClass()));
        }
        return member;
    }

    /**
     * Converts collection members, UDTs and vectors to their native driver representations.
     * A registered codec must accept the value itself. For a detached UDT, the session or enclosing UDT supplies that codec.
     * An array or collection for a vector is converted element by element (see {@link #toVectorBindValue}).
     * A {@code Map} for a UDT is that UDT, encoded by a codec the UDT's registry holds for it and the {@code Map} (a registered
     * {@code MappingCodec<UdtValue, Map>}, for example; a codec that does not accept the {@code Map} is not used), or else, if it
     * has an entry named after at least one of the UDT's fields (see {@link #isUdtFieldMap(DataType, Map)}), built field by field,
     * each field set from the entry named exactly after it ({@code null} without one), as a {@code UDTCodec<Map>} writes one; a
     * collection or map whose CQL type holds a UDT is a copy with its elements, keys and values so converted, or {@code value}
     * itself when none changed: an {@code ArrayList} for a {@code list} type, keeping every element (also of a {@code Set} given for
     * it), a {@code LinkedHashSet} for a {@code set} type (elements written as equal UDTs are one element, as in any set), and a
     * {@code LinkedHashMap} for a {@code map} type, in the value's iteration order. Native values without an override
     * are kept. Entries of the {@code Map} that name no field are ignored. Names match the field's internal spelling and case.
     *
     * <p>A {@code Map} that no codec accepts and that names none of the UDT's fields (an empty one included) is rejected at every
     * depth (a nested UDT field, the fields of that UDT, ...), except that when bound directly to a
     * column (see {@link #toStructBindValue}) such a {@code Map} where the column itself takes the UDT (the column's UDT, or a UDT
     * element, key or value of its collection) is returned unchanged, for the driver to reject.</p>
     *
     * @param binding the registry and error context of this parameter or UDT field
     * @throws CodecNotFoundException if a field or collection member has neither a codec nor a conversion, or a
     *         {@code Map} below the column names no field of its UDT (the message names the field by its path)
     * @throws IllegalArgumentException if a field rejects its value (see {@link #setUdtField}), a member converts
     *         to CQL {@code NULL}, or distinct map keys convert to the same key
     * @throws RuntimeException if a nested field value cannot be set, or a registered codec fails to encode the {@code Map}
     */
    private static Object toDriverStructValue(final Object value, final DataType cqlType, final StructBinding binding) throws RuntimeException {
        if (value == null || cqlType == null) {
            return value;
        } else if (cqlType instanceof final VectorType vectorType) {
            if (value instanceof CqlVector && !binding.checkNative()) {
                return value;
            }

            final boolean components = value instanceof Collection || isNonByteArray(value);
            final Object registered = registeredStructValue(binding.point(), vectorType, value, components || value instanceof CqlVector);
            if (registered != value) {
                return registered;
            }

            return components ? binding.vector(vectorType, value) : value;
        } else if (cqlType instanceof final UserDefinedType userType) {
            if (value instanceof UdtValue && !binding.checkNative()) {
                return value;
            }

            final AttachmentPoint own = userType.getAttachmentPoint();
            final AttachmentPoint point = own == null || own == AttachmentPoint.NONE ? binding.point() : own;
            final Object registered = registeredStructValue(point, userType, value, value instanceof UdtValue || value instanceof Map);
            if (registered != value || !(value instanceof final Map<?, ?> map)) {
                return registered;
            }

            // WHY: a Map that names none of the UDT's fields (an empty one, a field name in another case, a typo) is no value of it:
            // written field by field it silently stored a UDT of NULL fields over the one in the row. Where a COLUMN takes the UDT it
            // is left as it is, and the driver rejects it; at any other depth (a nested UDT field, a UDT element, key or value of a
            // collection field) it is rejected here. A UDT read into a Map names every field (a null one too), so it is written back.
            final Map<?, ?> fields = stableLookup(exactUdtFields(map));
            if (!hasUdtField(userType, fields)) {
                if (binding.owner() == null) {
                    return value;
                }

                throw UdtFieldCodecNotFoundException.noFieldMap(userType, userType.asCql(false, true), map);
            }

            final UdtValue nested = userType.newValue();
            final List<CqlIdentifier> fieldNames = userType.getFieldNames();

            for (int i = 0, size = fieldNames.size(); i < size; i++) {
                setUdtFieldNamed(userType, nested, i, fields.get(fieldNames.get(i).asInternal()), binding.namePath(), point);
            }

            return nested;
        } else if (!collectionType(cqlType)) {
            final Class<?> nativeClass = javaTypeOf(cqlType);
            final boolean nativeValue = nativeClass == null || nativeClass.isInstance(value);
            if (!binding.checkNative() && nativeClass != null && nativeValue) {
                return value;
            }
            return registeredStructValue(binding.point(), cqlType, value, nativeValue);
        }

        // Lists and sets are interchangeable sequences here. Only a matching application
        // codec can convert a sequence to a map or a map to a sequence, including at nested levels.
        final Object registered = registeredStructValue(binding.point(), cqlType, value, matchesContainerKind(cqlType, value));
        if (registered != value) {
            return registered;
        } else if (value instanceof final Collection<?> collection && cqlType instanceof final ContainerType container) {
            final DataType elementType = container.getElementType();
            // Use the CQL type here. Two distinct field maps can produce equal UDTs, and a list
            // must keep both of them even when the caller supplied a Set.
            final boolean setType = cqlType instanceof SetType;
            final Collection<?> converted = convertElements(collection, setType, element -> toDriverMember(element, elementType, binding));

            if (converted == collection) {
                if (setType && !(collection instanceof Set)) {
                    // For a flat scalar UDT field (e.g. set<int>), keep wrong-kind rejection independent of unrelated registered codecs.
                    if (binding.owner() != null && !structuredMember(elementType) && cqlType.equals(binding.owner().getFieldTypes().get(binding.index()))) {
                        throw new CodecNotFoundException(cqlType, GenericType.of(collection.getClass()));
                    }
                    return new LinkedHashSet<>(collection);
                } else if (cqlType instanceof ListType && !(collection instanceof List)) {
                    if (binding.owner() != null && !structuredMember(elementType) && cqlType.equals(binding.owner().getFieldTypes().get(binding.index()))) {
                        throw new CodecNotFoundException(cqlType, GenericType.of(collection.getClass()));
                    }
                    return new ArrayList<>(collection);
                }
            }

            return converted;
        } else if (value instanceof final Map<?, ?> map && cqlType instanceof final MapType mapType) {
            final Map<Object, Object> converted = N.newLinkedHashMap(map.size());
            boolean changed = false;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object driverKey = toDriverMember(entry.getKey(), mapType.getKeyType(), binding);
                final Object driverValue = toDriverMember(entry.getValue(), mapType.getValueType(), binding);
                changed |= driverKey != entry.getKey() || driverValue != entry.getValue();

                // Check size so null values count too. Report the entry index without
                // formatting application keys or retaining a second map of originals.
                final int index = converted.size();
                converted.put(driverKey, driverValue);
                if (converted.size() == index) {
                    throw new UdtFieldValueException("two map keys are both written as the key of entry " + index + " of " + mapType.asCql(false, true)
                            + ", so one of their entries would be lost", null);
                }
            }

            return changed ? converted : value;
        }

        return value;
    }

    // The codec registry holds for cqlType and value, or null when it has none (a failed inference included) or the codec it
    // returns does not accept value.
    // WHY: for an EMPTY map the registry infers the Java type from the CQL type and returns the UDT's own UdtValue codec without
    // checking the value (see acceptsScalarCodec), so an empty Map for a UDT (a nested UDT field, or a UDT element, key or value
    // of a collection field) was encoded by it and failed with ClassCastException instead of taking the rule of a Map with no
    // entry named after a field (see toDriverStructValue).
    private static TypeCodec<Object> registeredCodec(final CodecRegistry registry, final DataType cqlType, final Object value) {
        try {
            final TypeCodec<Object> codec = registry.codecFor(cqlType, value);

            return codec != null && codecAccepts(codec, value) ? codec : null;
        } catch (final CodecNotFoundException | IllegalArgumentException | ClassCastException e) {
            return null;
        }
    }

    // registry.codecFor(fieldType, value), with a Collection or Map value no codec accepts reported as a CodecNotFoundException.
    // WHY: for such a value the registry infers a codec from its first element (key and value): it casts the field type to
    // the container type it expects (ClassCastException for a List or Map for a text field, a List for a map or set field) and
    // rejects a null first element (IllegalArgumentException). setUdtField's fallbacks (unwrapping, the blob, time and timestamp
    // rules) apply only to a CodecNotFoundException, so Optional.of(List.of(1)) for a text field, which earlier versions reported
    // as that exception, failed with ClassCastException after the unwrapping, and a bare List with it as well. Any other
    // exception, and one for a value of another kind, propagates.
    // WHY: a codec returned for a Collection or Map value must also accept it. For an EMPTY collection or map, and for one whose
    // first element (key or value) is an empty map for a UDT, the registry infers the Java type from the CQL type and returns
    // the field's own codec without checking the value (see acceptsScalarCodec), so an empty Map for a nested UDT field, a list
    // whose first element is an empty Map for a list<frozen<udt>> field, and an empty Set for a list<text> field (an empty List
    // for a set<int> field, an empty Map for a list field) were encoded by it and failed with ClassCastException or
    // IllegalArgumentException instead of taking the CodecNotFoundException fallbacks (a Map for a UDT is written field by field).
    private static TypeCodec<Object> udtFieldCodec(final CodecRegistry registry, final DataType fieldType, final Object value) {
        try {
            final TypeCodec<Object> codec = registry.codecFor(fieldType, value);

            if ((value instanceof Collection || value instanceof Map) && !codecAccepts(codec, value)) {
                throw new CodecNotFoundException(fieldType, GenericType.of(value.getClass()));
            }

            return codec;
        } catch (final IllegalArgumentException | ClassCastException e) {
            if (value instanceof Collection || value instanceof Map) {
                throw new CodecNotFoundException(e, fieldType, GenericType.of(value.getClass()));
            }

            throw e;
        }
    }

    /**
     * Abstract base class for creating custom User Defined Type (UDT) codecs.
     *
     * <p>This class provides a framework for encoding and decoding Cassandra UDTs to/from Java objects.
     * Subclasses must implement the abstract conversion methods between {@link UdtValue} and the
     * target Java type {@code T}: {@link #serialize(Object)} (Java &rarr; UDT) and
     * {@link #deserialize(UdtValue)} (UDT &rarr; Java). The driver-facing {@link #encode} and
     * {@link #decode} methods delegate to these abstract methods via the underlying
     * {@link TypeCodecs#udtOf udt-of} codec.</p>
     *
     * <p>Note that the positional collection mapping described on {@link #create(UserDefinedType, Class)}
     * is a property of the codec that factory returns; a hand-written subclass supplies its own
     * {@code serialize} and is not bound by it. A raw {@link UdtValue} passed to {@link #encode} or {@link #format} is handed
     * to the driver's own UDT codec unchanged, which bypasses a subclass's {@code serialize(T)} when {@code T} is a supertype of
     * the driver value (for example a {@code UDTCodec<Object>}).</p>
     *
     * @param <T> the Java type to encode/decode
     */
    public abstract static class UDTCodec<T> implements TypeCodec<T> {

        private final UserDefinedType cqlType;
        private final GenericType<T> javaType;
        private final TypeCodec<UdtValue> udtValueTypeCodec;

        /**
         * Constructs a {@code UDTCodec} bound to the given UDT definition and target Java class.
         *
         * @param cqlType the Cassandra User Defined Type this codec serializes against
         * @param javaClazz the Java class this codec marshals to/from {@code cqlType}
         * @throws IllegalArgumentException if {@code cqlType} or {@code javaClazz} is {@code null}, or {@code javaClazz} is a primitive type
         */
        protected UDTCodec(final UserDefinedType cqlType, final Class<T> javaClazz) throws IllegalArgumentException {
            N.checkArgNotNull(cqlType, cs.userType);
            N.checkArgNotNull(javaClazz, cs.javaClazz);
            if (javaClazz.isPrimitive()) {
                throw new IllegalArgumentException("Primitive class is not supported for UDTCodec: " + javaClazz.getName());
            }

            this.cqlType = cqlType;
            javaType = GenericType.of(javaClazz);
            udtValueTypeCodec = TypeCodecs.udtOf(cqlType);
        }

        /**
         * Creates a new instance of a UDTCodec for the specified User Defined Type (UDT) and Java class.
         *
         * <p>This method generates a custom codec for mapping a Cassandra UDT to a Java class.
         * The codec handles serialization and deserialization between the UDT and the Java object.
         * It is particularly useful for working with complex UDTs in Cassandra.</p>
         *
         * <p>When {@code javaClazz} is a {@link Collection} type, values are mapped positionally in UDT
         * field order. A collection may omit trailing fields, which remain {@code null}; a collection with
         * more elements than the UDT has fields is rejected.
         * Sequenced maps and collections preserve field order. A bidirectional {@code ImmutableBiMap}
         * requires distinct field values.</p>
         *
         * <p>When {@code javaClazz} is a {@link Map} type, a value is written from the entries keyed by the exact (internal)
         * field names, a missing field being written as {@code null} and other entries ignored, and decodes to a map keyed
         * by the field names, each field value as a {@code Map<String, Object>} bean property of the UDT holds it: a nested UDT
         * (also one in a collection field) is its own field map (a {@code LinkedHashMap}), which, like any {@code Map} no codec
         * accepts for a nested UDT field, is written back as that UDT field by field. When it is a bean class, each field is bound to the property of that name (matched
         * case-insensitively or in its snake_case form, as {@link CassandraExecutor#toEntity(Row, Class)} matches a column)
         * or to the property declaring it as its {@code @Column} name. A field without a matching property is written as
         * {@code null} and ignored when decoding; a read-only (for example getter-only) property is written from its getter
         * but ignored when decoding. A field value decoded into a bean property is converted as
         * {@link CassandraExecutor#toEntity(Row, Class)} converts a column value, including the elements of a collection or map
         * field read into a parameterized collection, map or object-array property.</p>
         *
         * <p>An entity property that holds a bean value of this codec (or a collection of them) must be annotated with
         * {@code @Column} for the entity operations to write and read it: a bean-typed property without it is a sub-entity, which
         * an entity {@code insert} or {@code update} and a query selecting all properties leave out without an error (see
         * <i>Entity-to-CQL mapping</i> in {@link CassandraExecutorBase}).</p>
         *
         * <p>A {@code byte[]} field value is accepted for a CQL {@code blob}. A registered codec for that
         * Java type takes precedence; otherwise the bytes are wrapped in a {@link ByteBuffer} for the
         * driver's standard BLOB codec. A {@code String}, {@code StringBuilder} or {@code StringBuffer} field value for a {@code blob}
         * is likewise accepted as base64 text, as such text bound to a {@code blob} column is: it is decoded into the field's
         * bytes, and text that is not valid base64 is rejected with an {@link IllegalArgumentException}. Blob fields decoded into
         * {@code byte[]} bean properties are
         * copied from the buffer's remaining bytes, and those decoded into {@code String} bean properties are the base64 text of
         * those bytes.</p>
         *
         * <p>A CQL {@code time} field accepts the driver's native {@link LocalTime}, as well as {@link Date}
         * (including {@code java.sql.Time} and {@code java.sql.Timestamp}) and {@link Calendar} values.
         * Registered codecs take precedence, and failures from their serializers propagate unchanged. If no
         * registered codec accepts a {@code Date} or {@code Calendar} value, it is converted to {@code LocalTime}
         * the same way ordinary parameter binding converts it. Unlike ordinary binding, ISO time strings and
         * epoch-millisecond numbers are rejected unless a registered codec accepts them. Dates use the JVM default
         * zone captured when Abacus's {@link com.landawn.abacus.type.AbstractTemporalType} is initialized;
         * calendars use their own zone. Milliseconds are preserved, and {@code Timestamp} values retain
         * nanoseconds. Maps and collections decode TIME fields to {@code LocalTime}. Bean properties of {@code Date}
         * (including {@code java.sql.Time} and {@code java.sql.Timestamp}), {@code Calendar}, and the zoned or local
         * {@code java.time} date-time types receive that time of day on 1970-01-01 in the current JVM default zone. A
         * {@code Date} or {@code Calendar} written from such a property therefore reads back with the same local time of day
         * while the JVM default zone is unchanged; the date part is not stored. The {@code java.time} date-time types are not
         * accepted when writing a TIME field unless a registered codec accepts them. {@code java.sql.Time} properties retain
         * millisecond precision and {@code Timestamp} properties nanoseconds.</p>
         *
         * <p>A CQL {@code timestamp} field accepts the driver's native {@link Instant}. If no registered codec accepts another
         * value, it is converted to an {@code Instant} as a value bound to a {@code timestamp} column is: a
         * {@code LocalDateTime} or {@code LocalDate} in the JVM default zone (a {@code LocalDate} as the start of that day), a
         * {@code ZonedDateTime} or {@code OffsetDateTime} as the instant it denotes, a {@link Date} (including
         * {@code java.sql.Timestamp}) or {@link Calendar} as its instant, a {@code Long} (or another whole number) as epoch
         * milliseconds, and ISO-8601 instant text; empty text is {@code null} (as it binds {@code NULL} to a {@code timestamp}
         * column); a value that conversion rejects (whitespace-only text included) and a number with a fractional
         * part, {@code NaN}, infinite or beyond the {@code long} range fail with the driver's {@link CodecNotFoundException} (the
         * same numbers bound to a {@code timestamp} column are rejected with {@link IllegalArgumentException}). Maps and
         * collections decode TIMESTAMP fields to {@code Instant}; bean properties receive the instant converted as a
         * {@code timestamp} column is read (a {@code java.time} property in the JVM default zone).</p>
         *
         * <p>A field value in a wrapper ({@code java.util.Optional}, {@code OptionalInt}, {@code OptionalLong} or
         * {@code OptionalDouble}, an abacus {@code Optional}, {@code Nullable}, primitive {@code Optional} or {@code Holder})
         * that no registered codec accepts is written as its content by these rules, and as {@code null} when it is empty, as
         * such a wrapper bound to a column is.</p>
         *
         * <p>Collection fields admit mixed registered and native values, including scalars, UDTs and vectors.
         * A registered codec for the complete collection takes precedence when its declared members match.
         * Otherwise each converted member uses its own registered codec before the field-map and vector conversions.
         * A mapping between a sequence and a map requires a compatible codec, including for nested values.
         * A detached nested UDT inherits the enclosing registry. A codec can encode the entire field as CQL
         * {@code NULL}. Collection elements, map keys and map values must each encode to a non-null value.
         * If the executor encounters a null result or duplicate map keys while converting members, it throws
         * {@link IllegalArgumentException}. A codec encoding the collection directly reports its own errors.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UserDefinedType userType = session.getMetadata()
         *     .getKeyspace("my_keyspace")
         *     .flatMap(ks -> ks.getUserDefinedType("my_udt"))
         *     .orElseThrow(() -> new IllegalArgumentException("UDT not found"));
         *
         * UDTCodec<MyClass> codec = UDTCodec.create(userType, MyClass.class); // returns a codec marshaling MyClass to/from the UDT
         * }</pre>
         *
         * <p>The returned codec rejects unsupported Java types and collections with more elements than UDT
         * fields when encoding or decoding a non-null value. A {@code Map} (the value of a {@code Map} codec, or one given for a
         * nested UDT field or a UDT member of a collection field) that has no registered codec is written as its UDT only if it
         * names at least one of that UDT's fields (exactly, case-sensitively); one that names none, an empty one included, is
         * rejected with a {@link CodecNotFoundException} whose message names the field, instead of being written as a UDT of
         * {@code null} fields. A {@code Map} this codec decodes names every field, so it is encoded back.</p>
         *
         * @param <T> the type of the Java class to map the UDT to
         * @param userType the Cassandra User Defined Type to map
         * @param javaClazz the Java class to map the UDT to
         * @return a new instance of {@link UDTCodec} for the specified UDT and Java class
         * @throws IllegalArgumentException if {@code userType} or {@code javaClazz} is {@code null}, or {@code javaClazz} is a primitive type
         */
        public static <T> UDTCodec<T> create(final UserDefinedType userType, final Class<T> javaClazz) throws IllegalArgumentException {
            return new UDTCodec<>(userType, javaClazz) {
                private volatile List<String> fieldNames;

                private List<String> fieldNames() {
                    List<String> result = fieldNames;

                    if (result == null) {
                        result = udtFieldNames(userType);
                        fieldNames = result;
                    }

                    return result;
                }

                /**
                 * @throws IllegalArgumentException if the UDT value is non-null and the configured Java type is neither a collection, map, nor bean,
                 *         or a map or collection type rejects a field value (a {@code NULL} field in a {@code ConcurrentHashMap} or an
                 *         {@code ArrayBlockingQueue}, or values a {@code TreeSet} cannot compare, for example)
                 * @throws RuntimeException if reading a UDT field, creating the target object, or assigning a bean property fails
                 */
                @Override
                protected T deserialize(final UdtValue udtValue) throws IllegalArgumentException, RuntimeException {
                    if (udtValue == null) {
                        return null;
                    }

                    final int size = userType.getFieldNames().size();

                    if (Collection.class.isAssignableFrom(javaClazz)) {
                        final Collection<Object> coll = RowContainers.newSizedCollection(javaClazz, size);
                        final List<String> fieldNames = fieldNames();

                        for (int i = 0; i < size; i++) {
                            addRowValue(coll, "Field", fieldNames.get(i), udtValue.getObject(i));
                        }

                        return RowContainers.finish(coll, javaClazz);
                    } else if (Map.class.isAssignableFrom(javaClazz)) {
                        final Map<String, Object> map = newUdtMap(javaClazz, size);
                        final List<String> fieldNames = fieldNames();

                        final List<DataType> fieldTypes = userType.getFieldTypes();

                        // Fields are read by position: the driver's getObject(String) treats the name as CQL (case-insensitive
                        // unless quoted), so of two fields differing only by case both would read the first one's value.
                        // WHY: each field value as a UDT read into a Map<String, Object> property holds it (untypedStructValue):
                        // a nested UDT, also one in a collection field, is its own field map, where the raw UdtValue made a registered
                        // UDTCodec<Map> read the same UDT otherwise than the unregistered path and the driver 3 executor. serialize
                        // (setUdtField) writes such a map back as that UDT.
                        for (int i = 0; i < size; i++) {
                            putRowValue(map, "Field", fieldNames.get(i), untypedStructValue(udtValue.getObject(i), fieldTypes.get(i)));
                        }

                        checkMapSize(map, size);
                        return RowContainers.finish(map, javaClazz);
                    } else if (isStructBeanClass(javaClazz)) {
                        return javaClazz.cast(readUdtBean(udtValue, userType, ContainerTypes.boundedBeanType(N.typeOf(javaClazz)), false));
                    } else {
                        throw new IllegalArgumentException(
                                "Invalid Java class type: " + ClassUtil.getCanonicalClassName(javaClazz) + ". Expected: Collection, Map, or Bean class");
                    }
                }

                /**
                 * @throws IllegalArgumentException if the non-null value has an unsupported Java type, a collection has more elements than UDT
                 *         fields, a field rejects its value (text that is not valid base64 for a {@code blob} field, a day outside the
                 *         range of a CQL {@code date}), a member converts to CQL {@code NULL}, or distinct map keys convert
                 *         to the same key
                 * @throws CodecNotFoundException if a field value has no codec (the driver's or a registered codec's own
                 *         exception), or a {@code Map} (the value itself, or one for a nested UDT, at any depth) names no field of
                 *         its UDT (the message names the field by its path)
                 * @throws RuntimeException if reading a bean property, resolving a field codec, or encoding a field value fails
                 */
                @Override
                protected UdtValue serialize(final T value) throws IllegalArgumentException, RuntimeException {
                    if (value == null) {
                        return null;
                    }

                    final UdtValue udtValue = newUDTValue();

                    // WHY: dispatch on the codec's declared class javaClazz, as deserialize must (it has no value to inspect), so
                    // encode accepts exactly the shapes decode produces. Earlier versions dispatched on the value's runtime class: a
                    // UDTCodec<Object> encoded a List or Map value field by field, yet decoding it threw "Invalid Java class type".
                    if (Collection.class.isAssignableFrom(javaClazz)) {
                        final Collection<?> coll = (Collection<?>) value;

                        if (coll.size() > userType.getFieldNames().size()) {
                            throw new IllegalArgumentException("Collection size cannot exceed UDT field count: expected at most "
                                    + userType.getFieldNames().size() + " but got " + coll.size());
                        }

                        int idx = 0;

                        for (final Object val : coll) {
                            setUdtFieldNamed(userType, udtValue, idx++, val, false, null);
                        }
                    } else if (Map.class.isAssignableFrom(javaClazz)) {
                        final Map<?, ?> map = (Map<?, ?>) value;

                        // WHY: a Map that names none of the UDT's fields (an empty one, a field name in another case, a typo) was
                        // written as a UDT of NULL fields, silently replacing the stored one; it is rejected, as at every depth of a
                        // UDT value (see toDriverStructValue). A UDT this codec reads names every field, so it is written back.
                        final Map<?, ?> fields = stableLookup(exactUdtFields(map));
                        if (!isUdtFieldMap(userType, fields)) {
                            throw UdtFieldCodecNotFoundException.noFieldMap(userType, userType.asCql(false, true), map);
                        }

                        final List<String> fieldNames = fieldNames();
                        int idx = 0;

                        for (final String fieldName : fieldNames) {
                            setUdtFieldNamed(userType, udtValue, idx++, fields.get(fieldName), false, null);
                        }
                    } else if (isStructBeanClass(javaClazz)) {
                        final UdtBeanBinding binding = udtBeanBinding(javaClazz, userType, CassandraExecutor::udtFieldNames);

                        for (int idx = 0; idx < binding.size(); idx++) {
                            final PropInfo property = binding.property(idx);
                            setUdtFieldNamed(userType, udtValue, idx, property == null ? null : property.getPropValue(value), false, null);
                        }
                    } else {
                        throw new IllegalArgumentException(
                                "Invalid Java class type: " + ClassUtil.getCanonicalClassName(javaClazz) + ". Expected: Collection, Map, or Bean class");
                    }

                    return udtValue;
                }
            };
        }

        /**
         * Creates a new instance of a UDTCodec for the specified User Defined Type (UDT) and Java class.
         *
         * <p>This method generates a custom codec for mapping a Cassandra UDT to a Java class.
         * The codec handles serialization and deserialization between the UDT and the Java object.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<MyClass> codec = UDTCodec.create(session, "my_keyspace", "my_udt", MyClass.class); // resolves the UDT via session metadata
         * // throws NoSuchElementException if the keyspace or the UDT does not exist (orElseThrow)
         * }</pre>
         *
         * @param <T> the type of the Java class to map the UDT to
         * @param session the Cassandra Session to use for metadata retrieval
         * @param keySpace the keyspace containing the UDT
         * @param userTypeName the name of the User Defined Type (UDT)
         * @param javaClazz the Java class to map the UDT to
         * @return a new instance of {@link UDTCodec} for the specified UDT and Java class
         * @throws IllegalArgumentException if {@code session}, {@code keySpace}, {@code userTypeName}, or
         *         {@code javaClazz} is {@code null}, {@code javaClazz} is a primitive type, or {@code keySpace} or
         *         {@code userTypeName} is an unquoted CQL identifier that requires double quotes
         * @throws NoSuchElementException if {@code keySpace} or the named user type cannot be
         *         found in the session metadata
         */
        public static <T> UDTCodec<T> create(final Session session, final String keySpace, final String userTypeName, final Class<T> javaClazz)
                throws IllegalArgumentException, NoSuchElementException {
            N.checkArgNotNull(session, cs.session);
            N.checkArgNotNull(keySpace, cs.keySpace);
            N.checkArgNotNull(userTypeName, cs.userTypeName);
            N.checkArgNotNull(javaClazz, cs.javaClazz);
            if (javaClazz.isPrimitive()) {
                throw new IllegalArgumentException("Primitive class is not supported for UDTCodec: " + javaClazz.getName());
            }

            final var keyspace = session.getMetadata().getKeyspace(keySpace).orElseThrow(() -> new NoSuchElementException("Unknown keyspace: " + keySpace));
            final var type = keyspace.getUserDefinedType(userTypeName)
                    .orElseThrow(() -> new NoSuchElementException("Unknown user-defined type: " + keySpace + "." + userTypeName));

            return create(type, javaClazz);
        }

        /**
         * Serializes the given value to a ByteBuffer using the UDT codec.
         *
         * <p>This method is deprecated. Use {@link #encode(Object, ProtocolVersion)} instead; this
         * overload simply forwards to {@code encode}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * ByteBuffer bytes = codec.serialize(new Address("123 Main St"), ProtocolVersion.V4); // delegates to encode(...)
         *
         * ByteBuffer none = codec.serialize(null, ProtocolVersion.V4);                        // returns null for a null value
         * }</pre>
         *
         * @param value the value to serialize
         * @param protocolVersion the protocol version to use for serialization
         * @return a ByteBuffer containing the serialized value, or {@code null} for a {@code null} value
         * @deprecated Use {@link #encode(Object, ProtocolVersion)} instead.
         * @throws IllegalArgumentException if the non-null value cannot be mapped to this UDT, including an unsupported Java type,
         *         a collection with more elements than UDT fields, invalid base64 for a {@code blob} field, a collection
         *         member converted to CQL {@code NULL}, or distinct map keys converted to the same key
         * @throws CodecNotFoundException if neither a registered codec nor a supported BLOB, TIME or TIMESTAMP conversion can map a non-null
         *         field value to its CQL type, or a field codec reports a missing codec while serializing
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Deprecated
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion)
                throws IllegalArgumentException, CodecNotFoundException, RuntimeException {
            return encode(value, protocolVersion);
        }

        /**
         * Deserializes the given ByteBuffer to a value using the UDT codec.
         *
         * <p>This method is deprecated. Use {@link #decode(ByteBuffer, ProtocolVersion)} instead; this
         * overload simply forwards to {@code decode}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * ByteBuffer bytes = codec.encode(new Address("123 Main St"), ProtocolVersion.V4);
         * Address address = codec.deserialize(bytes, ProtocolVersion.V4); // delegates to decode(...); reconstructs the Address
         *
         * Address none = codec.deserialize(null, ProtocolVersion.V4);     // returns null for a null payload
         * }</pre>
         *
         * @param bytes the ByteBuffer containing the serialized value
         * @param protocolVersion the protocol version to use for deserialization
         * @return the deserialized value, or {@code null} for a {@code null} payload
         * @deprecated Use {@link #decode(ByteBuffer, ProtocolVersion)} instead.
         * @throws IllegalArgumentException if the input cannot be decoded as this UDT or the non-null UDT cannot be mapped to the configured Java type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Deprecated
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws IllegalArgumentException, RuntimeException {
            return decode(bytes, protocolVersion);
        }

        /**
         * Encodes the given value to a ByteBuffer using the UDT codec.
         *
         * <p>This method encodes the value into a ByteBuffer suitable for storage in Cassandra. The Java
         * value is first converted to a {@link UdtValue} via the subclass {@code serialize(T)} and then
         * encoded by the underlying UDT codec. A raw driver {@link UdtValue} is passed to the underlying UDT codec
         * unchanged, without being mapped as a {@code T}. The driver itself never hands one to this codec (a row's field is
         * decoded to {@code T} through this codec, and {@code setUdtValue} resolves a codec by the {@code UdtValue} Java type),
         * but caller code that resolves {@code CodecRegistry.codecFor(DataType)} for this user type itself, which returns
         * this registered codec, and passes it a value read from a row reaches this method with one.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * ByteBuffer bytes = codec.encode(new Address("123 Main St"), ProtocolVersion.V4); // returns the UDT binary form
         *
         * ByteBuffer none = codec.encode(null, ProtocolVersion.V4);                        // returns null for a null value
         * }</pre>
         *
         * @param value the value to encode: a {@code T}, or a raw {@link UdtValue} of this codec's user type passed by caller code
         *        that resolved this codec by CQL type itself
         * @param protocolVersion the protocol version to use for encoding
         * @return a ByteBuffer containing the encoded value, or {@code null} for a {@code null} value
         * @throws IllegalArgumentException if the non-null value cannot be mapped to this UDT, including an unsupported Java type,
         *         a collection with more elements than UDT fields, invalid base64 for a {@code blob} field, a collection
         *         member converted to CQL {@code NULL}, or distinct map keys converted to the same key
         * @throws CodecNotFoundException if neither a registered codec nor a supported BLOB, TIME or TIMESTAMP conversion can map a non-null
         *         field value to its CQL type, or a field codec reports a missing codec while serializing
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public ByteBuffer encode(final T value, final ProtocolVersion protocolVersion)
                throws IllegalArgumentException, CodecNotFoundException, RuntimeException {
            // WHY: as in format(T), the registry's codecFor(DataType) returns this registered codec for its user type, so caller code
            // that resolves the codec by CQL type itself can hand it a raw UdtValue read from a row (the driver never does: getObject
            // decodes a field to T through this codec, and setUdtValue/getFormattedContents look a codec up by the UdtValue Java type,
            // skipping this one); serialize(value) cast it to T and threw ClassCastException. A driver value already has the UDT
            // shape: the driver's UDT codec encodes it.
            if (value instanceof final UdtValue udtValue) {
                return udtValueTypeCodec.encode(udtValue, protocolVersion);
            }

            return udtValueTypeCodec.encode(serialize(value), protocolVersion);
        }

        /**
         * Decodes the given ByteBuffer to a value using the UDT codec.
         *
         * <p>This method decodes a ByteBuffer containing a serialized value into the corresponding Java
         * object. The bytes are first decoded by the underlying UDT codec into a {@link UdtValue} and then
         * converted to {@code T} via the subclass {@code deserialize(UdtValue)}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * ByteBuffer bytes = codec.encode(new Address("123 Main St"), ProtocolVersion.V4);
         * Address address = codec.decode(bytes, ProtocolVersion.V4); // returns the reconstructed Address
         *
         * Address none = codec.decode(null, ProtocolVersion.V4);     // returns null for a null payload
         * }</pre>
         *
         * @param bytes the ByteBuffer containing the serialized value
         * @param protocolVersion the protocol version to use for decoding
         * @return the deserialized value, or {@code null} for a {@code null} payload
         * @throws IllegalArgumentException if the input cannot be decoded as this UDT or the non-null UDT cannot be mapped to the configured Java type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public T decode(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws IllegalArgumentException, RuntimeException {
            return deserialize(udtValueTypeCodec.decode(bytes, protocolVersion));
        }

        /**
         * Parses a CQL UDT literal into a Java object of type {@code T}.
         *
         * <p>The driver UDT codec validates and decodes the literal first; the resulting
         * {@link UdtValue} is then mapped to the configured Java type. Empty or {@code NULL} input
         * returns {@code null}. The accepted representation is a CQL literal, not JSON.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * Address a = codec.parse("{street:'123 Main St'}"); // returns the parsed Address
         *
         * Address empty = codec.parse("");     // returns null (empty input)
         * Address nullS = codec.parse("NULL"); // returns null (the "NULL" sentinel)
         * Address nullV = codec.parse(null);   // returns null (null input)
         * }</pre>
         *
         * @param value the CQL UDT literal to parse
         * @return an instance of type {@code T}, or {@code null} if the input is empty or equal
         *         (case-insensitively) to {@link CassandraExecutorBase#NULL_STR}
         * @throws IllegalArgumentException if the input cannot be decoded as this UDT or the non-null UDT cannot be mapped to the configured Java type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public T parse(final String value) throws IllegalArgumentException, RuntimeException {
            return Strings.isEmpty(value) || NULL_STR.equalsIgnoreCase(value) ? null : deserialize(udtValueTypeCodec.parse(value));
        }

        /**
         * Formats the given value as a CQL UDT literal.
         *
         * <p>The Java value is mapped to a {@link UdtValue}, then formatted by the driver's UDT
         * codec. If the value is null, this method returns {@link CassandraExecutorBase#NULL_STR}.
         * The returned representation is a CQL literal, not JSON. A driver {@link UdtValue}, which reaches this codec
         * when it is looked up by CQL type only ({@code CodecRegistry.codecFor(DataType)}), is formatted as is by the
         * driver's UDT codec.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * String literal = codec.format(new Address("123 Main St")); // e.g. {street:'123 Main St'}
         *
         * String nullStr = codec.format(null);                    // returns "NULL"
         * }</pre>
         *
         * @param value the value to format
         * @return a CQL UDT literal, or {@link CassandraExecutorBase#NULL_STR} if the value is null
         * @throws IllegalArgumentException if the non-null value cannot be mapped to this UDT, including an unsupported Java type,
         *         a collection with more elements than UDT fields, invalid base64 for a {@code blob} field, a collection
         *         member converted to CQL {@code NULL}, or distinct map keys converted to the same key
         * @throws CodecNotFoundException if neither a registered codec nor a supported BLOB, TIME or TIMESTAMP conversion can map a non-null
         *         field value to its CQL type, or a field codec reports a missing codec while serializing
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public String format(final T value) throws IllegalArgumentException, CodecNotFoundException, RuntimeException {
            if (value == null) {
                return NULL_STR;
            }

            // The registry's codecFor(DataType) returns this registered codec for its user type, so code formatting a value read
            // from a row through that codec passes the raw UdtValue; mapping it as a T failed with ClassCastException (twin of the
            // driver 3 UDTValue.toString() failure). A driver value already has the UDT shape: the driver's UDT codec formats it.
            if (value instanceof final UdtValue udtValue) {
                return udtValueTypeCodec.format(udtValue);
            }

            return udtValueTypeCodec.format(serialize(value));
        }

        /**
         * Returns the Java type of this codec.
         *
         * <p>This method returns the generic type of the Java class associated with this codec.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * GenericType<Address> type = codec.getJavaType();      // GenericType wrapping Address.class
         * Class<?> raw = type.getRawType();                     // returns Address.class
         * }</pre>
         *
         * @return the Java type of this codec
         */
        @Override
        public GenericType<T> getJavaType() {
            return javaType;
        }

        /**
         * Returns the CQL type of this codec.
         *
         * <p>This method returns the Cassandra User Defined Type (UDT) associated with this codec.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * DataType cqlType = codec.getCqlType(); // returns the UserDefinedType this codec was created against
         * }</pre>
         *
         * @return the CQL type of this codec
         */
        @Override
        public DataType getCqlType() {
            return cqlType;
        }

        /**
         * Creates an empty {@link UdtValue} for this codec's user-defined type, with every field
         * unset. Subclasses call this from {@link #serialize(Object)} to obtain the container they
         * populate.
         *
         * @return a new, empty {@code UdtValue} of this codec's CQL type
         */
        protected UdtValue newUDTValue() {
            return cqlType.newValue();
        }

        /**
         * Converts a Java value into its Cassandra UDT representation. Implementations typically
         * start from {@link #newUDTValue()} and set one field per Java property.
         *
         * @param value the Java value to convert; implementations must accept {@code null}
         * @return the equivalent {@code UdtValue}, or {@code null} for a {@code null} input
         * @throws RuntimeException if the value cannot be mapped between the configured Java type and the UDT, a field codec rejects a value, or
         *         a bean accessor fails
         */
        protected abstract UdtValue serialize(T value) throws RuntimeException;

        /**
         * Converts a Cassandra UDT value back into its Java representation — the inverse of
         * {@link #serialize(Object)}.
         *
         * @param value the {@code UdtValue} read from Cassandra; implementations must accept
         *        {@code null}
         * @return the equivalent Java value, or {@code null} for a {@code null} input
         * @throws RuntimeException if the value cannot be mapped between the configured Java type and the UDT, a field codec rejects a value, or
         *         a bean accessor fails
         */
        protected abstract T deserialize(UdtValue value) throws RuntimeException;
    }

    /**
     * Default codec used by {@link CassandraExecutor#registerTypeCodec(Class)} for arbitrary Java
     * classes, mapping them to/from the Cassandra {@code TEXT} type by JSON serialization.
     *
     * <p>Values are encoded with {@link N#toJson(Object)}. Declared {@link Number} positions retain significant decimal
     * digits, including typed elements and bean properties. Untyped containers and {@code Object} properties use
     * ordinary numeric inference and may round to {@code Double}. Stored fractions such as {@code 2/3} and the
     * floating-point spellings {@code NaN}, {@code Infinity} and {@code -Infinity} also round-trip as numbers.
     * Decoding uses the declared map key type and
     * {@link N#fromJson(String, Class)} for ordinary values.
     * For {@link ByteBuffer} values the JSON codec writes bytes from zero up to the current position,
     * exclusive. Decoded buffers are positioned at the end of the written bytes. Call {@link ByteBuffer#flip()}
     * before reading them. Flip a duplicate when the buffer is a set member or a map key to keep its hash stable.
     * If different binary values would merge as equal set elements or map keys, decoding fails with an
     * {@link IllegalArgumentException}. Only identical decoded scalars or identical serialized composites
     * count as repeated binary set members. Alternate encodings of the same bytes can therefore fail.
     * A list preserves all values. Native CQL blobs use the buffer's remaining bytes.
     * The driver-facing {@link #format(Object)} and
     * {@link #parse(String)} methods use the underlying text codec, so their values follow CQL
     * literal quoting and escaping rules. A {@code null} reference is represented by the unquoted
     * {@code NULL} literal in string form and by a {@code null} buffer in binary form.</p>
     *
     * @param <T> the Java class encoded/decoded by this codec
     */
    static class StringCodec<T> implements TypeCodec<T> {
        private static final TypeCodec<String> stringTypeCodec = TypeCodecs.TEXT;
        private final Class<T> javaClazz;
        private final GenericType<T> javaType;

        /**
         * Creates a {@code StringCodec} that JSON-marshals values of {@code javaClazz} to and from
         * Cassandra {@code TEXT}.
         *
         * @param javaClazz the Java class this codec encodes/decodes
         * @throws IllegalArgumentException if {@code javaClazz} is {@code null} or a primitive type
         */
        protected StringCodec(final Class<T> javaClazz) throws IllegalArgumentException {
            N.checkArgNotNull(javaClazz, cs.javaClazz);
            if (javaClazz.isPrimitive()) {
                throw new IllegalArgumentException("Primitive class is not supported for StringCodec: " + javaClazz.getName());
            }

            this.javaClazz = javaClazz;
            javaType = GenericType.of(javaClazz);
        }

        /**
         * Serializes the given value to a ByteBuffer using the String/TEXT codec.
         *
         * <p>This method is deprecated. Use {@link #encode(Object, ProtocolVersion)} instead.</p>
         *
         * @param value the value to serialize
         * @param protocolVersion the protocol version to use for serialization
         * @return a ByteBuffer containing the serialized value
         * @deprecated Use {@link #encode(Object, ProtocolVersion)} instead.
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         * @throws IllegalArgumentException if the serialized JSON cannot be encoded as UTF-8 (for example, it contains
         *         an unpaired surrogate character)
         */
        @Deprecated
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion)
                throws ParsingException, UncheckedIOException, IllegalArgumentException {
            return encode(value, protocolVersion);
        }

        /**
         * Deserializes the given ByteBuffer to a value using the String codec.
         *
         * <p>This method is deprecated. Use {@link #decode(ByteBuffer, ProtocolVersion)} instead.</p>
         *
         * @param bytes the ByteBuffer containing the serialized value
         * @param protocolVersion the protocol version to use for deserialization
         * @return the deserialized value
         * @deprecated Use {@link #decode(ByteBuffer, ProtocolVersion)} instead.
         * @throws IllegalArgumentException if {@code bytes} is invalid UTF-8 or converted map keys or binary set elements collide
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        @Deprecated
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion)
                throws IllegalArgumentException, ParsingException, UncheckedIOException {
            return decode(bytes, protocolVersion);
        }

        /**
         * Encodes the given value to a ByteBuffer using the String codec.
         *
         * <p>This method encodes the value into a ByteBuffer suitable for storage in Cassandra TEXT columns.</p>
         *
         * @param value the value to encode
         * @param protocolVersion the protocol version to use for encoding
         * @return a ByteBuffer containing the encoded value
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         * @throws IllegalArgumentException if the serialized JSON cannot be encoded as UTF-8 (for example, it contains
         *         an unpaired surrogate character)
         */
        @Override
        public ByteBuffer encode(final T value, final ProtocolVersion protocolVersion) throws ParsingException, UncheckedIOException, IllegalArgumentException {
            return stringTypeCodec.encode(serialize(value), protocolVersion);
        }

        /**
         * Decodes the given ByteBuffer to a value using the String codec.
         *
         * <p>This method decodes a ByteBuffer containing a serialized value into the corresponding Java object.</p>
         *
         * @param bytes the ByteBuffer containing the serialized value
         * @param protocolVersion the protocol version to use for decoding
         * @return the deserialized value
         * @throws IllegalArgumentException if {@code bytes} is invalid UTF-8 or converted map keys or binary set elements collide
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        @Override
        public T decode(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws IllegalArgumentException, ParsingException, UncheckedIOException {
            return deserialize(stringTypeCodec.decode(bytes, protocolVersion));
        }

        /**
         * Parses a CQL {@code text} literal into a Java object of type {@code T}.
         *
         * <p>The underlying text codec first removes CQL quoting and unescapes the JSON payload.
         * An empty input or the unquoted {@link CassandraExecutorBase#NULL_STR NULL} literal is
         * decoded as {@code null}.</p>
         *
         * @param value the CQL text literal to parse
         * @return an instance of {@code T}, or {@code null} for empty/{@code NULL} input
         * @throws IllegalArgumentException for invalid CQL quoting or a collision of converted map keys or binary set elements
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        @Override
        public T parse(final String value) throws IllegalArgumentException, ParsingException, UncheckedIOException {
            return Strings.isEmpty(value) || NULL_STR.equalsIgnoreCase(value) ? null : deserialize(stringTypeCodec.parse(value));
        }

        /**
         * Formats the given value as a CQL {@code text} literal containing JSON.
         *
         * <p>The underlying text codec quotes and escapes the serialized JSON. A {@code null}
         * value is rendered as the unquoted {@link CassandraExecutorBase#NULL_STR NULL} literal.</p>
         *
         * @param value the value to format
         * @return a quoted CQL text literal, or {@link CassandraExecutorBase#NULL_STR NULL}
         *         if the value is {@code null}
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         */
        @Override
        public String format(final T value) throws ParsingException, UncheckedIOException {
            return value == null ? NULL_STR : stringTypeCodec.format(serialize(value));
        }

        /**
         * Returns the Java type of this codec.
         *
         * <p>This method returns the generic type of the Java class associated with this codec.</p>
         *
         * @return the Java type of this codec
         */
        @Override
        public GenericType<T> getJavaType() {
            return javaType;
        }

        /**
         * Returns the CQL type of this codec.
         *
         * <p>This method returns the Cassandra TEXT type associated with this codec.</p>
         *
         * @return the CQL type of this codec
         */
        @Override
        public DataType getCqlType() {
            return DataTypes.TEXT;
        }

        /**
         * Converts a Java value to its JSON payload without applying CQL literal quoting.
         *
         * @param value the value to serialize
         * @return the JSON payload, or {@code null} for a {@code null} value
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         */
        protected String serialize(final T value) throws ParsingException, UncheckedIOException {
            return value == null ? null : N.toJson(value);
        }

        /**
         * Converts a decoded JSON payload to the configured Java type.
         *
         * @param value the decoded JSON payload
         * @return the deserialized value, or {@code null} for a {@code null} payload
         * @throws IllegalArgumentException if converted map keys collide or distinct binary set values become equal
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        protected T deserialize(final String value) throws IllegalArgumentException, ParsingException, UncheckedIOException {
            if (value == null) {
                return null;
            }

            final Object fromJson = readDeclaredJson(javaClazz, value);
            return fromJson == NOT_A_WRAPPER ? N.fromJson(value, javaClazz) : javaClazz.cast(fromJson);
        }
    }

    /**
     * Configuration settings applied to every CQL statement built by a {@link CassandraExecutor}.
     *
     * <p>Encapsulates the driver settings that are pushed onto each {@link Statement} via
     * {@code configStatement(...)}:</p>
     * <ul>
     *   <li>{@link ConsistencyLevel consistency} &mdash; replication-level read/write consistency
     *       (for example {@link ConsistencyLevel#QUORUM QUORUM},
     *       {@link ConsistencyLevel#LOCAL_QUORUM LOCAL_QUORUM}).</li>
     *   <li>{@code serialConsistency} &mdash; serial consistency for lightweight transactions
     *       ({@code IF EXISTS} / {@code IF NOT EXISTS}); typically
     *       {@link ConsistencyLevel#SERIAL SERIAL} or {@link ConsistencyLevel#LOCAL_SERIAL
     *       LOCAL_SERIAL}.</li>
     *   <li>{@code fetchSize} &mdash; driver page size (rows per fetched page) when streaming
     *       results.</li>
     *   <li>{@code timeout} &mdash; per-statement timeout.</li>
     *   <li>{@code traceQuery} &mdash; enables server-side query tracing.</li>
     * </ul>
     *
     * <p>Any {@code null} field is left at the driver's default and not applied to the statement.
     * This class uses Lombok annotations ({@code @Builder}, {@code @Data},
     * {@code @Accessors(fluent = true)}) to provide a fluent builder and fluent accessors; the
     * default and all-arguments constructors are declared below.</p>
     */
    @Builder
    @Data
    @Accessors(fluent = true)
    public static final class StatementSettings {

        private ConsistencyLevel consistency;
        private ConsistencyLevel serialConsistency;
        private Integer fetchSize;
        private Duration timeout;
        private Boolean traceQuery;

        /**
         * Creates an empty {@code StatementSettings} with every field {@code null} (i.e. no driver
         * defaults overridden). Fields can be populated via the fluent setters.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * StatementSettings settings = new StatementSettings(); // every field is null (driver defaults)
         * settings.consistency(ConsistencyLevel.QUORUM)         // fluent setters return the same instance
         *         .fetchSize(1000);
         * CassandraExecutor executor = new CassandraExecutor(session, settings);
         * }</pre>
         *
         */
        public StatementSettings() {
        }

        /**
         * Creates a {@code StatementSettings} with all fields populated. {@code null} fields are
         * treated as "do not override the driver default."
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * StatementSettings settings = new StatementSettings(
         *     ConsistencyLevel.QUORUM, ConsistencyLevel.SERIAL, 1000, Duration.ofSeconds(30), Boolean.TRUE);
         * // settings.consistency() == QUORUM, settings.fetchSize() == 1000, settings.traceQuery() == true
         *
         * // Leave individual settings at the driver default by passing null:
         * StatementSettings minimal = new StatementSettings(
         *     ConsistencyLevel.QUORUM, null, null, null, null); // only consistency overridden
         * }</pre>
         *
         * @param consistency replication-level consistency, or {@code null} for the driver default
         * @param serialConsistency serial consistency for LWT operations, or {@code null} for the
         *        driver default
         * @param fetchSize driver page size, or {@code null} for the driver default
         * @param timeout per-statement timeout, or {@code null} for the driver default; driver 4.19 (through 4.19.4) ignores it for batch statements
         * @param traceQuery {@code true} to enable server-side query tracing, {@code false} to
         *        disable, or {@code null} to leave unset
         */
        public StatementSettings(final ConsistencyLevel consistency, final ConsistencyLevel serialConsistency, final Integer fetchSize, final Duration timeout,
                final Boolean traceQuery) {
            this.consistency = consistency;
            this.serialConsistency = serialConsistency;
            this.fetchSize = fetchSize;
            this.timeout = timeout;
            this.traceQuery = traceQuery;
        }

    }
}
