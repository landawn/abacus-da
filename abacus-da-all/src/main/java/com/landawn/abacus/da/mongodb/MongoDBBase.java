/*
 * Copyright (C) 2015 HaiYang Li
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

package com.landawn.abacus.da.mongodb;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.TypeVariable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.MonthDay;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.xml.datatype.XMLGregorianCalendar;

import org.bson.BSONObject;
import org.bson.BasicBSONObject;
import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonBinarySubType;
import org.bson.BsonDateTime;
import org.bson.BsonDbPointer;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonInvalidOperationException;
import org.bson.BsonJavaScript;
import org.bson.BsonJavaScriptWithScope;
import org.bson.BsonMaxKey;
import org.bson.BsonMinKey;
import org.bson.BsonNull;
import org.bson.BsonNumber;
import org.bson.BsonObjectId;
import org.bson.BsonReader;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonSymbol;
import org.bson.BsonTimestamp;
import org.bson.BsonType;
import org.bson.BsonUndefined;
import org.bson.BsonValue;
import org.bson.BsonWriter;
import org.bson.Document;
import org.bson.RawBsonArray;
import org.bson.RawBsonDocument;
import org.bson.UuidRepresentation;
import org.bson.codecs.BsonTypeClassMap;
import org.bson.codecs.BsonValueCodec;
import org.bson.codecs.CodeWithScopeCodec;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.OverridableUuidRepresentationCodec;
import org.bson.codecs.PatternCodec;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.codecs.configuration.CodecProvider;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.bson.types.BSONTimestamp;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.ContainerTypes;
import com.landawn.abacus.da.DottedPaths;
import com.landawn.abacus.da.NumberText;
import com.landawn.abacus.da.RowContainers;
import com.landawn.abacus.da.StoredJson;
import com.landawn.abacus.da.TypedJson;
import com.landawn.abacus.da.ValueWrappers;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.parser.JsonDeserConfig;
import com.landawn.abacus.parser.JsonParser;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.type.JSONType;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.XMLType;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Dates;
import com.landawn.abacus.util.Fn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.ImmutableEntry;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.ListMultimap;
import com.landawn.abacus.util.Multimap;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.Range;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.SetMultimap;
import com.landawn.abacus.util.Triple;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoException;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoIterable;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;

/**
 * Base class providing essential MongoDB utilities, BSON conversion methods, and codec registry management.
 *
 * <p>This abstract class serves as the foundation for MongoDB integrations, offering comprehensive
 * utilities for BSON document manipulation, object-document mapping, data type conversions, and
 * MongoDB-specific operations like ObjectId handling and aggregation support.</p>
 *
 * <h2>Inheritance Contract</h2>
 * <p>{@code MongoDBBase} centralizes type conversion, ID mapping and codec configuration so that
 * concrete subclasses can focus on driver-specific orchestration. The shipped subclasses are:</p>
 * <ul>
 *   <li>{@link com.landawn.abacus.da.mongodb.MongoDB} &mdash; the synchronous facade built on top of
 *       the blocking {@code com.mongodb.client} driver. It exposes builders such as
 *       {@link com.landawn.abacus.da.mongodb.MongoCollectionExecutor} and
 *       {@link com.landawn.abacus.da.mongodb.MongoCollectionMapper}.</li>
 *   <li>{@link com.landawn.abacus.da.mongodb.reactivestreams.MongoDB} &mdash; a non-blocking facade
 *       built on the Reactive Streams MongoDB driver, returning {@code Publisher}-style results
 *       instead of materialized lists.</li>
 * </ul>
 * <p>Both subclasses share the protected helpers and constants defined here (codec registry,
 * ObjectId resolution, document/bean conversion, etc.) but differ in how they consume
 * {@link com.mongodb.client.MongoIterable} versus reactive publishers. Subclasses are expected to
 * call the {@code toDocument}, {@code toEntity} and {@code readRow} helpers when bridging between
 * BSON and user entity types so that ID handling stays consistent.</p>
 *
 * <h2>Key Features</h2>
 * <h3>Core Capabilities:</h3>
 * <ul>
 *   <li><strong>BSON Conversion:</strong> Bidirectional conversion between Java objects and BSON documents</li>
 *   <li><strong>ObjectId Management:</strong> Automatic ObjectId generation and mapping for entity classes</li>
 *   <li><strong>Codec Registry:</strong> Custom codec registry supporting POJO serialization/deserialization</li>
 *   <li><strong>Type Safety:</strong> Strongly-typed document operations with automatic type conversion</li>
 *   <li><strong>Data Extraction:</strong> Stream processing and Dataset extraction from MongoDB cursors</li>
 * </ul>
 *
 * <h3>Thread Safety:</h3>
 * <p>This class is thread-safe. All static utility methods can be called concurrently without
 * external synchronization. The codec registry and internal caches use thread-safe implementations.</p>
 *
 * <h3>Performance Considerations:</h3>
 * <ul>
 *   <li>Method reflection results are cached for improved performance</li>
 *   <li>Codec instances are pooled and reused across operations</li>
 *   <li>Stream operations provide lazy evaluation for large result sets</li>
 * </ul>
 *
 * <h3>BSON Type Mapping:</h3>
 * <ul>
 *   <li>Java String &rarr; BSON String</li>
 *   <li>Java numeric primitives and their wrappers &rarr; BSON numeric types (a {@code short} or {@code byte} as int32, a
 *       {@code float} as double); a {@code boolean} &rarr; BSON boolean; a {@code char} &rarr; a one-character BSON string</li>
 *   <li>Java Date &rarr; BSON DateTime</li>
 *   <li>Java collections &rarr; BSON arrays</li>
 *   <li>Java arrays other than {@code byte[]} (such as {@code String[]}, {@code int[]}, {@code ByteBuffer[]} or an array of
 *       beans) &rarr; BSON arrays, each element stored exactly as the same element of a {@code List} would be (a {@code char}
 *       as a one-character string, a {@code ByteBuffer} as binary, a bean as an embedded document, {@code null} as BSON
 *       null), so queries and update operators such as {@code Filters.eq("tags", "a")} or {@code $push} work on their
 *       elements. An element the driver cannot encode fails as it would inside a {@code List} (for example a
 *       {@code BigDecimal} outside the {@code Decimal128} range, or a {@code Map} with non-{@code String} keys). Such arrays
 *       stored as a BSON string of their JSON text (such as {@code ["a", "b"]}), as earlier versions
 *       of this class wrote them, are still read back (see {@link #toEntity(Document, Class)})</li>
 *   <li>Java {@code byte[]} and {@code ByteBuffer} &rarr; BSON binary</li>
 *   <li>A {@code java.util.TimeZone} (of any class, a {@code SimpleTimeZone} too) &rarr; a BSON string of its id (such as
 *       {@code "Europe/Paris"}), which a {@code TimeZone} property, element, value or row type reads back as the zone
 *       {@code TimeZone.getTimeZone} gives that id. Only the id is kept: a zone with a known id but rules of its own (a
 *       {@code SimpleTimeZone} of another offset named {@code "Europe/Paris"}) reads back as the zone that id names, and
 *       text that names no zone is rejected with {@link IllegalArgumentException} (so the id of a custom
 *       {@code SimpleTimeZone}, which no other JVM knows, cannot be read back). A target declared as a {@code TimeZone}
 *       subclass such a zone is not (a {@code SimpleTimeZone} property, element or row type) is rejected with
 *       {@link IllegalArgumentException} wherever a value other than {@code null} (or an instance of that class) is read into
 *       it, whatever the value (text, a number, a boolean, a date, a document, a list): declare it as {@code TimeZone}; a
 *       {@code null} value is read as {@code null}. The embedded
 *       document earlier versions of this class wrote for a {@code TimeZone}
 *       ({@code {rawOffset, _id}} or {@code {rawOffset, ID}}), which they could not read back, is read as the zone its id
 *       names</li>
 *   <li>Java Maps/POJOs &rarr; BSON documents</li>
 *   <li>An empty {@code Optional}, {@code Nullable}, {@code OptionalInt} (and the like), or a {@code Holder} or {@code Nullable}
 *       of {@code null} &rarr; BSON null, which a property of that wrapper type reads back as the empty wrapper (an element of a
 *       collection, array or map of that wrapper type reads back as {@code null}); any other one &rarr; a BSON string of its
 *       value's text</li>
 *   <li>A record held by an entity property, a {@code Map}, a collection or an array &rarr; a BSON document written by the driver's
 *       record codec, which encodes each component by its declared type: a component declared as {@code Object},
 *       {@code Number}, an interface and the like is stored as a {@code Document} field holding the same value would be.
 *       That codec rejects with {@link CodecConfigurationException} a component with a wildcard type argument (such as
 *       {@code List<?>}) and a generic record held this way (its codec is looked up by its class, without type arguments);
 *       a record converted by {@link #toDocument(Object)} itself is not affected</li>
 * </ul>
 *
 * <h3 id="date-time">Date-Time Conversion:</h3>
 * <p>A stored value read as a {@link LocalDate}, {@link LocalDateTime}, {@link LocalTime}, {@link ZonedDateTime},
 * {@link OffsetDateTime}, {@link OffsetTime}, {@link Calendar} (a {@link GregorianCalendar}) or {@link XMLGregorianCalendar}
 * &mdash; an entity property, an element of a collection, array or map of one (at any depth), an {@code Optional},
 * {@code Nullable} or {@code Holder} of one, a record component, the type argument of a generic bean, a single value or a
 * row type &mdash; is read by one of three rules,
 * by the form it is stored in, with the same result wherever it is; a value that cannot be read as the class (the text
 * {@code "abc"}, a boolean, an embedded document) is rejected, never kept inside a typed container:</p>
 * <ul>
 *   <li>A BSON date is read in UTC, as the driver's codecs write and read the {@code java.time} local types: a zoned class
 *       receives the UTC zone or offset, whatever the JVM's default time zone.</li>
 *   <li>A number (an int32, int64, double or {@code Decimal128}) is read the same way, as the instant of its epoch
 *       milliseconds (a fraction dropped) in UTC; a number read as an {@code OffsetTime} is rejected with
 *       {@link IllegalArgumentException}.</li>
 *   <li>Text is read by the library's text conversion ({@code N.convert}): ISO text by the class's own text rule, with the
 *       zone or offset the text states, while the digits of epoch milliseconds ({@code "31536000000"}) and, for a
 *       {@code Calendar} or {@code XMLGregorianCalendar}, date-time text that states no zone ({@code "1971-01-01 00:00:00"})
 *       are read in the JVM's default time zone. An {@code OffsetTime} is parsed from the text this class writes for one
 *       ({@code "09:00+09:00"}).</li>
 * </ul>
 * <p>A {@link Date}, {@link java.sql.Timestamp} or {@link Instant} holds the instant itself, without a zone, and is read as
 * that instant.</p>
 * <p>A single BSON date or number stored for a collection or array property of one of these classes ({@code List<LocalDate>},
 * {@code Calendar[]}, {@code Set<Date>}, {@code List<List<ZonedDateTime>>}, an {@code Optional<List<Instant>>}) is wrapped
 * and read as its one element, by the rules above. Single text stored where such a collection or array type is declared is
 * read by one rule wherever it is declared (a property, an element, a record component, an {@code Optional} or
 * {@code Holder}, the type argument of a generic bean, a single value): text that starts with {@code '['} and parses as a
 * JSON array (the text earlier versions of this class wrote for an array, {@code ["1971-01-01"]}) is that array; blank text
 * is {@code null}; any other text is wrapped as the one element and read by the element class's text rule
 * ({@code "1971-01-01T00:00:00Z"} as a {@code List<ZonedDateTime>} is that one instant), except that text that rule rejects
 * but the regular conversion of the collection type reads (bare digits such as {@code "7"} for a {@code List<Date>}, epoch
 * milliseconds) is read as that conversion reads it; text neither reads is rejected with the exception of the element
 * conversion.</p>
 *
 * <h3>Boolean Conversion:</h3>
 * <p>A stored value read into a {@code Boolean}/{@code boolean} entity property or queried as a {@code Boolean} value
 * converts only from a BSON boolean, an {@code Integer} (int32) {@code 1} (true), {@code 0} or {@code -1} (false) &mdash;
 * BSON has no int16/int8 type, but a {@code Short} or {@code Byte} in an in-memory Map or bean row behaves the same &mdash;,
 * or the text {@code 1}/{@code 0}/{@code -1}/{@code y}/{@code n}/{@code true}/{@code false} (any case).
 * Leading and trailing whitespace around such text is ignored ({@code " Y "} is {@code true}), and an empty or
 * whitespace-only string converts to {@code false} &mdash; for a {@code Boolean} target as well as a primitive one, so it
 * is neither {@code null} nor an error. Any other numeric type or value (an int64, a double &mdash; mongosh stores
 * {@code {active: 1}} as a double &mdash;, a {@code Decimal128}, an int32 {@code 2}) and any other text (such as
 * {@code "yes"}, {@code "2"} or {@code "1.0"}) throws {@link IllegalArgumentException}; when mapping an entity, the whole
 * document fails.</p>
 *
 * <h3 id="container-classes">Container Classes That Bind Their Types:</h3>
 * <p>A collection or map class that gives {@code Collection} its element type or {@code Map} its key and value types through
 * its own declaration, rather than through the type arguments of the property, receives its elements, keys and values
 * converted to those types wherever a document or value is read into it: as a bean property (also inside an
 * {@code Optional}, an array, a collection or a map), as the row or target class of {@link #readRow(Document, Class)},
 * {@link #toList(MongoIterable, Class)}, {@code stream} and {@code extractData}, and as a converted value. A value that
 * cannot be converted fails with the exception of that conversion.</p>
 * <ul>
 *   <li>A class without type parameters: {@code LongList extends ArrayList<Long>}, {@code LongMap extends
 *       LinkedHashMap<String, Long>} (an {@code @Entity} map subclass too), and at any depth through its supertypes
 *       ({@code LongLists extends Nested<Long>} with {@code Nested<T> extends ArrayList<List<T>>} holds {@code List<Long>}
 *       elements).</li>
 *   <li>A parameterized type of a generic class that does not pass its type parameters straight on: a
 *       {@code Nested<Long>} property holds {@code List<Long>} elements. A wildcard argument of such a type is its type
 *       parameter's bound, as for the raw type below: given {@code Pair<A, B extends Number> extends HashMap<String, List<B>>},
 *       a {@code Pair<String, ?>} holds {@code List<Number>} values.</li>
 *   <li>The raw type, a wildcard type or an all-{@code Object} type of a generic container class (also the class itself as a
 *       row or target class) is read exactly as the class with each of its type parameters bound to its bound, {@code Object}
 *       without one (a raw {@code Nested} as a {@code class ObjNested extends Nested<Object>}, a raw
 *       {@code GNum<T extends Number> extends ArrayList<List<T>>} as a {@code class NumGNum extends GNum<Number>}): the same
 *       values, or the same exception. So is a generic class that passes its type parameters straight on, for each parameter
 *       that has a bound: a raw {@code NumList<T extends Number> extends ArrayList<T>} is read as a
 *       {@code class NumNumList extends NumList<Number>}, its elements converted to {@code Number} (the text {@code "1.5"}
 *       is {@code 1.5}, {@code "x"} is rejected); a class passing on type parameters without bounds, as {@code ArrayList<E>}
 *       does, binds nothing this way, and its raw type keeps its elements as decoded.
 *       {@code Fixed<T> extends ArrayList<Long>} used as {@code Fixed}, {@code Fixed<?>} or {@code Fixed<Object>} holds
 *       {@code Long} elements, as a {@code LongList} does. The shape the class declares is enforced whatever the type
 *       parameter is: a raw {@code Nested} reads {@code [[1], 2]} and {@code [1, 2]} as {@code [[1], [2]]} (lists, their
 *       elements as decoded); a raw {@code KeyFixed<T> extends ArrayList<Map<Long, List<T>>>} holds maps with {@code Long}
 *       keys and list values, and rejects a single value where a map is declared.
 *       Only a position whose type is the type parameter itself (the elements of those innermost lists) keeps the stored
 *       value as decoded.</li>
 *   <li>An inner (non-static) class of a parameterized enclosing type takes the enclosing type's arguments: given
 *       {@code class Outer<T> { class Rows extends ArrayList<List<T>> {} }}, a property declared {@code Outer<Long>.Rows}
 *       (also inside an {@code Optional}, an array, a collection or a map) and a {@code LongRows extends Outer<Long>.Rows}
 *       hold {@code List<Long>} elements. These bindings apply both to decoded BSON values and to stored JSON
 *       text. Numeric keys and values use their declared types before any rounding, including in nested containers.
 *       A generic bean can supply the enclosing arguments, both through a property such as
 *       {@code Box<Outer<Long>.Rows>} with a {@code T value} member and through a subclass binding
 *       {@code T} in an {@code Outer<T>.Rows} member. A bean nested in a generic class can use the
 *       enclosing arguments even when it declares no parameters of its own. Open positions use their
 *       upper bounds and keep the decoded value if no bound more specific than {@code Object} applies.</li>
 *   <li>A single value stored where such a class, or an array or a container of it, is declared is wrapped and converted to
 *       the declared element type: {@code 5} is {@code [5L]} for a {@code LongList} property, row or target class,
 *       {@code [[5L]]} for a {@code List<LongList>}, a {@code LongList[]} or an {@code Optional<LongList>} holding it, and
 *       {@code "x"} is rejected; so is a single value among the elements of a typed container ({@code [[1], 2]} read as a
 *       {@code List<List<Long>>} is {@code [[1L], [2L]]}), through as many levels as the type declares. A document stored
 *       there is a single value too: one {@code Sub} for a {@code SubL extends ArrayList<Sub>}, one map with its values
 *       converted for a {@code MapL extends ArrayList<Map<String, Long>>}, rejected for a {@code LongList} (and
 *       {@code [{a: 1}]} read as a {@code List<List<Long>>} is rejected, as a document in a {@code List<Long>} is). A single
 *       value or a list where a map is declared is rejected with the exception of its conversion. A collection class whose
 *       element type is, recursively and without end, a collection type again ({@code Children extends ArrayList<Children>},
 *       also through an {@code Optional} element type, {@code Rec extends ArrayList<Optional<Rec>>}) rejects a single value
 *       with {@link IllegalArgumentException}. A finite array such as {@code [[]]} needs no implicit wrapping and is
 *       accepted in either BSON or stored JSON. The bean parser must first be able to describe the property. For
 *       a recursive parameterized declaration such as {@code Grows<T> extends ArrayList<Grows<List<T>>>}, or
 *       a chain beyond the parser's nesting limit, supply an explicit shallow descriptor such as
 *       {@code @Type("example.Grows<Object>")} so the adapter can resolve the elements one level at a time.
 *       (A single value stored for an ordinary property, a
 *       {@code List<String>}, {@code List<Long>} or {@code String[]}, which involves no such class, is wrapped by the bean
 *       mapping, except that a single BSON date, timestamp or regular expression is converted as the one element of any
 *       collection or array, and so is a number stored for a collection or array of a date-time class, see
 *       <a href="#date-time">Date-Time Conversion</a>.)</li>
 *   <li>When a collection element cannot hold a string directly, JSON array text is read as
 *       individual elements with the same conversions as a BSON array. This includes records and
 *       inherited collection types. An unwrapped {@code List<String>}, {@code List<CharSequence>} or
 *       {@code List<Object>} accepts the entire string, including brackets, as one element. A wrapped collection such as
 *       {@code Optional<List<String>>} reads the JSON array produced by the codec, even for an empty list.</li>
 *   <li>The number of declared parameters need not match the number of element or key/value types. For example,
 *       {@code AttrRows extends ArrayList<Attrs<Long>>} with {@code Attrs<V> extends HashMap<String, V>} receives
 *       {@code Attrs} elements with {@code Long} values. A type the type system cannot express, such as the class
 *       {@code Enum} itself in the bound {@code E extends Enum<E>}, retains its decoded values. Only that part is
 *       unresolved: a collection or map declared around it is still enforced (the {@code List<E>} values of a raw
 *       {@code Enums<E extends Enum<E>> extends HashMap<String, List<E>>} are lists, a single value is wrapped). The
 *       class and every bean with a property of it are read normally otherwise. A very long chain of collection classes
 *       (hundreds of levels, each the element type of the one before) is converted recursively, a few stack frames per
 *       level.</li>
 * </ul>
 *
 * @see Document
 * @see ObjectId
 * @see com.mongodb.client.MongoCollection
 * @see Codec
 * @see com.landawn.abacus.da.mongodb.MongoDB
 */
public abstract class MongoDBBase {

    /**
     * MongoDB's default document identifier field name used in BSON documents.
     *
     * <p>This constant represents the standard "_id" field that MongoDB automatically
     * creates for every document if not explicitly provided. It's used throughout
     * the framework for ObjectId operations and document identification.</p>
     */
    public static final String _ID = "_id";

    /**
     * Standard property name for entity ID fields in Java objects.
     *
     * <p>This constant is used as a fallback when mapping Java entity ID properties
     * to MongoDB's "_id" field. When an entity doesn't have an explicit {@code @Id} annotation,
     * the framework looks for a property named "id" to map to MongoDB's "_id". The property is looked up as a bean property
     * name, so an acronym {@code ID} property ({@code getID}/{@code setID}) is mapped too and, like any other id property, is
     * stored as {@code _id} (see {@link #toDocument(Object)} for the form earlier versions stored it in).</p>
     */
    public static final String ID = "id";

    /**
     * Default {@link AsyncExecutor} shared by subclasses for asynchronous MongoDB operations.
     *
     * <p>Sized for I/O-bound workloads: the core pool is {@code max(64, CPU_CORES * 8)} threads, created as tasks arrive
     * and kept when idle. The maximum pool size {@code max(128, CPU_CORES * 16)} and the 180&nbsp;second keep-alive are
     * passed as well, but {@link AsyncExecutor} queues tasks in an unbounded queue, so at most the core number of tasks
     * run at once and further ones wait in that queue.</p>
     */
    protected static final AsyncExecutor DEFAULT_ASYNC_EXECUTOR = new AsyncExecutor(//
            N.max(64, IOUtil.CPU_CORES * 8), // coreThreadPoolSize
            N.max(128, IOUtil.CPU_CORES * 16), // maxThreadPoolSize
            180L, TimeUnit.SECONDS);
    private static final JsonParser jsonParser = ParserFactory.createJsonParser();

    /**
     * Shared {@link CodecRegistry} combining the MongoDB default codecs with the bean-aware
     * {@code GeneralCodecRegistry}. Subclasses use this registry when configuring collections so
     * arbitrary POJOs can be transparently (de)serialized to/from BSON. A BSON date requested as a subclass of
     * {@link Date}, such as {@link java.sql.Timestamp}, is decoded as that class.
     */
    protected static final CodecRegistry codecRegistry = CodecRegistries.fromRegistries(CodecRegistries.fromProviders(new DateSubclassCodecProvider()),
            MongoClientSettings.getDefaultCodecRegistry(), new GeneralCodecRegistry());
    /** Decodes a {@link BsonDocument} into a plain {@link Document} for {@link #toJson(Bson)}. */
    private static final DocumentCodec jsonDocumentCodec = new DocumentCodec(codecRegistry);
    /** The driver's codec for a {@link Pattern}, which {@link #convertBsonValue(Object, Class)} reads a stored one back with. */
    private static final PatternCodec PATTERN_CODEC = new PatternCodec();
    /** The shared default context for encoding a single value outside a driver-supplied encode call. */
    private static final EncoderContext DEFAULT_ENCODER_CONTEXT = EncoderContext.builder().build();
    /** The shared default context for decoding a single value outside a driver-supplied decode call. */
    private static final DecoderContext DEFAULT_DECODER_CONTEXT = DecoderContext.builder().build();
    /** The {@link #codecRegistry} codec of a {@link Document}, which encodes a Java value as a {@code Document} field holding it is written. */
    private static final Codec<Document> DOCUMENT_CODEC = codecRegistry.get(Document.class);
    /** The {@link #codecRegistry} codec of a {@link BsonDocument}, which builds the {@link RawBsonDocument} form of a document or array. */
    private static final Codec<BsonDocument> BSON_DOCUMENT_CODEC = codecRegistry.get(BsonDocument.class);
    /** Identity sentinel (compared with {@code ==}) for "no value field found", since a Map row's value field name may itself be {@code null}. */
    private static final String NO_SINGLE_VALUE_PROP = new String();

    /**
     * The id setter of a bean class: the {@code propName} it writes, its {@code setMethod}, the name of its bean property
     * ({@code beanPropName}, the {@code PropInfo.name} the bean's {@code BeanInfo} knows it by, or {@code null} when it knows
     * none), the setter's {@code rawParameterType}, the {@code parameterType} a value is converted to (narrowed for an erased
     * generic id, see {@link #idSetterType(Class, PropInfo)}), whether the setter is a bridge or takes an erased type variable,
     * and whether earlier versions stored the id as an ordinary field next to a generated {@code _id}
     * ({@code legacyNamedField}: the name they looked the id up by, see {@link #legacyIdLookupName(Method)}, differs from
     * the key they wrote it under, see {@link #legacyWrittenKey(Class, String, Method)}; see
     * {@link #legacyStoredId(Map, ParserUtil.BeanInfo, ObjectIdSetter, PropInfo, Object)}), and that lookup name itself
     * ({@code legacyLookupName}, the entry key an {@code @Entity} Map subclass's id is written from; cached because computing
     * it takes several reflective field lookups, and it would otherwise run on every such write).
     *
     * <p><b>WHY a name, not the {@link PropInfo}:</b> this is cached for the life of the class, but the library's pool of
     * {@code BeanInfo}s is bounded and builds new {@code PropInfo} instances for a type it has evicted, so comparing a cached
     * instance by identity would silently fail. The property is looked up by this name in the {@code BeanInfo} of each read.</p>
     */
    private record ObjectIdSetter(String propName, Method setMethod, String beanPropName, Class<?> rawParameterType, Class<?> parameterType,
            boolean genericOrBridge, boolean legacyNamedField, String legacyLookupName) {
    }

    // A ClassValue does not pin application classes. Discovery completes before a registration can replace the
    // result, so a concurrent first lookup cannot overwrite a registered id with its automatically chosen one.
    private static final ClassValue<AtomicReference<ObjectIdSetter>> classIdSetterPool = new ClassValue<>() {
        @Override
        protected AtomicReference<ObjectIdSetter> computeValue(final Class<?> rowType) {
            for (final String fieldName : readBeanInfo(rowType).idPropNameList) {
                final ObjectIdSetter setter = findObjectIdSetter(rowType, fieldName);

                if (setter != null) {
                    return new AtomicReference<>(setter);
                }
            }

            return new AtomicReference<>(findObjectIdSetter(rowType, ID));
        }
    };

    /** Marks a type whose decoded values need no conversion beyond the regular pass, see {@link #propConversions(Type)}. */
    private static final PropConversions NO_PROP_CONVERSIONS = new PropConversions(Map.of(), false, null, null);
    /** Per parameterized bean type, see {@link #propConversions(Type)}. */
    private static final ContainerTypes.Cache<Type<?>, PropConversions> propConversionsPool = new ContainerTypes.Cache<>();

    /**
     * Per-property conversion rules for a raw bean. Most properties need no special handling.
     * A rule records when to inspect a scalar, when to wrap a single value as an element and
     * which list type to use for an {@code Iterable}. The reflection type preserves bindings
     * such as {@code Outer<Long>.Rows} that a plain {@link Type} can lose. The date subclass is the
     * declared class of a property like {@code EventDate at}, whose {@link Type} is the one of {@link Date}.
     */
    private record PropertyRead(Type<?> iterableListType, java.lang.reflect.Type ownerBoundType, Class<?> dateSubclass, boolean everyValue, boolean parseText,
            boolean inspectNumber, boolean typedWrap, boolean dateTimeWrap) {
        boolean inspects(final Object value) {
            return everyValue || parseText && value instanceof String || inspectNumber && value instanceof Number;
        }
    }

    /** Keep names instead of descriptors so a refresh of the bean metadata does not invalidate the rules. */
    private record BeanReadMeta(PropConversions propConversions, Map<String, PropertyRead> properties) {
    }

    private static final BeanReadMeta NON_BEAN_READ_META = new BeanReadMeta(NO_PROP_CONVERSIONS, Map.of());
    private static final ClassValue<BeanReadMeta> beanReadMetaPool = new ClassValue<>() {
        @Override
        protected BeanReadMeta computeValue(final Class<?> cls) {
            if (!Beans.isBeanClass(cls) || Map.class.isAssignableFrom(cls)) {
                return NON_BEAN_READ_META;
            }

            // A raw declaration can still specify a concrete element type through a bound such as T extends List<Long>.
            // Cache its resolved conversions with the class so embedded documents and stored JSON use the same rules.
            final Type<?> classType = N.typeOf(cls);
            final PropConversions conversions = classType.isBean() ? resolvePropConversions(cls, ContainerTypes.boundedBeanType(classType))
                    : NO_PROP_CONVERSIONS;
            final Map<String, PropertyRead> properties = new HashMap<>();
            for (final PropInfo property : readBeanInfo(cls).propInfoList) {
                if (property.isSkippedOnWrite()) {
                    continue;
                }

                final java.lang.reflect.Type declaration = propertyDeclaration(property);
                final java.lang.reflect.Type ownerBound = ContainerTypes.iterableAsList(ContainerTypes.ownerType(declaration, property.clazz));
                final Class<?> declaredClass = rawClassOf(declaration);
                // A codec of the property's own (@Type) has another Type. It alone knows what a stored number means, so its setter reads it.
                final Class<?> dateSubclass = declaredClass != null && isDateSubclass(declaredClass) && N.typeOf(declaredClass).equals(property.jsonXmlType)
                        ? declaredClass
                        : null;
                final Type<?> type = ContainerTypes.iterableAsList(property.jsonXmlType);
                final Type<?> iterableList = type == property.jsonXmlType ? null : type;
                final Class<?> raw = property.clazz;

                // Inspect ordinary text and numbers only at the properties that need it. One date or
                // Decimal128 column should not send every scalar in the row through BSON conversion.
                final boolean dateTimeWrap = wrapsDateTimeValue(type);
                final boolean typedWrap = needsTypedWrap(type, ownerBound);
                final boolean everyValue = raw == Decimal128.class || isDeclaredWrapper(type) || BsonValue.class.isAssignableFrom(raw) || isBsonValueClass(raw)
                        || isWrittenTextClass(raw) || raw == Number.class || raw == ByteBuffer.class || iterableList != null || typedWrap || dateTimeWrap
                        || dateSubclass != null || isByteBufferCollectionType(type) || isBroadInterface(type.javaType()) || isStringElementArrayType(raw);
                final boolean inspectNumber = !everyValue && (readsNumberInUtc(type) || epochNumberClass(type) != null);
                final boolean parseText = !everyValue && (raw == ByteBuffer[].class || readsJsonStructure(type, ownerBound));

                if (everyValue || parseText || inspectNumber || ownerBound != null) {
                    properties.put(property.name,
                            new PropertyRead(iterableList, ownerBound, dateSubclass, everyValue, parseText, inspectNumber, typedWrap, dateTimeWrap));
                }
            }

            return new BeanReadMeta(conversions, Map.copyOf(properties));
        }
    };

    /** The Type of {@code List<ByteBuffer>}, which base64 text stored for a collection of buffers is read as. */
    private static final Type<?> LIST_OF_BYTE_BUFFER_TYPE = N.typeOf("java.util.List<java.nio.ByteBuffer>");

    /** The innermost element of a single value's target containers, including recursive declarations. */
    private enum ElementKind {
        BINARY, OTHER, RECURSIVE
    }

    private static final ContainerTypes.Cache<Object, ElementKind> elementKindPool = new ContainerTypes.Cache<>();
    /**
     * How many times the types of a chain may nest deeper than any type before them in it before the chain is taken to grow
     * without end. (Well under the 64 levels a Type nests at most.)
     */
    private static final int MAX_WRAP_TYPE_GROWTH = 16;

    /**
     * Protected no-arg constructor for subclasses; this class is not intended to be instantiated
     * directly. Use a concrete subclass such as {@link MongoDB} (sync) or the reactive streams
     * variant {@link com.landawn.abacus.da.mongodb.reactivestreams.MongoDB}.
     */
    protected MongoDBBase() {
    }

    /**
     * Name of the per-group count column produced by the {@code groupByAndCount} pipelines.
     *
     * <p><b>Internal:</b> shared by the sync and reactive streams executors so that the count accumulator they build
     * and the collision check in {@link #checkGroupFieldNotCountColumn(String, Class)} always agree; not part of the
     * supported API.</p>
     */
    @Internal
    public static final String GROUP_COUNT_FIELD = "count";

    /**
     * Validates a single field path used by the {@code groupBy}/{@code groupByAndCount}/{@code distinct}
     * pipeline builders.
     *
     * <p><b>Internal:</b> this helper is public only so that the executors and mappers in the
     * {@code mongodb} and {@code mongodb.reactivestreams} packages can share it; it is not part of the supported
     * API and may change or be removed without notice.</p>
     *
     * <p>A grouping or projection stage treats a dotted name as a path. An empty path segment
     * ({@code "a..b"}, {@code "a."}, {@code ".a"}) would otherwise reach the server as an invalid path
     * expression or, under {@code "_id."}, produce an empty projection key, so it is rejected up front. So is a
     * path segment starting with {@code '$'} ({@code "$status"}, {@code "a.$b"}): the stages address the field as
     * {@code "$" + fieldName}, which would then form an aggregation variable reference ({@code "$$status"}, such as
     * {@code $$ROOT}) or an invalid field path. A {@code '$'} elsewhere in a segment ({@code "a$"}) is accepted.
     * This check is shared by the single-field and multi-field grouping overloads of the sync and
     * reactive streams executors and by both mappers' {@code distinct} pipelines.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDBBase.checkGroupFieldPath("address.city"); // OK
     * MongoDBBase.checkGroupFieldPath("price$");        // OK ('$' does not start the segment)
     * MongoDBBase.checkGroupFieldPath("address..city"); // throws IllegalArgumentException (empty segment)
     * MongoDBBase.checkGroupFieldPath("");              // throws IllegalArgumentException (empty path)
     * MongoDBBase.checkGroupFieldPath("$status");       // throws IllegalArgumentException (segment starts with '$')
     * MongoDBBase.checkGroupFieldPath("address.$city"); // throws IllegalArgumentException (segment starts with '$')
     * }</pre>
     *
     * @param fieldName the field path to validate
     * @throws IllegalArgumentException if {@code fieldName} is null, empty, contains an empty path segment, or has a path segment starting with {@code '$'}
     */
    @Internal
    public static void checkGroupFieldPath(final String fieldName) throws IllegalArgumentException {
        N.checkArgNotEmpty(fieldName, cs.fieldName);

        if (fieldName.charAt(0) == '.' || fieldName.charAt(fieldName.length() - 1) == '.' || fieldName.indexOf("..") >= 0) {
            throw new IllegalArgumentException("Group field path contains an empty segment: " + fieldName);
        }

        // Grouping and distinct stages prepend '$' to address the document field ("$" + fieldName); a leading '$' on a
        // segment would form "$$..." (an aggregation variable reference such as $$ROOT or $$NOW) or an invalid field path.
        if (fieldName.charAt(0) == '$' || fieldName.indexOf(".$") >= 0) {
            throw new IllegalArgumentException("Group field path segment cannot start with '$': " + fieldName);
        }
    }

    /**
     * Splits a dotted field path at every {@code '.'}, keeping empty segments ({@code "a."} is {@code ["a", ""]}), unlike
     * {@code String.split}, which drops trailing empty strings.
     *
     * @param path the projected field path
     * @return its field names in encounter order
     */
    @Internal
    public static List<String> splitPath(final String path) {
        final int firstDot = path.indexOf('.');

        if (firstDot < 0) {
            return Collections.singletonList(path);
        }

        final List<String> parts = new ArrayList<>(4);
        int start = 0;
        int dot = firstDot;

        do {
            parts.add(path.substring(start, dot));
            start = dot + 1;
            dot = path.indexOf('.', start);
        } while (dot >= 0);

        parts.add(path.substring(start));
        return parts;
    }

    /**
     * Inserts a field path into a {@code $group} key document as a nested expression object.
     *
     * <p><b>Internal:</b> this helper is public only so that the executors in the {@code mongodb} and
     * {@code mongodb.reactivestreams} packages can share it; it is not part of the supported API and may change or
     * be removed without notice.</p>
     *
     * <p>MongoDB rejects a literal dotted key in a {@code $group} expression object, so
     * {@code "address.city"} must be expressed as {@code {address: {city: ...}}}. Each leaf is
     * {@code {$ifNull: ["$address.city", null]}} rather than a bare {@code "$address.city"}: in an expression object the
     * server omits a field missing from the document but keeps an explicit {@code null}, which would split documents
     * without the field and documents holding {@code null} into two groups; with {@code $ifNull} both form the single
     * {@code null}-key group, as with a single-field {@code _id: "$field"}.
     * Ancestor/descendant paths cannot share this shape and are rejected, but repeated identical
     * paths are harmless. This helper is shared by the multi-field grouping overloads of the sync
     * and reactive streams executors.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Document groupFields = new Document();
     * MongoDBBase.appendGroupField(groupFields, "address.city"); // {address: {city: {$ifNull: ["$address.city", null]}}}
     * MongoDBBase.appendGroupField(groupFields, "address");      // throws IllegalArgumentException (overlapping paths)
     * MongoDBBase.appendGroupField(groupFields, "$status");      // throws IllegalArgumentException (segment starts with '$', see checkGroupFieldPath)
     * }</pre>
     *
     * @param groupFields the {@code $group} key document to append to, built only by previous calls of this method
     * @param fieldName the field path to group by; dotted paths are nested
     * @throws IllegalArgumentException if {@code groupFields} is null, if {@code fieldName} is null, empty, contains an
     *         empty path segment, or has a path segment starting with {@code '$'} (such as {@code "$a"} or {@code "a.$b"}),
     *         or if it overlaps (as ancestor or descendant) a path already present in {@code groupFields}
     */
    @Internal
    public static void appendGroupField(final Document groupFields, final String fieldName) throws IllegalArgumentException {
        N.checkArgNotNull(groupFields, cs.groupFields);
        checkGroupFieldPath(fieldName);

        final List<String> path = splitPath(fieldName);
        final int lastIdx = path.size() - 1;
        Document parent = groupFields;

        for (int i = 0; i <= lastIdx; i++) {
            final String segment = path.get(i);
            final Object existing = parent.get(segment);

            if (i == lastIdx) {
                if (existing instanceof Document && !isGroupFieldLeaf(existing)) {
                    throw new IllegalArgumentException("Overlapping group field paths: " + fieldName);
                }

                // $ifNull puts a missing field and an explicit null into one group, as a single-field _id: "$a" does.
                parent.put(segment, new Document(_$IF_NULL, Arrays.asList("$" + fieldName, null)));
            } else if (existing == null) {
                final Document child = new Document();
                parent.put(segment, child);
                parent = child;
            } else if (existing instanceof final Document child && !isGroupFieldLeaf(child)) {
                parent = child;
            } else {
                throw new IllegalArgumentException("Overlapping group field paths: " + fieldName);
            }
        }
    }

    private static final String _$IF_NULL = "$ifNull";

    /**
     * Tells whether a {@code $group} key node is a field expression written by {@link #appendGroupField(Document, String)}
     * rather than an intermediate path document. Every leaf is a single-entry {@code {$ifNull: [...]}} document, and an
     * intermediate path document can never hold an {@code "$ifNull"} key because {@link #checkGroupFieldPath(String)}
     * rejects every {@code '$'}-prefixed segment first; the additional {@link List} check is purely defensive.
     */
    private static boolean isGroupFieldLeaf(final Object node) {
        return node instanceof final Document doc && doc.size() == 1 && doc.get(_$IF_NULL) instanceof List;
    }

    /**
     * Rebuilds embedded {@code _id} fields as a fresh expression object in a grouping or distinct projection.
     *
     * <p><b>Internal:</b> this helper is public only so that the executors and mappers in the
     * {@code mongodb} and {@code mongodb.reactivestreams} packages can share it; it is not part of the supported
     * API and may change or be removed without notice.</p>
     *
     * <p>A dotted projection traverses the previous {@code _id} when it is an array, changing the result's
     * shape. The {@code $mergeObjects} expression wrapper forces expression evaluation (a bare nested document
     * is still a traversing projection) and preserves the complete key value, including empty and nested arrays.
     * This helper is shared by the grouping and {@code distinct} pipelines of the sync and reactive streams
     * executors and mappers.</p>
     *
     * <p>Every {@code _id.*} key is validated before {@code project} is modified, so a rejected projection is
     * left unchanged. A projection value that is itself a {@link Document} (an expression) is kept as-is and is
     * never treated as the parent of another {@code _id.*} path.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Document project = new Document("_id", 0).append("_id.part", "$_id");
     * MongoDBBase.rebuildEmbeddedIdProjection(project);
     * // project is now {_id: {$mergeObjects: [{part: "$_id"}]}}: the _id: 0 exclusion is replaced because
     * // mixing it with _id.* paths would be a server-side path-collision error.
     *
     * MongoDBBase.rebuildEmbeddedIdProjection(new Document("_id.a", "$x").append("_id.a.b", "$y"));
     * // throws IllegalArgumentException (overlapping _id paths)
     * }</pre>
     *
     * @param project the projection document to rebuild in place
     * @return the same projection document, with any {@code _id.*} keys nested under a {@code $mergeObjects} expression
     * @throws IllegalArgumentException if {@code project} is null, an {@code _id.*} key contains an empty path segment
     *         (such as {@code "_id."} or {@code "_id..a"}) or a path segment starting with {@code '$'} (such as
     *         {@code "_id.$"} or {@code "_id.$a"}), or two {@code _id.*} keys overlap as ancestor and descendant
     */
    @Internal
    public static Document rebuildEmbeddedIdProjection(final Document project) throws IllegalArgumentException {
        N.checkArgNotNull(project, cs.project);

        List<String> idFields = null;

        for (final String field : project.keySet()) {
            if (field != null && field.startsWith(_ID + ".")) {
                if (idFields == null) {
                    idFields = new ArrayList<>();
                }

                idFields.add(field);
            }
        }

        if (idFields == null) {
            return project;
        }

        final Document id = new Document();
        // Only nodes created here may be descended into: a Document-valued projection expression is a leaf, so an
        // overlapping deeper path is rejected instead of being merged into (or, in reverse order, overwriting) it.
        final Set<Document> createdNodes = Collections.newSetFromMap(new IdentityHashMap<>());

        for (final String field : idFields) {
            checkGroupFieldPath(field);

            final List<String> path = splitPath(field);
            final int lastIdx = path.size() - 1;
            Document parent = id;

            for (int i = 1; i < lastIdx; i++) {
                final String segment = path.get(i);
                final Object existing = parent.get(segment);

                if (existing == null && !parent.containsKey(segment)) {
                    final Document child = new Document();
                    parent.append(segment, child);
                    createdNodes.add(child);
                    parent = child;
                } else if (existing instanceof final Document child && createdNodes.contains(child)) {
                    parent = child;
                } else {
                    throw new IllegalArgumentException("Overlapping _id projection paths: " + field);
                }
            }

            final String leaf = path.get(lastIdx);

            if (parent.containsKey(leaf)) {
                throw new IllegalArgumentException("Overlapping _id projection paths: " + field);
            }

            parent.append(leaf, project.get(field));
        }

        // Mutate the caller's projection only after every _id.* key has been validated.
        for (final String field : idFields) {
            project.remove(field);
        }

        project.put(_ID, new Document("$mergeObjects", N.asList(id)));
        return project;
    }

    /**
     * Rejects a {@code groupByAndCount} group field that would collide with the count column.
     *
     * <p><b>Internal:</b> this helper is public only so that the executors in the {@code mongodb} and
     * {@code mongodb.reactivestreams} packages can share it; it is not part of the supported API and may change or
     * be removed without notice.</p>
     *
     * <p>Non-{@link Document} {@code groupByAndCount} rows are projected as
     * {@code {<fieldName>: <key>, count: <n>}}: a group field literally named {@code "count"} (the
     * {@link #GROUP_COUNT_FIELD}) would be overwritten by the count, while {@code "count.x"} conflicts with that
     * parent projection. {@link Document} rows keep the group key under {@code _id}, so both names remain usable
     * with a {@link Document} row type. This check is shared by the sync and reactive streams executors.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MongoDBBase.checkGroupFieldNotCountColumn("count.value", Map.class);      // throws IllegalArgumentException
     * MongoDBBase.checkGroupFieldNotCountColumn("count.value", Document.class); // OK: key stays under _id
     * }</pre>
     *
     * @param fieldName the group field path to check
     * @param rowType the requested result type
     * @throws IllegalArgumentException if {@code fieldName} is {@code "count"} or starts with {@code "count."}
     *         and {@code rowType} is not {@link Document}
     */
    @Internal
    public static void checkGroupFieldNotCountColumn(final String fieldName, final Class<?> rowType) throws IllegalArgumentException {
        if ((GROUP_COUNT_FIELD.equals(fieldName) || (fieldName != null && fieldName.startsWith(GROUP_COUNT_FIELD + "."))) && !Document.class.equals(rowType)) {
            throw new IllegalArgumentException(
                    "Group field name '" + fieldName + "' conflicts with the count column of groupByAndCount; use Document as the row type");
        }
    }

    /**
     * Registers a custom property name to be mapped to MongoDB's "_id" field for a specific class.
     *
     * <p>This method allows explicit mapping of a Java property to MongoDB's "_id" field when
     * the default conventions ("id" property or @Id annotation) are not suitable. The specified
     * property must have both getter and setter methods and accept either String or ObjectId types (for a property declared
     * by a generic superclass, the type {@code documentClass} binds; the same rule finds an {@code @Id} or {@code id}
     * property without registration).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Map a String "userId" property to MongoDB's _id field:
     * MongoDB.registerIdProperty(User.class, "userId");      // userId now (de)serializes as _id
     *
     * // An ObjectId-typed property is also accepted:
     * MongoDB.registerIdProperty(Account.class, "objectId");
     *
     * // The property type must be String or ObjectId:
     * MongoDB.registerIdProperty(User.class, "age");         // throws IllegalArgumentException (int is neither String nor ObjectId)
     *
     * // The property must have a getter and a setter:
     * MongoDB.registerIdProperty(User.class, "unknownProp"); // throws IllegalArgumentException (no getter/setter)
     *
     * // Preferred alternative -- annotate the property instead:
     * // public class User { @Id private String userId; }
     * }</pre>
     *
     * @param documentClass the entity class to configure ID property mapping for; must not be {@code null}
     * @param idPropertyName the name of the property to map to MongoDB's "_id" field; must not be {@code null}
     * @throws IllegalArgumentException if {@code documentClass} or {@code idPropertyName} is {@code null}, if the class lacks getter/setter
     *         methods for the property, or if the property type is not {@link String} or {@link ObjectId}
     * @see com.landawn.abacus.annotation.Id
     * @see ObjectId
     * @deprecated Use {@code @Id} annotation on the desired property instead of programmatic registration.
     *             This approach provides better compile-time safety and clearer code intent.
     */
    @Deprecated
    public static void registerIdProperty(final Class<?> documentClass, final String idPropertyName) throws IllegalArgumentException {
        N.checkArgNotNull(documentClass, cs.documentClass);
        N.checkArgNotNull(idPropertyName, cs.idPropertyName);

        final Method setMethod = Beans.getPropSetter(documentClass, idPropertyName);

        if (Beans.getPropGetter(documentClass, idPropertyName) == null || setMethod == null) {
            throw new IllegalArgumentException("The specified class: " + ClassUtil.getCanonicalClassName(documentClass)
                    + " doesn't have getter or setter method for the specified id property: " + idPropertyName);
        }

        final ObjectIdSetter idSetter = buildObjectIdSetter(documentClass, idPropertyName, setMethod);

        if (!(String.class.isAssignableFrom(idSetter.parameterType()) || ObjectId.class.isAssignableFrom(idSetter.parameterType()))) {
            throw new IllegalArgumentException(
                    "The parameter type of the specified id setter method must be 'String' or 'ObjectId': " + setMethod.toGenericString());
        }

        classIdSetterPool.get(documentClass).set(idSetter);
    }

    /**
     * Creates a BSON filter document for querying by ObjectId using a string representation.
     *
     * <p>This utility method converts a string ObjectId to a proper BSON filter that can be
     * used in MongoDB find operations. The string must be a valid 24-character hexadecimal
     * ObjectId representation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Build an _id filter from a 24-char hex string:
     * Bson filter = MongoDB.objectIdToFilter("507f1f77bcf86cd799439011");
     * // filter is a Document holding the ObjectId as the _id value: {"_id": ObjectId("507f1f77bcf86cd799439011")}
     * // (the {"$oid": "..."} form is the Extended-JSON serialization of that ObjectId, not the in-memory value)
     * Document doc = collection.find(filter).first();
     *
     * MongoDB.objectIdToFilter((String) null);            // throws IllegalArgumentException
     * MongoDB.objectIdToFilter("");                       // throws IllegalArgumentException
     * MongoDB.objectIdToFilter("not-a-valid-objectid");   // throws IllegalArgumentException
     * }</pre>
     *
     * @param objectId the string representation of the ObjectId (24 hex characters)
     * @return a Bson filter document that matches the specified ObjectId
     * @throws IllegalArgumentException if objectId is null or empty, or is not a valid hexadecimal ObjectId representation
     * @see ObjectId
     * @see #objectIdToFilter(ObjectId)
     */
    public static Bson objectIdToFilter(final String objectId) throws IllegalArgumentException {
        N.checkArgNotEmpty(objectId, cs.objectId);

        return objectIdToFilter(new ObjectId(objectId));
    }

    /**
     * Creates a BSON filter document for querying by ObjectId.
     *
     * <p>This utility method creates a properly structured BSON filter document containing
     * the MongoDB "_id" field with the specified ObjectId value. This filter can be used
     * directly in find, update, or delete operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ObjectId oid = new ObjectId("507f1f77bcf86cd799439011");
     * Bson filter = MongoDB.objectIdToFilter(oid);
     * // filter is a Document holding the ObjectId as the _id value: {"_id": ObjectId("507f1f77bcf86cd799439011")}
     * // (the {"$oid": "..."} form is the Extended-JSON serialization of that ObjectId, not the in-memory value)
     * collection.deleteOne(filter);
     *
     * MongoDB.objectIdToFilter((ObjectId) null);          // throws IllegalArgumentException
     * }</pre>
     *
     * @param objectId the ObjectId to create a filter for
     * @return a Bson filter document that matches the specified ObjectId
     * @throws IllegalArgumentException if objectId is null
     * @see Document
     * @see #objectIdToFilter(String)
     */
    public static Bson objectIdToFilter(final ObjectId objectId) throws IllegalArgumentException {
        N.checkArgNotNull(objectId, cs.objectId);

        return new Document(_ID, objectId);
    }

    /**
     * Creates an instance of the specified target class from a JSON string.
     *
     * <p>This method parses the provided JSON string and creates an instance of the specified BSON type.
     * It supports MongoDB's native BSON types including Document, BasicBSONObject, and BasicDBObject.
     * Parsing is performed by the framework's JSON parser, so the input should be standard JSON.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Parse JSON into a Document (numbers/booleans become Integer/Double/Boolean):
     * Document doc = MongoDB.fromJson("{\"name\": \"John\", \"age\": 30, \"active\": true}", Document.class);
     * doc.getString("name");                              // returns "John"
     * doc.get("age");                                     // returns Integer 30
     * doc.get("active");                                  // returns Boolean true
     *
     * // A decimal becomes a Double:
     * MongoDB.fromJson("{\"score\": 4.5}", Document.class).get("score"); // returns Double 4.5
     *
     * // The same JSON parsed into the legacy BSON types:
     * BasicBSONObject bson = MongoDB.fromJson("{\"name\": \"John\"}", BasicBSONObject.class);
     * BasicDBObject dbObj  = MongoDB.fromJson("{\"name\": \"John\"}", BasicDBObject.class);
     *
     * // Nested objects become nested maps:
     * Document nested = MongoDB.fromJson("{\"name\": \"John\", \"address\": {\"city\": \"NYC\"}}", Document.class);
     * ((Map<String, Object>) nested.get("address")).get("city"); // returns "NYC"
     *
     * // An unsupported target type is rejected:
     * MongoDB.fromJson("{}", String.class);              // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the target BSON type
     * @param json the JSON string to parse; may be {@code null}, empty or blank, in which case an empty
     *             instance of {@code rowType} is returned
     * @param rowType the target class - must not be {@code null} and must be one of: {@link Bson},
     *                {@link Document}, {@link BasicBSONObject}, or {@link BasicDBObject}
     * @return an instance of the specified type populated with the JSON data
     * @throws IllegalArgumentException if {@code rowType} is {@code null} or is not one of the supported BSON types
     * @throws ParsingException if {@code json} is not blank and is malformed or does not represent a JSON object
     * @throws UncheckedIOException if a delegated value reader cannot read data needed to materialize a JSON value
     * @see Document
     * @see org.bson.BasicBSONObject
     * @see com.mongodb.BasicDBObject
     */
    public static <T> T fromJson(final String json, final Class<T> rowType) throws IllegalArgumentException, ParsingException, UncheckedIOException {
        N.checkArgNotNull(rowType, cs.rowType);

        final Map<String, Object> result;

        if (rowType.equals(Bson.class) || rowType.equals(Document.class)) {
            result = new Document();
        } else if (rowType.equals(BasicBSONObject.class)) {
            result = new BasicBSONObject();
        } else if (rowType.equals(BasicDBObject.class)) {
            result = new BasicDBObject();
        } else {
            throw new IllegalArgumentException("Unsupported type: " + ClassUtil.getCanonicalClassName(rowType));
        }

        jsonParser.parseInto(json, result);

        return rowType.cast(result);
    }

    /**
     * Converts a BSON object to its JSON string representation.
     *
     * <p>This method converts a BSON object to a JSON string using MongoDB's codec registry.
     * For a plain map such as a {@link Document}, it reads the map and its nested maps and collections once in iteration order.
     * Ordinary map and collection values shared with a driver codec (for example, the value of {@code Filters.eq})
     * use the same snapshot. This also applies to a filter nested in a comparison or in the values of
     * {@code Filters.in}, {@code Filters.nin}, {@code Filters.all}, {@code Updates.pushEach},
     * {@code Updates.addEachToSet} or {@code Updates.pullAll}.
     * Builders that iterate arguments directly, such as {@code Filters.in}, require reflective access to the driver's
     * inputs for sharing. Circular or excessively nested filters raise a {@link ParsingException}.
     * It decodes a {@link BsonDocument} or the BSON produced by a driver-built filter, update, sort or projection
     * to a {@link Document} of plain Java values before conversion. A {@link BsonValue} or a
     * driver-built filter nested in a plain Map ({@code new Document("$or", List.of(Filters.eq("a", 1)))}) is rendered as the
     * value it decodes to, as in a {@code BsonDocument}. The output follows standard JSON format (not MongoDB Extended JSON).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // A Document is a Map, so it is serialized directly:
     * Document doc = new Document("name", "John").append("age", 30);
     * String json = MongoDB.toJson(doc);                 // returns {"name": "John", "age": 30}
     *
     * // Nested documents are serialized recursively:
     * Document withNested = new Document("user", new Document("name", "John"));
     * MongoDB.toJson(withNested);                         // returns {"user": {"name": "John"}}
     *
     * // An empty document:
     * MongoDB.toJson(new Document());                     // returns {}
     *
     * // A driver-built filter is rendered by value:
     * MongoDB.toJson(Filters.eq("age", 30));              // returns {"age": 30}
     *
     * // A null argument is rejected:
     * MongoDB.toJson((Bson) null);                        // throws IllegalArgumentException
     * }</pre>
     *
     * @param bson the BSON object to convert to JSON; must not be {@code null}
     * @return the JSON string representation of the BSON object
     * @throws IllegalArgumentException if {@code bson} is {@code null}
     * @throws CodecConfigurationException if a non-Map BSON value (also one nested in a Map) or one of its fields has no usable codec
     * @throws ParsingException if a document contains a cycle, exceeds the JSON nesting limit, has duplicate map keys under
     *         equality comparison, or has an unsupported structure
     * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader while generating JSON
     * @throws RuntimeException if the supplied BSON implementation or one of its codecs throws while materializing the document
     * @see Document
     * @see org.bson.conversions.Bson
     */
    public static String toJson(final Bson bson)
            throws IllegalArgumentException, CodecConfigurationException, ParsingException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(bson, cs.bson);

        if (bson instanceof Map && !(bson instanceof BsonDocument)) {
            return mapToJson(bson);
        }

        // A BsonDocument (also what driver builders such as Filters/Updates render to) holds BsonValue wrappers,
        // which N.toJson would serialize as beans ({"a": {"value": 1}}). Decode it to a plain Document first.
        final JsonTraversal traversal = new JsonTraversal();
        return N.toJson(traversal.decodeForJson(bson,
                () -> bson instanceof final BsonDocument bd ? bd : traversal.snapshotFilter(bson, 1).toBsonDocument(Document.class, JSON_CODEC_REGISTRY)));
    }

    private static String mapToJson(final Object map) {
        return N.toJson(new JsonTraversal().plainJsonValue(map, 1));
    }

    /** The nesting limit for structured values in {@code N.toJson} (JsonParserImpl.MAX_SERIALIZATION_DEPTH). */
    private static final int MAX_JSON_DEPTH = 256;

    /**
     * Some driver builders consume their iterables or call child filters directly, without invoking a codec.
     * The public Bson API only exposes the result, by which time a one-shot input is exhausted. Identify the
     * driver's actual builder classes by their factories and read only those inputs, without modifying a filter.
     * If a different driver layout or module policy hides a field, leave the builder to its own implementation.
     */
    private static final class FilterInputs {
        private static final Class<?> ITEMS = Filters.in("x", List.of()).getClass();
        private static final Class<?> AND = Filters.and(List.of()).getClass();
        private static final Class<?> OR_NOR = Filters.or(List.of()).getClass();
        private static final Class<?> NOT = Filters.not(Filters.eq("x", 1)).getClass();
        private static final Class<?> ELEM_MATCH = Filters.elemMatch("x", Filters.eq("y", 1)).getClass();
        private static final Class<?> SIMPLE_ENCODING = Filters.eq("x", 1).getClass();
        private static final Class<?> COMPARISON = Filters.ne("x", 1).getClass();
        private static final Class<?> PUSH_EACH = Updates.pushEach("x", List.of()).getClass();
        private static final Class<?> WITH_EACH = Updates.addEachToSet("x", List.of()).getClass();
        private static final Class<?> PULL_ALL = Updates.pullAll("x", List.of()).getClass();
        private static final Class<?> COMPOSITE = Updates.combine(List.of()).getClass();
        private static final Class<?> SIMPLE_UPDATE = Updates.pull("x", 1).getClass();
        private static final Class<?> SIMPLE_BSON_KEY_VALUE = Updates.set(new BsonDocument()).getClass();
        private static final Class<?> PIPELINE_STAGE = Aggregates.match(Filters.eq("x", 1)).getClass();

        private static final Field VALUES = field(ITEMS, "values");
        private static final Field NAME = field(ITEMS, "fieldName");
        private static final Field OPERATOR = field(ITEMS, "operatorName");
        private static final Field CONJUNCTS = field(AND, "filters");
        private static final Field DISJUNCTS = field(OR_NOR, "filters");
        private static final Field CONNECTIVE = field(OR_NOR, "operator");
        private static final Field NEGATED = field(NOT, "filter");
        // Filters.elemMatch returns an anonymous class whose captured parameters are named val$fieldName and val$filter.
        private static final Field ELEM_MATCH_NAME = field(ELEM_MATCH, "val$fieldName");
        private static final Field ELEM_MATCH_FILTER = field(ELEM_MATCH, "val$filter");
        private static final Field ENCODING_NAME = field(SIMPLE_ENCODING, "fieldName");
        private static final Field ENCODING_VALUE = field(SIMPLE_ENCODING, "value");
        private static final Field COMPARISON_NAME = field(COMPARISON, "fieldName");
        private static final Field COMPARISON_OPERATOR = field(COMPARISON, "operatorName");
        private static final Field COMPARISON_VALUE = field(COMPARISON, "value");
        // PushUpdate inherits fieldName, values and operator from WithEachUpdate; options is its own field.
        private static final Field EACH_NAME = fieldFromHierarchy(PUSH_EACH, "fieldName");
        private static final Field EACH_VALUES = fieldFromHierarchy(PUSH_EACH, "values");
        private static final Field EACH_OPERATOR = fieldFromHierarchy(PUSH_EACH, "operator");
        private static final Field EACH_OPTIONS = field(PUSH_EACH, "options");
        private static final Field PULL_ALL_NAME = field(PULL_ALL, "fieldName");
        private static final Field PULL_ALL_VALUES = field(PULL_ALL, "values");
        private static final Field COMPOSITE_UPDATES = field(COMPOSITE, "updates");
        private static final Field UPDATE_NAME = field(SIMPLE_UPDATE, "fieldName");
        private static final Field UPDATE_VALUE = field(SIMPLE_UPDATE, "value");
        private static final Field UPDATE_OPERATOR = field(SIMPLE_UPDATE, "operator");
        private static final Field KEY_VALUE_NAME = field(SIMPLE_BSON_KEY_VALUE, "fieldName");
        private static final Field KEY_VALUE_VALUE = field(SIMPLE_BSON_KEY_VALUE, "value");
        private static final Field STAGE_NAME = field(PIPELINE_STAGE, "name");
        private static final Field STAGE_VALUE = field(PIPELINE_STAGE, "value");

        private static Field field(final Class<?> type, final String name) {
            try {
                final Field field = type.getDeclaredField(name);
                return field.trySetAccessible() ? field : null;
            } catch (final NoSuchFieldException | SecurityException e) {
                return null;
            }
        }

        private static Field fieldFromHierarchy(final Class<?> type, final String name) {
            for (Class<?> current = type; current != null; current = current.getSuperclass()) {
                final Field field = field(current, name);

                if (field != null) {
                    return field;
                }
            }

            return null;
        }

        static Object read(final Field field, final Bson filter) {
            try {
                return field == null ? null : field.get(filter);
            } catch (final IllegalAccessException e) {
                return null;
            }
        }
    }

    /**
     * One traversal per toJson call. Plain fields and driver codecs may visit the same single-pass container in either
     * order. Keep its original elements for codecs and cache the normalized values separately for plain JSON. Only the
     * driver callbacks need thread-local access, since their API does not take a traversal argument.
     */
    private static final class JsonTraversal {
        private final IdentityHashMap<Object, Object> sources = new IdentityHashMap<>(4);
        private final IdentityHashMap<Object, Object> snapshots = new IdentityHashMap<>(4);
        private int codecDepth;
        private boolean cut;

        @SuppressWarnings("unchecked")
        private List<Object> elements(final Iterable<?> collection) {
            List<Object> elements = (List<Object>) sources.get(collection);

            if (elements == null) {
                elements = new ArrayList<>();

                // Even size() or toArray() can consume a single-pass source.
                for (final Object element : collection) {
                    elements.add(element);
                }

                sources.put(collection, elements);
            }

            return elements;
        }

        /**
         * A map's own entries in iteration order, read once. Keys stay exactly as they are: a BSON codec must see
         * their original types (the driver rejects non-String keys), while the plain JSON copy normalizes its keys.
         */
        @SuppressWarnings("unchecked")
        private Map<Object, Object> sourceEntries(final Map<?, ?> map) {
            final Map<Object, Object> existing = (Map<Object, Object>) sources.get(map);

            if (existing != null) {
                return existing;
            }

            // DocumentCodec requires a Document. The ordinary map codec accepts any Map in iteration order.
            final Map<?, ?> target = map instanceof Document ? new Document() : new LinkedHashMap<>();
            final Map<Object, Object> copy = (Map<Object, Object>) target;
            int count = 0;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                try {
                    copy.put(entry.getKey(), entry.getValue());
                } catch (final StackOverflowError e) {
                    // An IdentityHashMap can hold a self-referential container key; hashing it overflows the stack.
                    throw new ParsingException("Cannot hash a circular or excessively nested JSON map key", e);
                }
                count++;
            }

            if (copy.size() != count) {
                throw new ParsingException("Duplicate JSON field names");
            }

            sources.put(map, copy);
            return copy;
        }

        /** A null snapshot marks an active visit. Completed snapshots can be shared by sibling fields. */
        private Object plainJsonValue(final Object value, final int depth) {
            // A legacy document such as LazyBSONObject has named fields without being a Map. (BasicBSONList is a List.)
            final BSONObject legacyDocument = value instanceof final BSONObject bson && !(value instanceof Map || value instanceof Collection) ? bson : null;

            if (value instanceof BsonValue || value instanceof Bson && !(value instanceof Map)) {
                return decodeDriverBsonValue(value);
            } else if (!(value instanceof Map || value instanceof Collection || value instanceof Object[] || legacyDocument != null)) {
                return value;
            } else if (value instanceof Collection && !(value instanceof List || value instanceof Set) && !N.typeOf(value.getClass()).isCollection()) {
                // A custom type such as Multiset writes its counts as text, not as a JSON array.
                return value;
            }

            if (depth > MAX_JSON_DEPTH) {
                throw jsonDepthExceeded(value.getClass());
            }

            if (snapshots.containsKey(value)) {
                final Object previous = snapshots.get(value);

                if (previous == null) {
                    throw new ParsingException("Cannot serialize a circular reference to " + ClassUtil.getClassName(value.getClass()));
                }

                return previous;
            }

            snapshots.put(value, null);
            final Object result;

            if (value instanceof Map || legacyDocument != null) {
                final Map<Object, Object> source = sourceEntries(legacyDocument == null ? (Map<?, ?>) value : legacyDocument.toMap());
                final Map<Object, Object> copy = new LinkedHashMap<>(source.size());

                for (final Map.Entry<?, ?> entry : source.entrySet()) {
                    final Object key = entry.getKey();
                    final Object plainKey = key instanceof String ? key : plainJsonValue(key, depth + 1);
                    final Object plainValue = plainJsonValue(entry.getValue(), depth + 1);

                    try {
                        copy.put(plainKey, plainValue);
                    } catch (final StackOverflowError e) {
                        // A non-container key can itself hash a cyclic member, for example a record holding a recursive list.
                        throw new ParsingException("Cannot hash a circular or excessively nested JSON map key", e);
                    }
                }

                if (copy.size() != source.size()) {
                    throw new ParsingException("Duplicate JSON field names");
                }

                result = copy;
            } else if (value instanceof final Collection<?> collection) {
                final List<Object> source = elements(collection);
                List<Object> copy = source;

                for (int i = 0; i < source.size(); i++) {
                    final Object plain = plainJsonValue(source.get(i), depth + 1);

                    if (plain != source.get(i)) {
                        if (copy == source) {
                            copy = new ArrayList<>(source);
                        }

                        copy.set(i, plain);
                    }
                }

                result = copy;
            } else {
                result = plainJsonArray((Object[]) value, depth);
            }

            snapshots.put(value, result);
            return result;
        }

        private Object[] plainJsonArray(final Object[] array, final int depth) {
            Object[] copy = null;

            for (int i = 0; i < array.length; i++) {
                final Object plain = plainJsonValue(array[i], depth + 1);

                if (copy == null && plain != array[i]) {
                    // The array's component type may not hold the decoded value.
                    copy = Arrays.copyOf(array, array.length, Object[].class);
                }

                if (copy != null) {
                    copy[i] = plain;
                }
            }

            return copy == null ? array : copy;
        }

        /**
         * Rebuild only builders that bypass the registry, using the same snapshots as ordinary document fields.
         * {@code elemMatch}, the update builders that iterate their list fields and aggregate stages call their inputs
         * directly; the others visit values through the registry, where {@link #codecValue} shares the snapshots.
         */
        private Bson snapshotFilter(final Bson filter, final int depth) {
            final Class<?> type = filter.getClass();

            if (type != FilterInputs.ITEMS && type != FilterInputs.AND && type != FilterInputs.OR_NOR && type != FilterInputs.NOT
                    && type != FilterInputs.ELEM_MATCH && type != FilterInputs.SIMPLE_ENCODING && type != FilterInputs.COMPARISON
                    && type != FilterInputs.PUSH_EACH && type != FilterInputs.WITH_EACH && type != FilterInputs.PULL_ALL && type != FilterInputs.COMPOSITE
                    && type != FilterInputs.SIMPLE_UPDATE && type != FilterInputs.SIMPLE_BSON_KEY_VALUE && type != FilterInputs.PIPELINE_STAGE) {
                return filter;
            }

            if (cut || depth > MAX_JSON_DEPTH || snapshots.containsKey(filter) && snapshots.get(filter) == null) {
                // As in JsonDepthGuardCodec, let the outer encoder finish before reporting a cycle.
                cut = true;
                return new BsonDocument();
            }

            if (snapshots.get(filter) instanceof final Bson previous) {
                return previous;
            }

            snapshots.put(filter, null);
            final Bson result = copyFilter(filter, type, depth);
            snapshots.put(filter, result);
            return result;
        }

        private List<Object> builderValues(final Iterable<?> values, final int depth) {
            // The driver calls toBsonDocument directly on Bson elements, bypassing the codec that shares their inputs.
            // A plain field can share this list, so leave its original elements in the source snapshot.
            final List<Object> source = elements(values);
            List<Object> copy = source;

            for (int i = 0; i < source.size(); i++) {
                if (source.get(i) instanceof final Bson child) {
                    final Bson snapshot = snapshotFilter(child, depth + 1);
                    if (cut) {
                        return List.of();
                    }
                    if (snapshot != child) {
                        if (copy == source) {
                            copy = new ArrayList<>(source);
                        }
                        copy.set(i, snapshot);
                    }
                }
            }

            return copy;
        }

        private Bson copyFilter(final Bson filter, final Class<?> type, final int depth) {
            if (type == FilterInputs.ITEMS) {
                if (FilterInputs.read(FilterInputs.NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.OPERATOR, filter) instanceof final String operator
                        && FilterInputs.read(FilterInputs.VALUES, filter) instanceof final Iterable<?> values) {
                    return switch (operator) {
                        case "$in" -> Filters.in(name, builderValues(values, depth));
                        case "$nin" -> Filters.nin(name, builderValues(values, depth));
                        case "$all" -> Filters.all(name, builderValues(values, depth));
                        default -> filter;
                    };
                }
            } else if (type == FilterInputs.NOT) {
                if (FilterInputs.read(FilterInputs.NEGATED, filter) instanceof final Bson child) {
                    return Filters.not(snapshotFilter(child, depth + 1));
                }
            } else if (type == FilterInputs.AND || type == FilterInputs.OR_NOR) {
                final boolean and = type == FilterInputs.AND;
                final Object operator = and ? null : FilterInputs.read(FilterInputs.CONNECTIVE, filter);

                if (!and && (!(operator instanceof final Enum<?> op) || !("OR".equals(op.name()) || "NOR".equals(op.name())))) {
                    return filter;
                }

                if (FilterInputs.read(and ? FilterInputs.CONJUNCTS : FilterInputs.DISJUNCTS, filter) instanceof final Iterable<?> children) {
                    final List<Bson> copy = new ArrayList<>();

                    for (final Object child : elements(children)) {
                        copy.add(snapshotFilter((Bson) child, depth + 1));

                        if (cut) {
                            return new BsonDocument();
                        }
                    }

                    return and ? Filters.and(copy) : "OR".equals(((Enum<?>) operator).name()) ? Filters.or(copy) : Filters.nor(copy);
                }
            } else if (type == FilterInputs.ELEM_MATCH) {
                if (FilterInputs.read(FilterInputs.ELEM_MATCH_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.ELEM_MATCH_FILTER, filter) instanceof final Bson child) {
                    return Filters.elemMatch(name, snapshotFilter(child, depth + 1));
                }
            } else if (type == FilterInputs.SIMPLE_ENCODING) {
                if (FilterInputs.read(FilterInputs.ENCODING_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.ENCODING_VALUE, filter) instanceof final Bson child) {
                    return Filters.eq(name, snapshotFilter(child, depth + 1));
                }
            } else if (type == FilterInputs.COMPARISON) {
                if (FilterInputs.read(FilterInputs.COMPARISON_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.COMPARISON_OPERATOR, filter) instanceof final String operator
                        && FilterInputs.read(FilterInputs.COMPARISON_VALUE, filter) instanceof final Bson child) {
                    return encodeNestedValue(name, operator, snapshotFilter(child, depth + 1));
                }
            } else if (type == FilterInputs.PUSH_EACH) {
                final Object options = FilterInputs.read(FilterInputs.EACH_OPTIONS, filter);

                if (FilterInputs.read(FilterInputs.EACH_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.EACH_VALUES, filter) instanceof final Iterable<?> values && options != null) {
                    return Updates.pushEach(name, builderValues(values, depth), (com.mongodb.client.model.PushOptions) options);
                }
            } else if (type == FilterInputs.WITH_EACH) {
                if (FilterInputs.read(FilterInputs.EACH_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.EACH_VALUES, filter) instanceof final Iterable<?> values
                        && "$addToSet".equals(FilterInputs.read(FilterInputs.EACH_OPERATOR, filter))) {
                    return Updates.addEachToSet(name, builderValues(values, depth));
                }
            } else if (type == FilterInputs.PULL_ALL) {
                if (FilterInputs.read(FilterInputs.PULL_ALL_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.PULL_ALL_VALUES, filter) instanceof final Iterable<?> values) {
                    return Updates.pullAll(name, builderValues(values, depth));
                }
            } else if (type == FilterInputs.COMPOSITE) {
                if (FilterInputs.read(FilterInputs.COMPOSITE_UPDATES, filter) instanceof final Iterable<?> updates) {
                    final List<Bson> copy = new ArrayList<>();

                    for (final Object child : elements(updates)) {
                        copy.add(snapshotFilter((Bson) child, depth + 1));

                        if (cut) {
                            return new BsonDocument();
                        }
                    }

                    return Updates.combine(copy);
                }
            } else if (type == FilterInputs.SIMPLE_UPDATE) {
                if (FilterInputs.read(FilterInputs.UPDATE_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.UPDATE_OPERATOR, filter) instanceof final String operator
                        && FilterInputs.read(FilterInputs.UPDATE_VALUE, filter) instanceof final Bson child) {
                    return encodeNestedValue(operator, name, snapshotFilter(child, depth + 1));
                }
            } else if (type == FilterInputs.SIMPLE_BSON_KEY_VALUE) {
                if (FilterInputs.read(FilterInputs.KEY_VALUE_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.KEY_VALUE_VALUE, filter) instanceof final Bson child) {
                    return encodeKeyValue(name, snapshotFilter(child, depth + 1));
                }
            } else if (type == FilterInputs.PIPELINE_STAGE) {
                if (FilterInputs.read(FilterInputs.STAGE_NAME, filter) instanceof final String name
                        && FilterInputs.read(FilterInputs.STAGE_VALUE, filter) instanceof final Bson child) {
                    final Bson snapshot = snapshotFilter(child, depth + 1);

                    return new Bson() {
                        @Override
                        public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> documentClass, final CodecRegistry registry) {
                            return new BsonDocument(name, snapshot.toBsonDocument(documentClass, registry));
                        }
                    };
                }
            }

            return filter;
        }

        /** Comparisons nest the operator under the field, while updates nest the field under the operator. */
        private Bson encodeNestedValue(final String outerName, final String innerName, final Bson value) {
            return new Bson() {
                @Override
                public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> documentClass, final CodecRegistry registry) {
                    final BsonDocumentWriter writer = new BsonDocumentWriter(new BsonDocument());
                    writer.writeStartDocument();
                    writer.writeName(outerName);
                    writer.writeStartDocument();
                    writer.writeName(innerName);
                    writeEncodedValue(writer, value, registry);
                    writer.writeEndDocument();
                    writer.writeEndDocument();
                    return writer.getDocument();
                }
            };
        }

        /** A SimpleBsonKeyValue (the whole-document form of {@code Updates.set}) with its Bson value snapshotted. */
        private Bson encodeKeyValue(final String operator, final Bson value) {
            return new Bson() {
                @Override
                public <TDocument> BsonDocument toBsonDocument(final Class<TDocument> documentClass, final CodecRegistry registry) {
                    final BsonDocumentWriter writer = new BsonDocumentWriter(new BsonDocument());
                    writer.writeStartDocument();
                    writer.writeName(operator);
                    writeEncodedValue(writer, value, registry);
                    writer.writeEndDocument();
                    return writer.getDocument();
                }
            };
        }

        /** Mirrors the driver's builder helper by rendering a snapshotted {@link Bson} value directly. */
        private static void writeEncodedValue(final BsonWriter writer, final Bson value, final CodecRegistry registry) {
            registry.get(BsonDocument.class).encode(writer, value.toBsonDocument(BsonDocument.class, registry), DEFAULT_ENCODER_CONTEXT);
        }

        /** Keep dedicated BSON codecs on their native values. Share inputs of the driver's container and filter codecs. */
        @SuppressWarnings("unchecked")
        private <T> T codecValue(final T value, final Class<T> encoderClass) {
            if (!(value instanceof BsonValue || value instanceof BSONObject)) {
                if (value instanceof final Iterable<?> collection && (encoderClass == Iterable.class || Collection.class.isAssignableFrom(encoderClass))) {
                    return (T) elements(collection);
                } else if (value instanceof final Map<?, ?> map && Map.class.isAssignableFrom(encoderClass)) {
                    return (T) sourceEntries(map);
                } else if (value instanceof final Bson filter && encoderClass == Bson.class) {
                    return (T) snapshotFilter(filter, 1);
                }
            }

            return value;
        }

        /** Returns the Java value a Document field holding the driver BSON value decodes to. */
        private Object decodeDriverBsonValue(final Object value) {
            return decodeForJson(value, () -> {
                final BsonDocument holder = new BsonDocument();
                JSON_DOCUMENT_CODEC.encode(new BsonDocumentWriter(holder), new Document(_ID, value), DEFAULT_ENCODER_CONTEXT);

                return holder;
            }).get(_ID);
        }

        private Document decodeForJson(final Object value, final Supplier<BsonDocument> encoding) {
            // A record accessor can call toJson while the outer call is encoding. Restore its depth, cut flag and sources.
            final JsonTraversal outer = JSON_CODEC_STATE.get();
            JSON_CODEC_STATE.set(this);

            try {
                // A lazy BsonDocumentWrapper is first encoded when the decoder reads it.
                final Document decoded = jsonDocumentCodec.decode(new JsonDocumentReader(encoding.get()), DEFAULT_DECODER_CONTEXT);

                if (cut) {
                    throw jsonDepthExceeded(value.getClass());
                }

                return decoded;
            } catch (final RuntimeException e) {
                // A driver codec wraps a failure of a nested value in CodecConfigurationException. Keep the documented
                // contract: duplicate keys and cycles in a value stay ParsingException however deeply the value is nested.
                final ParsingException parsing = parsingCause(e);

                if (parsing != null && parsing != e) {
                    throw parsing;
                }

                throw e;
            } catch (final StackOverflowError e) {
                // An opaque builder can still call child filters directly, bypassing the registry and the BSON reader.
                throw new ParsingException("Cannot serialize circular or excessively nested BSON of type " + ClassUtil.getClassName(value.getClass()), e);
            } finally {
                if (outer == null) {
                    JSON_CODEC_STATE.remove();
                } else {
                    JSON_CODEC_STATE.set(outer);
                }
            }
        }
    }

    private static ParsingException parsingCause(final Throwable error) {
        // Third-party codecs may throw exceptions whose cause chain loops back to an earlier exception.
        final Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>(4));
        for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
            if (cause instanceof final ParsingException parsing) {
                return parsing;
            }
        }

        return null;
    }

    private static ParsingException jsonDepthExceeded(final Class<?> type) {
        return new ParsingException("Serialization nesting depth exceeded " + MAX_JSON_DEPTH + " while writing " + ClassUtil.getClassName(type)
                + ": the object graph is probably circular (self reference)");
    }

    /**
     * A supplied BsonDocument can reference itself without ever passing through an encoder. Bound both kinds of
     * container while the driver reads them, before its recursive decoder can overflow the stack.
     */
    private static final class JsonDocumentReader extends BsonDocumentReader {
        private int depth;

        JsonDocumentReader(final BsonDocument document) {
            super(document);
        }

        @Override
        protected void doReadStartDocument() {
            if (++depth > MAX_JSON_DEPTH) {
                throw jsonDepthExceeded(BsonDocument.class);
            }
            super.doReadStartDocument();
        }

        @Override
        protected void doReadEndDocument() {
            super.doReadEndDocument();
            depth--;
        }

        @Override
        protected void doReadStartArray() {
            if (++depth > MAX_JSON_DEPTH) {
                throw jsonDepthExceeded(BsonArray.class);
            }
            super.doReadStartArray();
        }

        @Override
        protected void doReadEndArray() {
            super.doReadEndArray();
            depth--;
        }
    }

    /**
     * The most codecs {@link #JSON_CODEC_REGISTRY} runs nested in one another: twice {@link #MAX_JSON_DEPTH}, as a level of
     * nesting can take two codecs (a record component declared as {@code Object} is encoded by its declared type's codec,
     * which hands the value to the codec of its own class), so no value {@code N.toJson} would write is cut.
     */
    private static final int MAX_JSON_CODEC_DEPTH = 2 * MAX_JSON_DEPTH;

    /** The traversal whose driver callbacks are currently running on this thread. */
    private static final ThreadLocal<JsonTraversal> JSON_CODEC_STATE = new ThreadLocal<>();

    /**
     * The {@link #codecRegistry} codecs, each (but a {@link org.bson.codecs.RepresentationConfigurable} one, a leaf
     * {@code String} codec, which a record codec configures) in a {@link JsonDepthGuardCodec} that bounds how deeply they
     * nest: {@code toJson} encodes a driver-built value with them, in {@link JsonTraversal#decodeForJson(Object, Supplier)}.
     *
     * <p><b>WHY:</b> the codecs of a driver-built filter encode its values through the registry, each nested filter into a
     * writer of its own, so neither a writer's depth limit nor {@code N.toJson} sees the nesting. Without the guard a document
     * holding {@code Filters.eq("w", document)} (the document itself) would overflow the stack.</p>
     */
    private static final CodecRegistry JSON_CODEC_REGISTRY = CodecRegistries.fromProviders(new org.bson.codecs.configuration.CodecProvider() {
        @Override
        public <T> Codec<T> get(final Class<T> clazz, final CodecRegistry registry) {
            return get(clazz, Collections.emptyList(), registry);
        }

        @Override
        public <T> Codec<T> get(final Class<T> clazz, final List<java.lang.reflect.Type> typeArguments, final CodecRegistry registry) {
            // codecRegistry's codecs, built to resolve the codecs of nested values through registry (this registry)
            final Codec<T> codec = codecRegistry.get(clazz, typeArguments, registry);

            return codec == null || codec instanceof org.bson.codecs.RepresentationConfigurable ? codec : new JsonDepthGuardCodec<>(codec);
        }
    });

    // Only the value inside a synthetic one-field holder needs guarding. Caching the temporary holder in sources
    // would retain a second Document for every nested BSON value until the entire traversal finishes.
    private static final DocumentCodec JSON_DOCUMENT_CODEC = new DocumentCodec(JSON_CODEC_REGISTRY);

    /**
     * A codec that encodes with {@code delegate} unless {@link #MAX_JSON_CODEC_DEPTH} such encodings already run on the current
     * thread or one was cut: then it writes an empty document instead, and marks the encoding as cut, for
     * {@link JsonTraversal#decodeForJson(Object, Supplier)} to reject it. See {@link #JSON_CODEC_REGISTRY}.
     *
     * <p><b>WHY not throw here:</b> the exception would pass the {@code BsonCodec} of a driver-built filter on its way out,
     * which wraps it in a message built from the filter's {@code toString}, recursing through the same cycle and overflowing the
     * stack. Every value encoded once the encoding is cut is cut too, so a cycle that branches is not followed further.</p>
     */
    private static final class JsonDepthGuardCodec<T> implements Codec<T> {
        private final Codec<T> delegate;

        JsonDepthGuardCodec(final Codec<T> delegate) {
            this.delegate = delegate;
        }

        @Override
        public void encode(final BsonWriter writer, final T value, final EncoderContext encoderContext) {
            final JsonTraversal state = JSON_CODEC_STATE.get();

            if (state == null) {
                delegate.encode(writer, value, encoderContext);
                return;
            }

            if (state.cut || state.codecDepth >= MAX_JSON_CODEC_DEPTH) {
                state.cut = true;

                // valid wherever a value or a top-level document is expected
                writer.writeStartDocument();
                writer.writeEndDocument();

                return;
            }

            state.codecDepth++;

            try {
                delegate.encode(writer, state.codecValue(value, delegate.getEncoderClass()), encoderContext);
            } finally {
                state.codecDepth--;
            }
        }

        @Override
        public T decode(final BsonReader reader, final DecoderContext decoderContext) {
            return delegate.decode(reader, decoderContext);
        }

        @Override
        public Class<T> getEncoderClass() {
            return delegate.getEncoderClass();
        }
    }

    /**
     * Converts a BSONObject to its JSON string representation.
     *
     * <p>This method converts a BSONObject to a JSON string. If the BSONObject is already a Map,
     * it's converted directly. Otherwise (a {@code LazyBSONObject}, for example), it's first converted to a Map and then to
     * JSON format, as is such an object nested in it. A nested {@link BsonValue}
     * or driver-built filter is rendered as by {@link #toJson(Bson)}. The output follows standard JSON format.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BasicBSONObject bsonObj = new BasicBSONObject();
     * bsonObj.put("name", "Alice");
     * bsonObj.put("age", 25);
     * bsonObj.put("active", true);
     * String json = MongoDB.toJson(bsonObj);             // returns {"name": "Alice", "age": 25, "active": true}
     *
     * // An empty BSONObject:
     * MongoDB.toJson(new BasicBSONObject());             // returns {}
     *
     * // A null argument is rejected:
     * MongoDB.toJson((BSONObject) null);                 // throws IllegalArgumentException
     * }</pre>
     *
     * @param bsonObject the BSONObject to convert to JSON; must not be {@code null}
     * @return the JSON string representation of the BSONObject
     * @throws IllegalArgumentException if {@code bsonObject} is {@code null}
     * @throws ParsingException if a document contains a cycle, exceeds the JSON nesting limit, has duplicate map keys under
     *         equality comparison, or has an unsupported structure
     * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader while generating JSON
     * @throws CodecConfigurationException if a nested driver-built filter or one of its values has no usable codec
     * @see org.bson.BSONObject
     */
    public static String toJson(final BSONObject bsonObject)
            throws IllegalArgumentException, CodecConfigurationException, ParsingException, UncheckedIOException {
        N.checkArgNotNull(bsonObject, cs.bsonObject);

        return mapToJson(bsonObject instanceof Map ? bsonObject : bsonObject.toMap());
    }

    /**
     * Converts a BasicDBObject to its JSON string representation.
     *
     * <p>This method converts a MongoDB BasicDBObject to a JSON string using the standard JSON
     * serialization format. BasicDBObject is part of the legacy MongoDB Java driver and is
     * equivalent to a Map&lt;String, Object&gt; with BSON type awareness. The method handles all
     * standard BSON types and produces human-readable JSON output; a nested {@link BsonValue} or driver-built filter is
     * rendered as by {@link #toJson(Bson)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * BasicDBObject dbObj = new BasicDBObject();
     * dbObj.put("name", "Charlie");
     * dbObj.put("age", 28);
     * String json = MongoDB.toJson(dbObj);               // returns {"name": "Charlie", "age": 28}
     *
     * // An ObjectId value is rendered as its 24-char hex string (not as ObjectId("...")):
     * dbObj.put("_id", new ObjectId("507f1f77bcf86cd799439011"));
     * MongoDB.toJson(dbObj);
     * // returns {"name": "Charlie", "age": 28, "_id": "507f1f77bcf86cd799439011"}
     *
     * // A null argument is rejected:
     * MongoDB.toJson((BasicDBObject) null);              // throws IllegalArgumentException
     * }</pre>
     *
     * @param bsonObject the BasicDBObject to convert to JSON; must not be {@code null}
     * @return the JSON string representation of the BasicDBObject
     * @throws IllegalArgumentException if {@code bsonObject} is {@code null}
     * @throws ParsingException if a document contains a cycle, exceeds the JSON nesting limit, has duplicate map keys under
     *         equality comparison, or has an unsupported structure
     * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader while generating JSON
     * @throws CodecConfigurationException if a nested driver-built filter or one of its values has no usable codec
     * @see com.mongodb.BasicDBObject
     * @see #toJson(BSONObject)
     */
    public static String toJson(final BasicDBObject bsonObject)
            throws IllegalArgumentException, CodecConfigurationException, ParsingException, UncheckedIOException {
        N.checkArgNotNull(bsonObject, cs.bsonObject);

        return mapToJson(bsonObject);
    }

    /**
     * Converts an object to a BSON document.
     *
     * <p>This method converts various object types to BSON format for MongoDB operations. It accepts
     * entity objects with getter/setter methods, Maps, or arrays of property name-value pairs.
     * The resulting BSON document can be used directly in MongoDB operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Convert a Map to BSON:
     * Bson mapBson = MongoDB.toBson(Map.of("name", "Alice", "age", 25));
     * // returns a Document: {"name": "Alice", "age": 25}
     *
     * // Convert an entity (its readable properties become fields):
     * User user = new User("John", "john@example.com", 30);
     * Bson userBson = MongoDB.toBson(user);
     *
     * // A null argument is rejected:
     * MongoDB.toBson((Object) null);                      // throws IllegalArgumentException
     * }</pre>
     *
     * @param obj the object to convert; must not be {@code null} - can be an entity with getter/setter methods, {@code Map<String, Object>}, or array of property name-value pairs
     * @return a BSON document representation of the object
     * @throws IllegalArgumentException if {@code obj} is null or unsupported, a map contains duplicate field names,
     *         a field name is not a String, or a name/value array has odd length
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see Document
     * @see org.bson.conversions.Bson
     * @see #toDocument(Object)
     */
    public static Bson toBson(final Object obj) throws IllegalArgumentException, RuntimeException {
        return toDocument(obj);
    }

    /**
     * Creates a new BSON document with the specified parameters.
     *
     * <p>This method creates a BSON document from variable arguments that represent property name-value pairs,
     * or a single object (Map or entity). The arguments should be provided as alternating
     * property names and values, or as a single object to be converted.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Build BSON from alternating name/value pairs:
     * Bson userBson = MongoDB.toBson("name", "John", "age", 30, "active", true);
     * // returns a Document: {"name": "John", "age": 30, "active": true}
     *
     * // No arguments yields an empty document:
     * Bson empty = MongoDB.toBson();                      // returns an empty Document {}
     *
     * // An odd number of name/value elements is rejected:
     * MongoDB.toBson("name", "John", "age");              // throws IllegalArgumentException
     * }</pre>
     *
     * @param a variable arguments representing property name-value pairs, or a single object to convert.
     *          When {@code null} or empty an empty BSON document is returned. When length is 1 the single
     *          element is converted via {@link #toBson(Object)}. Otherwise the array is treated as alternating
     *          name-value pairs and must contain an even number of elements.
     * @return a BSON document created from the specified parameters; never {@code null}
     * @throws IllegalArgumentException if a single argument is null or unsupported, a map contains duplicate field names,
     *         a field name is not a String, or a name/value array has odd length
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see #toBson(Object)
     * @see Document
     */
    public static Bson toBson(final Object... a) throws IllegalArgumentException, RuntimeException {
        return toDocument(a);
    }

    /**
     * Converts an object to a MongoDB Document.
     *
     * <p>This method converts various object types to MongoDB's Document format. It accepts entity objects
     * with getter/setter methods, maps and arrays of property name/value pairs. Map keys and field names
     * in arrays must be non-null strings. Map keys must be unique by string equality. For repeated names
     * in a name/value array, the last value wins.</p>
     *
     * <p>Property values are put into the Document as they are: an array-valued property such as a {@code String[]} stays a
     * Java array, which this class's codec registry (the one the databases and collections of {@link MongoDB} use) stores as
     * a BSON array of its elements, and a {@code byte[]} as BSON binary (see the class description). A bean's {@code null}
     * property values are left out, and its String- or ObjectId-typed id property ({@code @Id}, or {@code id}) is written as
     * {@code _id} when the property has a setter (a record's {@code id} component, which has none, keeps its name). The
     * property's type is the one the bean's class gives it, so an id declared by a generic superclass
     * ({@code class Base<K> { @Id K id; }}) is written as {@code _id} for {@code Entity extends Base<String>} or
     * {@code Base<ObjectId>}, and as an ordinary {@code id} field for {@code Base<Long>}. An id property named as an acronym
     * ({@code getID}/{@code setID}) is written as {@code _id} as well; earlier versions stored it as an ordinary {@code ID}
     * field next to a server-generated {@code _id}, and {@link #toEntity(Document, Class)} still reads such a document's
     * {@code ID} back. Note that the document written for an entity read from such an earlier document (likewise for an id
     * declared by a generic superclass) then carries that stored id as its {@code _id}, which is not the {@code _id} the
     * stored document has (the generated {@code ObjectId}): a replacement of the stored document by it is expected to be
     * refused by the server, which does not let a document's {@code _id} change, and a lookup by that {@code _id} to find
     * nothing, so such documents probably need to be migrated (the stored id moved into {@code _id}) before entities read
     * from them are written back by replacement. An {@code _id} (of a bean, a Map or name/value pairs) holding a 24-hex-digit {@code String} or a 12-byte
     * array becomes an {@link ObjectId}, and a {@code null} one is left out.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Convert a Map to a Document:
     * Document mapDoc = MongoDB.toDocument(Map.of("name", "Alice", "age", 25));
     * // returns {"name": "Alice", "age": 25}
     *
     * // Convert an entity, then insert it:
     * User user = new User("John", "john@example.com", 30);
     * Document userDoc = MongoDB.toDocument(user);
     * collection.insertOne(userDoc);
     *
     * // A null argument is rejected:
     * MongoDB.toDocument((Object) null);                  // throws IllegalArgumentException
     * }</pre>
     *
     * @param obj the object to convert; must not be {@code null} - can be an entity with getter/setter methods, {@code Map<String, Object>}, or array of property name-value pairs
     * @return a MongoDB Document representation of the object; never {@code null}
     * @throws IllegalArgumentException if {@code obj} is null or unsupported, a map contains duplicate field names,
     *         a field name is not a String, or a name/value array has odd length
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see Document
     * @see #toBson(Object)
     */
    public static Document toDocument(final Object obj) throws IllegalArgumentException, RuntimeException {
        return fillDocument(obj, new Document());
    }

    /**
     * Creates a MongoDB Document from variable arguments representing property name-value pairs or a single object.
     *
     * <p>This method provides flexible Document creation supporting multiple input patterns:
     * alternating property names and values, a single object to be converted, or no arguments
     * for an empty Document. This is a convenience method that delegates to {@link #toDocument(Object)}
     * with appropriate argument handling.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Build a Document from alternating name/value pairs:
     * Document userDoc = MongoDB.toDocument("name", "John", "age", 30, "active", true);
     * // returns {"name": "John", "age": 30, "active": true}
     *
     * // No arguments yields an empty Document:
     * Document empty = MongoDB.toDocument();              // returns an empty Document {}
     *
     * // An odd number of name/value elements is rejected:
     * MongoDB.toDocument("name", "John", "age");          // throws IllegalArgumentException
     * }</pre>
     *
     * @param a variable arguments representing:
     *          <ul>
     *          <li>Alternating property names (String) and values: "name", "John", "age", 30</li>
     *          <li>A single entity object or Map to be converted</li>
     *          <li>No arguments for an empty Document</li>
     *          </ul>
     * @return a MongoDB Document created from the specified arguments
     * @throws IllegalArgumentException if a single argument is null or unsupported, a map contains duplicate field names,
     *         a field name is not a String, or a name/value array has odd length
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see #toDocument(Object)
     * @see Document
     */
    public static Document toDocument(final Object... a) throws IllegalArgumentException, RuntimeException {
        if (N.isEmpty(a)) {
            return new Document();
        }

        return a.length == 1 ? toDocument(a[0]) : toDocument((Object) a);
    }

    /** All three document formats share field validation and id normalization. */
    private static <M extends Map<String, Object>> M fillDocument(final Object obj, final M result) {
        copyDocumentFields(obj, result);
        resetObjectId(obj, result);

        return result;
    }

    static Document toUpdateDocument(final Object obj) {
        final Document result = new Document();
        copyDocumentFields(obj, result);

        // Preserve an explicit _id, including null, until we check for mixed operator and ordinary fields.
        // Its value is never encoded in a field update, so converting it to an ObjectId would be wasted work.
        final String id = idPropertyNameOf(obj);
        if (id != null && !_ID.equals(id) && result.containsKey(id)) {
            result.put(_ID, result.remove(id));
        }

        return result;
    }

    private static void copyDocumentFields(final Object obj, final Map<String, Object> result) {
        N.checkArgNotNull(obj, cs.obj);

        if (obj instanceof final Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (!(entry.getKey() instanceof final String name)) {
                    throw new IllegalArgumentException(
                            "Document field names must be Strings, but found " + (entry.getKey() == null ? "null" : entry.getKey().getClass().getName()));
                }

                result.put(name, entry.getValue());
            }

            // An IdentityHashMap can contain two different String instances for the same BSON field.
            if (result.size() != map.size()) {
                throw new IllegalArgumentException("Duplicate document field names");
            }
        } else if (obj instanceof final Object[] pairs) {
            if ((pairs.length % 2) != 0) {
                throw new IllegalArgumentException("Parameters must be property name-value pairs, a Map, or an entity with getter/setter methods");
            }

            for (int i = 0; i < pairs.length; i += 2) {
                if (!(pairs[i] instanceof final String name)) {
                    throw new IllegalArgumentException("Parameters must be property name-value pairs whose names are Strings, but found "
                            + (pairs[i] == null ? "null" : pairs[i].getClass().getName()) + " at index " + i);
                }

                result.put(name, pairs[i + 1]);
            }
        } else if (!Beans.isBeanClass(obj.getClass())) {
            throw new IllegalArgumentException("Parameters must be a Map or an entity with getter/setter methods");
        } else if (result instanceof Document) {
            final Map<String, Method> getters = Beans.getPropGetters(obj.getClass());

            if (getters.isEmpty()) {
                throw new IllegalArgumentException("No property getter/setter method found in the specified entity: " + obj.getClass().getCanonicalName());
            }

            for (final Map.Entry<String, Method> entry : getters.entrySet()) {
                final Object value = Beans.getPropValue(obj, entry.getValue());

                if (value != null) {
                    result.put(entry.getKey(), value);
                }
            }
        } else {
            putDeepBeanProperties(obj, result, new IdentityHashMap<>(), obj.getClass());
        }
    }

    /**
     * Converts an object to a BasicBSONObject for MongoDB operations.
     *
     * <p>This method converts various object types to the legacy BasicBSONObject format used by
     * older MongoDB Java driver versions. It accepts entity objects with getter/setter methods,
     * Maps, or arrays of property name-value pairs. The resulting BasicBSONObject can be used
     * with legacy MongoDB driver APIs.</p>
     *
     * <p>Unlike {@link #toDocument(Object)}, a bean's nested bean properties are converted to maps as well (beans inside
     * collections, maps or arrays are not), at every level; a value the codec registry writes as a single value is kept as
     * {@code toDocument} keeps it, also where a bean type is declared (a {@link Binary}, {@link Code}, {@link Symbol},
     * {@code BsonString} or any other {@link BsonValue}, a {@link TimeZone}, a {@code JsonObject}), so the map holds what
     * {@code toDocument} writes. Its {@code null} property values are left out, and its id and {@code _id} (a nested bean's
     * too, as the codec writes it) are handled as by {@link #toDocument(Object)}.</p>
     *
     * <p>Nested records contribute only their component accessors, in the driver's field order. A generic record uses the
     * type arguments its property declares (a raw declaration uses its bounds). The driver validates
     * annotations even for null components. A string with an ObjectId representation is converted after its accessor runs.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Convert a Map to a BasicBSONObject:
     * BasicBSONObject mapBson = MongoDB.toBSONObject(Map.of("name", "Alice", "age", 25));
     * // returns a BasicBSONObject: {"name": "Alice", "age": 25}
     *
     * // Convert an entity:
     * User user = new User("John", "john@example.com", 30);
     * BasicBSONObject userBson = MongoDB.toBSONObject(user);
     *
     * // null is rejected; an unsupported type is rejected:
     * MongoDB.toBSONObject((Object) null);                // throws IllegalArgumentException
     * MongoDB.toBSONObject(new Object());                 // throws IllegalArgumentException
     * }</pre>
     *
     * @param obj the object to convert; must not be {@code null} - can be an entity with getter/setter methods, {@code Map<String, Object>}, or array of property name-value pairs
     * @return a BasicBSONObject representation of the object; never {@code null}
     * @throws IllegalArgumentException if {@code obj} is null or unsupported, a map or nested record has duplicate BSON field names,
     *         a field name is not a String, or a name/value array has odd length
     * @throws CodecConfigurationException if the driver rejects a nested record's annotations or component codecs
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see BasicBSONObject
     * @see #toBSONObject(Object...)
     * @see #toDocument(Object)
     */
    public static BasicBSONObject toBSONObject(final Object obj) throws IllegalArgumentException, CodecConfigurationException, RuntimeException {
        return fillDocument(obj, new BasicBSONObject());
    }

    /**
     * Converts a variable number of arguments to a BasicBSONObject for MongoDB operations.
     *
     * <p>This method provides a convenient way to create BasicBSONObject instances from various input types.
     * It handles both single object conversion and property name-value pairs. When multiple arguments
     * are provided, they are interpreted as alternating property names and values.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // No arguments yields an empty BasicBSONObject:
     * BasicBSONObject empty = MongoDB.toBSONObject();     // empty.isEmpty() == true
     *
     * // Build from alternating name/value pairs:
     * BasicBSONObject pairs = MongoDB.toBSONObject("name", "Bob", "age", 30);
     * // returns {"name": "Bob", "age": 30}  (size 2)
     *
     * // An odd number of elements is rejected:
     * MongoDB.toBSONObject("name", "Bob", "age");         // throws IllegalArgumentException
     * }</pre>
     *
     * @param a variable arguments that can be:
     *          <ul>
     *          <li>Empty - returns empty BasicBSONObject</li>
     *          <li>Single object - delegates to {@link #toBSONObject(Object)}</li>
     *          <li>Multiple objects - interpreted as property name-value pairs</li>
     *          </ul>
     * @return a BasicBSONObject representation of the arguments
     * @throws IllegalArgumentException if a single argument is null or unsupported, a map or nested record has duplicate BSON field names,
     *         a field name is not a String, or a name/value array has odd length
     * @throws CodecConfigurationException if the driver rejects a nested record's annotations or component codecs
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see #toBSONObject(Object)
     * @see BasicBSONObject
     */
    public static BasicBSONObject toBSONObject(final Object... a) throws IllegalArgumentException, CodecConfigurationException, RuntimeException {
        if (N.isEmpty(a)) {
            return new BasicBSONObject();
        }

        return a.length == 1 ? toBSONObject(a[0]) : toBSONObject((Object) a);
    }

    /**
     * Converts an object to a BasicDBObject for legacy MongoDB operations.
     *
     * <p>This method converts various object types to the legacy BasicDBObject format used by
     * older MongoDB Java driver versions. It accepts entity objects with getter/setter methods,
     * Maps, or arrays of property name-value pairs. The resulting BasicDBObject can be used
     * with legacy MongoDB driver APIs that require this specific document format.</p>
     *
     * <p>Unlike {@link #toDocument(Object)}, a bean's nested bean properties are converted to maps as well (beans inside
     * collections, maps or arrays are not), at every level; a value the codec registry writes as a single value is kept as
     * {@code toDocument} keeps it, also where a bean type is declared (a {@link Binary}, {@link Code}, {@link Symbol},
     * {@code BsonString} or any other {@link BsonValue}, a {@link TimeZone}, a {@code JsonObject}), so the map holds what
     * {@code toDocument} writes. Its {@code null} property values are left out, and its id and {@code _id} (a nested bean's
     * too, as the codec writes it) are handled as by {@link #toDocument(Object)}.</p>
     *
     * <p>Nested records contribute only their component accessors, in the driver's field order. A generic record uses the
     * type arguments its property declares (a raw declaration uses its bounds). The driver validates
     * annotations even for null components. A string with an ObjectId representation is converted after its accessor runs.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Convert a Map to a BasicDBObject:
     * BasicDBObject mapDb = MongoDB.toDBObject(Map.of("name", "Alice", "age", 25));
     * // returns a BasicDBObject: {"name": "Alice", "age": 25}
     *
     * // Convert an entity:
     * User user = new User("John", "john@example.com", 30);
     * BasicDBObject userDb = MongoDB.toDBObject(user);
     *
     * // null is rejected; an unsupported type is rejected:
     * MongoDB.toDBObject((Object) null);                  // throws IllegalArgumentException
     * MongoDB.toDBObject(new Object());                   // throws IllegalArgumentException
     * }</pre>
     *
     * @param obj the object to convert; must not be {@code null} - can be an entity with getter/setter methods, {@code Map<String, Object>}, or array of property name-value pairs
     * @return a BasicDBObject representation of the object; never {@code null}
     * @throws IllegalArgumentException if {@code obj} is null or unsupported, a map or nested record has duplicate BSON field names,
     *         a field name is not a String, or a name/value array has odd length
     * @throws CodecConfigurationException if the driver rejects a nested record's annotations or component codecs
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see BasicDBObject
     * @see #toDBObject(Object...)
     * @see #toBSONObject(Object)
     */
    public static BasicDBObject toDBObject(final Object obj) throws IllegalArgumentException, CodecConfigurationException, RuntimeException {
        return fillDocument(obj, new BasicDBObject());
    }

    /**
     * Converts a variable number of arguments to a BasicDBObject for legacy MongoDB operations.
     *
     * <p>This method provides a convenient way to create BasicDBObject instances from various input types.
     * It handles both single object conversion and property name-value pairs. When multiple arguments
     * are provided, they are interpreted as alternating property names and values.</p>
     *
     * <p>This variant is particularly useful for building query objects or document structures inline
     * without requiring intermediate object creation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // No arguments yields an empty BasicDBObject:
     * BasicDBObject empty = MongoDB.toDBObject();         // empty.isEmpty() == true
     *
     * // Build from alternating name/value pairs:
     * BasicDBObject query = MongoDB.toDBObject("status", "active", "age", 30);
     * // returns {"status": "active", "age": 30}  (size 2)
     *
     * // An odd number of elements is rejected:
     * MongoDB.toDBObject("status", "active", "age");      // throws IllegalArgumentException
     * }</pre>
     *
     * @param a variable arguments that can be:
     *          <ul>
     *          <li>Empty - returns empty BasicDBObject</li>
     *          <li>Single object - delegates to {@link #toDBObject(Object)}</li>
     *          <li>Multiple objects - interpreted as property name-value pairs</li>
     *          </ul>
     * @return a BasicDBObject representation of the arguments
     * @throws IllegalArgumentException if a single argument is null or unsupported, a map or nested record has duplicate BSON field names,
     *         a field name is not a String, or a name/value array has odd length
     * @throws CodecConfigurationException if the driver rejects a nested record's annotations or component codecs
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see #toDBObject(Object)
     * @see BasicDBObject
     */
    public static BasicDBObject toDBObject(final Object... a) throws IllegalArgumentException, CodecConfigurationException, RuntimeException {
        if (N.isEmpty(a)) {
            return new BasicDBObject();
        }

        return a.length == 1 ? toDBObject(a[0]) : toDBObject((Object) a);
    }

    /**
     * Puts the non-{@code null} properties of the bean {@code bean} into {@code output} by name, as
     * {@code Beans.deepBeanToMap(bean, output)} does (a property declared as a bean type holding an entity becomes the map of
     * its own properties, recursively; beans inside collections, maps or arrays stay as they are), except that a value the
     * codec registry writes as a single value is kept as it is, as {@link #toDocument(Object)} keeps it: see
     * {@link #isNestedEntity(Object)}. The id property of a nested bean (not a record) is written as {@code _id}, as
     * {@code toDocument} writes it; the components of a nested record as the driver's record codec writes them (see
     * {@link #RECORD_FIELDS}).
     *
     * <p>{@code deepBeanToMap} itself turns every value whose class has bean accessors into the map of them, value classes
     * included ({@link Binary} into {@code {type, data}}, a {@link TimeZone} into {@code {ID, rawOffset}}). Inserted, or used
     * as a filter, such a map does not match the documents {@code toDocument} writes.</p>
     *
     * @param path the beans being converted on the way to {@code bean}, to reject a cycle
     * @throws IllegalArgumentException if the beans reference each other in a cycle or a nested record has duplicate BSON field names
     * @throws CodecConfigurationException if the driver rejects a nested record's annotations or component codecs
     */
    private static void putDeepBeanProperties(final Object bean, final Map<String, Object> output, final IdentityHashMap<Object, Boolean> path,
            final java.lang.reflect.Type declaredType) throws IllegalArgumentException {
        if (path.put(bean, Boolean.TRUE) != null) {
            throw new IllegalArgumentException("Cyclic bean reference cannot be converted to a map: " + ClassUtil.getCanonicalClassName(bean.getClass()));
        }

        try {
            // The root uses the same bean convention as toDocument. Nested records go through the driver's record codec,
            // which calls component accessors (possibly overridden) and never writes additional JavaBean getters.
            if (path.size() > 1 && bean.getClass().isRecord()) {
                final Class<?> recordClass = bean.getClass();
                // Look up our metadata first: a conflicting BSON field name must stay the IllegalArgumentException this
                // API documents, not the driver's IllegalStateException for the same collision.
                final List<RecordField> recordFields = RECORD_FIELDS.get(recordClass);
                final Map<TypeVariable<?>, java.lang.reflect.Type> bindings;

                if (recordClass.getTypeParameters().length == 0) {
                    bindings = Map.of();
                } else {
                    // Validate the record with the type arguments its property declares. The raw class drops them and the
                    // driver's record codec rejects any parameterized record (and validates annotated components differently).
                    final List<java.lang.reflect.Type> typeArguments = recordTypeArguments(recordClass, declaredType);
                    validateRecordCodec(recordClass, typeArguments);
                    bindings = recordTypeBindings(recordClass, typeArguments);
                }

                for (final RecordField field : recordFields) {
                    final Object value = Beans.getPropValue(bean, field.accessor());

                    if (value != null) {
                        final java.lang.reflect.Type componentType = bindings.isEmpty() ? field.genericType()
                                : substituteRecordTypeVariables(field.genericType(), bindings);
                        output.put(field.name(), field.objectId() && rawClassOf(componentType) == String.class ? new ObjectId((String) value)
                                : deepPropertyValue(value, path, componentType));
                    }
                }
            } else {
                // Match toDocument's getter enumeration and empty-property validation so toDocument, toBSONObject,
                // and toDBObject inspect the exact same bean properties and reject getter-less beans consistently.
                final Map<String, Method> getters = Beans.getPropGetters(bean.getClass());

                if (getters.isEmpty()) {
                    throw new IllegalArgumentException("No property getter/setter method found in the specified entity: " + bean.getClass().getCanonicalName());
                }

                final ParserUtil.BeanInfo beanInfo = ParserUtil.getBeanInfo(bean.getClass());

                for (final Map.Entry<String, Method> entry : getters.entrySet()) {
                    final Object value = Beans.getPropValue(bean, entry.getValue());

                    if (value != null) {
                        final PropInfo propInfo = beanInfo.getPropInfo(entry.getKey());
                        final boolean nestedBean = propInfo != null ? propInfo.jsonXmlType.isBean() : isNestedEntity(value);
                        final java.lang.reflect.Type propReflectType = propInfo != null ? propInfo.jsonXmlType.reflectType()
                                : entry.getValue().getGenericReturnType();
                        output.put(entry.getKey(), nestedBean ? deepPropertyValue(value, path, propReflectType) : value);
                    }
                }
            }
        } finally {
            path.remove(bean);
        }
    }

    private static Object deepPropertyValue(final Object value, final IdentityHashMap<Object, Boolean> path, final java.lang.reflect.Type declaredType) {
        if (!isNestedEntity(value)) {
            return value;
        }

        final Map<String, Object> nested = new LinkedHashMap<>();
        putDeepBeanProperties(value, nested, path, declaredType);

        // GeneralCodec applies the bean's id conventions. A record's _id is already determined by its annotations.
        if (!value.getClass().isRecord()) {
            resetObjectId(value, nested);
        }

        return nested;
    }

    /** A record component in BSON write order, with its effective field name, type and String-to-ObjectId conversion. */
    private record RecordField(String name, Method accessor, java.lang.reflect.Type genericType, boolean objectId) {
    }

    /** The actual type arguments of a generic record, using declared bounds when the declaration is raw or has no argument. */
    private static List<java.lang.reflect.Type> recordTypeArguments(final Class<?> recordClass, final java.lang.reflect.Type declaredType) {
        final TypeVariable<?>[] variables = recordClass.getTypeParameters();

        if (declaredType instanceof final ParameterizedType parameterized && parameterized.getRawType() == recordClass) {
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();

            if (arguments.length == variables.length) {
                return List.of(arguments);
            }
        }

        final List<java.lang.reflect.Type> bounds = new ArrayList<>(variables.length);
        for (final TypeVariable<?> variable : variables) {
            bounds.add(variable.getBounds()[0]);
        }

        return List.copyOf(bounds);
    }

    /** Builds a record codec to have the driver check the record. The three-argument lookup is not cached by the registry. */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static void validateRecordCodec(final Class<?> recordClass, final List<java.lang.reflect.Type> typeArguments) {
        codecRegistry.get((Class) recordClass, typeArguments, codecRegistry);
    }

    private static Class<?> rawClassOf(final java.lang.reflect.Type type) {
        return type instanceof final Class<?> cls ? cls : type instanceof final ParameterizedType parameterized ? rawClassOf(parameterized.getRawType()) : null;
    }

    private static Map<TypeVariable<?>, java.lang.reflect.Type> recordTypeBindings(final Class<?> recordClass,
            final List<java.lang.reflect.Type> typeArguments) {
        final TypeVariable<?>[] variables = recordClass.getTypeParameters();
        final Map<TypeVariable<?>, java.lang.reflect.Type> bindings = new HashMap<>(variables.length);

        for (int i = 0; i < variables.length; i++) {
            bindings.put(variables[i], typeArguments.get(i));
        }

        return bindings;
    }

    private static java.lang.reflect.Type substituteRecordTypeVariables(final java.lang.reflect.Type type,
            final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        if (type instanceof final TypeVariable<?> variable) {
            return bindings.getOrDefault(variable, type);
        } else if (type instanceof final ParameterizedType parameterized) {
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();
            java.lang.reflect.Type[] resolved = null;

            for (int i = 0; i < arguments.length; i++) {
                final java.lang.reflect.Type argument = substituteRecordTypeVariables(arguments[i], bindings);

                if (argument != arguments[i]) {
                    if (resolved == null) {
                        resolved = arguments.clone();
                    }
                    resolved[i] = argument;
                }
            }

            return resolved == null ? parameterized : new RecordParameterizedType(parameterized.getRawType(), resolved, parameterized.getOwnerType());
        } else if (type instanceof final GenericArrayType array) {
            final java.lang.reflect.Type component = substituteRecordTypeVariables(array.getGenericComponentType(), bindings);
            return component == array.getGenericComponentType() ? array : new RecordGenericArrayType(component);
        }

        return type;
    }

    /** A parameterized component type with the record's type variables resolved. */
    private record RecordParameterizedType(java.lang.reflect.Type rawType, java.lang.reflect.Type[] arguments, java.lang.reflect.Type ownerType)
            implements ParameterizedType {
        @Override
        public java.lang.reflect.Type[] getActualTypeArguments() {
            return arguments.clone();
        }

        @Override
        public java.lang.reflect.Type getRawType() {
            return rawType;
        }

        @Override
        public java.lang.reflect.Type getOwnerType() {
            return ownerType;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final ParameterizedType other && rawType.equals(other.getRawType()) && Objects.equals(ownerType, other.getOwnerType())
                    && Arrays.equals(arguments, other.getActualTypeArguments());
        }

        @Override
        public int hashCode() {
            return rawType.hashCode() ^ Objects.hashCode(ownerType) ^ Arrays.hashCode(arguments);
        }
    }

    /** A generic array component type with the record's type variables resolved. */
    private record RecordGenericArrayType(java.lang.reflect.Type component) implements GenericArrayType {
        @Override
        public java.lang.reflect.Type getGenericComponentType() {
            return component;
        }
    }

    /**
     * The components of a record class. A record without type parameters has a single codec, so the driver's check of its
     * annotations and component types runs here, once per class, rather than for each value written. A failed check is not
     * cached and is repeated for the next value.
     */
    private static final ClassValue<List<RecordField>> RECORD_FIELDS = new ClassValue<>() {
        @Override
        protected List<RecordField> computeValue(final Class<?> recordClass) {
            final List<RecordField> fields = new ArrayList<>();
            final Set<String> names = new HashSet<>();

            for (final java.lang.reflect.RecordComponent component : recordClass.getRecordComponents()) {
                final Field field;

                try {
                    field = recordClass.getDeclaredField(component.getName());
                } catch (final NoSuchFieldException e) {
                    throw new IllegalArgumentException("Missing record field " + component.getName() + " in " + recordClass.getName(), e);
                }

                final org.bson.codecs.pojo.annotations.BsonProperty property = field.getAnnotation(org.bson.codecs.pojo.annotations.BsonProperty.class);
                final String name = field.isAnnotationPresent(org.bson.codecs.pojo.annotations.BsonId.class) ? _ID
                        : property != null ? property.value() : component.getName();

                // Validate the declaration even when one of the colliding components is null and would be omitted.
                if (!names.add(name)) {
                    throw new IllegalArgumentException("Duplicate BSON field '" + name + "' in record " + recordClass.getName());
                }

                final org.bson.codecs.pojo.annotations.BsonRepresentation representation = field
                        .getAnnotation(org.bson.codecs.pojo.annotations.BsonRepresentation.class);
                final Method accessor = component.getAccessor();
                accessor.trySetAccessible();
                final RecordField binding = new RecordField(name, accessor, component.getGenericType(),
                        representation != null && representation.value() == BsonType.OBJECT_ID);

                if (_ID.equals(name)) {
                    fields.addFirst(binding);
                } else {
                    fields.add(binding);
                }
            }

            if (recordClass.getTypeParameters().length == 0) {
                validateRecordCodec(recordClass, List.of());
            }

            return List.copyOf(fields);
        }
    };

    /**
     * Tells whether {@link #toBSONObject(Object)} and {@link #toDBObject(Object)} convert {@code value}, the value of a property
     * declared as a bean type, to the map of its properties: an entity the codec registry writes as the document of its
     * properties, as {@link GeneralCodec} writes a bean (a record too, which the driver's codec writes so); not a BSON value
     * class ({@link Binary}, {@link Code}, {@link Symbol}, a {@link BsonValue}), a {@link TimeZone}, nor any other class with a
     * driver codec of its own ({@code JsonObject}, ...).
     */
    private static boolean isNestedEntity(final Object value) {
        final Class<?> cls = value.getClass();

        return Beans.isBeanClass(cls) && isBeanRowType(cls) && (cls.isRecord() || GeneralCodec.DRIVER_CODECS.get(cls).isEmpty());
    }

    /**
     * Converts a MongoDB Document to a Java Map with default configuration.
     *
     * <p>This method converts a MongoDB Document to a standard Java Map&lt;String, Object&gt;
     * using default conversion settings. It provides a simple way to work with MongoDB
     * documents using familiar Java collection interfaces.</p>
     *
     * <p>The copy is shallow: entries are copied into the new map as-is, so nested
     * documents and arrays keep their original types and are not recursively converted.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Document doc = new Document("name", "John")
     *         .append("age", 30)
     *         .append("address", new Document("city", "NYC"));
     *
     * Map<String, Object> map = MongoDB.toMap(doc);       // returns a HashMap
     * map.get("name");                                    // returns "John"
     * map.get("age");                                     // returns Integer 30
     *
     * // The copy is shallow: a nested Document stays a Document (which is itself a Map):
     * assert map.get("address") instanceof Document;      // true
     *
     * // A null document is rejected:
     * MongoDB.toMap((Document) null);                     // throws IllegalArgumentException
     * }</pre>
     *
     * @param doc the MongoDB Document to convert; must not be null
     * @return a Map representation of the document
     * @throws IllegalArgumentException if {@code doc} is null
     * @see #toMap(Document, IntFunction)
     * @see Document
     */
    public static Map<String, Object> toMap(final Document doc) throws IllegalArgumentException {
        return toMap(doc, IntFunctions.ofMap());
    }

    /**
     * Converts a MongoDB Document to a Java Map using a custom map supplier.
     *
     * <p>This method converts a MongoDB Document to a Map using a provided IntFunction
     * to create the target Map instance. This allows for precise control over the Map
     * implementation used, enabling optimizations such as pre-sizing the map based on
     * the document size or using specialized Map implementations.</p>
     *
     * <p>The mapSupplier function receives the document size as input, allowing it to
     * create appropriately sized Map instances to minimize rehashing and improve performance.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Document doc = new Document("name", "John").append("age", 30);
     *
     * // Preserve insertion order with a LinkedHashMap:
     * Map<String, Object> ordered = MongoDB.toMap(doc, IntFunctions.ofMap(LinkedHashMap.class));
     * assert ordered instanceof LinkedHashMap;            // true
     *
     * // Sort keys with a TreeMap (this supplier ignores the size hint):
     * Map<String, Object> sorted = MongoDB.toMap(doc, size -> new TreeMap<>());
     * sorted.keySet();                                    // returns [age, name] in sorted order
     * }</pre>
     *
     * @param doc the MongoDB Document to convert; must not be null
     * @param mapSupplier a function that creates Map instances based on expected size
     * @return a Map representation of the document using the supplied Map type
     * @throws IllegalArgumentException if {@code doc} or {@code mapSupplier} is null
     * @throws RuntimeException if {@code mapSupplier} throws while creating the result map, or the supplied map rejects a document entry
     * @throws NullPointerException if {@code mapSupplier} returns null, or the supplied map rejects a null key or value
     * @throws UnsupportedOperationException if the supplied map does not support inserting the document entries
     * @see #toMap(Document)
     * @see IntFunction
     * @see Document
     */
    public static Map<String, Object> toMap(final Document doc, final IntFunction<? extends Map<String, Object>> mapSupplier)
            throws IllegalArgumentException, RuntimeException, NullPointerException, UnsupportedOperationException {
        N.checkArgNotNull(doc, cs.doc);
        N.checkArgNotNull(mapSupplier, cs.mapSupplier);

        final Map<String, Object> map = mapSupplier.apply(doc.size());

        map.putAll(doc);

        return map;
    }

    /**
     * Converts a MongoDB Document to an entity instance with automatic ID field mapping.
     *
     * <p>This method converts a MongoDB Document to an instance of the specified entity type,
     * handling automatic mapping between MongoDB's "_id" field and the entity's ID property.
     * The method supports both String and ObjectId ID types and will automatically convert
     * between them as needed. The conversion never modifies the source document. If a caller
     * supplies a one-shot {@link Iterable} for an array or collection, the read consumes its
     * iterator. Use repeatable values when sharing a document with concurrent readers.</p>
     *
     * <p>An outer document's {@code _id} takes precedence over a field stored under the id property's own name, with one
     * exception kept for documents written by earlier versions: those stored a String or ObjectId id declared by a generic
     * superclass ({@code class Base<K> { K id; }}) or named as an acronym ({@code getID}/{@code setID}, stored as
     * {@code {ID: "abc", _id: <generated ObjectId>}}) as an ordinary field next to a generated {@code _id}, so when such an id
     * property's own field (for an acronym id exactly {@code "ID"}) holds a non-null value next to an {@link ObjectId}
     * {@code _id}, that value is kept (this version writes such an id as {@code _id} only). The entity's id then differs from
     * the stored document's {@code _id}, so {@link #toDocument(Object)} of that entity names another {@code _id} than the
     * stored one: see the note there before writing such an entity back by replacement.</p>
     *
     * <p>If the class has no String or ObjectId id property, a property of any type named {@code _id} or mapped by
     * {@code @Column("_id")} receives {@code _id}. A field stored under the property's Java name is read instead, since
     * {@link #toDocument(Object)} writes that name. A native {@link BsonObjectId} in a supplied document follows the
     * same rules as its decoded {@link ObjectId}. An {@link ObjectId} is read into a type that can hold it: {@code ObjectId}
     * or a supertype, {@code String} or {@link CharSequence} (its hexadecimal text), {@code BsonObjectId} or {@code BsonValue},
     * or a wrapper of one ({@code Optional<String>}). It leaves a property of any other type unset (a number, a
     * {@link java.util.UUID}, a collection, ...), because the server generates one for a document written without {@code _id}.
     * Any other {@code _id} the type cannot hold is rejected, as for an ordinary field. Any other id property, such as
     * {@code @Id long id}, is written and read as an ordinary field under its own name.</p>
     *
     * <p>BSON {@link Binary} values and byte arrays are converted to readable {@link ByteBuffer} properties when requested.
     * Binary values can also populate byte-array properties; converting an existing buffer to a byte array copies only its
     * remaining bytes without advancing it. The same rules apply to nested bean maps, dotted bean-property paths,
     * collections and arrays with an explicit byte-array or ByteBuffer element type, and String-keyed maps with either
     * binary value type. A single binary value populates one element, even through nested arrays, collections and
     * wrappers such as {@code List<Optional<byte[]>>}. A source {@link Iterable} or reference array supplies multiple elements.
     * Raw containers and containers of Object or Binary retain their normal bean-mapping behavior.</p>
     *
     * <p>An array other than {@code byte[]} is written by this class's codec as a BSON array (see the class description), which
     * is read back into an array property of any element type, including such arrays inside typed containers, nested beans
     * and records. Earlier versions wrote such an array as a BSON string holding its JSON text, and that text still reads
     * back: for an array type whose element type accepts text ({@code String[]}, {@code Object[]}, {@code CharSequence[]},
     * ...), a stored text enclosed in {@code [...]} is parsed back into its elements ({@code ["a", "b"]} gives
     * {@code {"a", "b"}}). The parser is lenient: unquoted elements are read as well, so a plain text such as {@code [draft]}
     * or {@code [a, b]} also gives its elements ({@code {"draft"}}, {@code {"a", "b"}}). Text not enclosed in {@code [...]}, or
     * that cannot be parsed as an array (such as {@code [a]b]}), becomes the array's single element. Other array types
     * convert their text as before.</p>
     *
     * <p>Exact Java property names have priority because {@link #toDocument(Object)} uses those names.
     * An exact declared column then takes precedence over a case-insensitive alias. For example, two
     * properties mapped to {@code UPC} and {@code upc} can receive different values.</p>
     *
     * <p>A dotted key ({@code "address.city"}) that names no property itself is written into the nested property it names,
     * using the same conversion as a direct assignment. A computed property without a constructor argument or builder
     * setter is ignored, including dotted keys beneath it. A missing intermediate bean is created through its no-argument
     * constructor. A read-only intermediate must expose the stored instance. A null getter leaves the path unset
     * and skips conversion of the stored value. Assignments follow document iteration order.
     * When an accessor copies a bean on the way to a property or collection, the updated copy is assigned back to its
     * owner. For builders, a plain key replaces the whole property, including earlier dotted updates. Subsequent
     * dotted keys update the replacement, creating a new child if it was {@code null}. For example, assigning
     * {@code "address"} and then {@code "address.zip"} preserves the city from {@code "address"}.
     * A path through a collection ({@code "addresses.city"} for a {@code List<Address>}) writes
     * into its first element, adding one if the collection is missing or empty. The element type may be inherited,
     * for example from {@code Addresses extends ArrayList<Address>}. An update can reorder a set or priority queue.
     * Use a list if sibling fields must update the same member of a multi-element collection. An immutable intermediate or element
     * (a record, or a bean built through its builder or all-arguments constructor) cannot accept these writes and causes
     * an {@link IllegalArgumentException}. Store an embedded document for that value instead.</p>
     *
     * <p>The elements of typed collection, array and map properties are converted to their declared types (for example
     * embedded documents into the beans of a {@code List<Address>} property, or {@code Integer} values into a
     * {@code List<Long>}); an element that cannot be converted fails the conversion, as a property value of that type would.
     * A BSON string containing a JSON object for a typed map or a concrete bean follows the conversions
     * of an embedded document. This includes writable bean properties, wrapped values, nested beans and
     * {@code Iterable} elements. A repeated field uses its last value. Distinct names that convert to
     * the same map or multimap key are rejected, even when the first value is null.</p>
     *
     * <p>Stored JSON retains the original digits for {@code Number}, {@code BigDecimal} and {@code Decimal128}
     * values. A numeric epoch or an integral element of a typed collection or reference array drops a
     * fractional part without rounding through {@code double}. Quoted dates use the text conversion rules.
     * Map keys, set members and values indexed by a bidirectional map preserve significant decimal scale
     * in abstract numeric positions, so {@code 1.0} and {@code 1.00} can identify different entries.
     * This also applies to nested keys and dotted assignments. Other values use ordinary number inference.</p>
     *
     * <p>The writer uses the same {@code "null"} field name for a null key and an empty wrapper.
     * For numeric, boolean, character, UUID, date/time or structured keys, the reader uses a null
     * innermost value and restores any declared wrappers. For {@code String} and {@code Object} keys
     * that spelling remains literal text. Untyped keys preserve the difference between an actual array
     * or object and a quoted string with the same spelling. The original key type cannot be recovered
     * when the writer produced identical field names.</p>
     *
     * <p>The type arguments of a generic bean are honored in container elements and bean properties.
     * For example,
     * given {@code class Box<T> { T value; }}, every {@code Box} of a {@code List<Box<Long>>} or {@code Box<Long>} property
     * receives a {@code Long} value (and a {@code Box<Address>} an {@code Address} bean), as does a {@code LongBox extends Box<Long>},
     * whether it is an element, a property or {@code rowType} itself. The same conversion applies before wrapping a
     * value in {@code Optional<T>}, {@code Nullable<T>}, {@code u.Optional<T>} or {@code Holder<T>}, even when
     * wrappers are nested. An already supplied wrapper retains its empty state or identity when
     * its contents need no conversion. For a bean stored as JSON text, a serialization-only property also excludes its
     * dotted children. Date and number formats apply only to the final occurrence of a field and only when
     * the destination accepts the assignment. A String or ObjectId identifier reads the original
     * scalar text of {@code _id} even if another property's column alias, format or direction also
     * names that field. A bare numeric identifier retains its digits, including trailing zeros.
     * Native BSON fields keep the document conversion rules. A
     * property of a collection or map class that binds its element, key or value types itself ({@code LongList extends
     * ArrayList<Long>}, the raw type of a generic {@code Fixed<T> extends ArrayList<Long>}, an inner class of a parameterized
     * enclosing type declared as {@code Outer<Long>.Rows}) receives them converted to those types, by the rules of the
     * <a href="#container-classes">class description</a>. The enclosing arguments also apply when reading
     * JSON text, including the keys of an inner map. A single value or an embedded document stored for such a property
     * (or for an array, collection or {@code Optional} of such a class) is wrapped and converted to the element type, or
     * rejected by it, while a single value stored for an ordinary collection or array property ({@code List<String>},
     * {@code Long[]}) is wrapped by the bean mapping. Three kinds of single value are converted as the one element instead: a
     * BSON date, timestamp or regular expression for any collection or array, a number for a collection or array of a
     * date-time class such as {@code List<LocalDate>} (see below), and an embedded document for any collection or array (its
     * text for a mutable bean's {@code List<Comparable<?>>}; a record component or a {@code Comparable[]} rejects it). Any other single BSON value ({@link Binary}, {@link Code}, ...) stored for a
     * map, a bean, or a collection or array of maps or beans is rejected. An {@code Iterable<T>} property, element or record
     * component (also inside a collection or an {@code Optional}) is read exactly as the same position declared {@code List<T>}.
     * A {@code Serializable} or {@code Comparable} property keeps a compatible BSON value and rejects
     * an incompatible one with {@link IllegalArgumentException}, including inside a wrapper or collection. A
     * {@link Number} property, and a property of a class this class writes as its text ({@link TimeZone}, {@link ZoneId},
     * {@link Year}, {@link Locale}, ...), rejects a stored value it cannot hold (a boolean, a list, an embedded document, ...)
     * with {@link IllegalArgumentException}, as {@link #convertBsonValue(Object, Class)} does. An inner collection or map
     * can inherit its element types from an enclosing generic class, including through a generic bean such as
     * {@code Box<Outer<Long>.Rows>} or a subclass binding {@code T} in an {@code Outer<T>.Rows} field.
     * A container class can also bind a single map parameter, as in {@code Attrs<Long>} for
     * {@code Attrs<V> extends HashMap<String, V>}. A {@link LocalDate}, {@link LocalDateTime}, {@link LocalTime},
     * {@link ZonedDateTime}, {@link OffsetDateTime},
     * {@link OffsetTime}, {@link Calendar} or {@link XMLGregorianCalendar} property (an element, map value, record component
     * or {@code Optional} of one too) is read by the three rules of the <a href="#date-time">class description</a>, by the
     * form its value is stored in: a BSON date in UTC, matching how the driver's codecs write the local types (a zoned class
     * receives the UTC offset or zone, not the JVM's default zone); a number, for any of these property types other than
     * {@code OffsetTime}, the same way, as the instant of its epoch milliseconds in UTC; and text by the library's text
     * conversion, which keeps the zone or offset ISO text states and reads the digits of epoch milliseconds
     * ({@code "31536000000"}; for a {@code Calendar} or {@code XMLGregorianCalendar} also date-time text that states no zone)
     * in the JVM's default time zone. An element is read exactly as a property of its class: a value that cannot be is
     * rejected rather than kept in the typed container. A single BSON date or number stored for a collection or array
     * property of these classes (or of {@link Date} or {@link Instant}) is wrapped and read as its element; single text is
     * read by the rule of the class description (JSON array text as that array, other text as its one element).
     * A BSON regular expression
     * read into a {@link Pattern} property is compiled with its options as flags, as the driver's codec writes a {@code Pattern}.
     * A property, element or record component of a {@link BsonValue} class (such as {@code BsonInt64}, {@code BsonString},
     * {@code BsonValue} or {@code BsonDocument}, which the driver stores as the plain BSON value it holds) receives the stored
     * value encoded into that class, as by {@link #convertBsonValue(Object, Class)}
     * (an int32 read into a {@code BsonInt64} property becomes a {@code BsonInt64}).</p>
     *
     * <p>When an embedded {@link BsonDocument} or {@link RawBsonDocument} supplies a bean or record,
     * each field is decoded according to the declared property type. A {@code BsonString} cannot supply a bean
     * or map even when its text resembles JSON. Native values in properties and typed containers such as
     * {@code Map<String, Integer>} and {@code List<String>} supply their Java values, with BSON null mapped to
     * {@code null}. Positions that accept the native value, such as {@code BsonDocument}, {@code Object},
     * {@code List<BsonValue>} (including {@code BsonNull}), {@code Map<String, Object>} or
     * {@code Document}, hold it unchanged. Embedded documents, including typed container elements, use the same
     * String or ObjectId identifier mapping as the outer document. A mutable bean uses the identifier
     * setter selected by the writer, including an explicit registration or a conventional {@code id} setter.
     * If the class has no such setter, the declared
     * type argument of an embedded {@code Product<T>} with an {@code @Id T code} property determines
     * whether {@code _id} supplies a String or an ObjectId. The embedded document's own field for that
     * property, including an alias or an explicit null, takes precedence over {@code _id}.
     * For a String or ObjectId identifier, a value wrapper in a supplied document contributes
     * its content. A native scalar such as {@link BsonString} supplies its decoded value.
     * An empty wrapper or a BSON null supplies no identifier. Documents and arrays are rejected as
     * scalar identifiers, except that a 12-byte array is read as the {@code ObjectId} it holds. A {@link Binary}
     * {@code _id} (such as a stored UUID) supplies a String identifier with the text a String property
     * receives for it. Use a document or map row to retain a structured identifier.
     * When that mapping does not apply, embedded documents retain {@code _id}
     * for ordinary bean-property mapping, including numeric and UUID identifiers. The special field name
     * {@code _id} is matched exactly, including in maps with custom key comparison. Source maps are not modified.</p>
     *
     * <p>Declared element types also apply to collections, map keys and values, and wrapper contents, and to the parts of a
     * {@code Pair<String, Long>}, {@code Range<Integer>} or {@link Multiset}. The array the driver writes for a
     * {@code Multiset} is read back, as is its {@code {element: count}} form. For a {@link ListMultimap} or {@link SetMultimap},
     * each field supplies a collection or array of values, or one scalar value. A null field or an empty array supplies no
     * entries. Null elements inside an array keep their positions. Set multimap members and multiset elements follow the
     * numeric scale rules for set members. A user subclass of {@link Date} is created for a property (including a type
     * variable bound by a subclass), record component or array of that class only. A collection, map, wrapper or part
     * declared with it holds plain {@code Date}s.
     * A matching scalar instance is retained. Other values go through the same conversion as a scalar
     * property, even for an interface such as {@link CharSequence}. An incompatible value fails during
     * decoding. Mapping an embedded document to an abstract bean requires a builder or a concrete
     * property type. Use {@code Object} or {@link Document} to retain arbitrary embedded documents.</p>
     *
     * <p>Immutable beans such as records and abstract beans with builders receive values converted to the
     * declared component types, whether at the top level, in properties or in containers (for example an {@code int32}
     * {@code Integer} into a {@code Long} or {@code long} component, a {@code String} into an enum, a {@code Decimal128}
     * into a {@code BigDecimal}). A record has no setter for the document's {@code _id}: it is passed as the record's
     * String- or ObjectId-typed id component (by the same id-property rules as for a mutable bean) unless the document
     * stores that component under its own field, as it does for a record written by this class.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // _id is an ObjectId. If the entity's id property is String-typed, it receives the hex string:
     * Document doc = new Document("_id", new ObjectId("507f1f77bcf86cd799439011")).append("name", "John");
     * User user = MongoDB.toEntity(doc, User.class);      // assuming class User { String id; String name; }
     * user.getId();                                       // returns "507f1f77bcf86cd799439011"
     * user.getName();                                     // returns "John"
     *
     * // If the id property is ObjectId-typed, the ObjectId is assigned as-is (no string conversion).
     *
     * // A null document yields null:
     * MongoDB.toEntity(null, User.class);                 // returns null
     *
     * // The target type is validated up front, consistently with fromJson(String, Class):
     * MongoDB.toEntity(doc, (Class<User>) null);          // throws IllegalArgumentException ("rowType")
     * }</pre>
     *
     * @param <T> the target entity type
     * @param doc the MongoDB Document to convert; if {@code null}, {@code null} is returned
     * @param rowType the Class representing the target entity type; must not be {@code null}
     * @return an entity instance populated with data from the document, or {@code null} if {@code doc} is {@code null}
     * @throws IllegalArgumentException if {@code rowType} is null, decoding traverses a cyclic document or container,
     *         a non-null document cannot be mapped to its properties or identifier, or a non-null document is requested
     *         as a {@link Map} (including an {@code @Entity}-annotated map).
     *         Use {@link #toMap(Document, IntFunction)} to copy a document to a map. A failed {@code java.time} parse
     *         retains the original {@link DateTimeException} as its cause.
     * @throws RuntimeException if a property conversion overflows its target numeric range, a registered converter or type handler throws,
     *         a bean constructor or property setter cannot be accessed or throws while populating the result, or a requested collection or
     *         map property cannot be constructed or populated (for example an element-typed container that rejects a {@code null} element)
     * @throws CodecConfigurationException if a value read into a property, element or record component of a {@link BsonValue},
     *         {@link Binary}, {@link Code} or {@link Symbol} class (or a subclass of one, also as the {@code T} of an
     *         {@code Optional<T>}-like or the element of a {@code List<T>}) has no usable codec (for example a {@code UUID} read into a
     *         {@code List<Binary>}, since this class's codec registry specifies no UUID representation)
     * @see Document
     * @see #_ID
     * @see com.landawn.abacus.annotation.Id
     */
    public static <T> T toEntity(final Document doc, final Class<T> rowType) throws IllegalArgumentException, CodecConfigurationException, RuntimeException {
        N.checkArgNotNull(rowType, cs.rowType);

        if (doc == null) {
            return null;
        }

        // Beans.isBeanClass is also true for an @Entity-annotated Map subclass, which Beans.mapToBean then treats as an
        // immutable bean of its Map accessors (keySet, size, ...) and fails with a misleading UnsupportedOperationException
        // ("No all arguments constructor found"). Reject every Map type alike: Beans.mapToBean rejects a plain one (HashMap)
        // with IllegalArgumentException as well.
        if (Map.class.isAssignableFrom(rowType)) {
            throw new IllegalArgumentException("Not a bean class: " + ClassUtil.getCanonicalClassName(rowType)
                    + " - a Map type is not an entity; use toMap(Document, IntFunction) to copy a Document into a Map");
        }

        return toEntity(doc, rowType, propConversions(N.typeOf(rowType)), false);
    }

    /**
     * A BSON value is a tree, but an in-memory input can point back to one of its ancestors.
     * Track identities only while descending into structured values. Siblings can share the same
     * child, and a flat document needs no per-read table. Even formatting a cycle can recurse.
     */
    private record ReadPath(Object value, ReadPath parent, boolean key) {
        // A number nested anywhere in a set member or map key can affect its equality. Carry the
        // policy with the branch, so a nested read never changes a sibling's numeric inference.
        private static final ReadPath KEY = new ReadPath(null, null, true);

        static ReadPath forKey(final ReadPath parent) {
            return parent == null ? KEY : parent.key ? parent : new ReadPath(null, parent, true);
        }

        ReadPath(final Object value, final ReadPath parent) {
            this(value, parent, parent != null && parent.key);
        }

        ReadPath {
            for (ReadPath path = parent; path != null; path = path.parent) {
                if (path.value == value) {
                    throw new IllegalArgumentException("Cyclic MongoDB input while decoding " + ClassUtil.getCanonicalClassName(value.getClass()));
                }
            }
        }
    }

    private static <T> T toEntity(final Map<?, ?> fields, final Class<T> rowType, final PropConversions propConversions, final boolean embedded)
            throws IllegalArgumentException, RuntimeException {
        return toEntity(fields, rowType, propConversions, embedded, null);
    }

    /**
     * Maps an outer or embedded document, retaining embedded _id fields for ordinary bean mapping when no specialized
     * identifier mapping applies. The caller supplies the declared type's conversions so a nested parameterized bean
     * keeps its type arguments instead of being reduced to its raw class.
     */
    private static <T> T toEntity(final Map<?, ?> fields, final Class<T> rowType, final PropConversions propConversions, final boolean embedded,
            final ReadPath path) throws IllegalArgumentException, RuntimeException {
        final ParserUtil.BeanInfo beanInfo = readBeanInfo(rowType);
        final Map<String, Object> doc = beanFields(fields, rowType);
        final Object storedId = doc.get(_ID);
        // A specialized String or ObjectId identifier takes precedence over a formatted _id alias.
        // Ordinary property assignment still receives the original field from doc.
        final Object objectId = storedId instanceof final FormattedScalar field ? field.text()
                : storedId instanceof final BsonObjectId nativeId ? nativeId.getValue() : storedId;
        final boolean hasId = objectId != null || doc.containsKey(_ID);
        // Use the same setter as the writer, including an explicit registration or the
        // conventional "id" fallback. A generic @Id invisible to the writer must not
        // take _id away from a separate field that the writer stored there.
        final ObjectIdSetter idSetter = hasId ? getObjectIdSetter(rowType) : null;

        // Leave the top-level _id for the setter after all ordinary properties.
        // Records can need an extra constructor argument. Embedded and legacy IDs can depend on stored
        // aliases. Only these cases need a copy with _id physically removed.
        final boolean assignsId = hasId && !embedded && idSetter == null && (propConversions == null || propConversions.idPropName() == null)
                && assignsStoredId(beanInfo, doc, objectId);
        final boolean skipId = hasId && !embedded && !assignsId && !beanInfo.isImmutable
                && (idSetter == null || !idSetter.genericOrBridge() && !idSetter.legacyNamedField());

        // Compare aliases using this read's metadata. Eviction from the bean cache changes PropInfo identities.
        final String idPropName = !hasId || skipId ? null
                : idSetter != null ? idSetter.beanPropName() : propConversions == null ? null : propConversions.idPropName();
        final PropInfo idPropInfo = idPropName == null ? null : beanInfo.getPropInfo(idPropName);
        final Map<String, Object> beanProperties;

        if (hasId && !skipId && !assignsId && (!embedded || idSetter != null || idPropInfo != null)) {
            // Another reader may be using the same Document. Never remove or replace a caller's fields.
            beanProperties = new LinkedHashMap<>(doc);
            beanProperties.remove(_ID);

            // Supply a constructor argument or a specialized generic property before the
            // bean is built. A field already stored by the writer takes precedence, even if null.
            if (objectId != null && idSetter == null && idPropInfo != null && !containsProperty(beanProperties, beanInfo, idPropInfo)) {
                final PropertyBinding binding = propConversions.bindings().get(idPropInfo.name);
                final Class<?> idClass = binding == null ? idPropInfo.clazz : binding.type().javaType();
                final Object identifier = scalarIdentifier(objectId, idClass);
                if (identifier != null) {
                    beanProperties.put(idPropInfo.name, identifier);
                }
            }
        } else if (assignsId && ValueWrappers.unwrap(storedId) instanceof final BsonObjectId nativeId) {
            // Use the same ObjectId as DocumentCodec. Otherwise text properties receive BsonObjectId's debug string.
            beanProperties = new LinkedHashMap<>(doc);
            beanProperties.put(_ID, nativeId.getValue());
        } else {
            beanProperties = doc;
        }

        final T entity;

        try {
            entity = mapDecodedProperties(beanProperties, rowType, beanInfo, propConversions, skipId, path);
        } catch (final DateTimeException e) {
            // The bean mapping reports text that a java.time property cannot hold with a bare DateTimeParseException. Every
            // other position (a record component, an element, a single value) rejects it with IllegalArgumentException.
            throw new IllegalArgumentException("Cannot read a property of " + ClassUtil.getCanonicalClassName(rowType) + ": " + e.getMessage(), e);
        }

        // An embedded document's own property wins, including aliases and explicit nulls.
        if (objectId == null || idSetter == null || entity == null
                || embedded && idPropInfo != null && containsProperty(beanProperties, beanInfo, idPropInfo)) {
            return entity;
        }

        final Object legacyId = embedded || skipId ? null : legacyStoredId(beanProperties, beanInfo, idSetter, idPropInfo, objectId);
        final Class<?> parameterType = idSetter.parameterType();
        final Object idValue = scalarIdentifier(legacyId != null ? legacyId : objectId, parameterType);
        if (idValue == null) {
            return entity;
        }

        // A generic setter can accept Object even though the property binds ObjectId. Convert before
        // calling it so a hex string cannot silently survive in the erased field.
        Beans.setPropValue(entity, idSetter.setMethod(),
                parameterType.isInstance(idValue) || parameterType == idSetter.rawParameterType() ? idValue : N.convert(idValue, parameterType));

        return entity;
    }

    /**
     * Tells whether the ordinary property mapping assigns the outer document's {@code _id}: to a property that is named
     * {@code _id}, or mapped to it by {@code @Column}. A looser match, such as a numeric {@code id}, does not count, because
     * the writer stores that property as an ordinary field next to a generated {@code _id}.
     */
    private static boolean assignsStoredId(final ParserUtil.BeanInfo beanInfo, final Map<String, Object> doc, final Object storedId) {
        final PropInfo property = DottedPaths.property(beanInfo, _ID);

        if (property == null || !_ID.equals(property.name)
                && (!(property.columnName.isPresent() && _ID.equals(property.columnName.get())) || doc.containsKey(property.name))) {
            return false;
        }

        // A server-generated ObjectId belongs to a document whose id property was null when it was written. Reading it as
        // a number or UUID would make every such document unreadable.
        final Object id = ValueWrappers.unwrap(storedId);
        return !(id instanceof ObjectId || id instanceof BsonObjectId) || acceptsObjectId(property.jsonXmlType);
    }

    private static boolean acceptsObjectId(final Type<?> type) {
        final Class<?> cls = unwrapValueWrappers(type).javaType();
        return cls == String.class || cls == CharSequence.class || cls.isAssignableFrom(ObjectId.class) || cls.isAssignableFrom(BsonObjectId.class);
    }

    // Validate only the selected identifier. An embedded bean can have its own id beside an unrelated
    // _id. Calling toString on a document would depend on the map implementation and can recurse forever.
    private static Object scalarIdentifier(final Object value, final Class<?> idClass) {
        final Object content = ValueWrappers.unwrap(value);
        // BsonString.toString() includes the wrapper's class name and is not the stored identifier.
        final Object stored = content instanceof final BsonObjectId nativeId ? nativeId.getValue()
                : content instanceof final BsonValue nativeValue && !nativeValue.isDocument() && !nativeValue.isArray() ? decodedField(nativeValue, idClass)
                        : content;
        if (stored == null) {
            return null;
        }
        if (idClass == ObjectId.class && stored instanceof final byte[] bytes) {
            // The writer turns such an _id into an ObjectId as well. The setter's conversion would only read hexadecimal text.
            return new ObjectId(bytes);
        }
        if (stored instanceof Map || stored instanceof Iterable || stored instanceof StoredJson || stored instanceof ByteBuffer
                || stored.getClass().isArray()) {
            throw new IllegalArgumentException("Cannot read a structured _id as " + idClass.getSimpleName());
        }
        if (idClass != String.class) {
            return stored;
        }
        // Binary.toString() shows only a hash code, which different identifiers can share. Use the text a String property gets.
        return stored instanceof Binary ? N.convert(stored, String.class) : stored.toString();
    }

    /**
     * Returns the id an earlier version stored in an outer document as an ordinary field under the id property's own name next
     * to a generated {@code _id}, or {@code null}. That happened for an id declared by a generic superclass
     * ({@code class Base<K> { K id; }}: that version tested the setter's erased {@code Object} parameter and did not map the id)
     * and for an acronym id ({@code getID}/{@code setID}: that version looked the id up in the written document by the setter's
     * lower-cased name {@code "id"}, which it does not contain, see {@code ObjectIdSetter.legacyNamedField}). This version writes
     * such an id as {@code _id} only, so a document whose {@code _id} is an {@link ObjectId} (the generated one) and that also
     * stores a non-null value under the id property's own name (for a generic-superclass id also an alias; for an acronym id only
     * the exact key that version wrote, {@code "ID"}) was written by that earlier version, and the stored value, not the
     * generated {@code _id}, is the entity's identity. Any other {@code _id} (a {@code String} one, ...) keeps its precedence.
     */
    private static Object legacyStoredId(final Map<String, Object> beanProperties, final ParserUtil.BeanInfo beanInfo, final ObjectIdSetter idSetter,
            final PropInfo idPropInfo, final Object objectId) {
        // Only a generated (ObjectId) _id can be such a document's: a user-supplied _id stays the identity.
        if (idPropInfo == null || !(objectId instanceof ObjectId) || !(idSetter.genericOrBridge() || idSetter.legacyNamedField())) {
            return null;
        }

        // The stored value is set through the id setter, as _id is: bean mapping writes the generic superclass's field (PropInfo),
        // which an overriding setter of the subclass may not use, and does not convert a value for the erased type.
        // An acronym id was written under its exact getter name only; matching aliases ("id", "iD") case-insensitively would
        // treat an unrelated field as the stored id.
        final boolean aliasesMatch = idSetter.genericOrBridge();
        Object storedId = null;

        for (final Map.Entry<String, Object> entry : beanProperties.entrySet()) {
            if (entry.getKey() != null
                    && (aliasesMatch ? DottedPaths.property(beanInfo, entry.getKey()) == idPropInfo : entry.getKey().equals(idSetter.propName()))) {
                // the later key wins, as bean mapping assigns it
                storedId = entry.getValue();
            }
        }

        return storedId;
    }

    /**
     * Returns the type of the id property whose setter takes a {@code rawParameterType} argument: {@code rawParameterType} itself,
     * or the narrower type of the bean property {@code propInfo} when that parameter is an erased type variable of a generic
     * superclass ({@code String} for the {@code K id} of {@code class Base<K>} in {@code Entity extends Base<String>}, whose
     * setter takes {@code Object}).
     */
    private static Class<?> idSetterType(final Class<?> rawParameterType, final PropInfo propInfo) {
        return propInfo != null && propInfo.clazz != rawParameterType && rawParameterType.isAssignableFrom(propInfo.clazz) ? propInfo.clazz : rawParameterType;
    }

    /**
     * Converts and assigns each property in document order. A second pass would need a copy of the
     * caller's map as soon as any value changes. It would also decode a dotted field before we know
     * whether a getter exposes a writable destination.
     */
    private static <T> T mapDecodedProperties(final Map<String, Object> properties, final Class<T> beanType, final ParserUtil.BeanInfo beanInfo,
            final PropConversions conversions, final boolean skipId, final ReadPath path) {
        if (!isConcreteOrHasBuilder(beanType)) {
            // Retain the bean mapper's special factories and diagnostic for abstract targets without a builder.
            return Beans.mapToBean(properties, beanType);
        }

        final Object result = beanInfo.createBeanResult();
        final Map<String, PropertyRead> rules = beanReadMetaPool.get(beanType).properties();
        Map<PropInfo, Object> builderIntermediates = null;
        ParserUtil.BeanInfo pathInfo = null;

        for (final Map.Entry<String, Object> entry : properties.entrySet()) {
            final String key = entry.getKey();
            if (key == null || skipId && _ID.equals(key)) {
                continue;
            }

            final PropInfo property = DottedPaths.property(beanInfo, key);
            if (property == null) {
                if (key.indexOf('.') > 0) {
                    if (pathInfo == null) {
                        // The raw metadata of Box<T> stops at Object. Resolve "value.id" through Box<Child>.
                        pathInfo = conversions == null || conversions.parameterizedType() == null ? beanInfo
                                : ParserUtil.getBeanInfo(conversions.parameterizedType());
                        if (builderIntermediates == null && beanInfo.isImmutable && !(result instanceof Object[])) {
                            builderIntermediates = new HashMap<>();
                        }
                    }
                    setDottedPathValue(result, pathInfo, key, entry.getValue(), builderIntermediates, path);
                }
                continue;
            }
            // Getter-only properties and computed methods on an immutable bean have no assignment slot.
            if (property.isSkippedOnWrite()) {
                continue;
            }

            Object value = FormattedScalar.decode(entry.getValue());
            if (value != null) {
                final PropertyRead rule = rules.isEmpty() ? null : rules.get(property.name);
                if (conversions != null || rule != null && rule.inspects(value) || value instanceof Map || value instanceof Iterable
                        || value instanceof Object[] || value instanceof Binary || value instanceof ByteBuffer || value instanceof byte[]
                        || value instanceof Date || value instanceof Decimal128 || isBsonValueType(value)) {
                    final PropertyBinding binding = conversions == null ? null : conversions.bindings().get(property.name);
                    value = convertProperty(value, property, binding, rule, false, conversions != null && conversions.convertEveryValue(), path);
                }
            }
            // A complete embedded value can precede or replace a dotted update on the same builder property.
            builderIntermediates = DottedPaths.setDirect(beanInfo, result, property, value, builderIntermediates);
        }

        return beanInfo.finishBeanResult(result);
    }

    /**
     * Applies a dotted field to a writable bean path, rejecting immutable intermediates explicitly.
     * Siblings share a builder's first intermediate until the bean is finished.
     */
    private static void setDottedPathValue(final Object entity, final ParserUtil.BeanInfo pathInfo, final String key, final Object value,
            final Map<PropInfo, Object> builderIntermediates, final ReadPath path) {
        final List<PropInfo> chain = nestedPropertyPath(pathInfo, key);
        if (chain.isEmpty()) {
            return;
        }

        boolean readOnly = false;
        boolean setMember = false;
        for (int i = 0, last = chain.size() - 1; i < last; i++) {
            final PropInfo intermediate = chain.get(i);
            final Type<?> intermediateType = intermediate.type;
            readOnly |= intermediate.isSkippedOnWrite();
            setMember |= Set.class.isAssignableFrom(intermediateType.javaType());
            // A builder or constructor can accept an entire embedded document. Its finished
            // result cannot receive a dotted update, even if an earlier field supplied it.
            final Class<?> intermediateClass = intermediateType.isCollection() ? ContainerTypes.element(intermediateType).javaType() : intermediate.clazz;
            if (intermediateClass != Object.class && N.typeOf(intermediateClass).isBean() && isConcreteOrHasBuilder(intermediateClass)
                    && readBeanInfo(intermediateClass).isImmutable) {
                throw new IllegalArgumentException("Cannot write the dotted key " + dottedName(chain) + ": its intermediate property " + chain.get(i).name
                        + (intermediateType.isCollection() ? " holds elements of" : " is of") + " the immutable class "
                        + ClassUtil.getCanonicalClassName(intermediateClass)
                        + " (a record, or a bean built through its builder or all-arguments constructor), which cannot be written into; store the"
                        + " embedded document instead");
            }
        }

        // A dotted assignment can change a set member's hash just like an embedded
        // document. Preserve numeric scale before reindexing the updated member.
        final ReadPath valuePath = setMember ? ReadPath.forKey(path) : path;
        if (readOnly && value != null) {
            // A null getter means the path is skipped. Delay even a potentially failing conversion
            // until the actual getter result is known. The fallback setter also consumes it only once.
            final Supplier<?> converted = () -> convertDottedValue(chain, value, valuePath);
            if (!DottedPaths.setLazy(entity, chain, converted, builderIntermediates)) {
                pathInfo.setPropValue(entity, key, converted.get(), true);
            }
        } else {
            final Object converted = value == null ? null : convertDottedValue(chain, value, valuePath);
            if (!DottedPaths.set(entity, chain, converted, builderIntermediates)) {
                pathInfo.setPropValue(entity, key, converted, true);
            }
        }
    }

    private static Object convertDottedValue(final List<PropInfo> chain, final Object value, final ReadPath path) {
        // The immediate parent has the same binding as an embedded bean, including for Box<Group<Long>.Items>.
        // Resolving the path again from the raw root can stop at Object or select a different inherited field.
        final PropInfo leaf = chain.getLast();
        final Type<?> owner = nestedOwnerType(chain);
        final PropConversions conversions = propConversions(owner);
        final PropertyBinding binding = conversions == null ? null : conversions.bindings().get(leaf.name);
        final PropertyRead rule = beanReadMetaPool.get(owner.javaType()).properties().get(leaf.name);
        final Object decoded = FormattedScalar.decode(value);
        return decoded == null ? null : convertProperty(decoded, leaf, binding, rule, true, false, path);
    }

    /** Returns the dotted key the property chain {@code chain} spells. */
    private static String dottedName(final List<PropInfo> chain) {
        final StringBuilder sb = new StringBuilder();

        for (final PropInfo propInfo : chain) {
            sb.append(sb.isEmpty() ? "" : ".").append(propInfo.name);
        }

        return sb.toString();
    }

    /** Resolves a writable dotted field, retaining the parent that supplies inherited JSON formats. */
    private static List<PropInfo> nestedPropertyPath(final ParserUtil.BeanInfo beanInfo, final String propName) {
        if (propName.indexOf('.') > 0) {
            final List<PropInfo> chain = DottedPaths.resolve(beanInfo, propName);
            if (chain.size() > 1 && DottedPaths.isWritable(beanInfo, chain)) {
                for (int i = 0, last = chain.size() - 1; i < last; i++) {
                    final PropInfo intermediate = chain.get(i);
                    if (!(intermediate.type.isCollection() || intermediate.jsonXmlType.isBean())) {
                        return List.of();
                    }
                }
                return chain;
            }
        }
        return List.of();
    }

    private static Type<?> nestedOwnerType(final List<PropInfo> chain) {
        // The declaring class of an inherited property need not carry the subclass's @JsonXmlConfig.
        final Type<?> parent = chain.get(chain.size() - 2).type;
        return parent.isCollection() ? ContainerTypes.element(parent) : parent;
    }

    private static boolean isSerializationOnly(final PropInfo direct, final List<PropInfo> chain) {
        if (direct != null) {
            return direct.jsonXmlExpose == JsonXmlField.Direction.SERIALIZE_ONLY;
        }
        for (PropInfo element : chain) {
            if (element.jsonXmlExpose == JsonXmlField.Direction.SERIALIZE_ONLY) {
                return true;
            }
        }
        return false;
    }

    /**
     * Tells whether a key of {@code properties} names {@code propInfo} (directly or through an alias, as bean mapping resolves it).
     */
    private static boolean containsProperty(final Map<String, Object> properties, final ParserUtil.BeanInfo beanInfo, final PropInfo propInfo) {
        for (final String key : properties.keySet()) {
            if (key != null && DottedPaths.property(beanInfo, key) == propInfo) {
                return true;
            }
        }

        return false;
    }

    /**
     * Applies MongoDB conversions before the property setter's ordinary Java type conversion.
     * A native scalar or structure is first decoded as the driver would decode it, see {@link #decodedNativeValue}.
     * A direct property can use the root's cached rule. A dotted leaf needs the path's own
     * resolved type, since the declaring class alone can lose an inherited binding.
     */
    private static Object convertProperty(final Object source, final PropInfo propInfo, final PropertyBinding binding, final PropertyRead rule,
            final boolean nestedProperty, final boolean constructorArgument, final ReadPath path) {
        // The setter would read a BsonString through its getters, as the text {"value": "x"}.
        final Object value = decodedNativeValue(source, binding != null ? binding.type() : propInfo.jsonXmlType);
        if (value == null) {
            return null;
        }

        final java.lang.reflect.Type declaredType = ownerDeclaration(binding, rule);
        final Type<?> propType = nestedProperty ? ContainerTypes.iterableAsList(propInfo.jsonXmlType)
                : rule != null && rule.iterableListType() != null ? rule.iterableListType() : propInfo.jsonXmlType;
        Object converted;
        Class<?> epochClass;

        final Class<?> dateSubclass = binding != null && binding.dateSubclass() != null ? binding.dateSubclass() : rule == null ? null : rule.dateSubclass();
        if (dateSubclass != null) {
            // The setter would convert every form of a date to a plain Date, which the property cannot hold.
            converted = dateSubclass.isInstance(value) ? value : convertBsonValue(value, dateSubclass);
        } else if (binding != null) {
            // The setter accepts whatever the erased field does: a decoded Integer would stay in the T of a Box<Long>.
            converted = toDeclaredElement(value, binding.type(), declaredType, path);
        } else if (constructorArgument || isBroadInterface(propInfo.jsonXmlType.javaType())) {
            // A setter for Serializable or Comparable can silently accept the string representation
            // of an incompatible value. Apply the same assignability check as for a record component.
            // A constructor receives its arguments without any conversion, so each value must have the declared type
            // (the wrapper of a primitive one: the constructor call unboxes it).
            final Class<?> declaredClass = propInfo.jsonXmlType.javaType();
            converted = toDeclaredElement(value, declaredClass.isPrimitive() ? N.typeOf(ClassUtil.wrap(declaredClass)) : propInfo.jsonXmlType, declaredType,
                    path);
        } else if (isStringElementArrayType(propInfo.clazz) && !(value instanceof Iterable || value.getClass().isArray())
                || value instanceof String && ByteBuffer[].class.equals(propInfo.clazz)
                || (Number.class.equals(propInfo.clazz) || isWrittenTextClass(propInfo.clazz)) && !propInfo.clazz.isInstance(value)) {
            // An array can be stored as its JSON text, the form earlier versions wrote; the setter would wrap that text as the
            // single element (and leave the buffers of a ByteBuffer[] with nothing remaining, see readableBuffer). It would also
            // parse the text of a single number for a CharSequence[] as JSON. The setter cannot read every form of a Number or of
            // a class written as text (see isWrittenTextClass) either, and rejects the others with exceptions of various types
            // instead of the documented IllegalArgumentException.
            converted = convertBsonValue(value, propInfo.clazz, path);
        } else if (BsonValue.class.isAssignableFrom(propInfo.clazz) && !(value instanceof Map && propInfo.jsonXmlType.isBean())
                || isUserBsonValueSubclass(propInfo.clazz) && !(value instanceof Map)) {
            // A Document holds the decoded Java value (a Long, a Binary), not the BsonInt64 or MyBinary extends Binary the property
            // declares: encode it into that class. An embedded document read into a bean-like one keeps the bean mapping, below.
            converted = propInfo.clazz.isInstance(value) ? value : convertBsonValue(value, propInfo.clazz);
        } else if (Binary.class.equals(propInfo.clazz) || Code.class.equals(propInfo.clazz) || CodeWithScope.class.equals(propInfo.clazz)
                || Symbol.class.equals(propInfo.clazz)) {
            // The setter would parse any other value as the JSON of the class's bean properties (the text "{}" as a
            // Code{code=null}). Convert it as an element of a List<Binary> is; see toBsonValueClassFromDocument for a document.
            converted = propInfo.clazz.isInstance(value) ? value
                    : value instanceof Map ? toDeclaredElement(value, propInfo.jsonXmlType, null, path) : convertBsonValue(value, propInfo.clazz);
        } else if (Decimal128.class.equals(propInfo.clazz)) {
            // Rejects a value that is no number with an IllegalArgumentException naming it, not a bare NumberFormatException.
            converted = value instanceof Decimal128 ? value : convertBsonValue(value, Decimal128.class);
        } else if (byte[].class.equals(propInfo.clazz)
                && (value instanceof Binary || value instanceof ByteBuffer || value instanceof Collection || value instanceof Object[])) {
            converted = convertBsonValue(value, byte[].class);
        } else if (ByteBuffer.class.equals(propInfo.clazz) && !(value instanceof ByteBuffer)) {
            // The setter would read the text of any value as base64 (true as 3 bytes). Accept only binary data and base64 text.
            converted = convertBsonValue(value, ByteBuffer.class);
        } else if (value instanceof final String text && isTypedJsonLiteral(propType, declaredType, text)) {
            converted = toDeclaredType(value, propType, declaredType, path);
        } else if (value instanceof final String text && isByteBufferCollectionType(propType)) {
            // The setter would leave the buffers of base64 text positioned after their bytes, with nothing remaining (see
            // readableBuffer). Blank text is no buffer.
            converted = buffersOfText(text, propType);
        } else if (value instanceof final Number number && (epochClass = epochNumberClass(propType)) != null && !fitsEpochMillis(number)) {
            // A number no long holds (1e300, NaN) is rejected; the setter would saturate it, or read NaN as the epoch.
            converted = convertBsonValue(value, epochClass);
        } else if (value instanceof Number && readsNumberInUtc(propType)) {
            // The setter would read epoch milliseconds in the JVM's default time zone, where a BSON date is read in UTC.
            converted = toDeclaredType(value, propType, declaredType, path);
        } else if (isDeclaredWrapper(propType)) {
            // A setter accepts a raw wrapper even when its contents have the wrong type.
            // Convert every declared layer here, just as for a record component.
            converted = toDeclaredType(value, propType, declaredType, path);
        } else if (!(value instanceof Collection || value instanceof Object[])
                && (nestedProperty ? needsTypedWrap(propType, declaredType) : rule != null && rule.typedWrap())) {
            // A scalar stored for LongList extends ArrayList<Long> must become a Long before
            // wrapping. A dotted leaf can acquire its element type from a generic superclass.
            // The content of a supplied Optional is read as the setter reads it for a List<Long>: a list supplies all elements.
            // Elements declared Object (or not at all) hold the wrapper itself.
            final boolean readsContent = ValueWrappers.isObjectWrapper(value) && RowContainers.needsCollectionFactory(propType.javaType())
                    && ContainerTypes.element(propType).javaType() != Object.class;
            converted = toDeclaredElement(readsContent ? ValueWrappers.unwrap(value) : value, propType, declaredType, path);
        } else if ((value instanceof Date || value instanceof Number || value instanceof String)
                && (nestedProperty ? wrapsDateTimeValue(propType) : rule != null && rule.dateTimeWrap())) {
            // A single date, number or text stored for a List<LocalDate>, Calendar[], ... property is read as such an element
            // is (see wrapsDateTimeValue, dateTimeCollectionOfText). The setter would parse it as JSON, or use the JVM's zone.
            converted = toDeclaredElement(value, propType, declaredType, path);
        } else if ((value instanceof Binary || value instanceof byte[] || value instanceof ByteBuffer) && holdsBinaryElements(propType, declaredType)) {
            converted = toDeclaredType(value, propType, declaredType, path);
        } else if (isBsonValueType(value)
                && (propType.isMap() || propType.isBean() || propType.isCollection() || propType.isObjectArray() || isTextCodec(propType))
                && !propType.javaType().isInstance(value)) {
            // The setter would read the value through its getters, as the map {type, data} or an empty bean, also inside a collection.
            converted = toDeclaredElement(value, propType, declaredType, path);
        } else if (!(value instanceof Map || value instanceof Iterable || value instanceof Object[] || value instanceof Date
                || value instanceof BsonRegularExpression || value instanceof BsonTimestamp)) {
            final Object exact = exactDecimalSource(value, propInfo.clazz);
            if (propType == propInfo.jsonXmlType) {
                return exact;
            }

            // (an Iterable<T> property: converted below as the bean mapping converts it for a List<T> property)
            converted = exact;
        } else if (value instanceof final Map<?, ?> document && propType.isCollection() && ContainerTypes.element(propType).javaType() == Comparable.class) {
            // No document is Comparable. The setter supplies its text.
            converted = document instanceof final BsonDocument nativeDocument ? decodedRow(nativeDocument, propInfo.clazz) : document;
        } else if (value instanceof Map && (propType.isCollection() || propType.isObjectArray())) {
            // A single embedded document stored for a List<Inner>, Set<Map<String, LocalDate>> or Inner[] property is its one
            // element. The setter would map it without the rules of toEntity (_id, UTC dates), or read the values of a native
            // document through their getters ({a: 1} for a List<String> as the text {"a": {"value": 1}}).
            final List<Object> single = new ArrayList<>(1);
            single.add(value);

            final Object read = toDeclaredType(single, propType, declaredType, path);
            final Object element = read instanceof final Collection<?> c ? N.firstElement(c).orElse(null) : read instanceof final Object[] a ? a[0] : null;
            // Pass an unconverted Document itself, so that the setter copies it into a LinkedHashMap. A Document would equal no other
            // class of Map. Copy a native document for a Map element too: it accepts no Java value, so put("x", 1) would fail.
            if (element != value) {
                converted = read;
            } else if (value instanceof final BsonDocument nativeDocument) {
                final Class<?> elementClass = (propType.isCollection() ? ContainerTypes.element(propType) : propType.elementType()).javaType();
                converted = Map.class.isAssignableFrom(elementClass) && !BsonValue.class.isAssignableFrom(elementClass) ? new LinkedHashMap<>(nativeDocument)
                        : read;
            } else {
                converted = value;
            }
        } else if (value instanceof Map && propType.isBean()) {
            // Testing Type.isBean() rather than Beans.isBeanClass sends an @Entity Map subclass to the Map branch of
            // toDeclaredType below, which converts its values only to the value type it binds (see boundTypeArguments).
            converted = toDeclaredElement(value, propType, null, path);
        } else {
            converted = toDeclaredType(value, propType, declaredType, path);
        }

        if (propType != propInfo.jsonXmlType && converted != null && !propType.javaType().isInstance(converted)) {
            // A type naming an Iterable<T> (List<Iterable<T>>, ...) is read as if it named a List<T>. The setter would convert
            // to the declared type and cannot create an Iterable from a single value or an array.
            converted = N.convert(converted, propType);
        }

        return converted;
    }

    /** Raw wrappers and wrappers of Object have no element conversion to enforce. */
    private static boolean isDeclaredWrapper(final Type<?> type) {
        return isValueWrapper(type) && type.parameterTypes().size() == 1 && type.parameterTypes().getFirst().javaType() != Object.class;
    }

    private static boolean isObjectLiteral(final String text) {
        final String trimmed = text.strip();
        return trimmed.length() >= 2 && trimmed.charAt(0) == '{' && trimmed.charAt(trimmed.length() - 1) == '}';
    }

    private static boolean readsJsonStructure(final Type<?> type, final java.lang.reflect.Type declaration) {
        final Type<?> target = unwrapValueWrappers(type);
        if (target != type) {
            return target.isCollection() || isIterableType(target) || target.isMap() && !BsonValue.class.isAssignableFrom(target.javaType())
                    || readsJsonStructure(target, null);
        }
        if (type.isMap()) {
            if (BsonValue.class.isAssignableFrom(type.javaType())) {
                return false;
            }
            final ContainerTypes.OwnerArguments owner = ContainerTypes.ownerArguments(type, declaration);
            final List<Type<?>> arguments = owner == null ? ContainerTypes.arguments(type) : owner.arguments();
            return arguments.size() == 2 && (arguments.getFirst().javaType() != Object.class || arguments.getLast().javaType() != Object.class);
        }
        if (type.isBean()) {
            return isJsonBean(type);
        }

        if (!(type.isObjectArray() || type.isCollection() || isIterableType(type)) || BsonValue.class.isAssignableFrom(type.javaType())) {
            return false;
        }

        // An untyped list or a list of strings accepts a bracketed field as a single string. For
        // other declared elements, read the array before wrapping its values. Otherwise records
        // tried to convert the complete text "[1,2]" into the first Long or Optional<Long>.
        final Type<?> container = isIterableType(type) ? asListType(type) : type;
        final ContainerTypes.OwnerArguments owner = container.isCollection() ? ContainerTypes.ownerArguments(container, declaration) : null;
        final Type<?> element = owner != null && !owner.arguments().isEmpty() ? owner.arguments().getFirst() : ContainerTypes.element(container);
        // A recursive element type still accepts finite arrays. Check for a cycle only when
        // wrapping a single value, where conversion would revisit the same input.
        return !element.javaType().isAssignableFrom(String.class);
    }

    private static boolean isTypedJsonLiteral(final Type<?> type, final java.lang.reflect.Type declaration, final String text) {
        final Type<?> target = unwrapValueWrappers(type);
        return (target.isMap() || target.isBean() ? isObjectLiteral(text) : isArrayLiteral(text)) && readsJsonStructure(type, declaration);
    }

    private static boolean isTypedJsonLiteral(final Class<?> cls, final String text) {
        return (cls.isArray() || Map.class.isAssignableFrom(cls) || Collection.class.isAssignableFrom(cls) || !cls.isInstance(text) && isObjectLiteral(text))
                && isTypedJsonLiteral(ContainerTypes.typeOf(cls), null, text);
    }

    private static boolean needsNumericText(final Class<?> target) {
        return target == Number.class || target == BigDecimal.class || target == Decimal128.class;
    }

    // Rebuild wrappers from the innermost value. The writer cannot say which level was empty.
    private static Object nullKey(final Type<?> type) {
        return isValueWrapper(type) && type.parameterTypes().size() == 1 ? wrapOptional(nullKey(type.parameterTypes().getFirst()), type) : type.defaultValue();
    }

    private static boolean isJsonBean(final Type<?> type) {
        return isBeanRowType(type.javaType(), type) && isConcreteOrHasBuilder(type.javaType());
    }

    /**
     * A flat array of native numbers can use the JSON parser's typed bulk path. An exponent
     * or decimal point in an integral array needs the exact conversion below. The integral
     * parser otherwise rejects it or can round it before taking the integral part.
     */
    private static boolean plainNumbers(final String text, final Class<?> component) {
        final boolean decimal = component == Double.class || component == Float.class || component == BigDecimal.class;
        if (!decimal && component != Integer.class && component != Long.class && component != Short.class && component != Byte.class
                && component != BigInteger.class && !isDateTimeClass(component)) {
            return false;
        }

        for (int i = 1, end = text.length() - 1; i < end; i++) {
            final char ch = text.charAt(i);
            if (ch <= ' ' || ch >= '0' && ch <= '9' || ch == ',' || ch == '-' || ch == '+' || decimal && (ch == '.' || ch == 'e' || ch == 'E')) {
                continue;
            }
            if (ch != 'n' || !text.startsWith("null", i)) {
                return false;
            }
            i += 3;
        }
        return true;
    }

    // Keep only the scalar text until assignment. A later occurrence can replace it, or a
    // read-only parent may return null. Neither case should try to parse the discarded value.
    private record FormattedScalar(ParserUtil.BeanInfo owner, PropInfo property, String text) {
        static Object decode(final Object value) {
            return value instanceof final FormattedScalar field ? TypedJson.readProperty(field.owner, field.property, field.text) : value;
        }
    }

    private static java.lang.reflect.Type wrappedDeclaration(final java.lang.reflect.Type declaration) {
        if (declaration instanceof final ParameterizedType parameterized) {
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();
            return arguments.length == 1 ? arguments[0] : null;
        }
        return null;
    }

    /** The same targets for which toDeclaredElement wraps a single scalar or document into a collection. */
    private static boolean wrapsSingleValue(final Type<?> type) {
        return (type.isCollection() || type.isObjectArray() || isIterableType(type)) && !BsonValue.class.isAssignableFrom(type.javaType());
    }

    /** Resolves the identifier against the declared bean type, including a generic binding such as {@code Box<String>}. */
    private static String storedIdentifierName(final Type<?> type) {
        final ObjectIdSetter setter = getObjectIdSetter(type.javaType());
        if (setter != null) {
            return setter.beanPropName();
        }
        final PropConversions conversions = propConversions(type);
        return conversions == null ? null : conversions.idPropName();
    }

    /**
     * Reads the writer's embedded text using the declared type at each level. Property types can
     * come from generic parameters, column aliases or a JSON override, including in a nested bean.
     * Preserve enclosing arguments here, before number inference can round a decimal or merge
     * distinct map keys. For example, the class alone sees only {@code Object} in {@code Group<BigDecimal>.Items}.
     */
    private static Object readStoredValue(final StoredJson input, final Type<?> target, final java.lang.reflect.Type declaration, final boolean key) {
        if (input.isNull()) {
            return null;
        }
        if (input.isQuoted()) {
            return input.text();
        }

        Type<?> type = target;
        java.lang.reflect.Type declared = declaration;
        while (type != null && (isTextCodec(type) || isValueWrapper(type) && type.parameterTypes().size() == 1)) {
            declared = isTextCodec(type) ? null : wrappedDeclaration(declared);
            type = type.parameterTypes().getFirst();
        }
        final Class<?> cls = type == null ? Object.class : type.javaType();
        final boolean single = !input.isArray() && type != null && wrapsSingleValue(type);
        if (!single && !input.isArray() && !input.isObject()) {
            // String properties need the original token. Inferring a number first changes
            // identifiers such as 007 and discards significant decimal or exponent spelling.
            if (cls == String.class) {
                return input.text();
            }
            if (needsNumericText(cls)) {
                final String token = input.text();
                if ("true".equals(token) || "false".equals(token)) {
                    return Boolean.valueOf(token);
                }
                if (cls != Number.class && token.length() > 1 && "fFdDlL".indexOf(token.charAt(token.length() - 1)) >= 0) {
                    // A suffix selects an inferred numeric type. A declared decimal instead
                    // needs the digits as written, before rounding to that intermediate type.
                    final String digits = token.substring(0, token.length() - 1);
                    if (NumberText.isDecimalLiteral(digits)) {
                        return digits;
                    }
                }
                return token;
            }

            // Keep all digits until the integral or UTC epoch conversion. For example,
            // rounding 9007199254740993.1 to a double first changes the millisecond.
            if (type != null && (isDateTimeClass(cls) || type.isNumber() && !type.isFloat() && !type.isDouble())) {
                final String token = input.text();
                if ((token.indexOf('.') >= 0 || token.indexOf('e') >= 0 || token.indexOf('E') >= 0) && NumberText.isDecimalLiteral(token)) {
                    return new BigDecimal(token);
                }
            }
            // A wrapped List<Object> is stored as text. A bare NaN in that text must
            // have the same type as a BSON double in an ordinary array.
            return cls == Object.class ? input.storedScalar(key) : input.scalar();
        }

        if (GeneralCodec.isBsonContainerClass(cls) || cls == BsonJavaScriptWithScope.class) {
            // Earlier codecs rendered BSON values as beans. Unwrap only a fragment that
            // renders back to the same text. An ordinary document can have a "value" field.
            final Object legacy = GeneralCodec.parseLegacyContainerText(input.source(), cls);
            if (legacy != null) {
                return legacy;
            }
        }

        if (input.isArray() || single) {
            final Type<?> element;
            final java.lang.reflect.Type elementDeclaration;
            if (type != null && isIterableType(type)) {
                // An inherited Iterable can appear after normalization of the outer property.
                // Its argument carries the owner, which a lookup on List.class would miss.
                element = type.parameterTypes().size() == 1 ? type.parameterTypes().getFirst() : null;
                elementDeclaration = wrappedDeclaration(declared);
            } else {
                final ContainerTypes.OwnerArguments owner = type != null && type.isCollection() ? ContainerTypes.ownerArguments(type, declared) : null;
                element = owner != null && !owner.arguments().isEmpty() ? owner.arguments().getFirst() : type == null ? null : ContainerTypes.element(type);
                elementDeclaration = declared instanceof final GenericArrayType array ? array.getGenericComponentType()
                        : owner == null ? null : owner.declarations().getFirst();
            }
            final boolean member = key || Set.class.isAssignableFrom(cls);
            final List<Object> values = new ArrayList<>(single ? 1 : input.size());
            if (single) {
                // A scalar can stand for an entire chain of singletons. Descend through the
                // declared elements before inferring numbers, which would round a BigDecimal.
                checkSingleValue(input, type, declared);
                values.add(readStoredValue(input, element, elementDeclaration, member));
            } else {
                for (int i = 0; i < input.size(); i++) {
                    values.add(readStoredValue(input.get(i), element, elementDeclaration, member));
                }
            }
            return values;
        }

        if (type != null && isJsonBean(type)) {
            final ParserUtil.BeanInfo bean = storedBeanInfo(type);
            // This insertion-ordered BSON map supports direct lookups in documentFields. Size it
            // for the default 0.75 load factor and keep each repeated name at its last position
            // relative to aliases, without removing and recreating its entry.
            final int size = input.size();
            final BasicBSONObject fields = new BasicBSONObject(size + Math.ceilDiv(size, 3));
            for (int i = 0; i < size; i++) {
                final String name = input.key(i).text();
                if (name == null) {
                    continue;
                }
                // An unrelated column named _id must not wrap a scalar into a collection or hide
                // an identifier. The identifier's own serialization settings still apply.
                final String identifier = _ID.equals(name) ? storedIdentifierName(type) : null;
                final PropInfo direct = identifier == null ? DottedPaths.property(bean, name) : bean.getPropInfo(identifier);
                final List<PropInfo> chain = direct == null ? nestedPropertyPath(bean, name) : List.of();
                if (isSerializationOnly(direct, chain)) {
                    continue;
                }

                final PropInfo property = chain.isEmpty() ? direct : chain.getLast();
                final Type<?> valueType = property == null || property.isSkippedOnWrite() ? null : property.jsonXmlType;
                final StoredJson value = input.get(i);
                if (identifier != null) {
                    // Keep a structured token unconverted until we know whether this fallback wins.
                    fields.putLast(name, value.isArray() || value.isObject() ? value : value.text());
                    continue;
                }
                if (valueType != null && !value.isNull() && !value.isArray() && !value.isObject()) {
                    // A JSON format belongs to the property's owner. For example, "20250101"
                    // in a yyyyMMdd field is a calendar date, not an epoch millisecond count.
                    final Type<?> ownerType = chain.isEmpty() ? type : nestedOwnerType(chain);
                    final ParserUtil.BeanInfo owner = chain.isEmpty() ? bean : storedBeanInfo(ownerType);
                    if (TypedJson.hasFormat(owner, property)) {
                        fields.putLast(name, new FormattedScalar(owner, property, value.text()));
                        continue;
                    }
                    if (!value.isQuoted() && (valueType.javaType() == String.class || valueType.javaType() == ObjectId.class)
                            && property.name.equals(storedIdentifierName(ownerType))) {
                        // The explicit id and its aliases have the same precision requirement as _id.
                        fields.putLast(name, value.text());
                        continue;
                    }
                }
                java.lang.reflect.Type propertyType = null;
                if (valueType != null
                        && (value.isObject() || value.isArray() || !value.isNull() && !value.isQuoted() && wrapsSingleValue(unwrapValueWrappers(valueType)))) {
                    // Preserve the actual element type before a decimal literal can be rounded to double.
                    final Type<?> owner = chain.isEmpty() ? type : nestedOwnerType(chain);
                    final PropConversions conversions = propConversions(owner);
                    final PropertyBinding binding = conversions == null ? null : conversions.bindings().get(property.name);
                    propertyType = ownerDeclaration(binding, beanReadMetaPool.get(owner.javaType()).properties().get(property.name));
                }
                fields.putLast(name, readStoredValue(value, valueType, propertyType, key));
            }
            return fields;
        }

        final boolean map = type != null && type.isMap() && !BsonValue.class.isAssignableFrom(cls);
        final ContainerTypes.OwnerArguments owner = map ? ContainerTypes.ownerArguments(type, declared) : null;
        final List<Type<?>> arguments = owner != null ? owner.arguments() : map ? ContainerTypes.arguments(type) : List.of();
        final java.lang.reflect.Type valueDeclaration = owner == null ? null : owner.declarations().getLast();
        final Type<?> keyType = arguments.size() == 2 ? arguments.getFirst() : null;
        final boolean indexedValues = key || RowContainers.isBiMap(cls);
        final Type<?> valueType = arguments.size() == 2 ? arguments.getLast() : null;
        final boolean untyped = keyType == null || unwrapValueWrappers(keyType).javaType() == Object.class;
        if (!untyped && input.size() == 1 && (input.key(0).isObject() || input.key(0).isArray())) {
            // A single structured key cannot collide. Avoid hashing its entire subtree at
            // every nesting level. The declared map conversion will replace the key.
            return Collections.singletonMap(input.key(0), readStoredValue(input.get(0), valueType, valueDeclaration, indexedValues));
        }
        final Map<Object, Object> fields = LinkedHashMap.newLinkedHashMap(input.size());
        Map<Object, StoredJson> origins = null;
        for (int i = 0; i < input.size(); i++) {
            final StoredJson field = input.key(i);
            final Object name = untyped ? readStoredValue(field, null, null, true) : storedKey(field, keyType);
            if (untyped && !(name instanceof String) && input.size() > 1) {
                // A repeated field name can replace its value. Distinct spellings such
                // as 1 and 01 must not silently merge during untyped number inference.
                if (origins == null) {
                    origins = new HashMap<>();
                }
                final StoredJson prior = origins.putIfAbsent(name, field);
                if (prior != null && !prior.equals(field)) {
                    throw new IllegalArgumentException("Stored map keys " + prior + " and " + field + " both convert to " + name);
                }
            }
            fields.put(name, readStoredValue(input.get(i), valueType, valueDeclaration, indexedValues));
        }
        return fields;
    }

    private static Object storedKey(final StoredJson name, final Type<?> type) {
        if (name.isObject() || name.isArray()) {
            // Delay typed key conversion until distinct spellings can be checked for collisions.
            // Retain the indexed key here so nested names do not reparse their descendants.
            return name;
        }
        final String text = name.text();
        return "null".equals(text) && ContainerTypes.isStoredNullKeyType(unwrapValueWrappers(type)) ? nullKey(type) : text;
    }

    /**
     * Converts container elements, wrapped values and BSON scalars to their declared types, applying
     * the MongoDB conversion rules before bean mapping can assign a raw container.
     * Reflection can carry additional bindings that are missing from {@code type}.
     *
     * <p>Every use of a container class is read by one rule, the declared shape is enforced: the raw type, a wildcard type, an
     * all-{@code Object} type (and the class itself as a row or target class) of a generic container class is read exactly as
     * the class with each unbound type parameter bound to its bound, {@code Object} without one (raw
     * {@code Nested<T> extends ArrayList<List<T>>} as an {@code ObjNested extends Nested<Object>}: its elements are
     * {@code List<Object>}; raw {@code GNum<T extends Number> extends ArrayList<List<T>>} as a
     * {@code NumGNum extends GNum<Number>}: its elements are {@code List<Number>}; raw
     * {@code NumList<T extends Number> extends ArrayList<T>}, which hands its parameter on, as a
     * {@code NumNumList extends NumList<Number>}: its elements are {@code Number}), see
     * {@link #containerTypeArguments(Type)}. Wherever a collection, map or array is declared the
     * stored value must be one: a single value (a document too) where a collection is declared is wrapped and converted to
     * the declared element type, and a single value or a list where a map is declared is rejected by its conversion (see
     * {@link #toDeclaredElement(Object, Type, java.lang.reflect.Type)}). Only a position whose type is {@code Object}, a
     * type parameter without a bound itself, keeps the value as decoded.</p>
     *
     * <p><b>WHY no leniency for a raw type:</b> keeping a value of another shape where the class declares a container (the
     * single value among the lists of a raw {@code Nested}, a scalar where a raw {@code KeyFixed<T> extends
     * ArrayList<Map<Long, List<T>>>} declares a map) put a value of the wrong class into a typed position (heap pollution, a
     * ClassCastException where it was read through the declared type): that each element is a list or a map is fixed by the
     * class whatever {@code T} is.</p>
     *
     * @param reflectType the reflection type {@code type} was made from when it names an inner class of a parameterized
     *        enclosing type at any depth ({@code Outer<Long>.Rows}, {@code List<Outer<Long>.Rows>}; a Type keeps the class
     *        {@code Outer.Rows} alone), otherwise {@code null}: the element, key and value types are then resolved from it,
     *        see {@link ContainerTypes#ownerArguments(Type, java.lang.reflect.Type)}
     */
    private static Object toDeclaredType(final Object value, final Type<?> type, final java.lang.reflect.Type reflectType)
            throws IllegalArgumentException, RuntimeException {
        return toDeclaredType(value, type, reflectType, null);
    }

    private static Object toDeclaredType(final Object value, final Type<?> type, final java.lang.reflect.Type reflectType, final ReadPath path)
            throws IllegalArgumentException, RuntimeException {
        if (isIterableType(type)) {
            // read exactly as a List<T> in the same position (see iterableAsList)
            return toDeclaredType(value, asListType(type), ContainerTypes.iterableAsList(reflectType), path);
        }

        if (isTextCodec(type) && !(value instanceof String)) {
            return toDeclaredElement(value, type, reflectType, path);
        }

        final Class<?> cls = type.javaType();

        if (value instanceof final String text && isTypedJsonLiteral(type, reflectType, text)) {
            // Read the structure before unwrapping. The codec writes even a wrapped
            // List<String> or List<Object> as a JSON array, including an empty array.
            final String json = text.strip();
            if (reflectType == null && (type.isObjectArray() || type.isCollection())) {
                final Class<?> component = ContainerTypes.element(type).javaType();
                if (plainNumbers(json, component)) {
                    // A numeric epoch still needs the adapter's UTC and range checks.
                    final boolean epoch = isDateTimeClass(component);
                    if (!epoch && type.isObjectArray()) {
                        return N.fromJson(json, cls);
                    }
                    final List<?> values = epoch ? N.fromJson(json, List.class)
                            : N.fromJson(json, JsonDeserConfig.create().setElementType(component), List.class);
                    return toDeclaredElement(values, type, null, path);
                }
            }
            return toDeclaredElement(readStoredValue(StoredJson.parse(json), type, reflectType, path != null && path.key), type, reflectType, path);
        }

        if (isDeclaredWrapper(type)) {
            if (cls.isInstance(value)) {
                // A manually supplied wrapper can contain an unconverted document or a one-shot
                // sequence. Inspect one layer at a time to preserve nested empty wrappers.
                final Object content = ValueWrappers.contentOf(value);
                if (content == null) {
                    return value;
                }
                final Object converted = toDeclaredElement(content, type.parameterTypes().getFirst(), wrappedDeclaration(reflectType),
                        new ReadPath(value, path));
                return converted == content ? value : wrapOptional(converted, type);
            }
            // Convert the value to T by the rules here (a date or number in UTC, a document into a bean) and wrap it. The
            // conversion by the raw class loses T: an int32 for an Optional<Long> becomes an Optional of the text "5". A
            // Holder<T> is read the same way. Owner declarations have already had their type variables resolved by
            // ContainerTypes.
            return wrapOptional(toDeclaredElement(value, type.parameterTypes().getFirst(), wrappedDeclaration(reflectType), path), type);
        } else if ((value instanceof Date || value instanceof BsonTimestamp || value instanceof BsonRegularExpression) && wrapsSingleValue(type)) {
            // Bean mapping parses the text of a single value as the JSON of the collection. That text is no JSON for these
            // classes, so a date for a List<String> would fail although the same date is a valid element of the list.
            checkSingleValue(value, type, reflectType);

            final List<Object> single = new ArrayList<>(1);
            single.add(value);
            final Object converted = toDeclaredType(single, type, reflectType, path);

            // Elements that need no conversion leave the list as it is, also where an array is declared: a List<Date[]> would
            // hold the list itself.
            return cls.isInstance(converted) ? converted : convertBsonValue(converted, cls, path);
        } else if (value instanceof Date) {
            return isUtcDateTimeClass(cls) ? convertBsonValue(value, cls) : value;
        } else if (value instanceof Number) {
            // A number stored for a Calendar, LocalDate, ... is that instant in UTC, like a BSON date.
            return readsNumberInUtc(type) && !isValueWrapper(type) ? convertBsonValue(value, cls) : value;
        } else if (value instanceof BsonRegularExpression) {
            return cls == Pattern.class ? convertBsonValue(value, cls) : value;
        } else if (value instanceof BsonTimestamp) {
            // The setter cannot convert the BsonTimestamp that a Document holds for a BSONTimestamp.
            return cls == BSONTimestamp.class ? convertBsonValue(value, cls) : value;
        } else if ((value instanceof Binary || value instanceof byte[] || value instanceof ByteBuffer) && holdsBinaryElements(type, reflectType)) {
            // A BSON binary is a single element even when represented as byte[]. Generic array conversion otherwise
            // treats its individual bytes as separate elements or tries to parse Binary.toString() as base64.
            final List<Object> single = new ArrayList<>(1);
            single.add(value);
            final Object converted = toDeclaredType(single, type, reflectType, path);

            return cls.isInstance(converted) ? converted : N.convert(converted, cls);
        } else if (value instanceof Iterable && !(value instanceof Collection)
                && (cls.isArray() && cls.getComponentType().isPrimitive() || BsonArray.class.isAssignableFrom(cls))) {
            // Primitive and BSON arrays use their own whole-value decoders.
            return convertBsonValue(value, cls, path);
        } else if ((value instanceof Iterable || value instanceof Object[]) && (type.isCollection() || type.isObjectArray())) {
            // The array type's own element type keeps generic arguments (Box<Long> of a Box<Long>[]); the component class does not.
            // A collection's element type is the one its class gives Collection (the type argument of a List<Long>, the bound
            // Long of a LongList extends ArrayList<Long>, the List<Long> of a Nested<Long>), see containerTypeArguments.
            // An element type naming an inner class of a parameterized enclosing type (Outer<Long>.Rows) is also kept in its
            // reflection form, which alone carries the enclosing type's arguments.
            final ContainerTypes.OwnerArguments owner = type.isObjectArray() || BsonValue.class.isAssignableFrom(cls) ? null
                    : ContainerTypes.ownerArguments(type, reflectType);
            final List<Type<?>> elementTypes = type.isObjectArray() ? List.of() : owner != null ? owner.arguments() : containerTypeArguments(type);
            final Type<?> elementType = type.isObjectArray() ? type.elementType() : elementTypes.size() == 1 ? elementTypes.get(0) : null;
            final java.lang.reflect.Type elementReflectType = type.isObjectArray()
                    ? reflectType instanceof final GenericArrayType arrayType ? arrayType.getGenericComponentType() : null
                    : owner != null ? owner.declarations().getFirst() : null;

            final ReadPath elementPath = Set.class.isAssignableFrom(cls) ? ReadPath.forKey(path) : path;
            if (value instanceof final Iterable<?> source && !(source instanceof Collection)) {
                // An in-memory Document may supply only one iterator. Decode during its
                // first traversal so we neither lose its prefix nor retain an exhausted source.
                final ReadPath sourcePath = new ReadPath(source, elementPath);
                final List<Object> elements = new ArrayList<>();
                for (final Object element : source) {
                    elements.add(elementType == null ? element : toDeclaredElement(element, elementType, elementReflectType, sourcePath));
                }
                return finishConvertedCollection(elements, type);
            }

            final Collection<?> values = value instanceof Collection ? (Collection<?>) value : Arrays.asList((Object[]) value);

            if (elementType == null || elementType.javaType() == Object.class) {
                return finishUnchangedCollection(value, values, type);
            }

            // Lists (including BSON arrays) have a stable prefix. A fresh iterator of an arbitrary
            // collection can start elsewhere, so save its elements as we see them, even before a change.
            final Class<?> elementClass = elementType.javaType();
            List<Object> elements = values instanceof List || values.size() < 2 ? null : new ArrayList<>(values.size());
            boolean changed = false;
            int index = 0;

            for (final Object element : values) {
                // The common case inline (this loop runs for every element of every container read): an instance of the declared
                // class that holds no nested values needs nothing.
                final Object converted = isDecodedLeaf(element, elementClass) ? element
                        : toDeclaredElement(element, elementType, elementReflectType, elementPath);

                changed |= converted != element;
                if (elements == null && changed) {
                    elements = new ArrayList<>(values.size());
                    if (index > 0) {
                        final Iterator<?> unchanged = values.iterator();
                        for (int i = 0; i < index; i++) {
                            elements.add(unchanged.next());
                        }
                    }
                }

                if (elements != null) {
                    elements.add(converted);
                }

                index++;
            }

            if (!changed && value instanceof BsonArray && cls.isInstance(value) && !BsonValue.class.isAssignableFrom(cls)
                    && !acceptsNativeValue(elementClass)) {
                // BsonArray.add accepts a BsonValue only: kept as the List<Long>, an empty array would fail on the caller's first add.
                return finishConvertedCollection(new ArrayList<>(values), type);
            }

            return elements == null || !changed && cls.isInstance(value) ? finishUnchangedCollection(value, values, type)
                    : finishConvertedCollection(elements, type);
        } else if (type.isMap() && (value instanceof Collection || value instanceof Object[]) && involvesBoundContainer(type)) {
            // The raw and concrete forms of a map must both reject arrays, before a codec tries to
            // interpret the array delimiters as part of a numeric key.
            throw new IllegalArgumentException("Expected a document for " + type.name() + ", received an array");
        } else if (type.isMap() && value instanceof final Map<?, ?> values) {
            // The key and value types the map's class gives Map: the type arguments of a Map<String, Long>, the bound ones of a
            // LongMap extends LinkedHashMap<String, Long> (an @Entity Map subclass too) or of a Swapped<Long, String> whose class
            // extends HashMap<K, V> with its parameters swapped, see containerTypeArguments.
            final ContainerTypes.OwnerArguments owner = BsonValue.class.isAssignableFrom(cls) ? null : ContainerTypes.ownerArguments(type, reflectType);
            final List<Type<?>> mapTypes = owner != null ? owner.arguments() : containerTypeArguments(type);

            if (mapTypes.size() != 2) {
                return finishUnchangedMap(values, type);
            }

            final Type<?> keyType = mapTypes.get(0);
            final Type<?> valueType = mapTypes.get(1);

            // A driver Document has String keys. An ordinary map supplied in memory can have keys of any type.
            if (valueType.javaType() == Object.class
                    && (keyType.javaType() == Object.class || keyType.javaType() == String.class && values instanceof Document)) {
                return finishUnchangedMap(values, type);
            }

            final java.lang.reflect.Type keyReflectType = owner == null ? null : owner.declarations().get(0);
            final java.lang.reflect.Type valueReflectType = owner == null ? null : owner.declarations().get(1);
            final Class<?> keyClass = keyType.javaType();
            final Class<?> valueClass = valueType.javaType();
            final ReadPath keyPath = keyClass == String.class || keyClass == Object.class ? path : ReadPath.forKey(path);
            final ReadPath valuePath = RowContainers.isBiMap(cls) ? ReadPath.forKey(path) : path;
            Map<Object, Object> entries = initialMapBuffer(values);
            boolean changed = false;
            int index = 0;

            for (final Map.Entry<?, ?> item : values.entrySet()) {
                // (the common case inline, as for collections above)
                final Object rawKey = item.getKey();
                final Object rawValue = item.getValue();
                final Object key;
                if (rawKey instanceof final StoredJson token) {
                    final Type<?> declared = unwrapValueWrappers(keyType);
                    final Object decoded = declared.isCollection() || declared.isArray() || isIterableType(declared) || declared.isMap() || isJsonBean(declared)
                            ? readStoredValue(token, keyType, keyReflectType, true)
                            : token.source();
                    key = toDeclaredElement(decoded, keyType, keyReflectType, keyPath);
                } else if (isDecodedLeaf(rawKey, keyClass)) {
                    key = rawKey;
                } else {
                    key = toDeclaredElement(rawKey, keyType, keyReflectType, keyPath);
                }
                final Object element = isDecodedLeaf(rawValue, valueClass) ? rawValue : toDeclaredElement(rawValue, valueType, valueReflectType, valuePath);

                changed |= key != rawKey || element != rawValue;
                if (entries == null && changed) {
                    entries = copyMapPrefix(values, index);
                }

                if (entries != null) {
                    // Two stored keys can be read as one ("1" and "01" as the Integer 1). Keeping the later entry would lose
                    // the other.
                    if (entries.containsKey(key)) {
                        throw new IllegalArgumentException("Cannot read the map keys " + describeStoredKey(storedKeyOf(key, entries, values)) + " and "
                                + describeStoredKey(rawKey) + " as keys of " + type.name() + ": both are read as the key " + describeStoredKey(key)
                                + ", so an entry would be lost");
                    }

                    entries.put(key, element);
                }

                index++;
            }

            if (!changed && cls.isAssignableFrom(LinkedHashMap.class)
                    && (values instanceof BsonDocument ? keyClass != String.class || !acceptsNativeValue(valueClass)
                            : keyClass != String.class && (values instanceof Document || values instanceof BSONObject))) {
                // A driver document accepts String keys only, and a BsonDocument BsonValue values only: kept as the Map<Integer, String>,
                // the document of an empty map would fail on the caller's first put.
                return new LinkedHashMap<>(values);
            }

            if (entries == null || !changed && cls.isInstance(values)) {
                return finishUnchangedMap(values, type);
            }

            return cls.isAssignableFrom(LinkedHashMap.class) ? entries : readsOwnTypeArguments(cls) ? N.convert(entries, type) : N.convert(entries, cls);
        } else if (cls == Multiset.class && (value instanceof Iterable || value instanceof Object[]) && !(value instanceof Multiset)) {
            // The driver writes a Multiset as the array of its elements ([1, 1, 2]). Its Type reads only the {element: count} form.
            final Type<?> elementType = type.parameterTypes().getFirst();
            final ReadPath elementPath = ReadPath.forKey(path);
            final Multiset<Object> result = N.newMultiset();
            for (final Object element : value instanceof final Iterable<?> source ? source : Arrays.asList((Object[]) value)) {
                final Object member = toDeclaredElement(element, elementType, null, elementPath);
                // An Object element can retain a cyclic list, whose hashCode would recurse on insertion.
                RowContainers.checkHashable(member);
                result.add(member);
            }
            return result;
        }

        return toDeclaredParts(value, type, path);
    }

    /**
     * Converts the parts of an array or document stored for a {@link Pair}, {@link Triple}, {@link Tuple}, {@link Range},
     * {@link java.util.Map.Entry Map.Entry} or {@link Multimap} by their declared types, as the elements of a list are. Any other
     * {@code value} is returned as it is, for the regular conversion.
     *
     * <p><b>WHY:</b> that conversion reads the JSON text of the whole value. It puts a BSON date into a {@code LocalDate} part in
     * the JVM's default time zone, so {@code 1970-01-01T00:00Z} becomes {@code 1969-12-31} west of UTC. This still applies to the types not named above, such
     * as {@code Timed<LocalDate>}, and to a value stored as JSON text.</p>
     */
    @SuppressWarnings({ "unchecked", "deprecation" })
    private static Object toDeclaredParts(final Object value, final Type<?> type, final ReadPath path) {
        final Class<?> cls = type.javaType();
        final List<Type<?>> types = type.parameterTypes();

        if (cls.isInstance(value) || types.isEmpty()) {
            return value;
        } else if (value instanceof final Map<?, ?> fields) {
            if (fields.size() == 1 && (cls == Map.Entry.class || cls == AbstractMap.SimpleImmutableEntry.class)) {
                final Map.Entry<?, ?> field = fields.entrySet().iterator().next();
                final Object key = toDeclaredElement(field.getKey(), types.getFirst(), null, ReadPath.forKey(path));
                final Object element = toDeclaredElement(field.getValue(), types.getLast(), null, path);

                return cls == Map.Entry.class ? new AbstractMap.SimpleEntry<>(key, element) : ImmutableEntry.of(key, element);
            } else if (cls == ListMultimap.class || cls == SetMultimap.class) {
                final Multimap<Object, Object, ?> result = cls == ListMultimap.class ? N.newLinkedListMultimap() : N.newLinkedSetMultimap();
                final ReadPath keyPath = ReadPath.forKey(path);
                final ReadPath elementPath = cls == SetMultimap.class ? keyPath : path;
                // The multimap itself cannot tell us about a preceding field with no values.
                final Set<Object> keys = fields.size() > 1 ? new HashSet<>(fields.size()) : null;

                for (final Map.Entry<?, ?> field : fields.entrySet()) {
                    final Object key = toDeclaredElement(field.getKey(), types.getFirst(), null, keyPath);
                    RowContainers.checkHashable(key);
                    if (keys != null && !keys.add(key)) {
                        throw new IllegalArgumentException("Cannot read distinct fields of " + type.name() + " as the same key " + describeStoredKey(key));
                    }

                    // A null field contributes no values. Sending the entire map through the text codec instead
                    // would change the time zone used for BSON dates in its siblings.
                    final Object stored = field.getValue();
                    if (stored == null || stored instanceof BsonNull) {
                        continue;
                    }
                    final Iterable<?> values = stored instanceof final Iterable<?> source ? source
                            : stored instanceof final Object[] array ? Arrays.asList(array)
                                    : stored.getClass().isArray() && !(stored instanceof byte[]) ? N.convert(stored, List.class) : List.of(stored);
                    for (final Object element : values) {
                        final Object member = toDeclaredElement(element, types.getLast(), null, elementPath);
                        if (cls == SetMultimap.class) {
                            RowContainers.checkHashable(member);
                        }
                        result.put(key, member);
                    }
                }

                return result;
            }

            return value;
        }

        final boolean range = cls == Range.class && types.getFirst().javaType() != Object.class;
        final Object[] parts = !(range || cls == Pair.class || cls == Triple.class || Tuple.class.isAssignableFrom(cls)) ? null
                : value instanceof final Collection<?> c ? c.toArray() : value instanceof final Object[] a ? a.clone() : null;

        if (parts == null || parts.length != (range ? 2 : types.size())) {
            return value;
        }

        final Object[] p = new Object[parts.length];

        for (int i = 0; i < parts.length; i++) {
            p[i] = toDeclaredElement(parts[i], types.get(range ? 0 : i), null, path);
        }

        if (range) {
            return Range.closed((Comparable<Object>) p[0], (Comparable<Object>) p[1]);
        } else if (cls == Pair.class) {
            return Pair.of(p[0], p[1]);
        } else if (cls == Triple.class) {
            return Triple.of(p[0], p[1], p[2]);
        }

        return switch (p.length) {
            case 1 -> Tuple.of(p[0]);
            case 2 -> Tuple.of(p[0], p[1]);
            case 3 -> Tuple.of(p[0], p[1], p[2]);
            case 4 -> Tuple.of(p[0], p[1], p[2], p[3]);
            case 5 -> Tuple.of(p[0], p[1], p[2], p[3], p[4]);
            case 6 -> Tuple.of(p[0], p[1], p[2], p[3], p[4], p[5]);
            case 7 -> Tuple.of(p[0], p[1], p[2], p[3], p[4], p[5], p[6]);
            case 8 -> Tuple.of(p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7]);
            case 9 -> Tuple.of(p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7], p[8]);
            default -> value;
        };
    }

    /** Tells whether a container of {@code cls} elements or values can hold a native {@link BsonValue}. */
    private static boolean acceptsNativeValue(final Class<?> cls) {
        return cls.isAssignableFrom(BsonValue.class) || BsonValue.class.isAssignableFrom(cls);
    }

    private static boolean isBroadInterface(final Class<?> cls) {
        return cls == java.io.Serializable.class || cls == Comparable.class;
    }

    // A raw class match suffices for a scalar. An Iterable or wrapper can still hide
    // elements of another type. Object-valued slots retain the entire original value.
    private static boolean isDecodedLeaf(final Object value, final Class<?> cls) {
        return value == null || cls == Object.class || cls.isInstance(value)
                && !(value instanceof Iterable || value instanceof Map || value instanceof Object[]) && !ValueWrappers.isObjectWrapperClass(cls);
    }

    /**
     * Save unordered entries on their first traversal. Replaying an arbitrary Map's iterator after
     * a late conversion can lose keys or report a spurious collision. The driver and linked maps
     * have a stable prefix, so those common cases keep the allocation-free unchanged path.
     */
    private static Map<Object, Object> initialMapBuffer(final Map<?, ?> values) {
        return values.getClass() == Document.class || values.getClass() == LinkedHashMap.class || values.size() < 2 ? null : N.newLinkedHashMap(values.size());
    }

    private static Map<Object, Object> copyMapPrefix(final Map<?, ?> values, final int length) {
        final Map<Object, Object> result = N.newLinkedHashMap(values.size());
        if (length > 0) {
            final Iterator<? extends Map.Entry<?, ?>> unchanged = values.entrySet().iterator();
            for (int i = 0; i < length; i++) {
                final Map.Entry<?, ?> prior = unchanged.next();
                result.put(prior.getKey(), prior.getValue());
            }
        }
        return result;
    }

    /** Finishes a converted sequence using its declared container type, including inherited element bindings. */
    private static Object finishConvertedCollection(final List<Object> elements, final Type<?> type) {
        final Class<?> cls = type.javaType();
        if (type.isObjectArray()) {
            final Class<?> componentType = cls.getComponentType();
            if (isDateSubclass(componentType)) {
                // The Type of an EventDate[] names Date as its element type.
                elements.replaceAll(it -> it == null || componentType.isInstance(it) ? it : convertBsonValue(it, componentType));
            }
            final Object[] array = N.newArray(componentType, elements.size());
            return elements.toArray(array);
        } else if (cls.isAssignableFrom(ArrayList.class)) {
            return elements;
        } else if (cls.isAssignableFrom(LinkedHashSet.class)) {
            return N.newLinkedHashSet(elements);
        }

        // Other declared containers (EnumSet, SortedSet, Queue, ...) are created by the regular conversion.
        return convertContainer(elements, type);
    }

    private static Object convertContainer(final Collection<?> elements, final Type<?> type) {
        final Class<?> cls = type.javaType();
        try {
            return readsOwnTypeArguments(cls) ? N.convert(elements, type) : N.convert(elements, cls);
        } catch (final ClassCastException | NullPointerException e) {
            throw conversionFailure(elements, cls, e); // a SortedSet or PriorityQueue of documents, which are not Comparable, or of null
        }
    }

    /** A SequencedSet needs an explicit factory even when every decoded element already has the declared type. */
    private static Object finishUnchangedCollection(final Object original, final Collection<?> values, final Type<?> type) {
        final Class<?> cls = type.javaType();
        if (cls.isArray() && isDateSubclass(cls.getComponentType()) && !cls.isInstance(original)) {
            // Unchanged as plain dates only.
            return finishConvertedCollection(new ArrayList<>(values), type);
        } else if (cls.isArray() || cls.isInstance(original) || BsonValue.class.isAssignableFrom(cls)) {
            return original;
        } else if (RowContainers.needsCollectionFactory(cls)) {
            return projectedCollection(values, cls, cs.value);
        }

        // Give the setter the declared kind even if every member already has the right type.
        // For Nested<T> extending ArrayList<List<T>>, conversion through T would reinterpret each List.
        return convertContainer(values, type);
    }

    /** A projected array is a single value. Preserve its element order and the field name in any rejection. */
    private static <T> T projectedCollection(final Object value, final Class<T> targetType, final String fieldName) {
        final Collection<?> elements = value instanceof final Collection<?> c ? c : Arrays.asList((Object[]) value);
        final Collection<Object> result = RowContainers.newCollection(targetType, elements.size());
        for (final Object element : elements) {
            addRowValue(result, fieldName, element);
        }
        return RowContainers.finish(result, targetType);
    }

    /** Finishes a decoded map without reinterpreting reordered key and value parameters. */
    private static Object finishUnchangedMap(final Map<?, ?> values, final Type<?> type) {
        final Class<?> cls = type.javaType();
        // BSON documents and arrays have dedicated codecs. A general collection
        // conversion cannot construct RawBsonDocument or encode its individual cells.
        if (cls.isInstance(values) || BsonValue.class.isAssignableFrom(cls)) {
            return values;
        } else if (RowContainers.needsMapFactory(cls)) {
            return fillMapRow(RowContainers.mapFactory(cls).apply(values.size()), values, cls);
        }

        return readsOwnTypeArguments(cls) ? N.convert(values, type) : N.convert(values, cls);
    }

    /**
     * Returns the stored key that was read as {@code key}. Only a collision needs it, so it is found by its position in
     * the two maps instead of recording every converted key. A source with an unstable order only affects the message.
     */
    private static Object storedKeyOf(final Object key, final Map<Object, Object> entries, final Map<?, ?> values) {
        final Iterator<?> storedKeys = values.keySet().iterator();

        for (final Object each : entries.keySet()) {
            if (!storedKeys.hasNext()) {
                break;
            }

            final Object storedKey = storedKeys.next();

            if (Objects.equals(each, key)) {
                return storedKey;
            }
        }

        return key;
    }

    /** {@code key} as a collision message names it: text in double quotes, any other value as its text. */
    private static String describeStoredKey(final Object key) {
        return key instanceof String ? "\"" + key + "\"" : safeDescribe(key);
    }

    /**
     * Returns the element type, or the key and value types, that a collection or map class binds itself. The result is
     * empty for a BSON container, which the driver must encode: converting each entry to a BsonValue separately rejects
     * nulls and cannot create the immutable raw document and array implementations.
     */
    static List<Type<?>> boundTypeArguments(final Class<?> cls) {
        return BsonValue.class.isAssignableFrom(cls) ? List.of() : ContainerTypes.boundArguments(cls);
    }

    /**
     * A single stored value needs explicit element conversion when a collection or array
     * contains a class that binds its own types. A declared Optional or Holder is unwrapped
     * separately before converting its contents. So does a collection class that only {@link RowContainers} can create
     * ({@code SequencedSet}, {@code ArrayBlockingQueue}).
     */
    private static boolean needsTypedWrap(final Type<?> type, final java.lang.reflect.Type owner) {
        return (type.isCollection() || type.isObjectArray())
                && (RowContainers.needsCollectionFactory(type.javaType()) || involvesBoundContainer(type) || owner != null && bindsOwnerContainer(owner));
    }

    /**
     * Single dates and numbers use the same UTC rules as array elements. A single string
     * follows {@link #dateTimeCollectionOfText(String, Type, java.lang.reflect.Type)}.
     */
    private static boolean wrapsDateTimeValue(final Type<?> type) {
        return (type.isCollection() || type.isObjectArray()) && holdsDateTimeElements(type);
    }

    /**
     * Reads single text stored where the collection or object-array type {@code type} of a date-time class is declared (see
     * {@link #holdsDateTimeElements(Type)}), by one rule wherever it is declared (a bean property, an element, a record
     * component, an {@code Optional}-like or {@code Holder}, the type argument of a generic bean, a single value):
     * <ul>
     *   <li>blank text: the regular conversion of the type ({@code null});</li>
     *   <li>text that starts with {@code '['} and parses as a JSON array (the text earlier versions wrote for an array,
     *       {@code ["1971-01-01"]}): that array, its elements converted by the declared type;</li>
     *   <li>any other text: wrapped as the one element and converted by the element type's text conversion
     *       ({@code "1971-01-01T00:00:00Z"} as a {@code List<ZonedDateTime>} is that one instant). Text that conversion
     *       rejects but the regular conversion of the type reads (bare digits such as {@code "7"} of a {@code List<Date>}, a
     *       number of epoch milliseconds there) is read by the regular conversion; text neither reads is rejected with the
     *       exception of the element conversion.</li>
     * </ul>
     * <p><b>WHY:</b> the bean mapping read such text of a property as JSON only, so ISO date-time text ({@code ':'}) failed
     * with a ParsingException, while a record component, an {@code Optional} or a type argument wrapped every text as one
     * element, so the JSON array text failed there: the same stored value read in one position and failed in another.
     * Every value either way read is still read.</p>
     */
    private static Object dateTimeCollectionOfText(final String text, final Type<?> type, final java.lang.reflect.Type reflectType) {
        if (text.isBlank()) {
            // N.convert wraps blank text as the one element of a collection class that binds its element type. It is null for
            // others.
            return bindsDateTimeElements(type) ? null : N.convert(text, type);
        }

        if (text.stripLeading().startsWith("[")) {
            // Parse without a target element type. An eager conversion can use the JVM's default zone for an epoch
            // buried in a nested list or array, or narrow an out-of-range number before we can check it.
            Object parsed = null;
            boolean array = false;

            try {
                parsed = N.valueOf(text, type.isObjectArray() ? Object[].class : List.class);
                array = true;
            } catch (final ParsingException e) {
                // Not JSON array text. Try it as a single value below.
            }

            if (array) {
                final Object typed = parsed == null ? null : toDeclaredType(parsed, type, reflectType);
                return typed == null || type.javaType().isInstance(typed) ? typed : N.convert(typed, type);
            }
        }

        final List<Object> single = new ArrayList<>(1);
        single.add(text);

        try {
            return toDeclaredType(single, type, reflectType);
        } catch (final RuntimeException e) {
            try {
                final Object parsed = N.convert(text, type);

                return parsed == null ? null : toDeclaredType(parsed, type, reflectType);
            } catch (final RuntimeException regular) {
                throw e;
            }
        }
    }

    /**
     * Tells whether the elements of the collection, object-array, {@code Optional}-like or {@code Holder} type {@code type} are
     * of a {@link #isDateTimeClass(Class) date-time class}, at any depth through collections, arrays, {@code Optional}-likes
     * and {@code Holder}s.
     */
    private static boolean holdsDateTimeElements(final Type<?> type) {
        // (finite: each step is the element type or the argument of the type before it)
        final Type<?> elementType = type.isObjectArray() ? type.elementType()
                : type.isCollection() && !type.parameterTypes().isEmpty() ? type.parameterTypes().get(type.parameterTypes().size() - 1)
                        : isValueWrapper(type) && type.parameterTypes().size() == 1 ? type.parameterTypes().get(0) : null;

        return elementType != null && (isDateTimeClass(elementType.javaType()) || holdsDateTimeElements(elementType));
    }

    /**
     * Tells whether {@code type} is a collection class that binds a date-time element type itself
     * ({@code LocalDates extends ArrayList<LocalDate>}, the raw type of a generic {@code Days<T> extends HashSet<LocalDate>}),
     * whose Type reports an {@code Object} element type, so {@link #holdsDateTimeElements(Type)} does not see it: single text
     * stored for it is read by {@link #dateTimeCollectionOfText(String, Type, java.lang.reflect.Type)} as for a
     * {@code List<LocalDate>} (see {@link #convertBsonValue(Object, Class)}, which every position of such a class reaches with
     * single text). Only the class's own element type is looked at, so a class binding itself as its element type
     * ({@code Children extends ArrayList<Children>}) is never walked.
     */
    private static boolean bindsDateTimeElements(final Type<?> type) {
        if (!type.isCollection()
                || !type.parameterTypes().isEmpty() && type.parameterTypes().get(type.parameterTypes().size() - 1).javaType() != Object.class) {
            return false;
        }

        final List<Type<?>> bound = boundTypeArguments(type.javaType());

        return bound.size() == 1 && isDateTimeClass(bound.get(0).javaType());
    }

    /**
     * Tells whether {@code cls} is a date-time class: one of the {@link #isUtcDateTimeClass(Class) UTC date-time classes}, or a
     * class holding an instant without a zone ({@link Date} and its {@code java.sql} subclasses, {@link Instant}).
     */
    private static boolean isDateTimeClass(final Class<?> cls) {
        return isUtcDateTimeClass(cls) || Date.class.isAssignableFrom(cls) || cls == Instant.class;
    }

    /**
     * Returns {@code buffer}, decoded from the base64 text {@code N.stringOf} writes for a buffer (the bytes before its
     * position), ready for reading: position 0 and the decoded bytes up to its limit.
     *
     * <p><b>WHY:</b> the library's text conversion leaves the decoded buffer positioned after its bytes, as a buffer just
     * written, so the buffer read back had nothing remaining ({@code "AQI="} gave position 2, limit 2), where a buffer read
     * from binary data is ready for reading.</p>
     */
    private static ByteBuffer readableBuffer(final ByteBuffer buffer) {
        return buffer == null || buffer.position() == 0 ? buffer : buffer.flip();
    }

    /**
     * Tells whether {@code type} is a collection type of {@link ByteBuffer} elements ({@code List<ByteBuffer>},
     * {@code Set<ByteBuffer>}), also inside value wrappers ({@link #isValueWrapper(Type)}) or of wrapped elements
     * ({@code Optional<List<ByteBuffer>>}, {@code List<Optional<ByteBuffer>>}).
     */
    private static boolean isByteBufferCollectionType(final Type<?> type) {
        final Type<?> collectionType = unwrapValueWrappers(type);

        return collectionType.isCollection() && collectionType.parameterTypes().size() == 1
                && unwrapValueWrappers(collectionType.parameterTypes().get(0)).javaType() == ByteBuffer.class;
    }

    /** Returns the type inside the value wrappers ({@link #isValueWrapper(Type)}) {@code type} is, at any depth, or {@code type} itself. */
    private static Type<?> unwrapValueWrappers(Type<?> type) {
        while (isValueWrapper(type) && type.parameterTypes().size() == 1) {
            type = type.parameterTypes().get(0);
        }

        return type;
    }

    /**
     * Reads {@code text}, the base64 text earlier versions wrote for a buffer (or blank text), for a property of {@code type}, a
     * {@link #isByteBufferCollectionType(Type) collection of buffers}: as its one buffer, ready for reading, inside the collection and
     * the wrappers {@code type} declares; blank text as {@code null} (an empty wrapper inside a wrapper type).
     */
    private static Object buffersOfText(final String text, final Type<?> type) {
        if (isValueWrapper(type)) {
            return wrapOptional(buffersOfText(text, type.parameterTypes().get(0)), type);
        }

        // Read into a List first: a buffer's hash code depends on its position, so none may change inside a Set.
        final List<?> buffers = (List<?>) N.convert(text, LIST_OF_BYTE_BUFFER_TYPE);

        if (buffers == null) {
            return null;
        }

        for (final Object buffer : buffers) {
            if (buffer instanceof final ByteBuffer byteBuffer) {
                readableBuffer(byteBuffer);
            }
        }

        final Type<?> elementType = type.parameterTypes().get(0);

        if (!isValueWrapper(elementType) && type.javaType().isInstance(buffers)) {
            return buffers;
        }

        // (not N.convert: it reads each buffer of the list again, from its text)
        final Collection<Object> c = RowContainers.newCollection(type.javaType(), buffers.size());

        for (final Object buffer : buffers) {
            c.add(wrappedElement(buffer, elementType));
        }

        return RowContainers.finish(c, type.javaType());
    }

    /** Returns {@code value} inside the value wrappers {@code type} declares, at any depth ({@code value} itself if it declares none). */
    private static Object wrappedElement(final Object value, final Type<?> type) {
        return isValueWrapper(type) && type.parameterTypes().size() == 1 ? wrapOptional(wrappedElement(value, type.parameterTypes().get(0)), type) : value;
    }

    /**
     * Returns {@code value}, a {@link ByteBuffer} or a {@code ByteBuffer[]} decoded from text, with every buffer made ready for
     * reading (see {@link #readableBuffer(ByteBuffer)}); any other value as it is.
     */
    private static Object readableBuffers(final Object value) {
        if (value instanceof final ByteBuffer buffer) {
            return readableBuffer(buffer);
        } else if (value instanceof final ByteBuffer[] buffers) {
            for (int i = 0; i < buffers.length; i++) {
                buffers[i] = readableBuffer(buffers[i]);
            }
        }

        return value;
    }

    /**
     * Returns the date-time class (see {@link #isDateTimeClass(Class)}) a number stored for a property of {@code type} is read
     * into as epoch milliseconds: the class of {@code type} itself, or the {@code T} of an {@code Optional<T>}-like or
     * {@link Holder} type (see {@link #isValueWrapper(Type)}), also nested ({@code Holder<Optional<T>>}); {@code null} for any
     * other type.
     */
    private static Class<?> epochNumberClass(final Type<?> type) {
        // At any depth: one level alone would read NaN in an Optional<Optional<Instant>> as the epoch.
        final Class<?> cls = unwrapValueWrappers(type).javaType();

        return isDateTimeClass(cls) ? cls : null;
    }

    /**
     * Tells whether {@code number} can be read as epoch milliseconds (a fraction dropped): a finite value within the range of a
     * {@code long}. A number of a known integral class always is: its {@code longValue()} is read ({@code BigInteger} and
     * {@code BigDecimal} are checked exactly). A number of any other class is checked by its {@code doubleValue()}.
     */
    private static boolean fitsEpochMillis(final Number number) {
        if (number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte
                || number instanceof java.util.concurrent.atomic.AtomicLong || number instanceof java.util.concurrent.atomic.AtomicInteger
                || number instanceof java.util.concurrent.atomic.LongAdder || number instanceof java.util.concurrent.atomic.LongAccumulator
                || number instanceof com.landawn.abacus.util.MutableLong || number instanceof com.landawn.abacus.util.MutableInt
                || number instanceof com.landawn.abacus.util.MutableShort || number instanceof com.landawn.abacus.util.MutableByte) {
            // Not by doubleValue(): Long.MAX_VALUE is 2^63 as a double, which no long holds.
            return true;
        } else if (number instanceof final BigInteger big) {
            return big.bitLength() < Long.SIZE;
        } else if (number instanceof BigDecimal || number instanceof Decimal128) {
            final BigDecimal decimal;

            if (number instanceof final Decimal128 decimal128) {
                if (decimal128.isNaN() || decimal128.isInfinite()) {
                    return false;
                }

                try {
                    decimal = decimal128.bigDecimalValue();
                } catch (final ArithmeticException e) {
                    // negative zero, which BigDecimal cannot hold: the epoch
                    return true;
                }
            } else {
                decimal = (BigDecimal) number;
            }

            return decimal.compareTo(BigDecimal.valueOf(Long.MIN_VALUE)) >= 0 && decimal.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) <= 0;
        }

        final double value = number.doubleValue();

        // Long.MAX_VALUE rounds to 2^63 as a double. The upper bound is exclusive even for a custom
        // Number, whose longValue() may have saturated before the UTC conversion sees it.
        return value >= Long.MIN_VALUE && value < 0x1.0p63;
    }

    /**
     * Tells whether {@code type} is, or holds as an element, value or component type at any depth, a container class whose
     * types the regular conversion does not read from the type's arguments: a collection or map class that binds its element,
     * key or value types itself ({@code LongList extends ArrayList<Long>}, {@code LongMap}, a raw {@code Fixed}) or does not
     * hand its type parameters on ({@code Nested<Long>}). A map class binding {@code String} or {@code Object} keys and
     * {@code Object} values ({@code Document}) binds nothing to convert to.
     */
    private static boolean involvesBoundContainer(final Type<?> type) {
        // (finite: each step is an argument or the component of the type before it)
        if (isValueWrapper(type)) {
            return type.parameterTypes().size() == 1 && involvesBoundContainer(type.parameterTypes().get(0));
        } else if (type.isObjectArray()) {
            return involvesBoundContainer(type.elementType());
        } else if (type.isCollection() || type.isMap()) {
            final Class<?> cls = type.javaType();

            if (!readsOwnTypeArguments(cls)) {
                return true;
            }

            final List<Type<?>> bound = boundTypeArguments(cls);
            final List<Type<?>> arguments = type.parameterTypes();

            if (!bound.isEmpty()) {
                // A class without type parameters binds all of its types; one handing its bounded type parameters on
                // (NumList<T extends Number> extends ArrayList<T>) those a raw or wildcard use leaves open, while its stated
                // type arguments are read by the regular conversion like those of a List.
                final boolean generic = cls.getTypeParameters().length > 0;
                final List<Type<?>> own = generic ? containerTypeArguments(type) : bound;

                if (!generic || own != arguments && !own.equals(arguments)) {
                    return own.size() != 2 || own.get(1).javaType() != Object.class
                            || own.get(0).javaType() != String.class && own.get(0).javaType() != Object.class;
                }
            }

            return !arguments.isEmpty() && involvesBoundContainer(arguments.get(arguments.size() - 1));
        }

        return false;
    }

    /**
     * Tests whether a declaration contains a collection or map with a parameterized owner.
     * For example, {@code Outer<Long>.Rows} can inherit its element type from {@code Outer}.
     * {@link ContainerTypes#ownerType} has already resolved wildcard bounds.
     */
    private static boolean bindsOwnerContainer(final java.lang.reflect.Type type) {
        if (type instanceof final ParameterizedType parameterized) {
            if (parameterized.getOwnerType() instanceof ParameterizedType && parameterized.getRawType() instanceof final Class<?> raw
                    && (Collection.class.isAssignableFrom(raw) || Map.class.isAssignableFrom(raw))) {
                return true;
            }

            for (final java.lang.reflect.Type argument : parameterized.getActualTypeArguments()) {
                if (bindsOwnerContainer(argument)) {
                    return true;
                }
            }
        } else if (type instanceof final GenericArrayType array) {
            return bindsOwnerContainer(array.getGenericComponentType());
        }

        return false;
    }

    /** The original signature retains variables and enclosing arguments erased by the type factory. */
    private static java.lang.reflect.Type propertyDeclaration(final PropInfo propInfo) {
        return propInfo.field != null ? propInfo.field.getGenericType()
                : propInfo.getMethod != null ? propInfo.getMethod.getGenericReturnType()
                        : propInfo.setMethod != null ? propInfo.setMethod.getGenericParameterTypes()[0] : null;
    }

    private static java.lang.reflect.Type ownerDeclaration(final PropertyBinding binding, final PropertyRead rule) {
        return binding != null && binding.declaration() != null ? binding.declaration() : rule == null ? null : rule.ownerBoundType();
    }

    static java.lang.reflect.Type boundReflectArgument(final Class<?> cls, final int index) {
        return BsonValue.class.isAssignableFrom(cls) ? null : ContainerTypes.boundReflectArgument(cls, index);
    }

    /** Resolves inherited arguments except for BSON containers, whose entries the driver encodes. */
    private static List<Type<?>> containerTypeArguments(final Type<?> type) {
        // The type factory also exposes the inherited BsonValue arguments of raw driver targets.
        // Only the whole-value codec can encode Java nulls and construct immutable raw containers.
        return BsonValue.class.isAssignableFrom(type.javaType()) ? List.of() : ContainerTypes.arguments(type);
    }

    /** Whether regular conversion can use the declared parameters in order. */
    private static boolean readsOwnTypeArguments(final Class<?> cls) {
        return ContainerTypes.usesDeclaredArguments(cls) || cls.getTypeParameters().length == 0 || BsonValue.class.isAssignableFrom(cls);
    }

    /**
     * Converts a decoded element, map key or map value to its declared type. Bean construction uses
     * the declared type arguments. Scalar interfaces and abstract classes follow the same conversion
     * rules as a property of that type. The element type must be a reference type.
     *
     * <p>For a container type that names an inner class of a parameterized enclosing type,
     * see {@link #toDeclaredType(Object, Type, java.lang.reflect.Type)} for the use of {@code reflectType}. The argument can
     * be null for other types.</p>
     *
     * <p>When a single value occupies a collection slot, it is wrapped and converted using the
     * collection's element type. For example, a stored {@code 2} in a {@code List<List<Long>>}
     * produces an inner list containing {@code 2L}. A raw type uses its parameter bounds. A document
     * counts as one element in this position. A map slot requires a value that can be read as a map.</p>
     *
     * @throws IllegalArgumentException if a conversion fails or implicit wrapping would revisit the
     *         same collection type, as with a single value for {@code Children extends ArrayList<Children>}
     * @throws RuntimeException if a bean cannot be constructed or its property mapping fails
     */
    static Object toDeclaredElement(final Object element, final Type<?> type, final java.lang.reflect.Type reflectType)
            throws IllegalArgumentException, RuntimeException {
        return toDeclaredElement(element, type, reflectType, null);
    }

    private static Object toDeclaredElement(final Object source, final Type<?> type, final java.lang.reflect.Type reflectType, final ReadPath parent)
            throws IllegalArgumentException, RuntimeException {
        final Class<?> cls = type.javaType();
        // The entries of a BsonDocument read as a Map<String, Integer> are still native here.
        final Object element = decodedNativeValue(source, type);

        if (element == null || cls == Object.class) {
            return element;
        } else if (isIterableType(type)) {
            // read exactly as a List<T> in the same position (see iterableAsList)
            return toDeclaredElement(element, asListType(type), ContainerTypes.iterableAsList(reflectType), parent);
        }

        // The common case: an instance of the declared type that holds no nested values needs nothing.
        if (isDecodedLeaf(element, cls)) {
            return element;
        }

        // Assignability to String does not make a broad interface a request for text.
        // Preserve compatible documents and lists and reject incompatible BSON values.
        if (isBroadInterface(cls)) {
            if (cls.isInstance(element)) {
                return element;
            }
            throw new IllegalArgumentException("Cannot assign " + element.getClass().getName() + " to " + cls.getName());
        }

        if (element instanceof final String text && hasOwnTextCodec(type)) {
            // The class alone would select the default codec, which reads another text format.
            try {
                return type.valueOf(text);
            } catch (final IllegalArgumentException | DateTimeException | ParsingException e) {
                throw conversionFailure(text, cls, e);
            }
        } else if (isTextCodec(type)) {
            // The document holds the value itself, not its text. This Type names List as its class but List<Long> as its
            // argument, so converting by it would take a List<Long> for the element type.
            return toDeclaredElement(element, type.parameterTypes().getFirst(), null, parent);
        }

        if (element instanceof final Map<?, ?> fields && type.isBean()) {
            if (cls.isInstance(element)) {
                return element;
            }
            final Map<String, Object> map = beanFields(fields, cls);
            // Mapped as a bean, the legacy {code, scope} document of a Code or CodeWithScope would lose its scope.
            final CodeWithScope codeWithScope = legacyCodeWithScope(map, cls);

            if (codeWithScope != null) {
                return codeWithScope;
            } else if (cls == Binary.class || cls == Code.class || cls == CodeWithScope.class || cls == Symbol.class
                    || BsonValue.class.isAssignableFrom(cls) && isBsonValueClass(cls)) {
                // These classes look like beans. Mapped as one, a document describing another value ({x: 1}) would become a
                // BsonInt64 of 0. Only a document of the class's own properties ({value: 5}), or an empty one, is read.
                return toBsonValueClassFromDocument(map, cls, type);
            } else if (TimeZone.class.isAssignableFrom(cls)) {
                // The document earlier versions wrote for a TimeZone: the zone its id names (TimeZone is no entity).
                return legacyTimeZone(map, cls);
            } else if (isUserBsonValueSubclass(cls)) {
                // The bean mapping cannot read the legacy {type, data} document of a user subclass: a subtype above 127
                // overflows a byte.
                return convertBsonValue(element, cls, parent);
            }

            // Resolve a builder or report the same construction error as a direct property.
            // Returning the document here put it into an erased List<T> or Optional<T> unnoticed
            // until an unrelated caller retrieved T. Keep the type bindings of builder arguments.
            return toEntity(map, cls, propConversions(type), true, new ReadPath(element, parent));
        }

        // A wrapper can pass the very same object to its component. Record it only when we
        // actually descend into its entries, so Optional<Map<...>> is a single visit.
        final ReadPath path = element instanceof Map && type.isMap()
                || (element instanceof Collection || element instanceof Object[]) && (type.isCollection() || type.isObjectArray())
                        ? new ReadPath(element, parent)
                        : parent;
        final Object converted = toDeclaredType(element, type, reflectType, path);

        // An interface or abstract declaration still constrains the stored value. Keeping an
        // Integer in a List<CharSequence>, for example, defers the failure to the caller's cast.
        if (converted != element || cls.isInstance(element)) {
            return converted;
        } else if ((type.isCollection() || type.isObjectArray()) && !(element instanceof Collection || element instanceof Object[])) {
            if (element instanceof final String text) {
                if (isByteBufferCollectionType(type)) {
                    // Match mutable beans: base64 text stored for a collection of ByteBuffers becomes readable buffers,
                    // and blank text becomes null (or an empty wrapper).
                    return buffersOfText(text, type);
                } else if (holdsDateTimeElements(type) && !involvesBoundContainer(type)) {
                    // single text where a collection or array of a date-time class is declared: by one rule wherever it is declared
                    return dateTimeCollectionOfText(text, type, reflectType);
                } else if (text.isBlank() && !acceptsStringElement(type, reflectType)) {
                    // Match mutable bean mapping: blank text for a collection/array whose elements do not accept String
                    // (e.g. record R(List<Integer>)) reads as null rather than [null] or a parse error.
                    return null;
                }
            }

            // A single value (a document too) where a collection or array is declared is wrapped, then converted as that type.
            // Wrapping by the class alone would leave a Document in a List<Long>.
            checkSingleValue(element, type, reflectType);

            final boolean declared = reflectType != null || !type.equals(ContainerTypes.typeOf(cls));
            final Object wrapped;
            if (declared
                    && (element instanceof String || element instanceof Map && type.isObjectArray() || type.isCollection() && !element.getClass().isArray())) {
                // The raw class may parse text as Number before the declared element type sees it.
                // That loses the scale of "1.00" and accepts "1.1" as an Integer by truncation.
                // A raw Multiset[] would leave Strings in the Multiset<Long> it makes of a document.
                // A raw SortedSet cannot hold a document, Binary or native BsonDecimal128, none of which is Comparable, even for a
                // SortedSet<String>. (A primitive array supplies all its elements.)
                final List<Object> single = new ArrayList<>(1);
                single.add(element);
                wrapped = single;
            } else {
                try {
                    wrapped = convertBsonValue(element, cls, parent);
                } catch (final ClassCastException e) {
                    throw conversionFailure(element, cls, e); // a Binary for a raw SortedSet
                }
            }

            // convertBsonValue converts by the class alone, which is enough for a type without arguments (a LongList, a raw
            // Fixed). Converting again would revisit every level below at each level of a long chain of such classes.
            if (declared && (wrapped instanceof Collection || wrapped instanceof Object[])) {
                final Object typed = toDeclaredType(wrapped, type, reflectType, path);

                return cls.isInstance(typed) ? typed : N.convert(typed, cls);
            }

            return wrapped;
        } else if (isDateSubclass(cls)) {
            // Only a codec of its own (@Type) reports a Date subclass here. A number is no epoch millisecond count for it.
            return convertPlain(element, type);
        } else if (!type.parameterTypes().isEmpty() && !(cls.isArray() || type.isBean() || type.isCollection() || type.isMap() || isValueWrapper(type))) {
            // By the class alone, the parts of a Pair<String, Long> or Range<Integer> would stay as decoded (an Integer, a text).
            return convertPlain(element, type);
        }

        return convertBsonValue(element, cls, parent);
    }

    /**
     * Tells whether {@code type} is a codec selected by name, such as {@code Base64Encoded} or {@code JSON<List<Long>>}. An
     * enum is excluded: the driver writes its name, which the codec of an enum declared as its ordinal cannot read.
     */
    private static boolean hasOwnTextCodec(final Type<?> type) {
        return isTextCodec(type) || type.parameterTypes().isEmpty() && !(type.isObjectArray() || type.isCollection() || type.isMap() || type.isBean())
                && !type.javaType().isEnum() && !N.typeOf(type.javaType()).equals(type);
    }

    /** {@code JSON<List<Long>>} and {@code XML<List<Long>>} report {@code List} as their class but {@code List<Long>} as their argument. */
    private static boolean isTextCodec(final Type<?> type) {
        return type instanceof JSONType || type instanceof XMLType;
    }

    private static boolean isConcreteOrHasBuilder(final Class<?> cls) {
        return !Modifier.isAbstract(cls.getModifiers()) || Beans.getBuilderInfo(cls) != null;
    }

    /** A byte array represents a single binary value even inside a nested collection or optional. */
    private static boolean holdsBinaryElements(final Type<?> type, final java.lang.reflect.Type declaration) {
        return (type.isCollection() || type.isObjectArray()) && elementKind(type, declaration) == ElementKind.BINARY;
    }

    /** A single value needs a finite chain of containers, whether it came from BSON or a stored JSON token. */
    private static void checkSingleValue(final Object value, final Type<?> type, final java.lang.reflect.Type declaration) {
        if (elementKind(type, declaration) == ElementKind.RECURSIVE) {
            final String description = value instanceof final StoredJson token ? "stored value " + token.source()
                    : ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value);
            throw new IllegalArgumentException("Cannot convert " + description + " to " + type.name()
                    + ": a single value cannot be wrapped into a collection type whose element type is a collection type without end");
        }
    }

    /** Tests whether the element type of a collection or object-array declaration can hold a {@link String} directly. */
    private static boolean acceptsStringElement(final Type<?> type, final java.lang.reflect.Type reflectType) {
        final Type<?> container = isIterableType(type) ? asListType(type) : type;
        if (container.isObjectArray()) {
            return container.elementType().javaType().isAssignableFrom(String.class);
        }
        if (container.isCollection()) {
            final ContainerTypes.OwnerArguments owner = BsonValue.class.isAssignableFrom(container.javaType()) ? null
                    : ContainerTypes.ownerArguments(container, reflectType);
            final List<Type<?>> args = owner != null ? owner.arguments() : containerTypeArguments(container);
            return args.size() != 1 || args.getFirst().javaType().isAssignableFrom(String.class);
        }
        return false;
    }

    /**
     * Tells whether {@code type} is an {@code Iterable<T>} or a raw {@code Iterable} (its Type is no collection type): a value
     * stored for it is read exactly as for a {@code List<T>} (a raw {@code List}) in the same position, see
     * {@link ContainerTypes#iterableAsList(Type)}.
     */
    private static boolean isIterableType(final Type<?> type) {
        return type.javaType() == Iterable.class;
    }

    private static Type<?> asListType(final Type<?> iterable) {
        final Type<?> list = ContainerTypes.iterableAsList(iterable);
        if (isIterableType(list)) {
            // The type factory could not express the normalized declaration. Calling the same
            // conversion on the original Iterable again would recurse indefinitely.
            throw new IllegalArgumentException("Cannot resolve the element type of " + iterable.name());
        }
        return list;
    }

    /**
     * Follows the element type through collections, object arrays and value wrappers to distinguish binary values
     * from arrays of individual elements. A single value cannot populate an endless chain of containers.
     * Such a chain occurs when a type comes round again
     * ({@code Children extends ArrayList<Children>}, {@code Rec extends ArrayList<Optional<Rec>>}), and when the types grow
     * without end ({@code G<T> extends ArrayList<G<List<T>>>}: {@code G<Object>}, {@code G<List<Object>>}, ...), which is
     * taken to be so once a type of the chain nested deeper than every type before it {@value #MAX_WRAP_TYPE_GROWTH} times
     * on a previously seen collection class (or once a Type can no longer express the next one). Counting
     * growth only on a repeated class allows a finite series of distinct container subclasses to introduce
     * new type arguments. Every type of a completed chain has the same innermost element kind.
     *
     * <p><b>Known limit:</b> a growing chain that starts at a type already nesting close to the 64 levels of a Type can be taken
     * for a finite one: its next type is then no Type before the growth is counted, and such a position is read as unresolved
     * (see {@link ContainerTypes#arguments(Type)}). A single value stored for it is wrapped the few levels up to there and kept, not
     * rejected; nothing overflows.</p>
     *
     * <p><b>WHY not a number of steps:</b> a chain of 65 collection classes ending in {@code Long}
     * ({@code C1 extends ArrayList<C2>}, ...) was rejected as endless at a cutoff of 64 steps.</p>
     */
    private static ElementKind elementKind(final Type<?> type, final java.lang.reflect.Type declaration) {
        // Group<Long>.Items and Group<byte[]>.Items share the same Type. The declaration
        // also distinguishes a finite Group<Group<Long>.Items>.Items from a recursive type.
        final ElementKind known = elementKindPool.get(declaration == null ? type : declaration);

        if (known != null) {
            return known;
        }

        final Map<Object, Type<?>> chain = new LinkedHashMap<>();
        Set<Class<?>> classes = null;
        int deepest = 0;
        int growth = 0;
        Type<?> current = type;
        java.lang.reflect.Type declared = declaration;
        ElementKind kind;

        while (true) {
            final Object key = declared == null ? current : declared;
            final ElementKind rest = elementKindPool.get(key);

            if (rest != null) {
                kind = rest;
                break;
            }

            final int depth = typeNestingDepth(declared == null ? current.name() : declared.getTypeName());
            if (chain.isEmpty()) {
                deepest = depth;
            } else if (depth > deepest) {
                if (classes == null) {
                    classes = new HashSet<>();
                    for (final Type<?> seen : chain.values()) {
                        classes.add(seen.javaType());
                    }
                }
                if (classes.contains(current.javaType())) {
                    growth++;
                }
                deepest = depth;
            }
            if (classes != null) {
                classes.add(current.javaType());
            }

            if (chain.put(key, current) != null || growth >= MAX_WRAP_TYPE_GROWTH) {
                kind = ElementKind.RECURSIVE;
                break;
            }

            Type<?> elementType;

            try {
                if (current.isObjectArray()) {
                    elementType = current.elementType();
                    declared = declared instanceof final GenericArrayType array ? array.getGenericComponentType() : null;
                } else if (isIterableType(current)) {
                    // An inherited argument can introduce an Iterable hidden from the outer type.
                    // Its element participates in recursion, binary and numeric decisions just like a List's.
                    elementType = current.parameterTypes().size() == 1 ? current.parameterTypes().getFirst() : null;
                    declared = wrappedDeclaration(declared);
                } else if (current.isCollection()) {
                    final ContainerTypes.OwnerArguments owner = BsonValue.class.isAssignableFrom(current.javaType()) ? null
                            : ContainerTypes.ownerArguments(current, declared);
                    final List<Type<?>> elementTypes = owner == null ? containerTypeArguments(current) : owner.arguments();
                    elementType = elementTypes.size() == 1 ? elementTypes.get(0) : null;
                    declared = owner == null ? null : owner.declarations().getFirst();
                } else {
                    final Class<?> element = current.javaType();
                    kind = element == byte[].class || element == ByteBuffer.class || element == BsonBinary.class || Binary.class.isAssignableFrom(element)
                            ? ElementKind.BINARY
                            : ElementKind.OTHER;
                    break;
                }
            } catch (final RuntimeException e) {
                // the next type cannot be expressed (TypeFactory: "nesting deeper than 64 levels"): the types grew that far
                kind = ElementKind.RECURSIVE;
                break;
            }

            // Look through value wrappers: a single value is also wrapped into the collection that an Optional or Holder
            // element holds, so Rec extends ArrayList<Optional<Rec>> is endless too.
            while (elementType != null && isValueWrapper(elementType) && elementType.parameterTypes().size() == 1) {
                elementType = elementType.parameterTypes().getFirst();
                declared = wrappedDeclaration(declared);
            }

            if (elementType == null || elementType.javaType() == Object.class) {
                kind = ElementKind.OTHER;
                break;
            }

            current = elementType;
        }

        for (final Object each : chain.keySet()) {
            elementKindPool.put(each, kind);
        }

        return kind;
    }

    /** Returns how deep the type arguments of the type named {@code typeName} nest ({@code 2} for {@code List<List<Long>>}). */
    private static int typeNestingDepth(final String typeName) {
        int depth = 0;
        int max = 0;

        for (int i = 0, len = typeName.length(); i < len; i++) {
            final char ch = typeName.charAt(i);

            if (ch == '<') {
                max = Math.max(max, ++depth);
            } else if (ch == '>') {
                depth--;
            }
        }

        return max;
    }

    /**
     * Reads the embedded document {@code map} (not the legacy {@code {code, scope}} document, see
     * {@link #legacyCodeWithScope(Map, Class)}) as the driver class {@code cls}, {@link Binary}, {@link Code},
     * {@link CodeWithScope}, {@link Symbol} or a bean-like {@link BsonValue} class ({@code BsonInt64}, {@code BsonString}, ...),
     * held by a property, element, map value or record component of that class.
     *
     * <p>A non-empty document holding none of the class's own property keys ({@code type}/{@code data} of a {@code Binary},
     * {@code code} of a {@code Code}, {@code code}/{@code scope} of a {@code CodeWithScope}, {@code symbol} of a {@code Symbol},
     * {@code value} of a {@code BsonInt64} or {@code BsonString})
     * is rejected. Any other is read as a bean of the class, as the embedded document of a bean property is read: the empty
     * document as the value of {@code null} state ({@code Code(null)}, {@code Symbol(null)}, as {@code toDocument} writes one),
     * other keys ignored, a {@code null} value as {@code null}. A {@code Binary}'s decoded {@code {type, data}} document is read
     * by {@link #legacyBinary(Map, Class)} (its data a {@code Binary}, its subtype signed or unsigned).</p>
     *
     * <p><b>WHY:</b> mapped as a bean, a document describing another value ({@code {x: 1}}, or the {@code {symbol}} of a {@code Symbol}
     * as a {@code Code}) silently became {@code Code{code=null}}; and the decoded legacy {@code {type, data}} document of a
     * {@code Binary} failed on a subtype above 127 with an {@code ArithmeticException}.</p>
     *
     * @throws IllegalArgumentException if the document holds none of the class's own property keys, a {@code Binary} document's
     *         {@code type} is no subtype ({@code -128..255}) or its {@code data} is a number, or a {@code Binary} document lacks
     *         its data
     * @throws RuntimeException if bean mapping fails otherwise, as it fails for the embedded document of a bean property (a
     *         {@code Binary} document whose {@code data} is a {@code String} or an embedded document fails this way, with a
     *         {@code NumberFormatException})
     */
    private static Object toBsonValueClassFromDocument(final Map<?, ?> map, final Class<?> cls, final Type<?> type)
            throws IllegalArgumentException, RuntimeException {
        final Binary binary = legacyBinary(map, cls);

        if (binary != null) {
            return binary;
        }

        final ParserUtil.BeanInfo beanInfo = ParserUtil.getBeanInfo(cls);
        boolean ownKey = map.isEmpty();

        for (final Object key : map.keySet()) {
            if (key instanceof final String name && beanInfo.getPropInfo(name) != null) {
                ownKey = true;
                break;
            }
        }

        if (!ownKey) {
            throw new IllegalArgumentException("Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(cls) + ": it holds none of the "
                    + cls.getSimpleName() + " properties " + beanInfo.propNameList + ": " + safeDescribe(map));
        }

        Object data = null;
        if (cls == Binary.class) {
            // Match bean-property name resolution (e.g. "DATA" as well as "data") so case-folded aliases cannot bypass the binary-data check.
            final PropInfo dataProp = beanInfo.getPropInfo("data");
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() instanceof final String name && DottedPaths.property(beanInfo, name) == dataProp) {
                    data = entry.getValue();
                }
            }
        }
        final Object value;

        try {
            value = toEntity(map, cls, propConversions(type), true);
        } catch (final NullPointerException e) {
            // a Binary document without its data ({type: 0}, {}): the Binary constructor rejected the null data
            throw new IllegalArgumentException("Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(cls) + ": " + safeDescribe(map), e);
        }

        if (data != null && !(data instanceof Binary || data instanceof byte[] || data instanceof ByteBuffer || data instanceof Collection
                || data instanceof Object[])) {
            // not binary data (a String, a number, a document), which bean mapping may have read as some bytes: rejected
            throw new IllegalArgumentException(
                    "Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(cls) + ": its data is no binary data: " + safeDescribe(map));
        }

        return value;
    }

    /**
     * Returns the {@link CodeWithScope} that the embedded document {@code map} describes when it is the {@code {code: <String>,
     * scope: <document>}} document earlier versions wrote for a {@code CodeWithScope} (as the document of its bean properties)
     * and {@code targetType} is {@link Code} or {@code CodeWithScope}; otherwise {@code null}.
     *
     * <p><b>WHY:</b> read as an embedded document of a {@code Code} it was rejected ("scope" is no property of {@code Code}) or,
     * mapped as a bean, lost its scope; it is the {@code CodeWithScope} it was written from, as {@link GeneralCodec} reads it.</p>
     */
    private static CodeWithScope legacyCodeWithScope(final Map<?, ?> map, final Class<?> targetType) {
        if (map.size() == 2 && Code.class.isAssignableFrom(targetType) && targetType.isAssignableFrom(CodeWithScope.class)
                && map.get("code") instanceof final String code && map.get("scope") instanceof final Map<?, ?> scope) {
            return new CodeWithScope(code, documentRow(scope));
        }

        return null;
    }

    /**
     * Returns the {@link Binary} that the embedded document {@code map} describes when it is the {@code {type, data}} document
     * earlier versions wrote for a {@code Binary} (or a user subclass of it, {@code targetType}), as a {@link Document} holds it
     * once decoded: its {@code data} a {@code Binary} (or a {@code byte[]}), its {@code type} an integral number of the subtype
     * byte, signed or unsigned ({@code -128} and {@code 128} are both {@code 0x80}, as {@link GeneralCodec} reads it), or a
     * missing or {@code null} {@code type} (the generic subtype); any other key is ignored, as bean mapping ignores it. Otherwise
     * {@code null}.
     *
     * @throws IllegalArgumentException if {@code type} is outside {@code -128..255}
     */
    private static Binary legacyBinary(final Map<?, ?> map, final Class<?> targetType) throws IllegalArgumentException {
        if (!Binary.class.isAssignableFrom(targetType)) {
            return null;
        }

        final Object data = map.get("data");
        final Object type = map.get("type");

        if (!(data instanceof Binary || data instanceof byte[])) {
            return null;
        }

        final byte[] bytes = data instanceof final Binary binary ? binary.getData() : (byte[]) data;

        if (type == null) {
            return new Binary(bytes);
        } else if (!(type instanceof Integer || type instanceof Long || type instanceof Short || type instanceof Byte)) {
            return null;
        }

        final long subType = ((Number) type).longValue();

        if (subType < Byte.MIN_VALUE || subType > 0xFF) {
            throw new IllegalArgumentException("Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(targetType) + ": its type " + subType
                    + " is no binary subtype (-128..255): " + safeDescribe(map));
        }

        return new Binary((byte) subType, bytes);
    }

    /**
     * Wraps {@code value}, already converted to the type argument of the {@link #isValueWrapper(Type) value wrapper}
     * {@code type} (an {@code Optional}-like or a {@link Holder}), into that type: a {@link java.util.Optional} or
     * {@link Optional} of {@code null} is empty, a {@link com.landawn.abacus.util.u.Nullable} or a {@code Holder} holds it.
     */
    private static Object wrapOptional(final Object value, final Type<?> type) {
        final Class<?> cls = type.javaType();

        return ValueWrappers.isObjectWrapperClass(cls) ? ValueWrappers.wrapElement(cls, value) : N.convert(value, type);
    }

    /**
     * Tells whether {@code type} is a wrapper of one value of a stated type {@code T}, whose content is converted to {@code T}
     * wherever it is declared: an {@code Optional<T>}, {@code Nullable<T>} or {@code u.Optional<T>}, or a {@link Holder}{@code <T>}
     * (which the bean mapping, like an {@code Optional}, fills with its value converted by {@code T}).
     */
    private static boolean isValueWrapper(final Type<?> type) {
        return type.isOptionalOrNullable() || type.javaType() == Holder.class;
    }

    /** Resolved property type, preserving enclosing arguments and date subclasses lost in the type factory's representation. */
    private record PropertyBinding(Type<?> type, java.lang.reflect.Type declaration, Class<?> dateSubclass) {
    }

    /**
     * The conversions a bean type needs beyond the regular decoded-value pass of {@link #mapDecodedProperties}.
     *
     * <p><b>WHY names, not {@link PropInfo} instances:</b> these conversions are cached for the life of the type, while
     * abacus-common (since 8.3.5) evicts {@code BeanInfo}s from a bounded pool and builds a type's {@code BeanInfo}, with new
     * {@code PropInfo} instances, again on its next lookup. Keyed by instance, the map then answered nothing for the
     * properties of the new {@code BeanInfo}: the elements of a {@code Box<Long>}'s {@code List<T>} silently stayed the
     * decoded Integers (a ClassCastException where one was read), and a record's own id field lost to {@code _id}.</p>
     *
     * @param bindings the properties of a generic bean type whose values Beans.mapToBean would not convert to their
     *        declared type, because that type comes from a type argument. Each is mapped from the name of the raw class's
     *        PropInfo (the one bean mapping resolves for a key of the bean itself) to its type with the type arguments substituted. Cases include
     *        <ul>
     *        <li>a parameterized type such as {@code Box<Long>}: bean mapping only accepts the raw class, which types
     *        {@code T value} or {@code List<T> items} as {@code Object} or {@code List<Object>}; the resolved types come from the
     *        BeanInfo of the parameterized type itself.</li>
     *        <li>a type variable bound by a superclass ({@code class LongBox extends Box<Long>}): the property is typed
     *        {@code Long}, but its erased field or setter accepts any value, and bean mapping converts a value only when
     *        assigning it fails.</li>
     *        <li>an inner container whose enclosing type supplies a binding, such as the value of a
     *        {@code Box<Outer<Long>.Rows>}. Its reflection declaration preserves the enclosing {@code Long} argument.</li>
     *        </ul>
     *        Properties that resolve to {@code Object} (a wildcard or an {@code Object} argument) are left out: nothing can be
     *        converted.
     * @param convertEveryValue whether every value must be converted to its declared type: bean mapping passes the values of
     *        an immutable bean (a record) to its constructor without any conversion
     * @param idPropName an immutable bean's identifier or a mutable bean's generic identifier that
     *        resolves to String or ObjectId only through the declared type arguments, otherwise null
     * @param parameterizedType the parameterized type of the bean ({@code Node<Long>}) these conversions are for, or
     *        {@code null} for those of a plain class: a dotted key of a document read as that type is resolved against its
     *        {@code BeanInfo}, looked up at each such key (see {@link #mapDecodedProperties}), since the raw class's
     *        knows none of the type arguments ({@code "next.value"} of a {@code Node<Long>} is a {@code Long} only there)
     */
    private record PropConversions(Map<String, PropertyBinding> bindings, boolean convertEveryValue, String idPropName,
            java.lang.reflect.Type parameterizedType) {
    }

    /**
     * Returns the extra conversions the decoded values of {@code beanType} need (see {@link PropConversions}).
     *
     * @param beanType the declared type of a bean (for any other type the result is {@code null})
     * @return the conversions, or {@code null} when none is needed, as for a plain mutable bean without inherited bindings
     */
    private static PropConversions propConversions(final Type<?> beanType) {
        // This runs for every bean read (each row and each bean element), so the plain-class case is a ClassValue lookup.
        // A custom Type may supply the arguments of Box<List<Long>, ?> separately from its raw reflection type.
        // Such conversions depend on the Type and cannot be shared by every use of the raw class.
        final PropConversions conversions = beanType.reflectType() instanceof ParameterizedType || !beanType.parameterTypes().isEmpty()
                ? (beanType.isBean() ? propConversionsPool.resolve(beanType, k -> resolvePropConversions(k.javaType(), ContainerTypes.boundedBeanType(k)))
                        : NO_PROP_CONVERSIONS)
                : beanReadMetaPool.get(beanType.javaType()).propConversions();

        return conversions == NO_PROP_CONVERSIONS ? null : conversions;
    }

    /** Resolve open bounds before building metadata. A raw E extends Enum<E> is not itself a concrete enum. */
    private static ParserUtil.BeanInfo readBeanInfo(final Class<?> cls) {
        final Type<?> type = N.typeOf(cls);
        return type.isBean() && type.javaType() == cls ? ContainerTypes.beanInfo(type) : ParserUtil.getBeanInfo(cls);
    }

    /** Uses the same declaration for reading stored JSON tokens and converting the resulting property values. */
    private static ParserUtil.BeanInfo storedBeanInfo(final Type<?> type) {
        // Resolving bounds only while reading left numeric tokens as text and recursive bean elements as BSON objects
        // when the conversion pass treated the same raw property as untyped.
        final PropConversions conversions = propConversions(type);
        return conversions != null && conversions.parameterizedType() != null ? ParserUtil.getBeanInfo(conversions.parameterizedType())
                : ContainerTypes.beanInfo(type);
    }

    /**
     * Computes {@link #propConversions(Type)} for a bean class and its (possibly parameterized) declared type.
     */
    private static PropConversions resolvePropConversions(final Class<?> beanClass, final java.lang.reflect.Type beanType) {
        final ParserUtil.BeanInfo rawBeanInfo = readBeanInfo(beanClass);
        final java.lang.reflect.Type parameterizedType = beanType instanceof ParameterizedType ? beanType : null;
        final ParserUtil.BeanInfo resolvedBeanInfo = parameterizedType != null ? ParserUtil.getBeanInfo(beanType) : rawBeanInfo;
        // Keyed by the property's name in the raw BeanInfo, never by its PropInfo instance (see PropConversions). The name is
        // looked up only for a key that names a property of the bean itself: a dotted key resolves to a property of a nested
        // bean, which may share a name with one of these (see mapDecodedProperties).
        final Map<String, PropertyBinding> resolved = new HashMap<>();

        for (final PropInfo rawPropInfo : rawBeanInfo.propInfoList) {
            final PropInfo resolvedPropInfo = ContainerTypes.boundedProperty(resolvedBeanInfo,
                    resolvedBeanInfo == rawBeanInfo ? rawPropInfo : resolvedBeanInfo.getPropInfo(rawPropInfo.name));

            if (resolvedPropInfo == null || resolvedPropInfo.isSkippedOnWrite() || resolvedPropInfo.jsonXmlType.javaType() == Object.class) {
                continue;
            }
            final Type<?> type = resolvedPropInfo.jsonXmlType;
            final java.lang.reflect.Type declared = beanType == rawPropInfo.declaringClass ? null : propertyDeclaration(rawPropInfo);
            final java.lang.reflect.Type resolvedType = ContainerTypes.boundPropertyType(declared, beanType, rawPropInfo.declaringClass);
            final java.lang.reflect.Type owner = ContainerTypes.ownerType(resolvedType, type.javaType());
            // For T in Base<T>, the codec reports Date even when a subclass binds T to EventDate.
            // A codec explicitly selected by @Type must retain its own interpretation of the value.
            final Class<?> bound = declared instanceof TypeVariable && type.javaType() == Date.class ? rawClassOf(resolvedType) : null;
            final Class<?> dateSubclass = bound != null && isDateSubclass(bound) && N.typeOf(bound).equals(type) ? bound : null;
            if (dateSubclass != null || owner != null || !type.equals(rawPropInfo.jsonXmlType) || isNarrowedTypeVariable(rawPropInfo)) {
                resolved.put(rawPropInfo.name, new PropertyBinding(type, ContainerTypes.iterableAsList(owner), dateSubclass));
            }
        }

        if (!rawBeanInfo.isImmutable && resolved.isEmpty()) {
            return NO_PROP_CONVERSIONS;
        }

        // An immutable bean has no id setter. A mutable generic bean can have an erased
        // Object setter that raw-class discovery cannot recognize as String or ObjectId.
        // Resolve the binding for this declaration without changing the raw class cache.
        String idName = null;
        if (rawBeanInfo.isImmutable || parameterizedType != null) {
            for (final String candidate : resolvedBeanInfo.idPropNameList) {
                idName = writableIdentifier(resolvedBeanInfo.getPropInfo(candidate));
                if (idName != null) {
                    break;
                }
            }
            if (idName == null) {
                idName = writableIdentifier(resolvedBeanInfo.getPropInfo(ID));
            }
            if (!rawBeanInfo.isImmutable && idName != null && !resolved.containsKey(idName)) {
                idName = null;
            }
        }

        return new PropConversions(Map.copyOf(resolved), rawBeanInfo.isImmutable, idName, parameterizedType);
    }

    private static String writableIdentifier(final PropInfo property) {
        return property != null && !property.isSkippedOnWrite() && (String.class.equals(property.clazz) || ObjectId.class.equals(property.clazz))
                ? property.name
                : null;
    }

    /**
     * Tells whether the property is declared as a bare type variable whose resolved type (bound by a superclass) is narrower than
     * the erased type of its field or setter.
     */
    private static boolean isNarrowedTypeVariable(final PropInfo propInfo) {
        final java.lang.reflect.Type declaredType;
        final Class<?> erasedType;

        if (propInfo.field != null) {
            declaredType = propInfo.field.getGenericType();
            erasedType = propInfo.field.getType();
        } else if (propInfo.setMethod != null) {
            declaredType = propInfo.setMethod.getGenericParameterTypes()[0];
            erasedType = propInfo.setMethod.getParameterTypes()[0];
        } else {
            declaredType = propInfo.getMethod.getGenericReturnType();
            erasedType = propInfo.getMethod.getReturnType();
        }

        return declaredType instanceof TypeVariable && erasedType != propInfo.clazz;
    }

    /**
     * Converts a decoded BSON value to {@code targetType}. The rules below replace the library's default conversion
     * ({@code N.convert}), which handles every other combination.
     *
     * <ul>
     *   <li><b>Binary data.</b> {@code byte[]} and {@link ByteBuffer} are read from binary data ({@link Binary}, {@code byte[]}
     *       or a buffer), a {@code ByteBuffer} also from the Base64 text earlier versions wrote for one. Any other value
     *       requested as a {@code ByteBuffer} is rejected. A new buffer is ready for reading, and an input buffer is never
     *       advanced. A {@code ByteBuffer[]} also accepts a JSON array of Base64 strings. A JSON parsing failure
     *       raises {@link IllegalArgumentException} with the {@link ParsingException} as its cause.</li>
     *   <li><b>Date-time classes</b> follow the three rules of the <a href="#date-time">class description</a>. A {@link Date}
     *       requested as {@link LocalDate}, {@link LocalDateTime}, {@link LocalTime}, {@link ZonedDateTime},
     *       {@link OffsetDateTime}, {@link OffsetTime}, {@link Calendar}, {@link GregorianCalendar} or
     *       {@link XMLGregorianCalendar} is read in UTC, whatever the JVM's default time zone. A number requested as one of
     *       them other than {@code OffsetTime} is the instant of its epoch milliseconds (a fraction dropped), also in UTC. A
     *       number a {@code long} cannot hold ({@code 1e300}, {@code NaN}, an infinity) is rejected, for {@code Date} and
     *       {@link Instant} too. Text uses {@code N.convert}: ISO text keeps the zone or offset it states, while the digits of
     *       epoch milliseconds, and for a {@code Calendar} or {@code XMLGregorianCalendar} date-time text without a zone, use
     *       the JVM's default time zone. A value that is no {@code java.time} value ({@code "abc"} as a {@code LocalDate}) is
     *       rejected with the {@link DateTimeException} as the cause.</li>
     *   <li><b>Arrays and collections of a date-time class</b> ({@code LocalDate[]}, {@code LocalDates extends
     *       ArrayList<LocalDate>}): a date or number is the one element, read by the rule above. JSON array text is that array,
     *       and other text is the one element.</li>
     *   <li><b>Classes stored as text</b> ({@link OffsetTime}, {@link Period}, {@link Year}, {@link YearMonth}, {@link MonthDay},
     *       {@link ZoneId}, {@link ZoneOffset}, {@link Locale}, {@link Charset}, {@link BitSet}) are parsed from the text
     *       {@code GeneralCodec} writes ({@code "09:00+09:00"}, {@code "2020"}, {@code "en_US"}, {@code "{2}"}). An integral
     *       number in range ({@code Integer}, {@code Long}, {@code Short}, {@code Byte}, {@code BigInteger},
     *       {@code AtomicInteger}, {@code AtomicLong}) is also read as a {@code Year}, or as the total seconds of a
     *       {@code ZoneOffset}. Any other value is rejected, except a date requested as an {@code OffsetTime}.</li>
     *   <li><b>{@link TimeZone}</b> is read from its id ({@code "Europe/Paris"}, {@code "GMT+05:30"}) or from the document earlier
     *       versions wrote ({@code {rawOffset, _id}} or {@code {rawOffset, ID}}), including a native {@link BsonDocument}.
     *       Unknown zone names are rejected. Only the id is stored, so a subclass that {@code TimeZone.getTimeZone} does not return, such as
     *       {@code SimpleTimeZone}, is rejected as a target.</li>
     *   <li><b>{@link Number}</b> itself accepts a number or its text. Text gives the type its digits require, since this class
     *       stores a {@code Number}-typed value without a driver codec (such as a {@code BigInteger}) as text. A decimal without
     *       a type suffix becomes a {@code BigDecimal} when a {@code Double} would change its value. The fraction and non-finite
     *       spellings of {@link NumberText#parseStored(String)} are supported. Anything else is rejected, also as an element of
     *       a {@code Number[]}.</li>
     *   <li><b>{@link Decimal128}</b> accepts a number, its text, or a {@link BsonDecimal128}, {@link BsonInt32}, {@link BsonInt64},
     *       {@link BsonDouble} or {@link BsonString} holding one. Empty text is {@code null}, as for any other number class. A
     *       value that is no decimal number, or one out of range ({@code "1e6145"}), is rejected.</li>
     *   <li><b>Driver values.</b> A {@link BsonRegularExpression} requested as a {@link Pattern} is compiled with its options as
     *       flags, and a {@link BsonTimestamp} requested as a {@link BSONTimestamp} keeps its seconds and increment. Other BSON
     *       values ({@link Code}, {@link Symbol}, a {@link BsonValue}) are not unwrapped, except that a native scalar in a
     *       typed container, or requested as an object array of a Java type, is read as the Java value it represents. A
     *       single BSON value requested as a map or a bean class, or as an array of one, is rejected.</li>
     *   <li><b>{@link BsonValue} classes.</b> A Java value is encoded as a {@link Document} field holding it is written, and the
     *       result is returned when it is of the requested class. A number also converts between the numeric BSON classes by the
     *       rules of the corresponding Java type: a fraction is dropped ({@code 5.5} as {@code BsonInt64} is {@code 5}), and a
     *       value out of range fails with {@link ArithmeticException}. No other kinds convert into each other. A document
     *       requested as {@link RawBsonDocument}, or a list or array requested as {@link RawBsonArray}, holds its encoded
     *       bytes.</li>
     *   <li><b>{@link Binary}, {@link Code} and {@link Symbol}</b> accept what a {@code Document} field stores as that class (a
     *       {@code byte[]}, {@code ByteBuffer} or {@link BsonBinary} as {@code Binary}, a {@link BsonJavaScript} as {@code Code},
     *       a {@link BsonSymbol} as {@code Symbol}). A legacy document, including a native {@link BsonDocument}, may supply
     *       the value's properties. An empty document, or one with a null or foreign field instead, is rejected, as is any other
     *       value. The exceptions are the null binary subtype and the mapped documents below. A {@link CodeWithScope} needs both the script and its scope document.
     *       For binary data, {@code {type: 0, data: <binary>}} accepts a signed or unsigned subtype ({@code -128..255}).
     *       A missing or null subtype denotes generic binary data. When mapping a bean property, container element or
     *       record component, a legacy document can also represent incomplete state such as {@code Code(null)}.
     *       Requesting a plain {@code Code} as {@code CodeWithScope} fails because the driver requires a scope document.
     *       A user subclass
     *       ({@code MyBinary extends Binary}) is built by its public constructor taking that value's state, and is rejected if it
     *       has none.</li>
     *   <li><b>Beans and records</b> are read from an embedded document, or from its JSON text, as {@link #toEntity(Document, Class)}
     *       reads the document of a bean property (typed container elements, UTC dates, binary data, identifier mapping).</li>
     *   <li><b>Object arrays.</b> Each element of a collection or array is converted to the component type by these rules, and a
     *       single embedded document is the one element, read or rejected by the rules of the component type. When that type
     *       accepts text ({@code String[]}, {@code CharSequence[]}), any other single value is the one element, converted to
     *       text, while text in
     *       {@code [...]} is parsed as the JSON earlier versions of {@code GeneralCodec} wrote for an array (leniently:
     *       {@code [a, b]} is read too) and is the one element if that fails. JSON text for a declared numeric or bean component
     *       type keeps its numeric tokens until that type is known. In arrays of {@link BsonDocument}, {@link BsonArray} or
     *       {@link BsonJavaScriptWithScope} the exact text written by the earlier bean codec is recognized. An ordinary BSON
     *       document can still have a field named {@code value}.</li>
     *   <li><b>Collections and maps</b> use the same factories as positional rows. A {@code SequencedSet} keeps the first occurrence
     *       of each value, a {@code SequencedMap} preserves field order, and an {@code ImmutableBiMap} rejects duplicate values.
     *       A compatible container is reused.</li>
     * </ul>
     *
     * <p>Unless stated otherwise, a rejected value fails with an {@link IllegalArgumentException}.</p>
     *
     * @param <T> the target value type
     * @param value the decoded field value, possibly null
     * @param targetType the requested Java type
     * @return the converted value, using the usual default conversion for other values
     * @throws IllegalArgumentException if {@code targetType} is null or the value cannot be converted to the requested type (also an
     *         embedded document requested as a BSON value type such as {@link Binary} or {@link Code} that does not describe it, or a
     *         value whose BSON form is not of a requested {@link BsonValue}, {@code Binary}, {@code Code} or {@link Symbol} class,
     *         such as an {@code Integer} requested as {@code BsonString} or an {@code ObjectId} requested as {@code Binary})
     * @throws CodecConfigurationException if a value requested as a {@link BsonValue}, {@code Binary}, {@code Code} or {@code Symbol}
     *         class has no usable codec
     * @throws RuntimeException if numeric conversion overflows the target range, or a registered converter or type handler, or a
     *         bean constructor or setter, throws while converting the selected value
     */
    protected static <T> T convertBsonValue(final Object value, final Class<T> targetType)
            throws IllegalArgumentException, CodecConfigurationException, RuntimeException {
        return convertBsonValue(value, targetType, null);
    }

    // Wrapping an embedded document as the sole element of an array or collection can re-enter
    // bean conversion. Retain the active path so a cycle through that element is still detected.
    private static <T> T convertBsonValue(final Object value, final Class<T> targetType, final ReadPath path) {
        if (value == null && targetType != null && (Collection.class.isAssignableFrom(targetType) || Map.class.isAssignableFrom(targetType))) {
            // N.convert(null, cls) still expands the complete inherited declaration to find its default.
            return ContainerTypes.typeOf(targetType).defaultValue();
        }
        if (value != null && targetType != null && !targetType.isInstance(value)) {
            if (value instanceof final Iterable<?> source && !(source instanceof Collection)
                    && (targetType.isArray() || Collection.class.isAssignableFrom(targetType))) {
                final ReadPath sourcePath = new ReadPath(source, path);
                final List<Object> values = new ArrayList<>();
                for (final Object item : source) {
                    values.add(item);
                }
                return convertBsonValue(values, targetType, sourcePath);
            }
            if (ValueWrappers.isObjectWrapper(value) && targetType != Object[].class && isStringElementArrayType(targetType)) {
                // The rule below would take the wrapper as the one element. Read its content, which can be a list, as N.convert
                // does for a Long[]. An Object[] holds the wrapper itself.
                final Object content = ValueWrappers.unwrap(value);
                return content == null ? null : convertBsonValue(content, targetType, path);
            }
            if (value instanceof BsonValue && isBsonValueType(value) && Object[].class.isAssignableFrom(targetType)) {
                // The one element of a typed array. Wrapping the native value first would let the element
                // conversion drop the fraction of a BsonDouble that an Integer[] rejects as a Double.
                final Object decoded = decodedNativeValue(value, N.typeOf(targetType));
                // A BsonTimestamp or BsonUndefined has no Java form: the driver decodes it to an equal native value.
                if (!(decoded instanceof BsonValue)) {
                    return convertBsonValue(decoded, targetType, path);
                }
            }
            // Before any other rule, so that an unreadable TimeZone subclass (SimpleTimeZone) is rejected alike whatever the
            // value.
            checkTimeZoneTarget(targetType);

            if (isBsonValueType(value) && (Map.class.isAssignableFrom(targetType) || isBeanRowType(targetType))) {
                // Rejected as toList rejects such a row: the library would read the value's own getters, a Binary as the map
                // {type, data} or as an empty bean.
                throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value)
                        + " to " + ClassUtil.getCanonicalClassName(targetType) + ": a single BSON value is no document");
            }
        }

        if (value instanceof final Binary binary && (targetType == byte[].class || targetType == ByteBuffer.class)) {
            return targetType.cast(targetType == byte[].class ? binary.getData() : ByteBuffer.wrap(binary.getData()));
        } else if (value instanceof final byte[] bytes && targetType == ByteBuffer.class) {
            return targetType.cast(ByteBuffer.wrap(bytes));
        } else if (value instanceof final ByteBuffer buffer && targetType == byte[].class) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return targetType.cast(bytes);
        } else if (value != null && targetType == ByteBuffer.class && !(value instanceof ByteBuffer) && !(value instanceof String)) {
            // N.convert reads the text of any value as base64, so true would be a 3-byte buffer and an ObjectId one of 18 bytes.
            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value)
                    + " to java.nio.ByteBuffer: only binary data or the base64 text of one is read as a ByteBuffer");
        } else if (value instanceof final String text && (targetType == ByteBuffer.class || targetType == ByteBuffer[].class)) {
            // Malformed legacy JSON must report the same conversion error as other array targets, with the parser failure as its cause.
            return targetType.cast(readableBuffers(convertPlain(text, targetType)));
        } else if (value instanceof final Number number && targetType != null && targetType != OffsetTime.class && isDateTimeClass(targetType)
                && !fitsEpochMillis(number)) {
            // N.convert saturates a number no long can hold (1e300 as Long.MAX_VALUE) and reads NaN as the epoch.
            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value) + " to "
                    + ClassUtil.getCanonicalClassName(targetType) + ": not a number of epoch milliseconds a long can hold");
        } else if (value != null && isUtcDateTimeClass(targetType)
                && (value.getClass() == Date.class || value instanceof Number && targetType != OffsetTime.class)) {
            // The driver's codecs write and read the local date-time classes in UTC. N.convert uses the JVM's default zone,
            // which shifts a LocalDate to the previous day west of UTC and gives the zoned classes a zone that depends on the
            // reading machine. A number is the same stored instant in another form (epoch milliseconds, a fraction dropped), so
            // it is read in UTC too. An OffsetTime does not accept a number, see writtenTextClassOf.
            final long millis = value instanceof final Date date ? date.getTime() : epochMillis((Number) value);

            if (targetType == Calendar.class || targetType == GregorianCalendar.class) {
                final GregorianCalendar calendar = new GregorianCalendar(TimeZone.getTimeZone(ZoneOffset.UTC));
                calendar.setTimeInMillis(millis);

                return targetType.cast(calendar);
            } else if (targetType == XMLGregorianCalendar.class) {
                // State the zone: N.convert uses UTC or the JVM's default zone depending on the abacus-common version.
                return targetType.cast(Dates.createXMLGregorianCalendar(millis, TimeZone.getTimeZone(ZoneOffset.UTC)));
            }

            final OffsetDateTime utc = Instant.ofEpochMilli(millis).atOffset(ZoneOffset.UTC);

            return targetType.cast(targetType == LocalDate.class ? utc.toLocalDate()
                    : targetType == LocalDateTime.class ? utc.toLocalDateTime()
                            : targetType == LocalTime.class ? utc.toLocalTime()
                                    : targetType == ZonedDateTime.class ? utc.toZonedDateTime()
                                            : targetType == OffsetDateTime.class ? utc : utc.toOffsetTime());
        } else if (value instanceof final BsonRegularExpression regex && targetType == Pattern.class) {
            // A Document holds a stored Pattern as a BsonRegularExpression, whose JSON text N.convert would compile. Decode it
            // as the driver's codec does, so the options become the Pattern's flags.
            final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument(_ID, regex));
            reader.readStartDocument();
            reader.readName();

            return targetType.cast(PATTERN_CODEC.decode(reader, DEFAULT_DECODER_CONTEXT));
        } else if (value instanceof final BsonTimestamp timestamp && targetType == BSONTimestamp.class) {
            // A Document holds a stored BSONTimestamp as a BsonTimestamp, which N.convert only turns into text.
            return targetType.cast(new BSONTimestamp(timestamp.getTime(), timestamp.getInc()));
        } else if (value instanceof final String text && targetType != null && isStringElementArrayType(targetType) && isArrayLiteral(text)) {
            // Earlier versions of GeneralCodec stored an array as its JSON text, which N.convert would wrap as the single
            // element of a String[] or Object[].
            try {
                return N.valueOf(text, targetType);
            } catch (final ParsingException e) {
                // Not an array written by this class: it is the single element.
            }
        } else if (value instanceof final String text && targetType == Number.class) {
            // GeneralCodec stores a Number without a driver codec (BigInteger, AtomicLong, ...) as its text, which N.convert
            // cannot read as the abstract Number.
            return targetType.cast(path != null && path.key ? NumberText.parseStoredKey(text) : NumberText.parseStored(text));
        } else if (value != null && targetType == Number.class && !(value instanceof Number)) {
            // N.convert would fail with an UnsupportedOperationException, since it cannot create the abstract Number.
            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value)
                    + " to java.lang.Number: only a number or its text is read as a Number");
        } else if (value instanceof final String text && targetType != null && isWrittenTextClass(targetType)) {
            // GeneralCodec writes such a value as text ("09:00+09:00", "2020", "en_US", "{2}") that N.convert cannot read back.
            final Object parsed;

            try {
                parsed = GeneralCodec.parseWrittenText(text, targetType);
            } catch (final DateTimeException | IllegalArgumentException | IndexOutOfBoundsException e) {
                throw new IllegalArgumentException("Cannot convert java.lang.String value " + text + " to " + ClassUtil.getCanonicalClassName(targetType)
                        + ": not the text of a " + targetType.getSimpleName() + " (" + e.getMessage() + ")", e);
            }

            if (parsed == null) {
                throw new IllegalArgumentException("Cannot convert java.lang.String value " + text + " to " + ClassUtil.getCanonicalClassName(targetType)
                        + ": not the text of a " + targetType.getSimpleName());
            }

            return targetType.cast(parsed);
        } else if (value instanceof final Number number && targetType != null && isWrittenTextClass(targetType)) {
            // A Year stored as an int32 or a ZoneOffset as its total seconds. N.convert would return the number's text.
            return targetType.cast(writtenTextClassOf(number, targetType));
        } else if (value instanceof final Map<?, ?> map && targetType != null && TimeZone.class.isAssignableFrom(targetType)) {
            // Earlier versions wrote a TimeZone as the document of its accessor pairs. Read the zone its id names.
            return targetType.cast(legacyTimeZone(beanFields(map, targetType), targetType));
        } else if (value != null && targetType != null && isWrittenTextClass(targetType) && !targetType.isInstance(value)
                && !(value instanceof Date && targetType == OffsetTime.class)) {
            // Any other value of such a class. N.convert would fail with an exception that depends on the value's class.
            throw nonTextValue(value, targetType);
        } else if (value != null && targetType != null && BsonValue.class.isAssignableFrom(targetType) && !targetType.isInstance(value)) {
            // Guard against cyclic containers before encoding through the driver's codecs, which do not track cycles.
            checkAcyclicBsonValue(value, targetType);

            // Check a native BSON value by the same rules as a Java value encoded by the driver.
            // Reflectively copying a regular expression or binary to BsonInt32 produced a spurious zero.
            final BsonValue bsonValue;
            final BsonDocument holder;
            if (value instanceof final BsonValue nativeValue) {
                bsonValue = nativeValue;
                holder = null;
            } else {
                holder = new BsonDocument();
                DOCUMENT_CODEC.encode(new BsonDocumentWriter(holder), new Document(_ID, value), DEFAULT_ENCODER_CONTEXT);
                bsonValue = holder.get(_ID);
            }

            if (targetType.isInstance(bsonValue)) {
                return targetType.cast(bsonValue);
            } else if (bsonValue instanceof final BsonDocument document && targetType == RawBsonDocument.class) {
                // A document encodes as a BsonDocument; a RawBsonDocument (as readRow returns for that row type) holds its bytes.
                return targetType.cast(new RawBsonDocument(document, BSON_DOCUMENT_CODEC));
            } else if (bsonValue instanceof BsonArray && targetType == RawBsonArray.class) {
                // RawBsonArray is a view into the bytes of the document that holds its array field.
                final BsonDocument containing = holder == null ? new BsonDocument(_ID, bsonValue) : holder;
                return targetType.cast(new RawBsonDocument(containing, BSON_DOCUMENT_CODEC).get(_ID));
            } else if (bsonValue instanceof BsonNumber && BsonNumber.class.isAssignableFrom(targetType)) {
                // MongoDB can store both int32 and int64 values for the same field.
                return N.convert(bsonValue, targetType);
            }

            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value) + " to "
                    + ClassUtil.getCanonicalClassName(targetType) + ": it is stored as a BSON " + bsonValue.getBsonType());
        } else if (value instanceof final Map<?, ?> fields && targetType != null && !targetType.isInstance(value) && isBsonValueClass(targetType)) {
            // Legacy readers expect decoded fields. A plain copy would leave BsonString and BsonBinary wrappers in place.
            final Map<String, Object> map = beanFields(fields, targetType);
            // N.convert would map the document onto the bean-like accessors of these classes and build an empty value
            // (Code{code=null} for {x: 1}). Accept only non-null values of the class's own properties ({code: "x"} as a Code).
            final CodeWithScope codeWithScope = legacyCodeWithScope(map, targetType);
            final Binary binary = codeWithScope == null ? legacyBinary(map, targetType) : null;

            if (codeWithScope != null) {
                return targetType.cast(codeWithScope);
            } else if (binary != null) {
                // Read a decoded legacy {type, data} document as GeneralCodec does (the subtype signed or unsigned), as an
                // instance of the user subclass if one can be built.
                final Object subclassValue = GeneralCodec.toBsonValueSubclass(binary, targetType);

                if (targetType.isInstance(subclassValue)) {
                    return targetType.cast(subclassValue);
                }

                throw new IllegalArgumentException(
                        "Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(targetType) + ": " + safeDescribe(value));
            } else if (isUserBsonValueSubclass(targetType)) {
                // A legacy document must meet the same constructor contract as the native BSON value.
                // Mapping it straight into the subclass lets a constructor rewrite a script, change a
                // symbol or mutate the caller's scope before its state can be checked.
                final Class<?> driverType = Binary.class.isAssignableFrom(targetType) ? Binary.class
                        : Symbol.class.isAssignableFrom(targetType) ? Symbol.class : Code.class;
                return convertBsonValue(convertBsonValue(map, driverType, path), targetType, path);
            } else if (!isBsonValueBeanDocument(map, targetType)) {
                throw new IllegalArgumentException(
                        "Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(targetType) + ": " + safeDescribe(value));
            }

            // Read as the embedded document of a bean property is read (as a Binary, Code or Symbol element, property or record
            // component holding it is), not by N.convert, which skips the binary-data normalization of a bean document.
            final T result;
            try {
                result = toEntity(map, targetType, propConversions(N.typeOf(targetType)), true, new ReadPath(value, path));
            } catch (final RuntimeException e) {
                throw new IllegalArgumentException(
                        "Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(targetType) + ": " + safeDescribe(value), e);
            }

            // Bean mapping permits missing properties, but the driver cannot encode an incomplete scoped script.
            if (result instanceof final CodeWithScope script && (script.getCode() == null || script.getScope() == null)) {
                throw new IllegalArgumentException("A CodeWithScope value requires both code and scope: " + safeDescribe(value));
            }
            return result;
        } else if (value != null && targetType != null && !targetType.isInstance(value) && isBsonValueClass(targetType)) {
            // Guard against cyclic containers before encoding through DocumentCodec.
            checkAcyclicBsonValue(value, targetType);

            // N.convert would parse the text of the value as the JSON of these bean-like classes. Encode it as a Document field
            // holding it is written and read it back instead: the result is of the requested class only when the value is
            // stored as one (a byte[], ByteBuffer or BsonBinary as Binary, a BsonJavaScript as Code, a BsonSymbol as Symbol).
            final BsonDocument holder = new BsonDocument();
            DOCUMENT_CODEC.encode(new BsonDocumentWriter(holder), new Document(_ID, value), DEFAULT_ENCODER_CONTEXT);
            final Object decoded = DOCUMENT_CODEC.decode(new BsonDocumentReader(holder), DEFAULT_DECODER_CONTEXT).get(_ID);
            // a user subclass of Binary, Code or Symbol (written as its superclass, see GeneralCodec): an instance of it when
            // one can be built from the decoded value
            final Object subclassValue = GeneralCodec.toBsonValueSubclass(decoded, targetType, holder.get(_ID), DOCUMENT_CODEC);

            if (targetType.isInstance(subclassValue)) {
                return targetType.cast(subclassValue);
            }

            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value) + " to "
                    + ClassUtil.getCanonicalClassName(targetType) + ": it is stored as a BSON " + holder.get(_ID).getBsonType());
        } else if (value instanceof final Map<?, ?> map && targetType != null && !targetType.isInstance(value) && ContainerTypes.typeOf(targetType).isBean()
                && isConcreteOrHasBuilder(targetType)) {
            // Read it as the embedded document of a bean property is read. N.convert skips those rules (typed elements, UTC
            // dates, binary data). The BSON value classes also report a bean Type, but the branches above catch them first.
            return toEntity(map, targetType, propConversions(N.typeOf(targetType)), true, new ReadPath(value, path));
        } else if ((value instanceof Collection || value instanceof Object[]) && targetType != null && targetType.isArray()
                && !targetType.getComponentType().isPrimitive() && !targetType.isInstance(value)) {
            // Convert the elements like those of an array property: a document into a bean as above, a date in UTC, ...
            final Object converted = toDeclaredType(value, N.typeOf(targetType), null, path);

            if (converted instanceof final Object[] array && converted != value && targetType.isInstance(converted)) {
                // A null element keeps the component type's default, as N.convert gave it (Optional.empty for an
                // Optional[] or Nullable[], null otherwise); the element-wise conversion leaves it null.
                final Object defaultElement = N.defaultValueOf(targetType.getComponentType());

                if (defaultElement != null) {
                    for (int i = 0; i < array.length; i++) {
                        if (array[i] == null) {
                            array[i] = defaultElement;
                        }
                    }
                }
            }

            return targetType.isInstance(converted) ? targetType.cast(converted) : N.convert(converted, targetType);
        } else if ((value instanceof Binary || value instanceof byte[] || value instanceof ByteBuffer) && targetType != null
                && (targetType.isArray() || Collection.class.isAssignableFrom(targetType)) && holdsBinaryElements(ContainerTypes.typeOf(targetType), null)) {
            return targetType.cast(toDeclaredType(value, ContainerTypes.typeOf(targetType), null, path));
        } else if (value instanceof final String text && targetType != null && isTypedJsonLiteral(targetType, text)) {
            try {
                return targetType.cast(toDeclaredType(text, ContainerTypes.typeOf(targetType), null, path));
            } catch (final ParsingException e) {
                throw conversionFailure(value, targetType, e); // malformed text such as [1 2]
            }
        } else if (value instanceof final String text && targetType != null && targetType.isArray() && !targetType.getComponentType().isPrimitive()
                && wrapsDateTimeValue(N.typeOf(targetType)) && !needsTypedWrap(N.typeOf(targetType), null)) {
            // Read by the same rule as text in any other position of such a type. N.convert accepts only JSON here.
            try {
                return targetType.cast(dateTimeCollectionOfText(text, N.typeOf(targetType), null));
            } catch (final DateTimeException e) {
                throw conversionFailure(value, targetType, e);
            }
        } else if (value != null && targetType != null && targetType.isArray() && !targetType.getComponentType().isPrimitive() && !targetType.isInstance(value)
                && (needsTypedWrap(N.typeOf(targetType), null) || (value instanceof Date || value instanceof Number) && wrapsDateTimeValue(N.typeOf(targetType))
                        || isBsonValueType(value) || value instanceof Map
                        || targetType.getComponentType() == Number.class && !(value instanceof String || value instanceof Number || value.getClass().isArray())
                        || isStringElementArrayType(targetType) && !(value instanceof String || value.getClass().isArray()))) {
            // N.convert wraps a single value by the component class alone, or parses its text as the JSON of the whole array.
            // That leaves an Integer inside a LongList[], reads a number for a LocalDate[] or a date inside an Inner[] in the
            // JVM's default zone, and fails for a date in a String[] or a number in a CharSequence[]. Convert the value as an
            // element of the array type and wrap that. Other component classes (Long[], Object[] ...) keep the regular
            // conversion.
            final Type<?> arrayType = N.typeOf(targetType);

            checkSingleValue(value, arrayType, null);

            Object element = toDeclaredElement(value, arrayType.elementType(), null, path);

            if (element != null && isDateSubclass(targetType.getComponentType())) {
                element = convertBsonValue(element, targetType.getComponentType()); // its Type names Date as the element type
            }

            if (targetType.getComponentType().isInstance(element)) {
                final Object[] array = N.newArray(targetType.getComponentType(), 1);
                array[0] = element;

                return targetType.cast(array);
            }

            return N.convert(element, targetType);
        } else if (value instanceof final String text && targetType != null && bindsDateTimeElements(ContainerTypes.typeOf(targetType))) {
            // The same rule for a collection class that binds a date-time element type (LocalDates extends
            // ArrayList<LocalDate>).
            try {
                return targetType.cast(dateTimeCollectionOfText(text, ContainerTypes.typeOf(targetType), null));
            } catch (final DateTimeException e) {
                throw conversionFailure(value, targetType, e);
            }
        } else if ((value instanceof Collection || value instanceof Object[]) && RowContainers.needsCollectionFactory(targetType)) {
            // The ordinary converter cannot instantiate SequencedSet or size a bounded queue.
            return targetType.isInstance(value) ? targetType.cast(value) : projectedCollection(value, targetType, cs.value);
        } else if (value != null && targetType != null && !targetType.isInstance(value) && RowContainers.needsCollectionFactory(targetType)) {
            // As for a List, a primitive array supplies its elements and any other value is the one element.
            return projectedCollection(value.getClass().isArray() ? N.convert(value, List.class) : Collections.singletonList(value), targetType, cs.value);
        } else if (value instanceof final Map<?, ?> fields && RowContainers.needsMapFactory(targetType)) {
            return targetType.isInstance(value) ? targetType.cast(value)
                    : fillMapRow(RowContainers.mapFactory(targetType).apply(fields.size()), fields, targetType);
        } else if (value != null && targetType != null && !boundTypeArguments(targetType).isEmpty()) {
            // Wrap a scalar or document before conversion. The general codec may parse the document as the
            // outer collection, or convert by the raw class before its inherited element type is applied.
            final List<Type<?>> bound = boundTypeArguments(targetType);
            final boolean isMap = Map.class.isAssignableFrom(targetType);
            final boolean ofTargetKind = isMap ? value instanceof Map : value instanceof Collection || value instanceof Object[];
            final Object container;
            if (ofTargetKind) {
                container = value;
            } else if (isMap && (value instanceof Collection || value instanceof Object[])) {
                throw new IllegalArgumentException("Expected a document for " + targetType.getTypeName() + ", received an array");
            } else if (!isMap && value instanceof final String text) {
                // Bound collection classes (BigDecList, IntList, StrList) bind their element type via inheritance; passing
                // text through N.convert(text, targetType) first would only see the raw collection and parse numbers
                // generically or split on commas (losing scale on "1.00", truncating "1.1", stripping "007", splitting "1, 2").
                if (text.isBlank() && bound.size() == 1 && !bound.getFirst().javaType().isAssignableFrom(String.class)) {
                    return null;
                }
                container = Collections.singletonList(text);
            } else if (!isMap && !(value instanceof Iterable) && !value.getClass().isArray()) {
                container = Collections.singletonList(value);
            } else {
                container = convertPlain(value, targetType);
            }
            final Object converted = toDeclaredType(container, ContainerTypes.typeOf(targetType), null, path);

            return targetType.isInstance(converted) ? targetType.cast(converted) : N.convert(converted, targetType);
        } else if (value != null && targetType == Decimal128.class && !(value instanceof Decimal128)) {
            // N.convert fails with a bare NumberFormatException for a value that is no number, or one a Decimal128 cannot hold.
            // A numeric BsonValue or a BsonString (of a BsonDocument row) is read as the value it holds, not as its own text.
            final Object number = value instanceof final BsonDecimal128 decimal ? decimal.getValue()
                    : value instanceof final BsonInt32 int32 ? (Object) int32.getValue()
                            : value instanceof final BsonInt64 int64 ? (Object) int64.getValue()
                                    : value instanceof final BsonDouble bsonDouble ? (Object) bsonDouble.getValue()
                                            : value instanceof final BsonString string ? string.getValue() : value;

            try {
                return number instanceof Decimal128 ? targetType.cast(number) : N.convert(number, targetType);
            } catch (final NumberFormatException e) {
                throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value)
                        + " to " + ClassUtil.getCanonicalClassName(targetType) + ": not a decimal number a Decimal128 can hold (" + e.getMessage() + ")", e);
            }
        }

        return convertPlain(exactDecimalSource(value, targetType), targetType);
    }

    private static <T> T convertPlain(final Object value, final Class<T> targetType) throws IllegalArgumentException {
        final T result;
        try {
            result = N.convert(value, targetType);
        } catch (final DateTimeException | ParsingException e) {
            // Neither names the value or the target. A ParsingException ("Can't parse: 5") comes from reading the text of a
            // value of another kind as the JSON of a map, bean or array target.
            throw conversionFailure(value, targetType, e);
        }

        // N.convert reads every Date subclass it does not know (class MyDate extends Date) as a plain Date.
        return result instanceof final Date date && !targetType.isInstance(date) ? targetType.cast(toDateSubclass(date, targetType)) : result;
    }

    /** Converts by the declared type, for one whose arguments the class alone would lose, such as {@code Pair<String, Long>}. */
    private static Object convertPlain(final Object value, final Type<?> type) throws IllegalArgumentException {
        try {
            return N.convert(value, type);
        } catch (final DateTimeException | ParsingException e) {
            throw conversionFailure(value, type.javaType(), e);
        }
    }

    /** The public {@code (long)} constructor of a {@code Date} subclass, else its public no-argument one, or {@code null}. */
    private static final ClassValue<Constructor<?>> DATE_CONSTRUCTORS = new ClassValue<>() {
        @Override
        protected Constructor<?> computeValue(final Class<?> cls) {
            final Constructor<?> constructor = GeneralCodec.publicConstructor(cls, long.class);
            return constructor == null ? GeneralCodec.publicConstructor(cls) : constructor;
        }
    };

    /** Creates the {@code cls} of the same instant, by its public {@code (long)} constructor, or its no-argument one and {@code setTime}. */
    private static Object toDateSubclass(final Date date, final Class<?> cls) {
        final Constructor<?> constructor = DATE_CONSTRUCTORS.get(cls);
        try {
            if (constructor == null) {
                throw new NoSuchMethodException(cls.getName());
            } else if (constructor.getParameterCount() == 1) {
                return constructor.newInstance(date.getTime());
            }

            final Date result = (Date) constructor.newInstance();
            result.setTime(date.getTime());
            return result;
        } catch (final InvocationTargetException e) {
            if (e.getCause() instanceof final Error error) {
                throw error; // no conversion failure (OutOfMemoryError, StackOverflowError, ...)
            }

            throw e.getCause() instanceof final RuntimeException re ? re : new IllegalArgumentException(e.getCause());
        } catch (final ReflectiveOperationException e) {
            throw new IllegalArgumentException("Cannot convert a date to " + ClassUtil.getCanonicalClassName(cls)
                    + ": it has no accessible public constructor that takes the epoch milliseconds or no argument", e);
        }
    }

    /**
     * Extracts epoch milliseconds (dropping any fraction) without narrowing {@link Decimal128} through its 53-bit
     * {@code doubleValue()} or allocating a temporary {@link Date}.
     */
    private static long epochMillis(final Number number) {
        if (number instanceof final Decimal128 decimal128) {
            try {
                return decimal128.bigDecimalValue().longValue();
            } catch (final ArithmeticException e) {
                // Decimal128 negative zero (-0.0) has no BigDecimal form; its epoch milliseconds are 0L.
                return 0L;
            }
        } else if (number instanceof final BigDecimal bigDecimal) {
            return bigDecimal.longValue();
        }

        return number.longValue();
    }

    /**
     * Converts a finite {@link Decimal128} to an exact {@link BigDecimal} (mapping {@code -0.0} to {@link BigDecimal#ZERO})
     * when targeting a non-floating, non-text scalar type so 64-bit integers and epoch instants do not lose precision
     * through {@link Decimal128#doubleValue()}.
     */
    private static Object exactDecimalSource(final Object value, final Class<?> targetType) {
        if (value instanceof final Decimal128 decimal128 && targetType != null && !targetType.isInstance(decimal128) && targetType != String.class
                && targetType != CharSequence.class && targetType != Boolean.class && targetType != boolean.class && targetType != Double.class
                && targetType != double.class && targetType != Float.class && targetType != float.class && !targetType.isArray()
                && !Collection.class.isAssignableFrom(targetType) && !Map.class.isAssignableFrom(targetType) && !decimal128.isNaN()
                && !decimal128.isInfinite()) {
            try {
                return decimal128.bigDecimalValue();
            } catch (final ArithmeticException e) {
                return BigDecimal.ZERO;
            }
        }

        return value;
    }

    /**
     * Rejects cyclic or excessively nested containers before handing them to a BSON codec that recurses without
     * cycle tracking (such as {@code DocumentCodec} or {@code BsonDocumentCodec}), avoiding {@link StackOverflowError}.
     */
    private static void checkAcyclicBsonValue(final Object root, final Class<?> targetType) throws IllegalArgumentException {
        if (root != null && (root instanceof Map || root instanceof Collection || root instanceof Object[] || root instanceof CodeWithScope
                || root instanceof BsonJavaScriptWithScope) && isCyclicOrTooDeep(root, new IdentityHashMap<>(4), 0)) {
            throw new IllegalArgumentException("Cannot convert cyclic or excessively nested " + ClassUtil.getCanonicalClassName(root.getClass()) + " to "
                    + ClassUtil.getCanonicalClassName(targetType));
        }
    }

    /**
     * Formats a rejected value for an exception message without risking a {@link StackOverflowError} on cyclic
     * containers or propagating an exception from a custom {@code toString()}. Non-cyclic values keep their normal
     * string representation; cyclic, excessively nested, or throwing values fall back to
     * {@link RowContainers#describeRejected(Object)}.
     */
    private static String safeDescribe(final Object value) {
        if (value == null) {
            return "null";
        }

        try {
            if ((value instanceof Map || value instanceof Collection || value instanceof Object[] || value instanceof CodeWithScope
                    || value instanceof BsonJavaScriptWithScope) && isCyclicOrTooDeep(value, new IdentityHashMap<>(4), 0)) {
                return RowContainers.describeRejected(value);
            }

            return value.toString();
        } catch (final RuntimeException | StackOverflowError e) {
            return RowContainers.describeRejected(value);
        }
    }

    private static boolean isCyclicOrTooDeep(final Object node, final IdentityHashMap<Object, Boolean> active, final int depth) {
        if (node == null) {
            return false;
        }

        final boolean container = node instanceof Map || node instanceof Collection || node instanceof Object[] || node instanceof CodeWithScope
                || node instanceof BsonJavaScriptWithScope;
        if (!container) {
            return false;
        }

        if (depth > MAX_JSON_DEPTH || active.put(node, Boolean.TRUE) != null) {
            return true;
        }

        try {
            if (node instanceof final Map<?, ?> map) {
                for (final Map.Entry<?, ?> entry : map.entrySet()) {
                    if (isCyclicOrTooDeep(entry.getKey(), active, depth + 1) || isCyclicOrTooDeep(entry.getValue(), active, depth + 1)) {
                        return true;
                    }
                }
            } else if (node instanceof final Collection<?> collection) {
                for (final Object element : collection) {
                    if (isCyclicOrTooDeep(element, active, depth + 1)) {
                        return true;
                    }
                }
            } else if (node instanceof final Object[] array) {
                for (final Object element : array) {
                    if (isCyclicOrTooDeep(element, active, depth + 1)) {
                        return true;
                    }
                }
            } else if (node instanceof final CodeWithScope codeWithScope) {
                return isCyclicOrTooDeep(codeWithScope.getScope(), active, depth + 1);
            } else if (node instanceof final BsonJavaScriptWithScope js) {
                return isCyclicOrTooDeep(js.getScope(), active, depth + 1);
            }

            return false;
        } finally {
            active.remove(node);
        }
    }

    /**
     * Returns the {@link IllegalArgumentException} rejecting {@code value}, which cannot be read as {@code targetType}, with
     * the exception of that conversion as its cause.
     */
    private static IllegalArgumentException conversionFailure(final Object value, final Class<?> targetType, final RuntimeException e) {
        return new IllegalArgumentException(
                "Cannot convert " + (value == null ? "null" : ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value)) + " to "
                        + ClassUtil.getCanonicalClassName(targetType) + ": " + e.getMessage(),
                e);
    }

    /**
     * Tells whether {@code cls} is an object-array type whose element type accepts a {@link String} ({@code String[]},
     * {@code Object[]}, {@code CharSequence[]}, ...). Earlier versions of {@link GeneralCodec} stored such an array as its JSON
     * text, which {@code N.convert} would wrap as the single element of the array instead of parsing it.
     */
    private static boolean isStringElementArrayType(final Class<?> cls) {
        return cls.isArray() && !cls.getComponentType().isPrimitive() && cls.getComponentType().isAssignableFrom(String.class);
    }

    /**
     * Tells whether {@code cls} is one of the classes {@link GeneralCodec} writes as their {@code N.stringOf(Object)} text and
     * {@code N.convert} cannot read back from it (it returns the {@code String} itself): {@link OffsetTime}, {@link Period},
     * {@link Year}, {@link YearMonth}, {@link MonthDay}, {@link ZoneId}, {@link ZoneOffset}, {@link Locale}, {@link Charset} and
     * {@link BitSet}; and {@link TimeZone} and its subclasses, each of which it writes as its id (it parses text as the JSON of
     * {@code TimeZone}'s accessor pairs and fails). Such text is parsed by {@link #convertBsonValue(Object, Class)}, and a
     * number stored for one is read by {@link #writtenTextClassOf(Number, Class)}.
     */
    private static boolean isWrittenTextClass(final Class<?> cls) {
        return cls == OffsetTime.class || cls == Period.class || cls == Year.class || cls == YearMonth.class || cls == MonthDay.class || cls == ZoneId.class
                || cls == ZoneOffset.class || cls == Locale.class || cls == Charset.class || cls == BitSet.class || TimeZone.class.isAssignableFrom(cls);
    }

    /** The class of the zones {@link TimeZone#getTimeZone(String)} gives: what a stored time zone id is read as. */
    private static final Class<?> ID_TIME_ZONE_CLASS = TimeZone.getTimeZone("GMT").getClass();

    /**
     * Rejects a target class {@code cls} that is a {@link TimeZone} subclass the zone of an id cannot be: of a time zone only
     * its id is stored, and it is read back as the zone {@link TimeZone#getTimeZone(String)} gives that id. That zone fits a
     * target declared as {@code TimeZone} (or as a supertype of the JDK's zone class), not one declared as another subclass
     * such as {@link java.util.SimpleTimeZone}, whose own rules were never stored. Any other class passes.
     *
     * <p><b>WHY:</b> a {@code SimpleTimeZone} was written as its id like every time zone, but read as a bean of its accessor
     * pairs: a property of that class failed with the abacus ParsingException ("Can't parse: Europe/Paris"), and a row type of
     * it with an UnsupportedOperationException ("No all arguments constructor found"), after the rows had been fetched.</p>
     *
     * @throws IllegalArgumentException if {@code cls} is such a {@code TimeZone} subclass
     */
    static void checkTimeZoneTarget(final Class<?> cls) throws IllegalArgumentException {
        if (isUnreadableTimeZoneClass(cls)) {
            throw new IllegalArgumentException("Cannot read a time zone as " + ClassUtil.getCanonicalClassName(cls)
                    + ": only the id of a time zone is stored, and the zone TimeZone.getTimeZone(id) gives for it is no " + cls.getSimpleName()
                    + "; use java.util.TimeZone as the target type");
        }
    }

    /** Tells whether {@code cls} is a {@link TimeZone} subclass the zone of a stored id cannot be, see {@link #checkTimeZoneTarget(Class)}. */
    private static boolean isUnreadableTimeZoneClass(final Class<?> cls) {
        return TimeZone.class.isAssignableFrom(cls) && !cls.isAssignableFrom(ID_TIME_ZONE_CLASS);
    }

    /**
     * Returns the {@link TimeZone} of the embedded document earlier versions wrote for a {@code TimeZone} value, the document of
     * its accessor pairs: {@code {rawOffset: <millis>, _id: <id>}}, or {@code {rawOffset, ID: <id>}} as versions before that
     * wrote it. The zone is the one its id names; the {@code rawOffset} is not read (the id states it).
     *
     * @param targetType the requested class, {@code TimeZone} or a subclass of it
     * @throws IllegalArgumentException if the document holds no text id, the id names no time zone, or {@code targetType} is a
     *         subclass the zone of an id cannot be (see {@link #checkTimeZoneTarget(Class)})
     */
    private static TimeZone legacyTimeZone(final Map<?, ?> map, final Class<?> targetType) throws IllegalArgumentException {
        checkTimeZoneTarget(targetType);

        final Object storedId = map.get(_ID);
        final Object id = storedId instanceof String ? storedId : map.get("ID");

        if (!(id instanceof String) || !map.containsKey("rawOffset")) {
            throw new IllegalArgumentException(
                    "Cannot convert an embedded document to java.util.TimeZone: it is no {rawOffset, _id} or {rawOffset, ID} document of a time zone: "
                            + safeDescribe(map));
        }

        return convertBsonValue(id, TimeZone.class);
    }

    /**
     * Reads a number stored for a {@link #isWrittenTextClass(Class) written-text class} {@code targetType}: an integral number
     * ({@code Integer}, {@code Long}, {@code Short}, {@code Byte}, {@code BigInteger}, {@code AtomicInteger} or {@code AtomicLong}) as
     * a {@link Year} ({@link Year#of(int)}) or
     * as a {@link ZoneOffset} of that many total seconds ({@link ZoneOffset#ofTotalSeconds(int)}).
     *
     * @throws IllegalArgumentException if the number is out of the range of {@code targetType} (a year beyond
     *         &plusmn;999,999,999, an offset beyond &plusmn;18 hours), is not integral (a double, a {@code Decimal128}), or
     *         {@code targetType} is another written-text class (such as {@code YearMonth} or {@code Locale}), which is read from its text only
     */
    private static Object writtenTextClassOf(final Number number, final Class<?> targetType) throws IllegalArgumentException {
        if ((targetType == Year.class || targetType == ZoneOffset.class)
                && (number instanceof Integer || number instanceof Long || number instanceof Short || number instanceof Byte || number instanceof BigInteger
                        || number instanceof java.util.concurrent.atomic.AtomicInteger || number instanceof java.util.concurrent.atomic.AtomicLong)) {
            try {
                final int n = number instanceof final BigInteger big ? big.intValueExact() : Math.toIntExact(number.longValue());

                return targetType == Year.class ? Year.of(n) : ZoneOffset.ofTotalSeconds(n);
            } catch (final ArithmeticException | DateTimeException e) {
                throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(number.getClass()) + " value " + safeDescribe(number)
                        + " to " + ClassUtil.getCanonicalClassName(targetType) + ": out of the range of a " + targetType.getSimpleName() + " (" + e.getMessage()
                        + ")", e);
            }
        }

        throw nonTextValue(number, targetType);
    }

    /**
     * Returns the {@link IllegalArgumentException} rejecting {@code value}, which is no text (nor, for a {@link Year} or
     * {@link ZoneOffset}, an integral number in range), requested as {@code targetType}, a class {@link GeneralCodec} writes as
     * its text (see {@link #isWrittenTextClass(Class)}).
     */
    private static IllegalArgumentException nonTextValue(final Object value, final Class<?> targetType) {
        return new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value) + " to "
                + ClassUtil.getCanonicalClassName(targetType) + ": only "
                + (targetType == Year.class || targetType == ZoneOffset.class ? "an integral number or text" : "text") + " is read as "
                + targetType.getSimpleName());
    }

    /**
     * Tells whether a BSON {@link Date} requested as {@code cls} is read in UTC by {@link #convertBsonValue(Object, Class)}:
     * {@link LocalDate}, {@link LocalDateTime}, {@link LocalTime}, {@link ZonedDateTime}, {@link OffsetDateTime},
     * {@link OffsetTime}, {@link Calendar}, {@link GregorianCalendar} or {@link XMLGregorianCalendar} (which {@code N.convert}
     * read in UTC only with abacus-common up to 8.3.4; since 8.3.5 it uses the JVM's default time zone).
     * ({@link java.sql.Timestamp}, {@link java.sql.Date} and {@link java.sql.Time} hold the instant itself, without a zone.)
     */
    private static boolean isUtcDateTimeClass(final Class<?> cls) {
        return cls == LocalDate.class || cls == LocalDateTime.class || cls == LocalTime.class || cls == ZonedDateTime.class || cls == OffsetDateTime.class
                || cls == OffsetTime.class || cls == Calendar.class || cls == GregorianCalendar.class || cls == XMLGregorianCalendar.class;
    }

    /** Tells whether {@code cls} is a subclass of {@link Date} other than the {@code java.sql} ones, which {@code N.convert} reads. */
    private static boolean isDateSubclass(final Class<?> cls) {
        return Date.class.isAssignableFrom(cls) && cls != Date.class && cls != java.sql.Timestamp.class && cls != java.sql.Date.class
                && cls != java.sql.Time.class;
    }

    /**
     * Tells whether a number stored for {@code type} is read as the instant of its epoch milliseconds in UTC, as a BSON
     * {@link Date} is (see {@link #convertBsonValue(Object, Class)}): the type of a {@link #isUtcDateTimeClass(Class) UTC
     * date-time class} other than {@link OffsetTime} (for which a number is rejected), or an {@code Optional<T>},
     * {@code Nullable<T>}, {@code u.Optional<T>} or {@code Holder<T>} of one (see {@link #isValueWrapper(Type)}).
     */
    private static boolean readsNumberInUtc(final Type<?> type) {
        // (finite: each step is the argument of the type before it)
        if (isValueWrapper(type)) {
            return type.parameterTypes().size() == 1 && readsNumberInUtc(type.parameterTypes().get(0));
        }

        return type.javaType() != OffsetTime.class && isUtcDateTimeClass(type.javaType());
    }

    /**
     * Tells whether {@code text}, ignoring surrounding whitespace, is enclosed in square brackets like the JSON text earlier
     * versions of {@link GeneralCodec} wrote for an array.
     */
    private static boolean isArrayLiteral(final String text) {
        final String trimmed = text.strip();

        return trimmed.length() >= 2 && trimmed.charAt(0) == '[' && trimmed.charAt(trimmed.length() - 1) == ']';
    }

    /**
     * Converts a MongoDB query result to a strongly-typed List.
     *
     * <p>This method converts the results from a MongoDB query (returned as MongoIterable) to a List
     * of the specified type. It supports entity classes with getter/setter methods, Map.class, and
     * basic single value types. Each document in the result is automatically converted to the target type,
     * providing type safety and eliminating manual conversion code.</p>
     *
     * <p>For bean and map targets, rows are converted independently, so {@link Document}, other {@link Map}
     * implementations and bean rows may be mixed. A {@code SequencedMap} preserves field order. An {@code ImmutableBiMap}
     * requires distinct, non-null keys and values. For other maps, a first non-null row of type {@link Document} selects
     * {@link IntFunctions#ofMap(Class)} with each row's size, including registered creators. Other first rows select
     * {@code N.newMap(Class)}. Immutable targets receive the filled map converted to the requested type. A map class
     * that binds its key and value types itself ({@code LongMap extends LinkedHashMap<String, Long>}, an {@code @Entity} map
     * subclass too; see the {@link MongoDBBase class description} for generic classes and inner classes of parameterized
     * types) holds each row's keys and values converted to them, as {@link #readRow(Document, Class)} converts them; a
     * value that cannot be converted fails with the exception of that conversion (a {@link NumberFormatException} for the text
     * {@code "x"} of a {@code LongMap}). A
     * {@link BsonDocument} or {@link RawBsonDocument} target receives each row encoded through this class's codec registry,
     * as {@link #readRow(Document, Class)} does.</p>
     *
     * <p>For map rows, a scalar, object-array or {@link Collection} target receives the same projected
     * non-{@code _id} field from every row. A missing field yields the target's null or primitive default.
     * The identifier is used only if no row has a projected field. A projected BSON array
     * field reads into a {@code String[]} or {@code List} (into a collection class that binds its element type, such as
     * {@code LongList extends ArrayList<Long>}, with each element converted to that type). A row with several
     * non-{@code _id} fields is rejected with {@link IllegalArgumentException}. The cursor overload
     * {@link #stream(MongoCursor, Class)} reads a row positionally for such a type ({@code {_id: 7, a: 1}} as {@code [7, 1]}). Non-map rows requested as a
     * collection or object array must already have the requested type.</p>
     *
     * <p>Standalone BSON scalars support the driver's conversions between native BSON and
     * {@link Binary}, {@link Code} or {@link Symbol}, regular expressions to {@link Pattern},
     * timestamps to {@link BSONTimestamp}, conversions between numeric BSON types, and numeric BSON values or text to {@link Decimal128}.
     * Other conversions that would treat the scalar's getters as a bean are rejected.
     * For example, a {@link BsonString} is never serialized as a JSON object to produce a string row.</p>
     *
     * <p>A {@link BsonDocument} row (from a {@code MongoCollection<BsonDocument>}) requested as an entity or a single value is
     * read as the {@link Document} the driver decodes it to, so its fields convert like those of a {@code Document} row. So is
     * one requested as a map class that binds its value type ({@code LongMap extends LinkedHashMap<String, Long>}). Any other
     * map target, a collection or object array of any value or of {@link BsonValue}s ({@code List}, {@code Object[]},
     * {@code BsonValue[]}), and a single value the requested type already accepts keep the native values. A BSON null is
     * read as {@code null} for a single value of any type that does not accept a {@link BsonNull}, and so is one inside an
     * array read as a {@code BsonInt32[]}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Convert query results to entities:
     * FindIterable<Document> userDocs = collection.find(Filters.eq("status", "active"));
     * List<User> users = MongoDB.toList(userDocs, User.class);
     *
     * // Documents requested as Map are returned unchanged (a Document is a Map):
     * List<Map> userMaps = MongoDB.toList(userDocs, Map.class);   // Map.class is a raw Class<Map>
     *
     * // A single-field projection can be read straight into scalars:
     * // documents [{"name": "alice"}, {"name": "bob"}]  ->  ["alice", "bob"]
     * List<String> names = MongoDB.toList(collection.find().projection(Projections.include("name")), String.class);
     *
     * // No matching documents yields an empty list.
     * // A scalar row may contain one projected field plus the optional MongoDB _id field.
     * // Two projected fields cannot be read into a scalar:
     * //     MongoDB.toList(twoProjectedFieldDocs, Integer.class)  ->  throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the target type for list elements
     * @param findIterable the MongoDB query result to convert; must not be {@code null}
     * @param rowType the target class - can be an entity class with getter/setter methods, Map.class, or basic single value type (Primitive/String/Date...)
     * @return a List containing all results converted to the specified type (empty list if no results). Null rows retain
     *         their positions, including when every result is null.
     *         When a result is a non-{@link Document} {@link Map} and a different concrete map type is
     *         requested, its entries are copied directly rather than being interpreted as bean properties;
     *         for an entity {@code rowType} such a row is mapped like a {@link Document} (including the
     *         {@code _id} handling of {@link #toEntity(Document, Class)}). Scalar results whose Java type
     *         differs from a scalar {@code rowType} (e.g. {@code Integer} values requested as {@code Long})
     *         are converted individually; BSON dates requested as {@link LocalDate}, {@link LocalDateTime} or
     *         {@link LocalTime} are read in UTC, as the driver's codecs write those types, and so are those requested as
     *         {@link ZonedDateTime}, {@link OffsetDateTime}, {@link OffsetTime}, {@link Calendar} or
     *         {@link XMLGregorianCalendar} (with the UTC zone or offset), as are numbers requested as one of them other than
     *         {@code OffsetTime} (the instant of their epoch milliseconds), while text is read by the library's text conversion
     *         (see the <a href="#date-time">class description</a>).
     * @throws IllegalArgumentException if {@code findIterable} or {@code rowType} is null, or a result document has multiple non-{@code _id} fields
     *         for a scalar target, inconsistent scalar projection fields, or cannot be converted to {@code rowType} (for example a bean,
     *         collection or array result requested as a scalar type, a scalar or BSON value result ({@code Binary}, {@code Code},
     *         {@code BsonString}, ...) or another single value with getters ({@code ByteBuffer}, {@code TimeZone},
     *         {@code GregorianCalendar}, ...) requested as a map or bean type, or a map result with a {@code null} field value requested as a
     *         map type that rejects it, such as {@code ConcurrentHashMap})
     * @throws IllegalStateException if the {@code MongoClient} that created {@code findIterable} has been closed
     * @throws MongoException if fetching documents from {@code findIterable} fails because the cursor or MongoDB command fails
     * @throws ClassCastException if a map contains non-String field names needed for bean or scalar mapping, its keys are incompatible with
     *         the requested map type (for example, non-comparable {@code TreeMap} keys), or row conversion performs an incompatible cast
     * @throws CodecConfigurationException if {@code rowType} is {@link BsonDocument}, {@link RawBsonDocument}, {@link BsonArray},
     *         {@link RawBsonArray}, a {@link BsonValue}, {@link Binary}, {@link Code} or {@link Symbol} class (or a subclass of one), or
     *         an entity with a property, element or record component of such a class, and a value has no usable codec (for example a
     *         {@code UUID} read as a {@code Binary}, since this class's codec registry specifies no UUID representation)
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result map or bean, or invoking a bean accessor, fails
     * @see com.mongodb.client.MongoIterable
     * @see #toEntity(Document, Class)
     */
    public static <T> List<T> toList(final MongoIterable<?> findIterable, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, MongoException, ClassCastException, CodecConfigurationException, RuntimeException {
        N.checkArgNotNull(findIterable, cs.findIterable);
        N.checkArgNotNull(rowType, cs.rowType);

        // Convert rows as the cursor yields them: fetching everything with into(...) first held every fetched
        // Document and its converted row at the same time, about twice the result's memory.
        // The collector validates or converts every row before releasing its private list. Keep it in place
        // so large results need no second list of references.
        @SuppressWarnings("unchecked")
        final List<T> rows = (List<T>) collectRows(findIterable, new RowListCollector(rowType)).finish();
        return rows;
    }

    /**
     * Closes {@code cursor} with the current thread's interrupt status cleared, and restores the status afterwards. A
     * {@code null} cursor is ignored. Failures of {@code close()} propagate unchanged.
     *
     * <p><b>WHY:</b> {@code cancel(true)} on a future of the async executor interrupts the worker thread running the sync
     * driver code. The next {@code getMore} then fails, and a cursor closed while the thread is still interrupted skips
     * {@code killCursors}, so the server keeps the cursor open until its idle timeout (10 minutes by default; proven live).</p>
     *
     * @param cursor the cursor to close, possibly {@code null}
     */
    static void closeCursor(final MongoCursor<?> cursor) {
        if (cursor == null) {
            return;
        }

        final boolean interrupted = Thread.interrupted();

        try {
            cursor.close();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Feeds rows to a collector and closes the cursor before returning the collector. A read failure takes precedence over
     * cleanup failures, including a driver rethrowing the same exception instance on close.
     *
     * @param <T> the driver's row type
     * @param <C> the collector type
     * @param iterable the source of the cursor
     * @param collector the consumer that receives each row
     * @return the supplied collector after the complete read
     */
    static <T, C extends Consumer<? super T>> C collectRows(final MongoIterable<T> iterable, final C collector) {
        final MongoCursor<T> cursor = iterable.iterator();

        try {
            while (cursor.hasNext()) {
                collector.accept(cursor.next());
            }
        } catch (final Throwable failure) {
            try {
                closeCursor(cursor);
            } catch (final Throwable closeFailure) {
                // Try-with-resources attempts self-suppression in this case, hiding the original failure.
                if (closeFailure != failure) {
                    failure.addSuppressed(closeFailure);
                }
            }

            throw failure;
        }

        closeCursor(cursor);
        return collector;
    }

    /**
     * Fetches every row of {@code iterable} into a new list and closes the cursor through {@link #closeCursor(MongoCursor)}.
     *
     * @param <T> the row type
     * @param iterable the iterable to drain
     * @return the fetched rows
     */
    static <T> List<T> fetchAll(final MongoIterable<T> iterable) {
        final List<T> rows = new ArrayList<>();
        collectRows(iterable, rows::add);
        return rows;
    }

    /**
     * The conversion of {@link #toList(MongoIterable, Class)}, fed one fetched row at a time, with exactly the result of
     * fetching every row first and converting afterwards.
     *
     * <p>Rows are kept as fetched while every non-null row is already a {@code rowType} instance; then the fetched list
     * itself is the result (also when it is empty or all-null). A single sample is not enough to return rows as-is,
     * since scalar rows (e.g. from {@code distinct(field, Object.class)}) freely mix int32/int64 values. The first
     * other row picks the conversion from the first non-null row, as before, and converts the kept rows in place.</p>
     *
     * <p>To keep the exceptions of the fetch-then-convert order, a failure does not stop the iteration: the rest of the
     * cursor is still read (without retaining rows), so a later cursor failure still wins, and {@link #finish()}
     * throws the first failure in row order. For a single-value target, a validation failure in any
     * map row takes precedence over conversion errors. Until a projected field appears, retain only
     * the id or its read failure for each pending row.</p>
     */
    private static final class RowListCollector implements Consumer<Object> {
        private static final int AS_IS = 0;
        private static final int BEAN_OR_MAP = 1;
        private static final int SCALAR_FROM_MAP = 2;
        private static final int SCALAR = 3;
        private static final int NOT_CONVERTIBLE = 4;
        // A null row stays null, while a null or missing field must yield the requested type's default.
        private static final Object NULL_FIELD = new Object();

        private record FailedId(RuntimeException cause) {
        }

        private final Class<?> rowType;
        private final Type<?> targetType;
        private final List<Object> rows = new ArrayList<>();
        private int mode = AS_IS;
        /** BEAN_OR_MAP: whether a native row is decoded first, see {@link #convertsNativeRows(Class)}. */
        private boolean decodesRows;
        private Object firstNonNull;
        private PropConversions conversions;
        private IntFunction<? extends Map<Object, Object>> mapFactory;
        /** SCALAR_FROM_MAP: the projected value field, once a row has one (may itself be null for a null-keyed Map). */
        private String propName = NO_SINGLE_VALUE_PROP;
        // SCALAR_FROM_MAP: the first non-Map row, multi-field row or inconsistent value field.
        private RuntimeException validationFailure;
        // The first failure choosing or applying the conversion.
        private RuntimeException failure;

        RowListCollector(final Class<?> rowType) {
            this.rowType = rowType;
            this.targetType = ContainerTypes.typeOf(this.rowType);
        }

        @Override
        public void accept(final Object row) {
            if (mode == AS_IS) {
                if (firstNonNull == null) {
                    firstNonNull = row;
                }

                rows.add(row);

                if (row != null && !rowType.isInstance(row)) {
                    startConversion();
                }
            } else if (hasFailed()) {
                if (mode == SCALAR_FROM_MAP) {
                    validate(row);
                }
            } else {
                rows.add(row);
                convert(rows.size() - 1);

                if (hasFailed()) {
                    rows.clear();
                }
            }
        }

        List<Object> finish() {
            if (validationFailure != null) {
                throw validationFailure;
            }

            if (mode == SCALAR_FROM_MAP && failure == null && propName == NO_SINGLE_VALUE_PROP) {
                // No row has a value field: every row (all pending) is read by its _id.
                propName = _ID;

                for (int i = 0, size = rows.size(); i < size && failure == null; i++) {
                    final Object field = rows.get(i);
                    if (field instanceof final FailedId unreadable) {
                        throw unreadable.cause();
                    }
                    convertField(i, field);
                }
            }

            if (failure != null) {
                throw failure;
            }

            return rows;
        }

        private boolean hasFailed() {
            return failure != null || validationFailure != null;
        }

        private void startConversion() {
            try {
                // A BSON value type (Binary, Code, ...) is a single-value target although its Type reports a bean, as in readRow.
                // (So is a TimeZone, see isBeanRowType.)
                if (isBeanRowType(rowType, targetType) || targetType.isMap()) {
                    conversions = targetType.isBean() ? propConversions(targetType) : null;
                    decodesRows = convertsNativeRows(rowType);

                    // Select the factory only after a row needs conversion. An empty result never constructs a row.
                    if (targetType.isMap() && !BsonDocument.class.isAssignableFrom(rowType)) {
                        mapFactory = firstNonNull instanceof Document || RowContainers.needsMapFactory(rowType) ? RowContainers.mapFactory(rowType)
                                : size -> N.newMap(rowType.asSubclass(Map.class));
                    }

                    mode = BEAN_OR_MAP;
                } else if (firstNonNull instanceof Map) {
                    mode = SCALAR_FROM_MAP;
                } else if (targetType.isObjectArray() || targetType.isCollection()) {
                    mode = NOT_CONVERTIBLE;
                    // Name the row that just started the conversion (the last one kept): when the first non-null row is already a
                    // rowType instance (a Code for Code.class, a List for List.class), naming it reported a row of the requested
                    // type as the one that "cannot be converted" instead of the later row that is not of that type.
                    failure = new IllegalArgumentException(
                            "Cannot convert document: " + safeDescribe(rows.get(rows.size() - 1)) + " to class: " + ClassUtil.getCanonicalClassName(rowType));
                } else {
                    mode = SCALAR;
                }
            } catch (final RuntimeException e) {
                mode = NOT_CONVERTIBLE;
                failure = e;
            } finally {
                firstNonNull = null;
            }

            // The rows kept so far (all but the last one rowType instances or null) are converted like any later row.
            for (int i = 0, size = rows.size(); i < size; i++) {
                if (!hasFailed()) {
                    convert(i);
                } else if (mode == SCALAR_FROM_MAP) {
                    validate(rows.get(i));
                }
            }

            if (hasFailed()) {
                rows.clear();
            }
        }

        private void convert(final int index) {
            final Object row = rows.get(index);

            if (mode == SCALAR_FROM_MAP) {
                final boolean pending = propName == NO_SINGLE_VALUE_PROP;
                final String rowField = validate(row);

                if (validationFailure != null || row == null) {
                    return;
                }

                try {
                    final Map<?, ?> map = (Map<?, ?>) row;
                    // Use this row's own field object. The same name in a second IdentityHashMap can be a
                    // different String, and an id-only row may reject looking up another row's null key.
                    Object value;
                    if (rowField != NO_SINGLE_VALUE_PROP) {
                        if (map.size() > 1 && needsDocumentKeys(map)) {
                            // Validation leaves exactly two entries here. A wrapper can hide an access-ordered
                            // map, where get would move the selected field. Read its entry without touching _id.
                            final Iterator<? extends Map.Entry<?, ?>> entries = map.entrySet().iterator();
                            final Map.Entry<?, ?> first = entries.next();
                            value = (_ID.equals(first.getKey()) ? entries.next() : first).getValue();
                        } else {
                            value = map.get(rowField);
                        }
                    } else if (pending && !map.isEmpty()) {
                        value = needsDocumentKeys(map) ? map.values().iterator().next() : map.get(_ID);
                    } else {
                        value = null;
                    }
                    if (row instanceof BsonDocument && value instanceof final BsonValue field) {
                        value = decodedField(field, rowType);
                    }
                    rows.set(index, value == null ? NULL_FIELD : value);
                } catch (final RuntimeException e) {
                    // An id-only row is still provisional. Keep the failure in row order until we know
                    // whether _id is selected. A later projection makes this field irrelevant.
                    if (propName == NO_SINGLE_VALUE_PROP) {
                        rows.set(index, new FailedId(e));
                    } else {
                        failure = e;
                    }
                    return;
                }

                if (propName != NO_SINGLE_VALUE_PROP) {
                    // Earlier pending rows lack the projected field, even if they contained a non-null id.
                    if (pending) {
                        for (int i = 0; i < index && failure == null; i++) {
                            if (rows.get(i) != null) {
                                convertField(i, NULL_FIELD);
                            }
                        }
                    }

                    if (failure == null) {
                        convertField(index, rows.get(index));
                    }
                }

                return;
            }

            try {
                if (row != null) {
                    final Object source = decodesRows && row instanceof final BsonDocument document ? decodedRow(document, rowType) : row;
                    rows.set(index, mode == BEAN_OR_MAP ? convertBeanOrMapRow(source) : convertScalarRow(source));
                }
            } catch (final RuntimeException e) {
                failure = e;
            }
        }

        private Object convertBeanOrMapRow(final Object row) {
            if (rowType.isInstance(row) && !targetType.isMap()) {
                // Preserve bean subtype instances (e.g. AdminUser for User.class) when a later row
                // causes the collector to switch out of AS_IS mode. Map targets keep their copy-through-mapFactory
                // contract so mixed iterables consistently use the first row's factory.
                return row;
            }

            if (!(row instanceof Map) && !isBeanRow(row)) {
                // A BSON value (Binary, Code, BsonString, ...) or another single value (ByteBuffer, TimeZone, ...) has getters,
                // so it would be read as a bean of its own accessors: a Binary as the map {type, data}, or as an empty entity.
                // The message names the class, not the row: a row's toString may throw or overflow the stack, hiding this
                // rejection.
                throw new IllegalArgumentException("Cannot convert document of class " + ClassUtil.getCanonicalClassName(row.getClass()) + " to class: "
                        + ClassUtil.getCanonicalClassName(rowType));
            }

            // A MongoIterable may contain different Map implementations. Dispatch each row independently;
            // choosing the Document branch from the first row made later maps fail a cast.
            if (mapFactory == null && targetType.isMap()) {
                // A BsonDocument row type holds BsonValues: see toBsonDocumentRow.
                return toBsonDocumentRow(row instanceof final Map<?, ?> map ? map : Beans.beanToMap(row), rowType);
            } else if (targetType.isMap()) {
                final Map<?, ?> fields = row instanceof final Map<?, ?> map ? map : Beans.beanToMap(row);

                return fillMapRow(mapFactory.apply(fields.size()), fields, rowType);
            } else if (row instanceof final Map<?, ?> map) {
                return toEntity(map, rowType, conversions, false);
            } else {
                return Beans.copyAs(row, rowType);
            }
        }

        private Object convertScalarRow(final Object row) {
            if (rowType.isInstance(row)) {
                return row;
            }

            // Scalar rows (e.g. from a typed distinct/aggregate iterable) whose Java type differs from the requested
            // one: convert each row on its own, as MongoDB freely mixes BSON types (int32/int64) for the same field.
            if (!isScalarRow(row, rowType)) {
                throw new IllegalArgumentException("Cannot convert document: " + safeDescribe(row) + " to class: " + ClassUtil.getCanonicalClassName(rowType));
            }

            return convertBsonValue(row, rowType);
        }

        private String validate(final Object row) {
            if (validationFailure != null) {
                return NO_SINGLE_VALUE_PROP;
            }

            // The first row alone is not sufficient validation: aggregation/find results can have
            // heterogeneous shapes. Silently extracting one of several projected fields loses data.
            try {
                if (row != null && !(row instanceof Map)) {
                    throw new IllegalArgumentException(
                            "Cannot convert document: " + safeDescribe(row) + " to class: " + ClassUtil.getCanonicalClassName(rowType));
                }

                if (row instanceof final Map<?, ?> map) {
                    final String rowPropName = singleValuePropName(map, rowType);

                    if (rowPropName != NO_SINGLE_VALUE_PROP) {
                        if (propName == NO_SINGLE_VALUE_PROP) {
                            propName = rowPropName;
                        } else if (!Objects.equals(propName, rowPropName)) {
                            throw new IllegalArgumentException("Cannot convert documents with inconsistent scalar fields '" + propName + "' and '" + rowPropName
                                    + "' to class: " + ClassUtil.getCanonicalClassName(rowType));
                        }
                    }

                    return rowPropName;
                }
            } catch (final RuntimeException e) {
                validationFailure = e;
            }

            return NO_SINGLE_VALUE_PROP;
        }

        private void convertField(final int index, final Object field) {
            if (field == null) {
                return;
            }

            // Decide per row, not from one sample value: MongoDB freely mixes BSON types for the same field
            // (e.g. int32 and int64), so a later Integer must still be converted for a Long target.
            try {
                final Object value = field == NULL_FIELD ? null : field;

                if (rowType.isInstance(value)) {
                    rows.set(index, value);
                } else if ((value instanceof Collection || value instanceof Object[]) && RowContainers.needsCollectionFactory(rowType)) {
                    // toList reads a projected BSON array as one value. readRow and stream instead read each
                    // document field as a positional element, even when the field itself contains an array.
                    rows.set(index, projectedCollection(value, rowType, propName));
                } else {
                    rows.set(index, convertBsonValue(value, rowType));
                }
            } catch (final RuntimeException e) {
                failure = e;
            }
        }
    }

    private static Map<String, Object> beanFields(final Map<?, ?> fields, final Class<?> rowType) {
        if (fields instanceof final BsonDocument nativeRow) {
            if (!isBeanRowType(rowType)) {
                // Legacy scalar documents (e.g. CodeWithScope) have their own Java field readers.
                return decodedRow(nativeRow, rowType);
            }
            // Validate even unmapped fields, but let each property decide whether to decode its value.
            // Decoding the whole document would erase BsonNull and let JSON-looking BsonStrings
            // masquerade as documents. Raw BSON bytes cannot contain a reference cycle.
            if (!(nativeRow instanceof RawBsonDocument)) {
                checkAcyclicBsonValue(nativeRow, rowType);
            }
        }
        return documentFields(fields);
    }

    /**
     * Decodes a native row like the Document the driver returns by default. Its BsonValue fields would otherwise be read
     * through their getters, a BsonString as the text {@code {"value": "x"}} of a String property.
     */
    private static Document decodedRow(final BsonDocument row, final Class<?> rowType) {
        if (!(row instanceof RawBsonDocument)) {
            checkAcyclicBsonValue(row, rowType);
        }

        try (BsonReader reader = row.asBsonReader()) {
            return DOCUMENT_CODEC.decode(reader, DEFAULT_DECODER_CONTEXT);
        }
    }

    /**
     * Decodes the one selected field of a native row, see {@link #decodedRow}. A value the target accepts as it is stays
     * native. A BSON null is no value, as in a decoded document, unless the target is {@link BsonNull} or a supertype of it.
     * So is one inside an array read as a {@code BsonInt32[]}.
     */
    private static Object decodedField(final BsonValue field, final Class<?> rowType) {
        if (rowType.isInstance(field)) {
            return field;
        } else if (field.isNull()) {
            return null;
        }

        if (!holdsNativeValues(rowType)) {
            return decodedRow(new BsonDocument(_ID, field), rowType).get(_ID);
        } else if (field instanceof final BsonArray array && !BsonValue.class.isAssignableFrom(rowType)
                && !heldValueClass(rowType).isAssignableFrom(BsonNull.class) && array.contains(BsonNull.VALUE)) {
            final List<Object> values = new ArrayList<>(array);
            values.replaceAll(value -> value instanceof BsonNull ? null : value);
            return values;
        }

        return field;
    }

    /**
     * Decodes a native value for a property, element or map value of the declared {@code type}, so that it is converted
     * like the Java value the driver's Document holds for it. A {@code BSON null} becomes {@code null}.
     *
     * <p>A value the type accepts as it is stays native (an {@code Object} or {@code BsonValue} position). So does a
     * document or array read into a map, collection, object array or bean, and the content of a value wrapper: these are
     * converted one entry at a time, by the declared type of each entry, which may itself be a BSON class.</p>
     */
    private static Object decodedNativeValue(final Object value, final Type<?> type) {
        if (!(value instanceof final BsonValue nativeValue)) {
            return value;
        } else if (ValueWrappers.isObjectWrapperClass(type.javaType())) {
            // A stored null leaves a Nullable<Long> absent, unless the wrapper can hold the BsonNull itself.
            return nativeValue.isNull() && isDeclaredWrapper(type) && !unwrapValueWrappers(type).javaType().isAssignableFrom(BsonNull.class) ? null : value;
        }

        final boolean structure = nativeValue.isDocument() || nativeValue.isArray();
        if (!structure && !nativeValue.isNull()) {
            // Keep the BSON kind until document validation, including for a singleton list of beans.
            // Unwrapping a BsonString first would let JSON-looking text supply a document.
            final Type<?> target = TypedJson.singletonTarget(type);
            if (target != null && (Map.class.isAssignableFrom(target.javaType()) || isBeanRowType(target.javaType()))) {
                return value;
            } else if (target != null && nativeValue.isString() && (type.isCollection() || type.isObjectArray())
                    && !(target.javaType().isInstance(value) || holdsNativeValues(target.javaType()))) {
                // The text of a whole List<Long> ("[1, 2]", or "" for null) must be read before it is wrapped as one element.
                final String text = nativeValue.asString().getValue();
                if (text.isBlank() || text.stripLeading().startsWith("[")) {
                    return text;
                }
            }
        }
        return structure && (type.isMap() || type.isCollection() || type.isObjectArray() || type.isBean()) ? value : decodedField(nativeValue, type.javaType());
    }

    /**
     * Tells whether reading a row as {@code rowType} converts its field values. Only then is a {@link BsonDocument} row
     * decoded first. A type that a decoded document or list is itself an instance of, such as {@code Object}, takes the
     * native row as it is. A map class of one BSON type ({@code extends HashMap<String, BsonInt32>}) cannot: a field of
     * another numeric type or a BSON null has to be converted.
     */
    private static boolean convertsNativeRows(final Class<?> rowType) {
        return !acceptsDecodedContainers(rowType)
                && (!holdsNativeValues(rowType) || Map.class.isAssignableFrom(rowType) && !heldValueClass(rowType).isAssignableFrom(BsonNull.class));
    }

    /**
     * Tells whether {@code rowType} is a {@link BsonValue} class, or a map, collection or object array of such values or of
     * any value ({@code Map}, {@code List}, {@code Object[]}).
     */
    private static boolean holdsNativeValues(final Class<?> rowType) {
        final Class<?> valueClass = heldValueClass(rowType);

        return valueClass == Object.class || BsonValue.class.isAssignableFrom(valueClass);
    }

    /** The value class of a map, element class of a collection or object array, {@code Object} if unbound, else {@code rowType}. */
    private static Class<?> heldValueClass(final Class<?> rowType) {
        if (rowType == Multiset.class) {
            // A Collection whose Type is none: a native value for it is decoded as a whole.
            return rowType;
        } else if (Map.class.isAssignableFrom(rowType) || Collection.class.isAssignableFrom(rowType)) {
            final List<Type<?>> bound = boundTypeArguments(rowType);
            return bound.isEmpty() ? Object.class : bound.getLast().javaType();
        }

        return Object[].class.isAssignableFrom(rowType) ? rowType.getComponentType() : rowType;
    }

    /** Decodes the native rows of {@code rows} if {@code rowType} needs it. Returns the same list if there is none. */
    private static List<?> decodedRows(final List<?> rows, final Class<?> rowType) {
        if (!convertsNativeRows(rowType)) {
            return rows;
        }

        List<Object> decoded = null;
        int index = 0;

        for (final Object row : rows) {
            if (decoded == null && row instanceof BsonDocument) {
                decoded = copyRowPrefix(rows, index);
            }
            if (decoded != null) {
                decoded.add(row instanceof final BsonDocument document ? decodedRow(document, rowType) : row);
            }
            index++;
        }

        return decoded == null ? rows : decoded;
    }

    /**
     * Converts a single MongoDB {@link Document} row into an instance of {@code rowType}.
     *
     * <p>Routing rules based on {@code rowType}:</p>
     * <ul>
     *   <li>{@code null} or an object-array type &rarr; the row values are placed, one element per field in field order, into
     *       a new {@code Object[]} (component type derived from {@code rowType} when supplied). A value that is not an instance
     *       of the component type is converted to it by {@link #convertBsonValue(Object, Class)} (a {@link Date} of a
     *       {@code ZonedDateTime[]} or {@code LocalDate[]} row in UTC, an {@code Integer} of a {@code Long[]} row into a
     *       {@code Long}, an embedded document of a bean array row into a bean); a field holding a BSON array is one element
     *       too, so it fits only a row type whose elements accept a list (such as {@code Object[]} or {@code List[]}), and so is
     *       the {@code _id} (an {@code ObjectId} of an unprojected {@code find()} does not convert to a bean or map element:
     *       exclude it with a projection). A {@code String[]} or {@code CharSequence[]} row is not rejected: it receives each
     *       value's text (a date's ISO-8601 instant, an embedded document's or array's JSON, an {@code ObjectId}'s hex
     *       string). Any other row type keeps a value that already is an instance of its component type as decoded (an
     *       {@code Object[]} row every value, a {@code Comparable[]} row a date, number, {@code String} or {@code ObjectId});
     *       a value that is not (for {@code Comparable[]} an embedded document or array) is converted, which for a component
     *       type accepting text is the value's JSON text. A value that cannot be converted is rejected with {@link IllegalArgumentException}
     *       naming its field (an overflow keeps its {@link ArithmeticException}, and an embedded document of a row whose
     *       component type is an abstract bean class without a builder keeps the {@link UnsupportedOperationException} of that
     *       conversion). To read the elements of a single array field as the row, use {@link #toList(MongoIterable, Class)}.</li>
     *   <li>{@link BsonArray} or {@link RawBsonArray} &rarr; the row's values encoded through this class's codec registry (as when
     *       they are written); another {@code BsonArray} subclass is rejected with {@link IllegalArgumentException}.</li>
     *   <li>Another {@link Collection} type &rarr; a new collection of the row's values. A {@code SequencedCollection}
     *       preserves field order, and a {@code SequencedSet} keeps the first occurrence of each value.
     *       An {@code ArrayBlockingQueue} has capacity equal to the row size, at least one. A collection class that binds its
     *       element type itself ({@code LongList extends ArrayList<Long>}, {@code LongSet extends TreeSet<Long>}; also a generic
     *       class for what it fixes without its type parameters, {@code Fixed<T> extends ArrayList<Long>}, and a subclass of an
     *       inner class of a parameterized enclosing type, see the {@link MongoDBBase class description}) receives
     *       each value converted to that type before it is added (so a sorted one also accepts the int32 and int64 values
     *       MongoDB mixes for one field); a value that cannot be converted fails with the exception of that conversion (a
     *       {@link NumberFormatException} for the text {@code "x"} of a {@code LongSet}).</li>
     *   <li>{@link BsonDocument} or {@link RawBsonDocument} &rarr; the row encoded through this class's codec registry (as when
     *       it is written); another {@code BsonDocument} subclass is rejected with {@link IllegalArgumentException}.</li>
     *   <li>A {@link Map} type &rarr; a new map holding the row's fields. A {@code SequencedMap} preserves field order.
     *       An {@code ImmutableBiMap} rejects duplicate values and null keys or values. Other map types use
     *       {@code IntFunctions.ofMap(rowType)} and report a rejected null field with {@link IllegalArgumentException}.
     *       A map class that binds its key and value types itself
     *       ({@code LongMap extends LinkedHashMap<String, Long>}, an {@code @Entity} map subclass too; a generic class for what
     *       it fixes without its type parameters, see the {@link MongoDBBase class description}) holds the row's keys and
     *       values converted to them before insertion. Two fields mapping to the same key according to the target map are
     *       rejected with {@link IllegalArgumentException}. For an immutable collection or map type (such as {@code ImmutableList} or {@code ImmutableMap}) the filled collection or
     *       map is converted to that type.</li>
     *   <li>A bean class &rarr; delegated to {@link #toEntity(Document, Class)}; not a BSON value type with bean-like accessors
     *       ({@link Binary}, {@link Code}, {@link Symbol} or a {@link BsonValue} that is neither a document nor an array), which
     *       is a single value like the types of the next rule; nor {@link TimeZone}, a single value read from the text of its
     *       id (see {@link #convertBsonValue(Object, Class)}).</li>
     *   <li>Any other type when the row has at most one non-{@code _id} field &rarr; that field value is
     *       converted to {@code rowType} by {@link #convertBsonValue(Object, Class)}: binary payloads produce byte arrays or
     *       readable {@link ByteBuffer} values when requested, a {@link Date} requested as {@link LocalDate}, {@link LocalDateTime},
     *       {@link LocalTime}, {@link ZonedDateTime}, {@link OffsetDateTime}, {@link OffsetTime}, {@link Calendar} or
     *       {@link XMLGregorianCalendar} is read in UTC (so is a number requested as one of them other than {@code OffsetTime},
     *       as the instant of its epoch milliseconds; text is not: it uses the library's text conversion, which keeps the zone
     *       or offset ISO text states and reads the digits of epoch milliseconds, and for a {@code Calendar} or
     *       {@code XMLGregorianCalendar} date-time text that states no zone, in the JVM's default time zone; see the
     *       <a href="#date-time">class description</a>), and other values use {@code N.convert}. An {@code _id}-only row uses its id value.</li>
     * </ul>
     *
     * @param <T> the target type
     * @param row the document to convert; if {@code null}, the default value of {@code rowType} is returned
     *            (or {@code null} when {@code rowType} is {@code null})
     * @param rowType the target type, or {@code null} to produce an {@code Object[]}
     * @return the converted value
     * @throws IllegalArgumentException if {@code rowType} is a {@link Collection} or {@link Map} type that cannot be instantiated or that
     *         rejects a field value (a {@code null} value in an {@code ArrayDeque} or {@code ConcurrentHashMap}, or values a {@code TreeSet}
     *         cannot compare, for example), if two fields become the same map key, if a bean {@code rowType} cannot be populated
     *         from the row, if a scalar target is requested for a row with multiple non-{@code _id} fields, if
     *         {@code rowType} is a {@code BsonArray} or {@code BsonDocument} subclass other than {@link RawBsonArray} and
     *         {@link RawBsonDocument}, or if a field value cannot be converted to {@code rowType} (or to the component type of an
     *         object-array {@code rowType}, or to a property of a bean {@code rowType}; a value that cannot be read as a
     *         {@code java.time} class with the {@link DateTimeException} as its cause)
     * @throws ArrayStoreException if {@code rowType} is a reference-array type and a row value converted to its component type is
     *         still not an instance of it
     * @throws CodecConfigurationException if {@code rowType} is {@link BsonDocument}, {@link RawBsonDocument}, {@link BsonArray},
     *         {@link RawBsonArray}, a {@link BsonValue}, {@link Binary}, {@link Code} or {@link Symbol} class (or a subclass of one), or
     *         an entity with a property, element or record component of such a class, and a value has no usable codec (for example a
     *         {@code UUID} read as a {@code Binary}, since this class's codec registry specifies no UUID representation)
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing the requested collection, map, or bean, adding row values, or invoking a bean accessor fails
     */
    protected static <T> T readRow(final Document row, final Class<T> rowType)
            throws IllegalArgumentException, ArrayStoreException, CodecConfigurationException, RuntimeException {
        if (row == null) {
            return rowType == null ? null : N.defaultValueOf(rowType);
        }

        final Type<?> targetType = rowType == null ? null : ContainerTypes.typeOf(rowType);
        final int columnCount = row.size();

        if (targetType == null || targetType.isObjectArray()) {
            final Class<?> componentType = rowType == null ? Object.class : rowType.getComponentType();
            final Object[] a = rowType == null ? new Object[columnCount] : N.newArray(componentType, columnCount);
            int idx = 0;

            for (final Map.Entry<String, Object> entry : row.entrySet()) {
                a[idx++] = toPositionalElement(entry.getKey(), entry.getValue(), componentType);
            }

            // The legacy null row type always denotes Object[]. Otherwise check the declared component type.
            @SuppressWarnings("unchecked")
            final T result = rowType == null ? (T) a : rowType.cast(a);
            return result;
        } else if (BsonArray.class.isAssignableFrom(rowType)) {
            return rowType.cast(toBsonArrayRow(row, rowType));
        } else if (targetType.isCollection()) {
            final Collection<Object> c = RowContainers.newCollection(rowType, columnCount);

            // A collection class can bind its element type (LongList extends ArrayList<Long>). Convert before adding: a sorted
            // class (LongSet extends TreeSet<Long>) cannot compare the Integer and Long values MongoDB mixes for one field.
            final List<Type<?>> bound = boundTypeArguments(rowType);
            final Type<?> elementType = bound.size() == 1 ? bound.get(0) : null;
            final java.lang.reflect.Type elementReflectType = elementType == null ? null : boundReflectArgument(rowType, 0);

            final ReadPath elementPath = c instanceof Set ? ReadPath.KEY : null;
            for (final Map.Entry<String, Object> entry : row.entrySet()) {
                final Object element = elementType == null ? entry.getValue()
                        : toDeclaredElement(positionalField(entry.getValue(), elementType.javaType()), elementType, elementReflectType, elementPath);
                addRowValue(c, entry.getKey(), element);
            }

            return RowContainers.finish(c, rowType);
        } else if (BsonDocument.class.isAssignableFrom(rowType)) {
            return rowType.cast(toBsonDocumentRow(row, rowType));
        } else if (targetType.isMap()) {
            return fillMapRow(RowContainers.mapFactory(rowType).apply(columnCount), row, rowType);
        } else if (isBeanRowType(rowType, targetType)) {
            // Not for Binary, Code, ... or TimeZone, which look like beans but are single values.
            return toEntity(row, rowType);
        } else {
            final String propName = singleValuePropName(row, rowType);

            return convertBsonValue(row.get(propName == NO_SINGLE_VALUE_PROP ? _ID : propName), rowType);
        }
    }

    // A native BSON null is a missing value for BsonString and other specific BSON types. A BsonValue or Object
    // position can preserve it, just as a projected single field does.
    private static Object positionalField(final Object value, final Class<?> type) {
        return value instanceof BsonNull && BsonValue.class.isAssignableFrom(type) && !type.isInstance(value) ? null : value;
    }

    /**
     * Reads the fields {@code columns} for a positional row type holding BSON values ({@code BsonInt32[]}, a class extending
     * {@code ArrayList<BsonInt32>}). Each value is converted as {@link #readRow(Document, Class)} converts it, but stays under
     * its name.
     *
     * <p><b>WHY:</b> without selected names the Dataset takes its columns from the first row, and an array or a collection
     * names none. A {@code Set} row would also merge equal values.</p>
     *
     * @param columns the field names of the first row, each a literal key. A missing field is {@code null}, and other fields
     *        are ignored without being converted, as when a Dataset reads maps
     */
    private static Document namedBsonRow(final Document row, final Collection<String> columns, final Class<?> rowType) throws IllegalArgumentException {
        final Document named = new Document();

        if (rowType.isArray()) {
            for (final String name : columns) {
                named.put(name, toPositionalElement(name, row.get(name), rowType.getComponentType()));
            }
        } else {
            final Type<?> elementType = boundTypeArguments(rowType).getLast();
            final java.lang.reflect.Type elementReflectType = boundReflectArgument(rowType, 0);
            final ReadPath elementPath = Set.class.isAssignableFrom(rowType) ? ReadPath.KEY : null;

            for (final String name : columns) {
                named.put(name, toDeclaredElement(positionalField(row.get(name), elementType.javaType()), elementType, elementReflectType, elementPath));
            }
        }

        return named;
    }

    /** Returns the element that the field {@code name} supplies to an object-array row of {@code componentType}. */
    private static Object toPositionalElement(final String name, final Object fieldValue, final Class<?> componentType) throws IllegalArgumentException {
        final Object value = positionalField(fieldValue, componentType);

        // A decoded value rarely has the component class of a typed array (a date for a LocalDate[], an int32 for a
        // Long[]). Convert it like a single value of that class.
        return value == null || componentType.isInstance(value) ? value : toPositionalValue(name, value, componentType);
    }

    /**
     * Converts the value of the field {@code name} of a document read as an object-array row (positionally) to the array's
     * {@code componentType}, by {@link #convertBsonValue(Object, Class)}.
     *
     * @throws IllegalArgumentException if the value cannot be converted (a BSON array field of a {@code ZonedDateTime[]} row, for
     *         example: the row holds one element per field, not the field's elements; or an {@code ObjectId} {@code _id} of a bean
     *         array row), naming the field, with the conversion's exception (also a {@link ParsingException}) as the cause
     */
    private static Object toPositionalValue(final String name, final Object value, final Class<?> componentType) throws IllegalArgumentException {
        try {
            return convertBsonValue(value, componentType);
        } catch (final IllegalArgumentException | DateTimeException | ParsingException e) {
            // The conversion's own message says neither which field did not fit nor that the row is read by position. An
            // overflow (ArithmeticException) keeps its documented type.
            throw new IllegalArgumentException("Field (" + name + ", " + safeDescribe(value) + ") cannot be converted to the component type "
                    + ClassUtil.getCanonicalClassName(componentType) + " of a positional array row (one element per field)", e);
        }
    }

    /**
     * Adds the value of the field {@code name} to the row collection {@code c}.
     *
     * @throws IllegalArgumentException if {@code c} rejects the value (a {@code null} value in an {@code ArrayDeque},
     *         {@code ArrayBlockingQueue} or {@code ConcurrentLinkedQueue} row, or values that a {@code TreeSet} row cannot compare, for
     *         example), naming the field, with the collection's exception as the cause
     */
    private static void addRowValue(final Collection<Object> c, final String name, final Object value) throws IllegalArgumentException {
        try {
            c.add(value);
        } catch (final NullPointerException | ClassCastException e) {
            // Name the field, as the other adapters' row readers do.
            throw new IllegalArgumentException(
                    "Field (" + name + ", " + safeDescribe(value) + ") is not accepted by the row collection " + ClassUtil.getCanonicalClassName(c.getClass()),
                    e);
        }
    }

    /**
     * Puts the value of the field {@code name} into the row map {@code map}.
     *
     * @throws IllegalArgumentException if {@code map} rejects a {@code null} key or value (a {@code ConcurrentHashMap} or
     *         {@code Hashtable} row, for example), naming the field, with the map's exception as the cause
     */
    private static void putRowValue(final Map<Object, Object> map, final Object name, final Object value) throws IllegalArgumentException {
        try {
            map.put(name, value);
        } catch (final NullPointerException e) {
            // As in addRowValue. A ClassCastException (a TreeMap row with incompatible keys) keeps its documented type.
            throw new IllegalArgumentException("Field (" + safeDescribe(name) + ", " + safeDescribe(value) + ") is not accepted by the row map "
                    + ClassUtil.getCanonicalClassName(map.getClass()), e);
        }
    }

    /** Converts declared keys and values before inserting them into a map that may compare or check their types. */
    private static <T> T fillMapRow(final Map<Object, Object> map, final Map<?, ?> fields, final Class<T> rowType) {
        final List<Type<?>> bound = boundTypeArguments(rowType);

        if (bound.size() != 2 || bound.get(0).javaType() == String.class && bound.get(1).javaType() == Object.class && fields instanceof Document) {
            putRowValues(map, fields);
        } else {
            final java.lang.reflect.Type keyType = boundReflectArgument(rowType, 0);
            final java.lang.reflect.Type valueType = boundReflectArgument(rowType, 1);
            final ReadPath valuePath = RowContainers.isBiMap(rowType) ? ReadPath.KEY : null;

            for (final Map.Entry<?, ?> field : fields.entrySet()) {
                final Object key = toDeclaredElement(field.getKey(), bound.get(0), keyType, ReadPath.KEY);
                final Object value = toDeclaredElement(field.getValue(), bound.get(1), valueType, valuePath);
                putRowValue(map, key, value);
            }
        }

        // The target comparator can equate distinct document fields even when the conversion keeps both keys.
        if (map.size() != fields.size()) {
            throw new IllegalArgumentException("Converted map keys collide for " + ClassUtil.getCanonicalClassName(rowType));
        }

        return RowContainers.finish(map, rowType);
    }

    /**
     * Copies the fields of {@code row} into the new row map {@code map} with {@link Map#putAll(Map)}.
     *
     * @throws IllegalArgumentException if {@code map} rejects a {@code null} key or value (see
     *         {@link #putRowValue(Map, Object, Object)}), naming the field, with the map's exception as the cause
     */
    private static void putRowValues(final Map<Object, Object> map, final Map<?, ?> row) throws IllegalArgumentException {
        try {
            // putAll keeps the copy semantics of the requested map type (BasicDBObject turns each key into its String form).
            map.putAll(row);
        } catch (final NullPointerException e) {
            // Only on this failure path: refill field by field, which names the field the map rejects.
            for (final Map.Entry<?, ?> entry : row.entrySet()) {
                putRowValue(map, entry.getKey(), entry.getValue());
            }

            throw e;
        }
    }

    /**
     * Returns the sole non-{@code _id} property name (possibly {@code null} when a Map holds a {@code null} key), or
     * {@link #NO_SINGLE_VALUE_PROP} for an {@code _id}-only or empty row. Using a dedicated sentinel distinguishes an
     * {@code _id}-only row from a row whose non-{@code _id} key is {@code null}, so a second non-{@code _id} key is still rejected.
     *
     * @throws IllegalArgumentException if the row contains multiple projected value fields or duplicate id fields
     */
    private static String singleValuePropName(final Map<?, ?> row, final Class<?> rowType) throws IllegalArgumentException {
        String propName = NO_SINGLE_VALUE_PROP;
        boolean hasId = false;

        for (final Object key : row.keySet()) {
            final String candidate = (String) key;
            if (_ID.equals(candidate)) {
                // Equal String keys can coexist in an identity map. Picking one id would lose data.
                if (hasId) {
                    throw new IllegalArgumentException("Duplicate _id fields in a single-value row");
                }
                hasId = true;
            } else if (propName != NO_SINGLE_VALUE_PROP) {
                throw new IllegalArgumentException("Cannot convert document with multiple non-_id fields to single-value type "
                        + ClassUtil.getCanonicalClassName(rowType) + ": " + safeDescribe(row));
            } else {
                propName = candidate;
            }
        }

        return propName;
    }

    /** A BSON scalar can have bean-style getters. Allow only its defined scalar conversions. */
    private static boolean isScalarRow(final Object row, final Class<?> target) {
        // An already decoded row may be followed by the native BSON form of the same value.
        // Reject incompatible rows here so the diagnostic names the offending row.
        if (row instanceof Binary) {
            return target == byte[].class || target == ByteBuffer.class || Binary.class.isAssignableFrom(target) || BsonValue.class.isAssignableFrom(target);
        }
        if (row instanceof Code || row instanceof Symbol || row instanceof TimeZone) {
            return target.isInstance(row) || BsonValue.class.isAssignableFrom(target) || row instanceof Code && Code.class.isAssignableFrom(target)
                    || row instanceof Symbol && Symbol.class.isAssignableFrom(target);
        }
        if (row instanceof BsonValue && !(row instanceof Map || row instanceof Collection)) {
            // convertBsonValue validates BSON targets, including numeric range and binary subtype.
            // Falling back to arbitrary bean conversion can turn a BsonString into a JSON object.
            if (isBsonValueClass(target) || row instanceof BsonRegularExpression && target == Pattern.class
                    || row instanceof BsonTimestamp && target == BSONTimestamp.class
                    || (row instanceof BsonNumber || row instanceof BsonString) && target == Decimal128.class) {
                return true;
            }

            // Also for a BSON value without getters: the text of a BsonObjectId or BsonNull would be its debug form.
            return false;
        }

        final Type<?> type = N.typeOf(row.getClass());
        return !(type.isBean() || type.isMap() || type.isCollection() || type.isObjectArray());
    }

    /**
     * Returns {@code true} when {@code rowType} is read as a bean: a bean {@code Type} that is not a BSON value class such as
     * {@link Binary}, nor {@link TimeZone} or a subclass of it, which is a single value read from its id like the BSON value
     * classes (its bean {@code Type} of the accessor pairs {@code getID}/{@code setID} and
     * {@code getRawOffset}/{@code setRawOffset} cannot be instantiated: a document read as a {@code TimeZone} bean failed with
     * "Can't create instance for abstract class", as a {@code SimpleTimeZone} one with "No all arguments constructor found").
     */
    private static boolean isBeanRowType(final Class<?> rowType) {
        return isBeanRowType(rowType, ContainerTypes.typeOf(rowType));
    }

    static boolean isBeanRowType(final Class<?> rowType, final Type<?> type) {
        return type.isBean() && !isBsonValueClass(rowType) && !TimeZone.class.isAssignableFrom(rowType);
    }

    /**
     * Returns {@code true} when {@code row} is a bean whose properties can be read with {@code Beans.beanToMap} or
     * {@code Beans.copyAs}: a {@link Beans#isBeanClass(Class) bean class} instance that is neither a {@link Map} nor a BSON value type.
     * {@code Beans.isBeanClass} is true for {@link Binary}, {@link Code}, {@link Symbol} and {@link BsonValue} classes such as
     * {@code BsonBinary} or {@code BsonString} (they have getters), but such a value is a single scalar: reading it as a bean
     * turned a {@code Binary} row into a {@code {type: 0, data: [...]}} map, or copied it into an empty target bean. Nor is
     * any other class {@link #isBeanRowType(Class)} reads as a single value: a {@link TimeZone}, or a class whose {@code Type}
     * is a value type of its own although it has getters and setters ({@link ByteBuffer}, {@link GregorianCalendar},
     * {@code Holder}, {@code MutableBoolean}, ...; see {@link #isSingleValueBeanClass(Class)}), which became the map of its
     * accessors ({@code {limit, position}}, {@code {ID, rawOffset}}).
     */
    private static boolean isBeanRow(final Object row) {
        return !(row instanceof Map) && !isBsonValueType(row) && Beans.isBeanClass(row.getClass()) && isBeanRowType(row.getClass());
    }

    /**
     * Returns {@code true} when {@code value} is a BSON value type with bean-like accessors ({@link Binary}, {@link Code},
     * {@link Symbol} or a {@link BsonValue}), which the Dataset and scalar conversions treat as a single value. A
     * {@code BsonDocument} (a Map) and a {@code BsonArray} (a List) are containers, not values.
     */
    private static boolean isBsonValueType(final Object value) {
        return value instanceof Binary || value instanceof Code || value instanceof Symbol
                || (value instanceof BsonValue && !(value instanceof Map || value instanceof Collection));
    }

    /**
     * Only use a map's own lookup when it compares names like BSON. A comparator or identity
     * policy can be hidden by a wrapper such as Collections.unmodifiableMap. A get on an
     * access-ordered LinkedHashMap changes the source's field order, so snapshot that class too.
     */
    private static boolean needsDocumentKeys(final Map<?, ?> row) {
        final Class<?> cls = row.getClass();
        return !(row instanceof Document) && cls != HashMap.class && cls != BasicBSONObject.class && cls != BasicDBObject.class;
    }

    /**
     * Exposes a read-only view for document lookups, including legacy binary, code and time zone fields.
     * An identity or comparator map can miss an equal key or match a different one. A lookup on an
     * access-ordered map can even change the order of later positional reads.
     */
    private static Map<String, Object> documentFields(final Map<?, ?> fields) {
        if (needsDocumentKeys(fields)) {
            return documentRow(fields);
        }

        // The caller only reads these fields. A non-string name fails at the point where the mapper reads it.
        @SuppressWarnings("unchecked")
        final Map<String, Object> view = (Map<String, Object>) fields;
        return view;
    }

    /** Restores BSON field-name equality when the source uses identity or a custom key comparator. */
    @SuppressWarnings("unchecked")
    private static Document documentRow(final Map<?, ?> row) {
        if (row instanceof final Document doc) {
            return doc;
        }

        final Document copy = new Document((Map<String, Object>) row);
        if (copy.size() != row.size()) {
            throw new IllegalArgumentException("Duplicate document field names");
        }

        return copy;
    }

    /**
     * Returns {@code row} as a {@link BsonDocument} row type: a {@code BsonDocument} or a {@link RawBsonDocument}, encoded
     * through {@link #codecRegistry} as a {@link Document} holding the same values is written.
     *
     * <p><b>WHY:</b> a {@code BsonDocument} is a {@code Map<String, BsonValue>}, so filling one like any other map row type put
     * the decoded Java values (an {@code ObjectId}, a {@code String}) into it, which failed with {@code ClassCastException}
     * ("ObjectId cannot be cast to BsonValue"), and a {@code RawBsonDocument} (immutable, no no-arg constructor) could not be
     * created at all.</p>
     *
     * @throws IllegalArgumentException if {@code rowType} is another {@code BsonDocument} subclass
     * @throws CodecConfigurationException if a value has no usable codec (for example a {@code UUID}, since this registry
     *         specifies no UUID representation)
     */
    private static Object toBsonDocumentRow(final Map<?, ?> row, final Class<?> rowType) throws IllegalArgumentException, CodecConfigurationException {
        final Document doc = documentRow(row);

        if (rowType == BsonDocument.class) {
            checkAcyclicBsonValue(doc, rowType);
            final BsonDocument result = new BsonDocument();
            DOCUMENT_CODEC.encode(new BsonDocumentWriter(result), doc, DEFAULT_ENCODER_CONTEXT);
            return result;
        } else if (rowType == RawBsonDocument.class) {
            checkAcyclicBsonValue(doc, rowType);
            return new RawBsonDocument(doc, DOCUMENT_CODEC);
        }

        throw new IllegalArgumentException("Cannot read a document as " + ClassUtil.getCanonicalClassName(rowType)
                + ": the supported BsonDocument row types are BsonDocument and RawBsonDocument");
    }

    /**
     * Returns the values of {@code row}, in order, as a {@link BsonArray} row type: a {@code BsonArray} or a {@link RawBsonArray},
     * encoded through {@link #codecRegistry} as a {@link Document} field holding a list of the same values is written (as
     * {@link #toBsonDocumentRow(Map, Class)} encodes a document row).
     *
     * <p><b>WHY:</b> a {@code BsonArray} is a {@code List<BsonValue>}, so filling one like any other collection row type put the
     * decoded Java values into it, which failed with a bare {@code ClassCastException} ("Integer cannot be cast to BsonValue"),
     * and a {@code RawBsonArray} (immutable, no no-arg constructor) could not be created at all.</p>
     *
     * @throws IllegalArgumentException if {@code rowType} is another {@code BsonArray} subclass
     * @throws CodecConfigurationException if a value has no usable codec (for example a {@code UUID}, since this registry
     *         specifies no UUID representation)
     */
    private static Object toBsonArrayRow(final Document row, final Class<?> rowType) throws IllegalArgumentException, CodecConfigurationException {
        final Document holder = new Document(_ID, row.values());

        if (rowType == BsonArray.class) {
            checkAcyclicBsonValue(row, rowType);
            final BsonDocument result = new BsonDocument();
            DOCUMENT_CODEC.encode(new BsonDocumentWriter(result), holder, DEFAULT_ENCODER_CONTEXT);
            return result.get(_ID);
        } else if (rowType == RawBsonArray.class) {
            checkAcyclicBsonValue(row, rowType);
            // A RawBsonDocument reads an array field as a RawBsonArray over its own bytes.
            return new RawBsonDocument(holder, DOCUMENT_CODEC).get(_ID);
        }

        throw new IllegalArgumentException(
                "Cannot read a document as " + ClassUtil.getCanonicalClassName(rowType) + ": the supported BsonArray row types are BsonArray and RawBsonArray");
    }

    /**
     * Tells whether the embedded document {@code map} can be read as the bean-like BSON class {@code targetType} ({@link Binary},
     * {@link Code}, {@link Symbol}, ...; never a {@link BsonValue} class): it is not empty, and every entry is a non-null value of
     * one of that class's properties, such as {@code {code: "x"}} for {@code Code}.
     */
    private static boolean isBsonValueBeanDocument(final Map<?, ?> map, final Class<?> targetType) {
        if (map.isEmpty()) {
            return false;
        }

        final ParserUtil.BeanInfo beanInfo = ParserUtil.getBeanInfo(targetType);

        for (final Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof final String key) || entry.getValue() == null || beanInfo.getPropInfo(key) == null) {
                return false;
            }
        }

        return true;
    }

    /**
     * Returns {@code true} when {@code cls} is one of the {@link #isBsonValueType(Object) BSON value types}: requested as a row
     * type, it is a single value read from a document's sole field, although most of these classes report a bean {@code Type}.
     */
    static boolean isBsonValueClass(final Class<?> cls) {
        return Binary.class.isAssignableFrom(cls) || Code.class.isAssignableFrom(cls) || Symbol.class.isAssignableFrom(cls)
                || (BsonValue.class.isAssignableFrom(cls) && !(Map.class.isAssignableFrom(cls) || Collection.class.isAssignableFrom(cls)));
    }

    /**
     * Returns {@code true} when {@code cls} is a user subclass of {@link Binary}, {@link Code} or {@link Symbol} (not one of the
     * driver's own classes, {@code CodeWithScope} included), which has no driver codec: {@link GeneralCodec} writes it as its
     * nearest superclass, so a Document holds that superclass's value for it, converted by
     * {@link #convertBsonValue(Object, Class)}.
     */
    private static boolean isUserBsonValueSubclass(final Class<?> cls) {
        return (Binary.class.isAssignableFrom(cls) || Code.class.isAssignableFrom(cls) || Symbol.class.isAssignableFrom(cls)) && cls != Binary.class
                && cls != Code.class && cls != CodeWithScope.class && cls != Symbol.class;
    }

    /**
     * Resolves selected names once per run of the same bean class. Dataset's default binding can select
     * the same property twice for columns such as UPC and upc, and it does not know Mongo's id mapping.
     * Only affected rows need a positional array. This also allows selecting both a column and its Java
     * property name without renaming two Dataset columns to the same name.
     */
    private static final class BeanProjection {
        private final Collection<String> names;
        private Class<?> lastType;
        /** The property of {@link #lastType} for each name (null for an unknown name), or null when that class is no bean. */
        private PropInfo[] properties;
        /** Whether Dataset's own binding would read another property for one of the names. */
        private boolean remapped;

        BeanProjection(final Collection<String> names) {
            this.names = names;
        }

        Object project(final Object row) {
            if (row == null || N.isEmpty(names)) {
                return row;
            }
            if (lastType != row.getClass()) {
                resolve(row.getClass());
            }
            if (!remapped) {
                return row;
            }

            final Object[] values = new Object[properties.length];
            for (int i = 0; i < properties.length; i++) {
                if (properties[i] != null) {
                    values[i] = properties[i].getPropValue(row);
                }
            }
            return values;
        }

        /**
         * Returns the selected values of a bean row by column name, for a map target. {@code Beans.beanToMap} keys them by Java
         * property name only, which loses the columns selected as {@code _id}, by {@code @Column} name or by an alias.
         */
        Map<String, Object> toMap(final Object bean) {
            if (lastType != bean.getClass()) {
                resolve(bean.getClass());
            }

            final Map<String, Object> fields = N.newLinkedHashMap(properties.length);
            int i = 0;
            for (final String name : names) {
                final PropInfo property = properties[i++];
                if (property != null) {
                    fields.put(name, property.getPropValue(bean));
                }
            }
            return fields;
        }

        private void resolve(final Class<?> cls) {
            lastType = cls;
            properties = null;
            remapped = false;
            if (!isBeanRowType(cls)) {
                return;
            }

            final ParserUtil.BeanInfo info = ParserUtil.getBeanInfo(cls);
            final PropInfo[] resolved = new PropInfo[names.size()];
            properties = resolved;
            boolean changed = false;
            int i = 0;
            for (final String name : names) {
                if (N.isEmpty(name)) {
                    return; // let Dataset report the invalid column name
                }

                PropInfo property = DottedPaths.property(info, name);
                if (_ID.equals(name)) {
                    final ObjectIdSetter setter = getObjectIdSetter(cls);
                    final PropConversions conversions = info.isImmutable ? propConversions(N.typeOf(cls)) : null;
                    final String id = setter != null ? setter.beanPropName() : conversions == null ? null : conversions.idPropName();
                    if (id != null) {
                        property = info.getPropInfo(id);
                    }
                }
                changed |= property != info.getPropInfo(name);
                resolved[i++] = property;
            }
            remapped = changed;
        }
    }

    /**
     * Preserve ordinary rows by reference. Without a driver Document, the Dataset reads maps
     * directly by key and treats Binary, Code and other BSON scalars as beans of their accessors.
     */
    private static List<?> normalizeDatasetRows(final List<?> rows, final Collection<String> selectPropNames, final Object firstRow) {
        final BeanProjection projection = new BeanProjection(selectPropNames);
        List<Object> normalized = null;
        int index = 0;

        for (final Object row : rows) {
            final Object value = row instanceof final Map<?, ?> map ? documentFields(map) : projection.project(asDatasetRow(row, selectPropNames, firstRow));
            if (value != row && normalized == null) {
                normalized = copyRowPrefix(rows, index);
            }
            if (normalized != null) {
                normalized.add(value);
            }
            index++;
        }
        return normalized == null ? rows : normalized;
    }

    /**
     * Returns the row the Dataset should read for a scalar position in {@code extractData}: any row other than a BSON value
     * type is returned as-is, while a {@link #isBsonValueType(Object) BSON value} is wrapped as the one-column map
     * {@code {<column>: value}}. The Dataset reads a scalar row into its single column, but {@code Beans.isBeanClass} is true
     * for {@link Binary}, {@link Code}, {@link Symbol} and the {@link BsonValue} classes, so passed as-is such a value would be
     * read as a bean of its own properties and leave the column {@code null}. So is any other single value with getters that
     * {@link #isBeanRow(Object)} does not read as a bean ({@link TimeZone}, {@link ByteBuffer}, {@code Holder}, ...).
     *
     * @param row the input row, possibly null
     * @param selectPropNames the selected column names, or null/empty when they are taken from {@code firstRow}
     * @param firstRow the first non-null row, whose keys or bean properties name the columns when {@code selectPropNames} is empty
     * @return {@code row}, or the one-column map holding a BSON value or other single-value row
     * @throws IllegalArgumentException if {@code row} is such a value and the Dataset has more (or fewer) than one column, as for any
     *         other scalar row
     */
    private static Object asDatasetRow(final Object row, final Collection<String> selectPropNames, final Object firstRow) throws IllegalArgumentException {
        return isBsonValueType(row) || isSingleValueBeanRow(row) ? asSingleColumnRow(row, selectPropNames, firstRow) : row;
    }

    /** Tells whether {@code row} is a non-Map value with bean accessors that {@link #isBeanRow(Object)} reads as a single value. */
    private static boolean isSingleValueBeanRow(final Object row) {
        // An @Entity collection still supplies one element per selected column.
        return row != null && !(row instanceof Collection || row instanceof Map) && Beans.isBeanClass(row.getClass()) && !isBeanRowType(row.getClass());
    }

    /**
     * Returns the one-column map {@code {<column>: row}} holding {@code row} as the single cell of a Dataset row, the column
     * being the sole selected one or, without {@code selectPropNames}, the sole key or bean property of {@code firstRow}.
     *
     * @param row the cell value, possibly {@code null} (a {@code null} field value of a single-cell or BSON value row type)
     * @throws IllegalArgumentException if the Dataset has more (or fewer) than one column
     */
    private static Object asSingleColumnRow(final Object row, final Collection<String> selectPropNames, final Object firstRow) throws IllegalArgumentException {
        final Collection<?> columnNames = N.notEmpty(selectPropNames) ? selectPropNames
                : firstRow instanceof final Map<?, ?> map ? map.keySet() : isBeanRow(firstRow) ? Beans.getPropNameList(firstRow.getClass()) : null;

        if (columnNames != null && columnNames.size() == 1) {
            return new Document((String) columnNames.iterator().next(), row);
        }

        final String valueClassName = row == null ? "null" : ClassUtil.getCanonicalClassName(row.getClass());
        if (columnNames == null) {
            throw new IllegalArgumentException(
                    "Cannot read a single " + valueClassName + " value without selectPropNames: a scalar row needs exactly one selected column");
        }

        throw new IllegalArgumentException(
                "Cannot read a single " + valueClassName + " value against the columns " + columnNames + ": a scalar row needs exactly one column");
    }

    /**
     * Reads a Map row of {@code extractData} for a row type that is no single-value row type (see
     * {@link #readsSingleValueRows(Class, List)}): a bean, an array or collection, or a scalar type such as {@code String}
     * or {@code Integer}. For an array, collection or scalar row type with {@code selectPropNames}, the row is first reduced to
     * the selected fields, in their order (a missing one as {@code null}, a dotted name read through the embedded documents,
     * see {@link #selectedValue(Map, String)}); the row is then read by {@link #readRow(Document, Class)} (a bean by
     * {@link #toEntity(Document, Class)}, an array or collection row positionally, a scalar row type as the value of the
     * row's sole field, which needs exactly one selected column, also for a {@code null} value). A {@code null} result stays a
     * {@code null} row. A BSON value read for a scalar row type (a {@code BsonTimestamp} as a {@code Comparable}), and an
     * embedded document or array read as one, is the single cell of its row (see
     * {@link #asSingleColumnRow(Object, Collection, Object)}), which the Dataset would otherwise read as a bean of its own
     * accessors or as a row of its own keys or elements; any other result is the row as it is.
     *
     * @param row the row to read, possibly {@code null}
     * @param rowType the requested row type
     * @param beanRows whether the target type is a bean
     * @param selectPropNames the selected column names, or null/empty when they are taken from {@code firstRow}
     * @param firstRow the first non-null row of the result
     * @return the row for the Dataset
     * @throws IllegalArgumentException if the row cannot be read as {@code rowType}, or a BSON value, embedded document or array
     *         read from it does not fit a single column
     */
    private static Object readDatasetRow(final Document row, final Class<?> rowType, final boolean beanRows, final Collection<String> selectPropNames,
            final Object firstRow) throws IllegalArgumentException {
        Document source = row;

        // extractData checks for duplicate column names and row types that cannot retain column order.
        if (row != null && !beanRows && N.notEmpty(selectPropNames)) {
            // WHY: readRow places a document's fields positionally in the document's own key order, whatever the order and
            // number of the selected names, and reads a scalar row type from the document's sole field, whatever its name. Give
            // it the selected fields only, in their order (a missing one as null).
            source = new Document();

            for (final String propName : selectPropNames) {
                source.put(propName, selectedValue(row, propName));
            }
        }

        final Object value = readRow(source, rowType);

        if (row != null && N.size(selectPropNames) > 1 && isSingleCellRowType(rowType)) {
            // Rejected whatever the value: a null one would become a null row, hiding the other selected columns' values.
            return asSingleColumnRow(value, selectPropNames, firstRow);
        } else if (value == null) {
            return null;
        } else if ((value instanceof Map || value instanceof Collection || value instanceof Object[] || rowType.isArray() && N.notEmpty(selectPropNames))
                && isSingleCellRowType(rowType)) {
            // The Dataset reads a Map as a row of its own keys and a list or an array (int[] too) as a positional row: the single
            // cell holds the whole value.
            return asSingleColumnRow(value, selectPropNames, firstRow);
        }

        return asDatasetRow(value, selectPropNames, firstRow);
    }

    /**
     * Tells whether {@code extractData} reads the rows for {@code rowType} into the one column of a single-value Dataset, see
     * {@link #extractSingleValueData(Collection, List, Class)}: a {@link #isBsonValueClass(Class) BSON value class}
     * ({@link Binary}, {@code BsonString}, {@code BsonInt32}, ...) or a {@link #isSingleValueBeanClass(Class) single-value class
     * Beans.isBeanClass accepts} ({@code Holder}, {@code MutableBoolean}, {@code AtomicBoolean}, {@code Triple},
     * {@link GregorianCalendar}, {@link ByteBuffer}, {@link TimeZone}, ...) whatever the rows are, and a row type a decoded
     * document, list or array is an instance of ({@code Object}, {@code Serializable}, {@code Iterable}, {@code Cloneable},
     * {@code RandomAccess}, {@link Bson}; see {@link #acceptsDecodedContainers(Class)}) when any row of {@code rowList} is a
     * {@link Document}. (Without one such a row type keeps reading a map row by key as named columns, and a scalar row type
     * such as {@code String}, {@code Integer} or {@code Number} keeps its own rules, see
     * {@link #extractData(Collection, List, Class)}.)
     *
     * <p><b>WHY any row, not the first one:</b> the result must not depend on the order of the rows.</p>
     */
    private static boolean readsSingleValueRows(final Class<?> rowType, final List<?> rowList) {
        if (isBsonValueClass(rowType) || isSingleValueBeanClass(rowType)) {
            return true;
        } else if (!isSingleCellRowType(rowType) || !acceptsDecodedContainers(rowType)) {
            return false;
        }

        for (final Object row : rowList) {
            if (row instanceof Document) {
                return true;
            }
        }

        return false;
    }

    /**
     * Reads {@code rowList} into a Dataset of one column for a single-value row type (see
     * {@link #readsSingleValueRows(Class, List)}):
     * <ul>
     *   <li>The column is the one selected name; without {@code selectPropNames} it is named after the field of the first
     *       Map row ({@link Document} or any other {@code Map}) that holds a field. An empty row or a {@code null} row before
     *       it does not name it; without any such row the rows are rejected with {@link IllegalArgumentException}.</li>
     *   <li>Without {@code selectPropNames}, every Map row must hold that one field or none: a row holding two or more
     *       non-{@code _id} fields is rejected ("Cannot convert document with multiple non-_id fields to single-value type
     *       ..."), one holding {@code _id} and one other field too ("Cannot read a single ... value against the columns
     *       [_id, a]: a scalar row needs exactly one column"), and so is one holding a field other than the column's
     *       ({@code {b: 4}} after {@code {a: 1}}, {@code {_id: 2, a: 5}} after {@code {_id: 1}}): no row is cut down to the
     *       column. With one selected name, a Map row is read by that field alone (a dotted name through its embedded
     *       documents, see {@link #selectedValue(Map, String)}); with more, every Map row is rejected.</li>
     *   <li>The cell is the field's value converted to {@code rowType} by {@link #convertBsonValue(Object, Class)}, as
     *       {@link #readRow(Document, Class)} reads a document's sole field; a value that cannot be converted is rejected with
     *       {@link IllegalArgumentException} (the conversion's exception as its cause when that is no
     *       {@code IllegalArgumentException} itself). A missing field, a {@code null} value, an empty row and a {@code null}
     *       row give a {@code null} cell, for every such row type (not a {@code Holder} of {@code null}).</li>
     *   <li>Any other row (an instance of {@code rowType}, a scalar, a bean or positional row) is read by the Dataset against
     *       the column, a BSON value or {@link TimeZone} row being the cell itself.</li>
     * </ul>
     * <p><b>WHY one rule for every row:</b> reading later rows by the first row's field would silently drop their other
     * fields and make the result depend on the order of the documents.</p>
     *
     * @throws IllegalArgumentException as stated above, or if a selected name is {@code null}
     * @throws ClassCastException if a Map row's field name that names the column is no {@code String}
     * @throws CodecConfigurationException if a value requested as a BSON value class has no usable codec
     */
    private static Dataset extractSingleValueData(final Collection<String> selectPropNames, final List<?> rowList, final Class<?> rowType)
            throws IllegalArgumentException, ClassCastException {
        final boolean selected = N.notEmpty(selectPropNames);

        if (selected && selectPropNames.size() > 1) {
            final BeanProjection projection = new BeanProjection(selectPropNames);
            final List<Object> rows = new ArrayList<>(rowList.size());

            for (final Object row : rowList) {
                if (row instanceof final Map<?, ?> map) {
                    final Document source = new Document();

                    for (final String propName : selectPropNames) {
                        source.put(propName, selectedValue(map, propName));
                    }

                    // two or more non-_id fields: "multiple non-_id fields"
                    singleValuePropName(source, rowType);

                    throw new IllegalArgumentException("Cannot read a single " + ClassUtil.getCanonicalClassName(rowType) + " value against the columns "
                            + selectPropNames + ": a scalar row needs exactly one column");
                }

                rows.add(row == null ? null : projection.project(asSingleValueRow(row, selectPropNames)));
            }

            return N.newDataset(selectPropNames, rows);
        }

        String column = selected ? selectPropNames.iterator().next() : null;

        if (!selected) {
            boolean named = false;

            for (final Object row : rowList) {
                if (row instanceof final Map<?, ?> map && !map.isEmpty()) {
                    column = soleFieldOf(map, rowType);
                    named = true;
                    break;
                }
            }

            if (!named) {
                throw new IllegalArgumentException("Cannot read a single " + ClassUtil.getCanonicalClassName(rowType)
                        + " value without selectPropNames: no row is a document or map holding a field that names the column");
            }
        }

        // Driver queries produce maps. Build the column directly for these rows instead of allocating a
        // one-field Document and backing map per cell. Mixed positional and bean rows retain Dataset's mapping.
        final boolean directColumn = N.notEmpty(column) && allMapRows(rowList);
        final List<String> columnNames = directColumn ? null : Collections.singletonList(column);
        // A bean mixed with maps must use the actual column, even when a map supplied its name.
        final BeanProjection projection = directColumn ? null : new BeanProjection(columnNames);
        final List<Object> rows = new ArrayList<>(rowList.size());

        for (final Object row : rowList) {
            if (row == null) {
                // a row of null cells
                rows.add(null);
            } else if (row instanceof final Map<?, ?> map) {
                Object value;

                if (selected) {
                    value = selectedValue(map, column);
                } else if (map.isEmpty()) {
                    value = null;
                } else {
                    final String field = soleFieldOf(map, rowType);

                    if (!N.equals(field, column)) {
                        throw new IllegalArgumentException("Cannot read the field " + field + " into the column " + column + " of single-value type "
                                + ClassUtil.getCanonicalClassName(rowType) + ": every row must hold the column's field or none (select the column to read "
                                + "it from rows holding other fields): " + safeDescribe(row));
                    }

                    value = map.get(field);
                }

                if (row instanceof BsonDocument && value instanceof final BsonValue nativeValue) {
                    // A BSON value class, or Serializable next to a Document row: neither had its native rows decoded.
                    value = decodedField(nativeValue, rowType);
                }

                final Object cell = value == null ? null : toSingleValueCell(value, rowType, column);
                rows.add(directColumn ? cell : new Document(column, cell));
            } else {
                rows.add(projection.project(asSingleValueRow(row, columnNames)));
            }
        }

        if (!directColumn) {
            return N.newDataset(columnNames, rows);
        }

        return singleColumnDataset(column, rows);
    }

    /** Transfers a private, mutable list of cells to its owning Dataset. */
    @SuppressWarnings("unchecked")
    static Dataset singleColumnDataset(final String column, final List<?> rows) {
        final List<String> names = new ArrayList<>(1);
        names.add(column);
        final List<List<Object>> columns = new ArrayList<>(1);
        columns.add((List<Object>) rows);

        return RowDataset.fromOwnedColumns(names, columns);
    }

    private static boolean allMapRows(final List<?> rows) {
        for (final Object row : rows) {
            if (row != null && !(row instanceof Map)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Returns the name of the one field of the non-empty Map row {@code row} of a single-value Dataset, see
     * {@link #extractSingleValueData(Collection, List, Class)}.
     *
     * @throws IllegalArgumentException if {@code row} holds two or more fields
     * @throws ClassCastException if the field name is no {@code String}
     */
    private static String soleFieldOf(final Map<?, ?> row, final Class<?> rowType) throws IllegalArgumentException, ClassCastException {
        if (row.size() == 1) {
            return (String) row.keySet().iterator().next();
        }

        int valueFields = 0;

        for (final Object key : row.keySet()) {
            if (!_ID.equals(key)) {
                valueFields++;
            }
        }

        if (valueFields > 1) {
            throw new IllegalArgumentException("Cannot convert document with multiple non-_id fields to single-value type "
                    + ClassUtil.getCanonicalClassName(rowType) + ": " + safeDescribe(row));
        }

        throw new IllegalArgumentException("Cannot read a single " + ClassUtil.getCanonicalClassName(rowType) + " value against the columns " + row.keySet()
                + ": a scalar row needs exactly one column");
    }

    /**
     * Returns {@code value}, the non-null value of the column {@code column} of a Map row, converted to the single-value row
     * type {@code rowType} by {@link #convertBsonValue(Object, Class)}.
     *
     * @throws IllegalArgumentException naming the column and preserving the cause if the value cannot be converted
     */
    static Object toSingleValueCell(final Object value, final Class<?> rowType, final String column) throws IllegalArgumentException {
        try {
            return convertBsonValue(value, rowType);
        } catch (final IllegalArgumentException | ParsingException | UnsupportedOperationException | DateTimeException e) {
            // The conversion's own exception type depends on the value class; the documented one is IllegalArgumentException.
            throw new IllegalArgumentException("Cannot convert the value " + safeDescribe(value) + " (" + ClassUtil.getCanonicalClassName(value.getClass())
                    + ") of the column " + column + " to " + ClassUtil.getCanonicalClassName(rowType) + ": " + e.getMessage(), e);
        }
    }

    /**
     * Returns the non-Map, non-null row {@code row} of a single-value Dataset for the Dataset: a {@link #isBsonValueType(Object)
     * BSON value} or a {@link TimeZone}, which the Dataset would read as a bean of its own accessors, as the one-column map
     * holding it, any other row as it is.
     *
     * @throws IllegalArgumentException if {@code row} is such a value and {@code columnNames} is not one name
     */
    private static Object asSingleValueRow(final Object row, final Collection<String> columnNames) throws IllegalArgumentException {
        return isBsonValueType(row) || row instanceof TimeZone ? asSingleColumnRow(row, columnNames, null) : row;
    }

    /**
     * Returns the Dataset of {@code rows} whose columns are named by its first non-null row, as {@link N#newDataset(Collection)}
     * names them by its first row (a bean row by its properties, a Map row by its keys).
     *
     * <p><b>WHY:</b> {@code N.newDataset} rejects rows whose first element is {@code null}, but reads a later {@code null} row
     * as a row of {@code null} values: the result must not depend on the order of the rows.</p>
     */
    private static Dataset newDatasetNamedByRows(final List<?> rows) throws IllegalArgumentException {
        if (rows.isEmpty() || rows.get(0) != null) {
            return N.newDataset(rows);
        }

        for (final Object row : rows) {
            if (row != null) {
                return N.newDataset(N.newDataset(Collections.singletonList(row)).columnNames(), rows);
            }
        }

        // only null rows (a scalar row type reading null values): nothing names the columns, rejected as N.newDataset rejects it
        return N.newDataset(rows);
    }

    /**
     * Tells whether {@code rowType} reads a document's single field into one Dataset cell whatever its value: neither an object
     * array, a collection, a map, a bean nor a BSON value class ({@code Object}, {@code Serializable}, {@code Comparable}, ...).
     * A primitive array is such a type: {@link #readRow(Document, Class)} fills it from one field ({@code [1, 2]}, a binary), not
     * with one element per field.
     */
    private static boolean isSingleCellRowType(final Class<?> rowType) {
        return !Object[].class.isAssignableFrom(rowType) && !Collection.class.isAssignableFrom(rowType) && !Map.class.isAssignableFrom(rowType)
                && !isBeanRowType(rowType) && !isBsonValueClass(rowType) && !BsonValue.class.isAssignableFrom(rowType);
    }

    /**
     * Tells whether {@code rowType} is a single-value class that {@link Beans#isBeanClass(Class)} accepts: any class with a
     * getter and setter pair whose {@code Type} is no bean but a value type of its own (for example {@code Holder},
     * {@code MutableBoolean}, {@code AtomicBoolean}, {@code Triple}, {@link GregorianCalendar} or {@link ByteBuffer}; the rule,
     * not this list, decides), or that is read as a value all the same ({@link TimeZone} and its subclasses, see
     * {@link #isBeanRowType(Class)}); a BSON value class is told by {@link #isBsonValueClass(Class)} instead. Such a class
     * passes {@link #checkResultClass(Class)} (except a {@code TimeZone} subclass no stored time zone id is read as, such as
     * {@code SimpleTimeZone}, which it rejects), so the Dataset queries accept it, and {@link #readRow(Document, Class)} reads it
     * as a single value, converted from a document's sole field: in {@code extractData} that value is the single cell of its
     * row, as a BSON value is (see {@link #extractSingleValueData(Collection, List, Class)}).
     */
    private static boolean isSingleValueBeanClass(final Class<?> rowType) {
        return isSingleCellRowType(rowType) && Beans.isBeanClass(rowType);
    }

    /**
     * Tells whether a decoded embedded document, list or array is itself an instance of {@code rowType}: {@code Object} and
     * {@code Serializable} accept each of them, {@code Iterable} a list only (an array, a document or a scalar is rejected by
     * {@code readRow}), and {@code Cloneable} a list or an array only ({@link Document} is not {@code Cloneable}, so an embedded
     * document, like a scalar, is rejected by {@code readRow}). For such a row type {@code readRow} returns a field value it
     * accepts as it is, and every value read is the single cell of its Dataset row.
     */
    private static boolean acceptsDecodedContainers(final Class<?> rowType) {
        return rowType.isAssignableFrom(Document.class) || rowType.isAssignableFrom(ArrayList.class) || rowType.isAssignableFrom(Object[].class);
    }

    /**
     * Returns the value {@code row} holds for the selected column {@code propName}: its field of that name or, for a dotted name
     * ({@code "address.city"}) that is no field of {@code row}, the value at that path through its embedded documents
     * ({@code null} when a field of the path is missing or is no embedded document), where a projection of that path puts it.
     */
    private static Object selectedValue(final Map<?, ?> fields, final String propName) {
        final Map<?, ?> row = documentFields(fields);
        if (propName == null || propName.indexOf('.') < 0 || row.containsKey(propName)) {
            return row.get(propName);
        }

        Object value = row;

        for (final String name : splitPath(propName)) {
            if (!(value instanceof final Map<?, ?> map)) {
                return null;
            }

            value = documentFields(map).get(name);
        }

        return value;
    }

    /**
     * Validates the Dataset column names before opening a cursor or converting any rows.
     *
     * @return the column names in one fixed order, or null for an unspecified projection
     * @throws IllegalArgumentException if a name is null or occurs more than once
     */
    static List<String> validatedColumns(final Collection<String> selectPropNames) throws IllegalArgumentException {
        if (selectPropNames == null) {
            return null;
        }

        // A Set can change order between traversals or use identity equality. Positional values and
        // their column names must use the same order, and each name must be unique by String equality.
        final List<String> names = selectPropNames instanceof final List<String> list ? list : new ArrayList<>(selectPropNames);
        if (names.size() > 1 && N.containsDuplicates(names)) {
            throw new IllegalArgumentException("Duplicated column names found in: " + names);
        }

        // Immutable lists such as List.of(...) can throw on contains(null).
        for (final String name : names) {
            if (name == null) {
                throw new IllegalArgumentException("Null column name found in: " + names);
            }
        }

        return names;
    }

    /**
     * A map target keeps its field names as column names. Convert a bound map's values as readRow
     * does, but skip unselected fields. An invalid unused field must not reject the row.
     */
    private static Dataset extractMapData(final Collection<String> selectedNames, final List<?> rows, final Class<?> rowType, final Object firstRow) {
        final boolean infer = N.isEmpty(selectedNames);
        if (infer) {
            // A null row cannot supply column names. Reject it before invoking any map or bean accessor.
            for (final Object row : rows) {
                N.checkArgNotNull(row, cs.row);
            }
        }

        final List<Type<?>> bound = boundTypeArguments(rowType);
        final Type<?> valueType = bound.size() == 2 && bound.get(1).javaType() != Object.class ? bound.get(1) : null;
        final java.lang.reflect.Type declaration = valueType == null ? null : boundReflectArgument(rowType, 1);
        final Set<String> selected = valueType == null || infer ? null : N.newHashSet(selectedNames);
        final Set<String> columns = infer ? N.newLinkedHashSet() : null;
        final BeanProjection projection = infer ? null : new BeanProjection(selectedNames);
        List<Object> converted = null;
        int index = 0;

        for (final Object row : rows) {
            final Object result;
            if (row instanceof Map || row != null && isBeanRow(row)) {
                final Map<?, ?> fields = row instanceof final Map<?, ?> map ? map : infer ? Beans.beanToMap(row, false) : projection.toMap(row);
                final Map<?, ?> values = valueType != null ? toBoundValueRow(fields, valueType, declaration, selected) : documentFields(fields);
                if (infer) {
                    for (final Object key : values.keySet()) {
                        columns.add((String) key);
                    }
                }
                result = values;
            } else if (infer) {
                throw new IllegalArgumentException("Cannot infer column names from a row of type " + ClassUtil.getCanonicalClassName(row.getClass())
                        + ": without selectPropNames every non-null row must be a Map or a bean");
            } else {
                // Positional and scalar rows are interpreted by Dataset against the selected names.
                result = asDatasetRow(row, selectedNames, firstRow);
            }

            if (converted == null && result != row) {
                converted = copyRowPrefix(rows, index);
            }
            if (converted != null) {
                converted.add(result);
            }
            index++;
        }

        return N.newDataset(infer ? columns : selectedNames, converted == null ? rows : converted);
    }

    /** Allocate a replacement list only when the first row actually needs conversion. */
    private static List<Object> copyRowPrefix(final List<?> rows, final int length) {
        final List<Object> result = new ArrayList<>(rows.size());
        if (length > 0) {
            result.addAll(rows.subList(0, length));
        }
        return result;
    }

    /**
     * Converts the selected values of a map row in encounter order. Ordinary driver documents
     * with no changes can be used directly. Other maps may also need exact field-name equality.
     *
     * @param valueReflectType the reflection form of {@code valueType}, see {@link #boundReflectArgument(Class, int)}; usually
     *        {@code null}
     * @param selected the selected column names whose values are converted (any other is kept as it is), or {@code null} to
     *        convert every value
     * @throws RuntimeException if a value cannot be converted to {@code valueType} (for example a {@code NumberFormatException} for
     *         the text {@code "x"} of a {@code LongMap} row), as for {@code readRow}
     */
    private static Map<?, ?> toBoundValueRow(final Map<?, ?> row, final Type<?> valueType, final java.lang.reflect.Type valueReflectType,
            final Set<String> selected) {
        Map<Object, Object> converted = needsDocumentKeys(row) ? N.newLinkedHashMap(row.size()) : initialMapBuffer(row);
        int index = 0;

        for (final Map.Entry<?, ?> entry : row.entrySet()) {
            final Object value = selected == null || selected.contains(entry.getKey()) ? toDeclaredElement(entry.getValue(), valueType, valueReflectType)
                    : entry.getValue();

            if (converted == null && value != entry.getValue()) {
                converted = copyMapPrefix(row, index);
            }

            if (converted != null) {
                converted.put(entry.getKey(), value);
            }

            index++;
        }

        if (converted != null && converted.size() != index) {
            throw new IllegalArgumentException("Duplicate document field names");
        }

        return converted == null ? row : converted;
    }

    /**
     * Extracts data from a MongoDB query result into a Dataset with Map-based rows.
     *
     * <p>This method converts MongoDB query results into a Dataset structure, where each document
     * becomes a row represented as a Map. This provides a tabular view of the data that's useful
     * for reporting, data analysis, or integration with other data processing frameworks.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Each document becomes a Map-based row:
     * FindIterable<Document> userDocs = collection.find(Filters.eq("department", "Engineering"));
     * Dataset userData = MongoDB.extractData(userDocs);
     * userData.size();                                    // number of matched documents
     * userData.getColumn("name");                         // the "name" column, one value per row
     *
     * userData.println();        // prints the data as a table
     * userData.toCsv(new File("users.csv"));
     * }</pre>
     *
     * @param findIterable the MongoDB query result to extract data from; must not be {@code null}
     * @return a Dataset containing the query results with Map-based rows
     * @throws IllegalArgumentException if findIterable is null, or if the selected columns or fetched rows cannot be converted into a
     *         consistent Dataset, or if a null row, or a row that is neither a Map nor a bean, is present while column names are
     *         inferred from Map rows
     * @throws IllegalStateException if the {@code MongoClient} that created {@code findIterable} has been closed
     * @throws MongoException if fetching documents from {@code findIterable} fails because the cursor or MongoDB command fails
     * @throws ClassCastException if row conversion performs an incompatible cast, for example for a row map with non-String field names
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean, invoking a bean accessor, or reading a row value fails during Dataset conversion
     * @see Dataset
     * @see #extractData(MongoIterable, Class)
     */
    public static Dataset extractData(final MongoIterable<?> findIterable)
            throws IllegalArgumentException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        return extractData(findIterable, Map.class);
    }

    /**
     * Extracts data from a MongoDB query result into a Dataset with typed rows.
     *
     * <p>This method converts MongoDB query results into a Dataset structure with rows of the
     * specified type. This provides more type safety than the Map-based version and allows for
     * direct conversion to entity objects or other specific types. Each document in the result
     * is converted to the target row type using the framework's type conversion system.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Extract into a Dataset whose rows map to User objects:
     * FindIterable<Document> userDocs = collection.find(Filters.eq("active", true));
     * Dataset userData = MongoDB.extractData(userDocs, User.class);
     * List<User> users = userData.toList(User.class);
     * User firstUser = userData.getRow(0, User.class);
     *
     * // rowType must be a bean class or assignable to Map -- a scalar type is rejected:
     * MongoDB.extractData(userDocs, String.class);        // throws IllegalArgumentException
     * }</pre>
     *
     * @param findIterable the MongoDB query result to extract data from; must not be {@code null}
     * @param rowType the target type for each row in the Dataset; must be non-null and be an entity class with getter/setter methods or assignable to Map
     *        (a single-value class that {@code Beans.isBeanClass} accepts, such as a BSON value class ({@code Binary},
     *        {@code BsonString}), {@code Holder} or {@code MutableBoolean}, passes this check as well: it is read from the one
     *        field of each document into a single column named by that field, see {@link #extractData(Collection, List, Class)})
     * @return a Dataset containing the query results with typed rows
     * @throws IllegalArgumentException if findIterable is null, or rowType is null or unsupported (not a bean class and not assignable
     *         to Map), or if the selected columns or fetched rows cannot be converted into a consistent Dataset (also a value that
     *         cannot be read as a {@code java.time} class, with the {@link DateTimeException} as its cause), or if a null row, or a
     *         row that is neither a Map nor a bean, is present while column names are inferred from Map rows
     * @throws IllegalStateException if the {@code MongoClient} that created {@code findIterable} has been closed
     * @throws MongoException if fetching documents from {@code findIterable} fails because the cursor or MongoDB command fails
     * @throws ClassCastException if row conversion performs an incompatible cast, for example for a row map with non-String field names
     * @throws CodecConfigurationException if {@code rowType} is a BSON value class ({@link Binary}, {@link Code}, {@link Symbol} or a
     *         {@link BsonValue} class such as {@code BsonString}, or a subclass of one), or an entity with a property, element or
     *         record component of such a class, and a value has no usable codec (for example a {@code UUID} read as a
     *         {@code Binary}, since this class's codec registry specifies no UUID representation). A {@link BsonDocument} or
     *         {@link RawBsonDocument} row type is a Map type here: its rows keep each document's decoded values, and nothing is
     *         encoded
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean, invoking a bean accessor, or reading a row value fails during Dataset conversion
     * @see Dataset
     * @see #extractData(MongoIterable)
     * @see #extractData(Collection, MongoIterable, Class)
     */
    public static Dataset extractData(final MongoIterable<?> findIterable, final Class<?> rowType)
            throws IllegalArgumentException, IllegalStateException, MongoException, ClassCastException, CodecConfigurationException, RuntimeException {
        return extractData(null, findIterable, rowType);
    }

    /**
     * Extracts selected properties from a MongoDB query result into a Dataset with typed rows.
     *
     * <p>This method provides selective data extraction by specifying which properties to include
     * in the resulting Dataset. This is useful for performance optimization when you only need
     * specific fields from large documents, or for creating focused data views. The selected
     * properties are extracted from each document and converted to the specified row type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Collection<String> fields = Arrays.asList("name", "department");
     * FindIterable<Document> userDocs = collection.find();
     *
     * // Keep only the selected columns:
     * Dataset limited = MongoDB.extractData(fields, userDocs, Map.class);
     * limited.columnNames();                              // returns [name, department]
     *
     * // null selectPropNames keeps all columns; rowType must be a bean class or a Map:
     * Dataset all = MongoDB.extractData(null, userDocs, User.class);
     * }</pre>
     *
     * @param selectPropNames collection of property names to include in the Dataset, or null to include all.
     *        Null and duplicate names are rejected before the cursor of {@code findIterable} is opened
     * @param findIterable the MongoDB query result to extract data from; must not be {@code null}
     * @param rowType the target type for each row in the Dataset; must be non-null and be an entity class with getter/setter methods or assignable to Map
     *        (a single-value class that {@code Beans.isBeanClass} accepts, such as a BSON value class ({@code Binary},
     *        {@code BsonString}), {@code Holder} or {@code MutableBoolean}, passes this check as well: it is read from the one
     *        field of each document into a single column named by that field, see {@link #extractData(Collection, List, Class)})
     * @return a Dataset containing the selected properties with typed rows; when {@code findIterable} yields no document it is empty,
     *         with {@code selectPropNames} as its columns when that is not empty and no columns otherwise
     * @throws IllegalArgumentException if findIterable is null, or rowType is null or unsupported (not a bean class and not assignable
     *         to Map), or {@code selectPropNames} contains a null or duplicate name, or if the selected columns or fetched
     *         rows cannot be converted into a consistent Dataset (also a value that cannot be read as a {@code java.time} class,
     *         with the {@link DateTimeException} as its cause), or if a null row, or a
     *         row that is neither a Map nor a bean, is present while column names are inferred from Map rows
     * @throws IllegalStateException if the {@code MongoClient} that created {@code findIterable} has been closed
     * @throws MongoException if fetching documents from {@code findIterable} fails because the cursor or MongoDB command fails
     * @throws ClassCastException if row conversion performs an incompatible cast, for example for a row map with non-String field names
     * @throws CodecConfigurationException if {@code rowType} is a BSON value class ({@link Binary}, {@link Code}, {@link Symbol} or a
     *         {@link BsonValue} class such as {@code BsonString}, or a subclass of one), or an entity with a property, element or
     *         record component of such a class, and a value has no usable codec (for example a {@code UUID} read as a
     *         {@code Binary}, since this class's codec registry specifies no UUID representation). A {@link BsonDocument} or
     *         {@link RawBsonDocument} row type is a Map type here: its rows keep each document's decoded values, and nothing is
     *         encoded
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean, invoking a bean accessor, or reading a row value fails during Dataset conversion
     * @see Dataset
     * @see #extractData(MongoIterable, Class)
     */
    public static Dataset extractData(final Collection<String> selectPropNames, final MongoIterable<?> findIterable, final Class<?> rowType)
            throws IllegalArgumentException, IllegalStateException, MongoException, ClassCastException, CodecConfigurationException, RuntimeException {
        N.checkArgNotNull(findIterable, cs.findIterable);
        checkResultClass(rowType);
        final List<String> names = validatedColumns(selectPropNames);

        // Not findIterable.into(...): the driver closes that cursor itself, skipping killCursors on an interrupted thread.
        final List<?> rowList = fetchAll(findIterable);
        return toDataset(names, rowList, rowType);
    }

    /**
     * Extracts data from a list of objects into a Dataset with Map-based rows.
     *
     * <p>This method converts a list of objects (typically MongoDB documents) into a Dataset
     * structure where each object becomes a row represented as a Map. This is useful when you
     * already have the data loaded into memory and want to convert it to a tabular format
     * for analysis, reporting, or further processing.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Document> documents = Arrays.asList(
     *         new Document("name", "John").append("age", 30),
     *         new Document("name", "Alice").append("age", 25));
     *
     * Dataset dataset = MongoDB.extractData(documents);
     * dataset.size();                                     // returns 2
     * dataset.getColumn("name");                          // returns [John, Alice]
     *
     * // An empty list yields an empty Dataset:
     * MongoDB.extractData(Collections.emptyList()).size(); // returns 0
     *
     * // A null list is treated exactly like an empty one:
     * MongoDB.extractData((List<?>) null).size();          // returns 0
     * }</pre>
     *
     * @param rowList the list of objects to convert to Dataset rows; may be {@code null} or empty,
     *                in which case an empty Dataset is returned
     * @return a Dataset containing the objects as Map-based rows
     * @throws IllegalArgumentException if the selected columns or row values cannot be converted into a consistent Dataset, or if a
     *         null row, or a row that is neither a Map nor a bean, is present while column names are inferred from Map rows
     * @throws ClassCastException if row conversion performs an incompatible cast, for example for a row map with non-String field names
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean, invoking a bean accessor, or reading a row value fails during Dataset conversion
     * @see Dataset
     * @see #extractData(List, Class)
     */
    public static Dataset extractData(final List<?> rowList) throws IllegalArgumentException, ClassCastException, RuntimeException {
        return extractData(rowList, Map.class);
    }

    /**
     * Extracts data from a list of objects into a Dataset with typed rows.
     *
     * <p>This method converts a list of objects into a Dataset structure with rows of the
     * specified type. Each object in the list is converted to the target row type, providing
     * type safety and enabling direct access to typed data. This is particularly useful when
     * you have pre-loaded data and need to work with it in a strongly-typed manner.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Document> docs = Arrays.asList(
     *         new Document("value", "a"),
     *         new Document("value", "b"));
     *
     * // Convert each row to the given type (here a bean with a "value" property):
     * Dataset data = MongoDB.extractData(docs, Account.class);
     * data.size();                                        // returns 2
     * List<Account> rows = data.toList(Account.class);
     *
     * // A null or empty list yields an empty Dataset:
     * MongoDB.extractData(Collections.emptyList(), Account.class).size(); // returns 0
     * MongoDB.extractData((List<?>) null, Account.class).size();          // returns 0
     *
     * // The row type is validated up front:
     * MongoDB.extractData(docs, (Class<?>) null);          // throws IllegalArgumentException ("rowType")
     * }</pre>
     *
     * @param rowList the list of objects to convert to Dataset rows; may be {@code null} or empty,
     *                in which case an empty Dataset is returned
     * @param rowType the target type for each row in the Dataset; must not be {@code null}
     * @return a Dataset containing the objects as typed rows
     * @throws IllegalArgumentException if {@code rowType} is null, or the selected columns or row values cannot be converted into a
     *         consistent Dataset (also a value that cannot be read as a {@code java.time} class, with the {@link DateTimeException}
     *         as its cause), or if a null row, or a row that is neither a Map nor a bean, is present while column names are
     *         inferred from Map rows
     * @throws ClassCastException if row conversion performs an incompatible cast, for example for a row map with non-String field names
     * @throws ArrayStoreException if {@code rowType} is a reference-array type and a Document row value converted to its component type is
     *         still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws CodecConfigurationException if {@code rowType} is {@link BsonArray}, {@link RawBsonArray}, a BSON value class
     *         ({@link Binary}, {@link Code}, {@link Symbol} or a {@link BsonValue} class such as {@code BsonString}, or a subclass
     *         of one), or an entity with a property, element or record component of such a class, and a value of a Document row
     *         has no usable codec (for example a {@code UUID} read as a {@code Binary}, since this class's codec registry
     *         specifies no UUID representation). A {@link BsonDocument} or {@link RawBsonDocument} row type is a Map type here:
     *         its rows keep each document's decoded values, and nothing is encoded
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean, invoking a bean accessor, or reading a row value fails during Dataset conversion
     * @see Dataset
     * @see #extractData(List)
     * @see #extractData(Collection, List, Class)
     */
    public static Dataset extractData(final List<?> rowList, final Class<?> rowType)
            throws IllegalArgumentException, ClassCastException, ArrayStoreException, CodecConfigurationException, RuntimeException {
        return extractData(null, rowList, rowType);
    }

    /**
     * Extracts selected properties from a list of objects into a Dataset with typed rows.
     *
     * <p>This method provides the most flexible data extraction by allowing both property selection
     * and target type specification. It converts a list of objects (typically MongoDB documents or Maps)
     * into a Dataset with only the specified properties, where each row is converted to the target type.
     * This is particularly useful for creating focused data views with specific columns and data types.</p>
     *
     * <p>The method handles different input types intelligently:</p>
     * <ul>
     * <li><strong>Map objects:</strong> a Map target keeps each row's map, whose selected keys (or all keys) become the columns
     * (for a map class that binds its value type itself, such as {@code LongMap extends LinkedHashMap<String, Long>} or an
     * {@code @Entity} map subclass, with the values converted to that type, as {@link #readRow(Document, Class)} converts them;
     * see the {@link MongoDBBase class description} for generic classes and inner classes of parameterized types);
     * a bean target converts each Map row (a {@code Document} or any other {@code Map}) to the bean. A single-value row type
     * (see the single-value rule below) reads every Map row, a {@code Document} or any other {@code Map}, by that rule. Any
     * other target reads a {@code Map} first row that is not a {@code Document} by its keys as named columns, as a Map target
     * does</li>
     * <li><strong>Document objects:</strong> converted to the target type as by {@link #readRow(Document, Class)}. For a target
     * that is neither a Map nor a bean, when {@code selectPropNames} is not empty, the row is first reduced to the selected
     * fields, in the order of {@code selectPropNames} (a missing field as {@code null}; a dotted name such as
     * {@code "address.city"} that is no field of the row reads the value at that path through its embedded documents, as a
     * projection of the path returns it, and {@code null} when a field of the path is missing or is no embedded document): an
     * object array or collection row holds those values in column order, and a scalar target ({@code String}, {@code Integer},
     * {@code Number}, ...) or a primitive array ({@code int[]}, {@code byte[]}, ...) reads the single selected field, which is
     * the cell (an {@code int[]} for a stored array, a {@code byte[]} for a binary). A {@code Comparable} or
     * {@code CharSequence} target holds an embedded document's or array's JSON text. A row type that may collapse equal values
     * ({@code Set}) or reorder them ({@code PriorityQueue}, {@code PriorityBlockingQueue} or {@code DelayQueue}) is rejected with
     * {@link IllegalArgumentException} for more than one selected column. Use a {@code List} or {@code Object[]} for those
     * rows. Without {@code selectPropNames} an array, collection or scalar row type ({@code String}, {@code Integer},
     * {@code Number}, {@code Comparable}, ...) is rejected (a scalar or primitive array target needs exactly one selected
     * column)</li>
     * <li><strong>{@link BsonDocument} objects:</strong> read as the {@link Document} the driver decodes them to when the
     * target converts field values (a bean, {@code String}, {@code Long[]}, {@code Holder}, a map class binding its value
     * type, ...). An array or collection of BSON values (e.g. {@code BsonInt32[]}) reads the selected fields in order,
     * keeping compatible values and converting the others to the element type, also when mixed with {@code Document} rows.
     * A BSON null becomes a {@code null} cell for a BSON type that cannot hold {@link BsonNull}. A target that accepts
     * every value ({@code Map}, {@code Object}, {@code List}, {@code Object[]}) keeps native values. Without
     * {@code selectPropNames} the fields of a {@code BsonDocument} first row name the columns of both kinds of target;
     * another array or collection (e.g. {@code Long[]}) is rejected as for {@code Document} rows</li>
     * <li><strong>Other objects:</strong> A bean row is converted to a map for a Map target, or copied to a bean target of
     * another class; other rows (positional {@code Object[]} or collection rows, scalars) are passed to the Dataset as-is and
     * read against {@code selectPropNames} (or, when it is null or empty, against the column names taken from the first row),
     * without per-row conversion to the target type</li>
     * </ul>
     *
     * <p id="single-value-rows"><b>Single-value row types.</b> A BSON value class ({@link Binary}, {@link Code},
     * {@link Symbol}, a {@link BsonValue} class such as {@code BsonString} or {@code BsonInt32}) and any other single-value
     * class that {@code Beans.isBeanClass} accepts although it is no bean ({@code Holder}, {@code MutableBoolean},
     * {@code AtomicBoolean}, {@code Triple}, {@code GregorianCalendar}, {@code ByteBuffer}, {@code TimeZone}, ...: the classes
     * the {@code MongoIterable} overloads accept besides beans and maps, by the rule {@link #checkResultClass(Class)} states),
     * whatever the rows are, and a target that a decoded document, list or array is an instance of ({@code Object},
     * {@code Serializable}, {@code Iterable}, {@code Cloneable}, {@code RandomAccess}, {@link Bson}) when any row is a
     * {@code Document} (without one, such a target reads a Map row by key as named columns, as above), read the rows into
     * one column, whatever their order:</p>
     * <table class="striped">
     * <caption>Single-value row types</caption>
     * <thead><tr><th scope="col">Rows</th><th scope="col">Result</th></tr></thead>
     * <tbody>
     * <tr><td>the column</td><td>the one selected name; without {@code selectPropNames} the field of the first Map row that
     * holds a field ({@code [{}, {a: 1}]} and {@code [null, {a: 1}]} give the column {@code a}; {@code _id} for
     * {@code [{_id: 1}, {_id: 2}]}); when a row is not {@code null} but no row is a Map holding a field,
     * {@link IllegalArgumentException} (a list holding only {@code null} rows is read like an empty one, see
     * {@code rowList})</td></tr>
     * <tr><td>a Map row holding two or more non-{@code _id} fields (without {@code selectPropNames})</td>
     * <td>{@link IllegalArgumentException}: "Cannot convert document with multiple non-_id fields to single-value type
     * ..."</td></tr>
     * <tr><td>a Map row holding {@code _id} and one other field (without {@code selectPropNames}; so every document of an
     * unprojected {@code find()})</td><td>{@link IllegalArgumentException}: "Cannot read a single ... value against the
     * columns [_id, a]: a scalar row needs exactly one column"</td></tr>
     * <tr><td>a Map row holding a field other than the column's ({@code {b: 4}} after {@code {a: 1}}, {@code {_id: 2, a: 5}}
     * after {@code {_id: 1}}; without {@code selectPropNames})</td><td>{@link IllegalArgumentException}; a row is never cut
     * down to the column</td></tr>
     * <tr><td>one selected name</td><td>each Map row is read by that field alone (also a dotted name), whatever other
     * fields it holds</td></tr>
     * <tr><td>two or more selected names</td><td>{@link IllegalArgumentException} for any Map row ("multiple non-_id
     * fields" when two of them are no {@code _id}, otherwise "a scalar row needs exactly one column")</td></tr>
     * <tr><td>the field's value</td><td>the cell: the value converted to {@code rowType} as
     * {@link #convertBsonValue(Object, Class)} converts it (a {@code Holder} holding it, a {@code Triple} parsed from its
     * {@code [a, b, c]} text or list, a {@code GregorianCalendar} of a date in UTC, ...), never the properties of that class
     * as columns; a value that cannot be converted: {@link IllegalArgumentException}</td></tr>
     * <tr><td>a missing field, a {@code null} value, an empty Map row, a {@code null} row</td><td>a {@code null} cell, for
     * every such row type (not a {@code Holder} of {@code null})</td></tr>
     * <tr><td>any other row (an instance of {@code rowType}, a scalar, a bean or positional row)</td><td>read by the Dataset
     * against the column (a BSON value or {@code TimeZone} row is the cell itself)</td></tr>
     * </tbody>
     * </table>
     *
     * <p>The selected columns follow the encounter order of the supplied names. Map columns are literal,
     * case-sensitive keys, even for a source map using identity or a custom comparator. When a scalar or
     * positional target resolves a dotted path, each component follows the same rule. Bean columns use
     * exact Java property names, then exact {@code @Column} names, then the usual aliases. Selecting
     * {@code _id} reads the bean's mapped identifier when one is defined, including its type conversion.</p>
     *
     * <p>Rows may mix these shapes. With a Map target, when any row is a Map or the map class binds its value type
     * ({@code class LongMap extends LinkedHashMap<String, Long>}), bean rows are converted to maps and positional
     * rows and scalars are left as-is; but when {@code selectPropNames} is null or empty the column names are collected from
     * the keys of every row, a null property of a bean included, so each row must then be a Map or a bean (a null row or any
     * other row is rejected). With a Document first row, each row is converted individually, other maps like documents (so a
     * row type no Document row can
     * be read into is rejected for both alike); with a bean target and any other first row, Map rows are converted to the
     * bean, bean rows of another class are copied to it, and the remaining rows (instances of the target, positional rows,
     * scalars) are left as-is. Without {@code selectPropNames} the columns are named by the first non-null row, a
     * {@code null} row before it being a row of {@code null} values as any other {@code null} row. A BSON value type with
     * bean-like accessors (a {@link Binary}, {@link Code} or {@link Symbol}, or a {@link BsonValue} such as
     * {@code BsonBinary}) as a row is a scalar here, although {@code Beans.isBeanClass} is true for it: like any other scalar
     * row it fills the single column rather than being read as a bean of its own properties, and is rejected with
     * {@link IllegalArgumentException} unless the Dataset has exactly one column (so also when it is the first row and
     * {@code selectPropNames} is null or empty). With a Map target, any Map row and no {@code selectPropNames} it is
     * always rejected, even when every map has a single key, since the column names are then collected from every row.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Document> docs = Arrays.asList(
     *         new Document("name", "John").append("age", 30).append("city", "NYC"),
     *         new Document("name", "Alice").append("age", 25).append("city", "LA"));
     *
     * // Keep only the "name" and "city" columns:
     * Dataset ds = MongoDB.extractData(Arrays.asList("name", "city"), docs, Map.class);
     * ds.size();                                          // returns 2
     * ds.columnNames();                                   // returns [name, city]
     *
     * // null selectPropNames keeps every column:
     * Dataset all = MongoDB.extractData(null, docs, Map.class);
     * all.size();                                         // returns 2
     *
     * // A null rowList is treated exactly like an empty one; the row type is validated up front:
     * MongoDB.extractData(null, (List<?>) null, Map.class).size(); // returns 0
     * MongoDB.extractData(null, docs, (Class<?>) null);            // throws IllegalArgumentException ("rowType")
     *
     * // Without rows the selected names are still the columns:
     * MongoDB.extractData(Arrays.asList("name", "city"), Collections.emptyList(), Map.class).columnNames(); // returns [name, city]
     * }</pre>
     *
     * @param selectPropNames collection of property names to include in the Dataset, or null to include all.
     *        Null and duplicate names are rejected before any row is converted
     * @param rowList the list of objects to extract data from; may be {@code null} or empty, in which
     *                case an empty Dataset is returned: its columns are {@code selectPropNames} when that is not empty (named,
     *                and rejected when duplicated or null, as with rows), and it has no columns otherwise. A list holding only
     *                {@code null} rows is read like an empty one when {@code selectPropNames} is null or empty, and gives one
     *                row of {@code null} values per element otherwise, as {@code null} rows do among other rows
     * @param rowType the target type for each row in the resulting Dataset; must not be {@code null}
     * @return a Dataset containing the extracted properties as typed rows
     * @throws IllegalArgumentException if {@code rowType} is null, {@code selectPropNames} contains a null or duplicate name, a set or priority
     *         queue is requested for more than one selected column of Document rows, or the selected columns or row values cannot be
     *         converted into a consistent Dataset (for example a positional row whose length differs from the column count, or a
     *         scalar row read against more than one column; also a value that cannot be read as a {@code java.time} class, with
     *         the {@link DateTimeException} as its cause), or if a null row, or a row that is neither a Map nor a bean, is
     *         present while column names are inferred from Map rows
     * @throws ClassCastException if row conversion performs an incompatible cast, for example for a row map with non-String field names
     * @throws ArrayStoreException if {@code rowType} is a reference-array type and a Document row value converted to its component type is
     *         still not an instance of it (a value that cannot be converted to it fails with {@link IllegalArgumentException})
     * @throws CodecConfigurationException if {@code rowType} is {@link BsonArray}, {@link RawBsonArray}, a BSON value class
     *         ({@link Binary}, {@link Code}, {@link Symbol} or a {@link BsonValue} class such as {@code BsonString}, or a subclass
     *         of one), or an entity with a property, element or record component of such a class, and a value of a Document row
     *         has no usable codec (for example a {@code UUID} read as a {@code Binary}, since this class's codec registry
     *         specifies no UUID representation). A {@link BsonDocument} or {@link RawBsonDocument} row type is a Map type here:
     *         its rows keep each document's decoded values, and nothing is encoded
     * @throws RuntimeException if converting a row value overflows its target numeric range, a registered converter or type handler throws,
     *         or constructing or populating a result bean, invoking a bean accessor, or reading a row value fails during Dataset conversion
     * @see Dataset
     * @see #extractData(List, Class)
     * @see #extractData(Collection, MongoIterable, Class)
     */
    public static Dataset extractData(final Collection<String> selectPropNames, final List<?> rowList, final Class<?> rowType)
            throws IllegalArgumentException, ClassCastException, ArrayStoreException, CodecConfigurationException, RuntimeException {
        N.checkArgNotNull(rowType, cs.rowType);

        return toDataset(validatedColumns(selectPropNames), rowList, rowType);
    }

    private static boolean hasMapRow(final List<?> rows) {
        for (final Object row : rows) {
            if (row instanceof Map) {
                return true;
            }
        }

        return false;
    }

    private static Dataset toDataset(final List<String> selectPropNames, final List<?> sourceRows, final Class<?> rowType) {
        final List<?> rowList = sourceRows == null ? null : decodedRows(sourceRows, rowType);
        final Optional<Object> first = N.firstNonNull(rowList);

        if (first.isPresent()) {
            if (readsSingleValueRows(rowType, rowList)) {
                // A BSON value class, a single-value class Beans.isBeanClass accepts (Holder, MutableBoolean, TimeZone, ...), and
                // a row type a decoded document, list or array is an instance of (Object, Serializable, Iterable, Cloneable,
                // RandomAccess, Bson) when any row is a Document: one column, see extractSingleValueData.
                return extractSingleValueData(selectPropNames, rowList, rowType);
            }

            // Enter extractMapData whenever the Map rowType binds value types or any row is a Map, so mixed
            // bean+Map lists produce the same result regardless of whether the Map or bean appears first.
            if (Map.class.isAssignableFrom(rowType) && (!boundTypeArguments(rowType).isEmpty() || hasMapRow(rowList))) {
                return extractMapData(selectPropNames, rowList, rowType, first.get());
            }

            final boolean beanRows = isBeanRowType(rowType);
            // Keep native BSON fields for positional reads, but apply the same element conversion to every row.
            // Otherwise a BsonDocument first row bypasses readRow for subsequent Document rows too.
            final boolean nativePositions = first.get() instanceof BsonDocument
                    && (Object[].class.isAssignableFrom(rowType) || Collection.class.isAssignableFrom(rowType) && !BsonArray.class.isAssignableFrom(rowType))
                    && BsonValue.class.isAssignableFrom(heldValueClass(rowType));
            if (first.get() instanceof Document || beanRows || nativePositions) {
                if (!beanRows && N.size(selectPropNames) > 1) {
                    final boolean set = Set.class.isAssignableFrom(rowType);
                    // Priority queues can permute fields silently, even when no two selected values are equal.
                    if (set || PriorityQueue.class.isAssignableFrom(rowType) || PriorityBlockingQueue.class.isAssignableFrom(rowType)
                            || DelayQueue.class.isAssignableFrom(rowType)) {
                        final String reason = set ? "a Set collapses equal values and may reorder them" : "a priority queue may reorder the values";
                        throw new IllegalArgumentException("Row type " + ClassUtil.getCanonicalClassName(rowType) + " cannot hold the values of the "
                                + selectPropNames.size() + " selected columns " + selectPropNames + " (" + reason + "): use List or Object[]");
                    }
                }

                final List<Object> newRowList = new ArrayList<>(rowList.size());
                final BeanProjection projection = new BeanProjection(selectPropNames);
                // A native first row names the columns when none are selected. An empty one names none and is rejected below.
                final Set<String> nativeColumns = nativePositions && N.isEmpty(selectPropNames) ? ((BsonDocument) first.get()).keySet() : null;

                // Dispatch each row, as toList does. Other maps are read like documents; a bean row is copied to a bean target.
                for (final Object row : rowList) {
                    final Object converted;
                    if (nativeColumns != null && row instanceof final Map<?, ?> map) {
                        converted = namedBsonRow(documentRow(map), nativeColumns, rowType);
                    } else if (row == null || row instanceof Map) {
                        converted = readDatasetRow(row == null ? null : documentRow((Map<?, ?>) row), rowType, beanRows, selectPropNames, first.get());
                    } else {
                        // Only bean-to-bean rows are copied. Positional rows (Object[], typed arrays, collections)
                        // and scalars are interpreted by Dataset later and must not be forced through copyAs; BSON value
                        // classes (Binary, Code, ...) and @Entity Map subclasses are excluded by isBeanRowType.
                        converted = rowType.isInstance(row) || !beanRows || !isBeanRow(row) ? asDatasetRow(row, selectPropNames, first.get())
                                : Beans.copyAs(row, rowType);
                    }
                    newRowList.add(projection.project(converted));
                }

                return N.isEmpty(selectPropNames) ? newDatasetNamedByRows(newRowList) : N.newDataset(selectPropNames, newRowList);
            } else {
                final List<?> datasetRows = normalizeDatasetRows(rowList, selectPropNames, first.get());

                // Mirror the branches above: null/empty selectPropNames means "include all"
                // (N.newDataset(columnNames, rows) rejects an empty columnNames with IAE).
                if (N.isEmpty(selectPropNames)) {
                    return newDatasetNamedByRows(datasetRows);
                } else {
                    return N.newDataset(selectPropNames, datasetRows);
                }
            }
        } else if (N.isEmpty(selectPropNames)) {
            return N.newEmptyDataset();
        } else {
            // No (non-null) row: the selected names are still the columns, so getColumn(...) of a projected field works whether or
            // not a document matched. The same N.newDataset call as above, so duplicate or null names fail alike.
            return N.newDataset(selectPropNames, rowList == null ? Collections.emptyList() : rowList);
        }
    }

    /**
     * Creates a Stream from a MongoIterable of Documents.
     *
     * <p>This method opens {@code iter.iterator()} eagerly before returning and wraps the cursor in a Stream, enabling functional
     * programming operations on the result set while consuming batches lazily. Always close the returned stream (for example via
     * {@code try}-with-resources or by running a terminal operation to completion) so the server cursor is released.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Open and close the cursor safely with try-with-resources:
     * FindIterable<Document> findResult = collection.find(Filters.eq("status", "active"));
     * try (Stream<Document> stream = MongoDB.stream(findResult)) {
     *     List<String> names = stream
     *             .map(doc -> doc.getString("name"))
     *             .filter(name -> name.startsWith("A"))
     *             .toList();
     * }
     * }</pre>
     *
     * <p>Cursor read failures are raised while consuming the returned stream.</p>
     *
     * @param iter the MongoIterable to convert to a Stream; must not be {@code null}
     * @return a Stream of Document objects
     * @throws IllegalArgumentException if iter is null
     * @throws IllegalStateException if the {@code MongoClient} that created {@code iter} has been closed
     * @throws MongoException if opening the iterator fails because the MongoDB command or connection fails
     * @see Stream
     * @see #stream(MongoIterable, Class)
     * @see #stream(MongoCursor)
     */
    public static Stream<Document> stream(final MongoIterable<Document> iter) throws IllegalArgumentException, IllegalStateException, MongoException {
        N.checkArgNotNull(iter, cs.iter);

        return stream(iter.iterator());
    }

    /**
     * Creates a Stream from a MongoIterable of Documents with automatic type conversion.
     *
     * <p>This method opens {@code iter.iterator()} eagerly before returning and converts each Document to the specified target
     * type as the stream is consumed. Always close the returned stream (for example via {@code try}-with-resources or by running
     * a terminal operation to completion) so the server cursor is released. A target type that can hold the
     * {@link Document} itself ({@code Object}, {@link Bson}, {@code Map} or {@code Document}) receives each
     * document unchanged, as in {@link #toList(MongoIterable, Class)}; any other is read as by
     * {@link #stream(MongoCursor, Class)} (a collection or map class that binds its element or value type receives the
     * document's values converted to that type).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Each Document is converted to the target type as it is consumed:
     * FindIterable<Document> userDocs = collection.find();
     * try (Stream<User> stream = MongoDB.stream(userDocs, User.class)) {
     *     List<String> emails = stream
     *             .filter(User::isActive)
     *             .map(User::getEmail)
     *             .toList();
     * }
     *
     * // Convert to Maps for flexible processing:
     * try (Stream<Map> stream = MongoDB.stream(userDocs, Map.class)) {
     *     stream.forEach(map -> processUserMap(map));
     * }
     * }</pre>
     *
     * <p>Cursor read failures are raised while consuming the returned stream. When a target type is supplied, an incompatible row or scalar
     *         projection also fails during consumption.</p>
     *
     * @param <T> the target type for stream elements
     * @param iter the MongoIterable to convert to a Stream; must not be {@code null}
     * @param rowType the Class representing the target type for each stream element; if {@code null}, each element is the document's
     *                values as an {@code Object[]}
     * @return a Stream of objects of the specified type
     * @throws IllegalArgumentException if iter is null
     * @throws IllegalStateException if the {@code MongoClient} that created {@code iter} has been closed
     * @throws MongoException if opening the iterator fails because the MongoDB command or connection fails
     * @see Stream
     * @see #stream(MongoIterable)
     * @see #stream(MongoCursor, Class)
     */
    public static <T> Stream<T> stream(final MongoIterable<Document> iter, final Class<T> rowType)
            throws IllegalArgumentException, IllegalStateException, MongoException {
        N.checkArgNotNull(iter, cs.iter);

        return stream(iter.iterator(), rowType);
    }

    /**
     * Creates a Stream from a MongoCursor of Documents.
     *
     * <p>This method converts a MongoDB cursor into a Java Stream, providing a functional
     * programming interface for processing query results. The stream automatically manages
     * the cursor lifecycle, ensuring it is properly closed when the stream terminates.
     * This is particularly useful for processing large result sets with memory efficiency.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // The stream closes the cursor automatically on a terminal operation:
     * MongoCursor<Document> cursor = collection.find().iterator();
     * MongoDB.stream(cursor)
     *         .filter(doc -> doc.getInteger("age") > 18)
     *         .limit(100)
     *         .forEach(doc -> processAdult(doc));
     *
     * // Or manage it explicitly with try-with-resources:
     * try (Stream<Document> stream = MongoDB.stream(collection.find().iterator())) {
     *     List<String> names = stream.map(doc -> doc.getString("name")).toList();
     * }
     *
     * // An empty cursor produces an empty stream:
     * //     MongoDB.stream(emptyCursor).count()  ->  0
     * }</pre>
     *
     * <p>Cursor read failures are raised while consuming the returned stream.</p>
     *
     * @param cursor the MongoCursor to convert to a Stream; a {@code null} cursor yields an empty stream
     * @return a Stream of Document objects with automatic cursor management
     * @see Stream
     * @see MongoCursor
     * @see #stream(MongoCursor, Class)
     */
    public static Stream<Document> stream(final MongoCursor<Document> cursor) {
        return closeHandler(cursor).stream();
    }

    /**
     * Returns the close handler of a stream over {@code cursor}: it closes the cursor once (as {@link Fn#close(AutoCloseable)}
     * does), through {@link #closeCursor(MongoCursor)}, and drops its reference to the cursor on its first run. A {@code null}
     * cursor is ignored.
     *
     * @param <T> the cursor's row type
     * @param cursor the cursor the stream reads, possibly {@code null}
     * @return the close handler
     */
    static <T> CursorCloseHandler<T> closeHandler(final MongoCursor<T> cursor) {
        // Not Fn.close(cursor): a stream closed on an interrupted thread (for example by a task cancelled with cancel(true) while
        // it consumed the stream) closed the cursor with the interrupt status set, which skips killCursors, so the server cursor
        // stayed open until its idle timeout (proven live for the executors' streams). closeCursor clears and restores the status.
        return new CursorCloseHandler<>(cursor);
    }

    /**
     * The iterator and close action share the stream's only reference to its cursor. Clearing a separate close
     * handler would leave the cursor and its decoded batch reachable through the iterator of a retained stream.
     * Closing releases that reference even if the driver fails to close the cursor.
     *
     * @param <T> the cursor's row type
     */
    static final class CursorCloseHandler<T> extends AtomicReference<MongoCursor<T>> implements Runnable, Iterator<T> {
        private static final long serialVersionUID = 1L;

        CursorCloseHandler(final MongoCursor<T> cursor) {
            super(cursor);
        }

        Stream<T> stream() {
            return Stream.of(this).onClose(this);
        }

        @Override
        public boolean hasNext() {
            final MongoCursor<T> cursor = get();
            return cursor != null && cursor.hasNext();
        }

        @Override
        public T next() {
            final MongoCursor<T> cursor = get();
            if (cursor == null) {
                throw new NoSuchElementException("The MongoDB cursor is closed");
            }

            return cursor.next();
        }

        @Override
        public void run() {
            final MongoCursor<?> cursor = getAndSet(null);

            if (cursor != null) {
                closeCursor(cursor);
            }
        }
    }

    /**
     * Creates a Stream from a MongoCursor of Documents with automatic type conversion.
     *
     * <p>This method converts a MongoDB cursor into a typed Java Stream, automatically
     * converting each Document to the specified target type as it's consumed. The stream
     * provides both lazy evaluation and automatic cursor lifecycle management, making it
     * ideal for processing large datasets with type safety and memory efficiency. A target type that can
     * hold the {@link Document} itself ({@code Object}, {@link Bson}, {@code Map} or {@code Document})
     * receives each document unchanged, as in {@link #toList(MongoIterable, Class)}. Any other target type reads each document
     * as {@link #readRow(Document, Class)} does: a collection or map class that binds its element or value type itself
     * ({@code LongList extends ArrayList<Long>}, {@code LongSet extends TreeSet<Long>}, {@code LongMap extends
     * LinkedHashMap<String, Long>}) receives the document's values converted to that type, and a value that cannot be
     * converted fails, while the stream is consumed, with the exception of that conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Each Document is converted to the target type lazily; the cursor closes on a terminal op:
     * MongoCursor<Document> cursor = collection.find().iterator();
     * Optional<User> firstAdmin = MongoDB.stream(cursor, User.class)
     *         .filter(User::isActive)
     *         .filter(user -> "admin".equals(user.getRole()))
     *         .first();
     * firstAdmin.isPresent();   // true if a matching user was found
     *
     * // Convert rows to Maps:
     * try (Stream<Map> mapStream = MongoDB.stream(collection.find().iterator(), Map.class)) {
     *     long premium = mapStream.filter(map -> "premium".equals(map.get("tier"))).count();
     * }
     *
     * // An empty cursor produces an empty stream:
     * //     MongoDB.stream(emptyCursor, User.class).count()  ->  0
     * }</pre>
     *
     * <p>Cursor read failures are raised while consuming the returned stream. When a target type is supplied, an incompatible row or scalar
     *         projection also fails during consumption.</p>
     *
     * @param <T> the target type for stream elements
     * @param cursor the MongoCursor to convert to a Stream; a {@code null} cursor yields an empty stream
     * @param rowType the Class representing the target type for each stream element; if {@code null}, each element is the document's
     *                values as an {@code Object[]}
     * @return a Stream of objects of the specified type with automatic cursor management
     * @see Stream
     * @see MongoCursor
     * @see #stream(MongoCursor)
     * @see #stream(MongoIterable, Class)
     */
    public static <T> Stream<T> stream(final MongoCursor<Document> cursor, final Class<T> rowType) {
        // Same short-circuit as toList and the executors' list/stream/findFirst: a type that can hold the Document
        // itself (Object, Bson, Map, Document) gets the row as-is. readRow's scalar fallback would otherwise reject a
        // multi-field document requested as Object/Bson, and return the sole value of a single-field one.
        if (rowType != null && rowType.isAssignableFrom(Document.class)) {
            @SuppressWarnings("unchecked")
            final Stream<T> rows = (Stream<T>) stream(cursor);
            return rows;
        }

        return stream(cursor).map(it -> readRow(it, rowType));
    }

    /** Describes {@code setMethod}, the setter of the id property {@code propName} of {@code beanClass}, as an {@link ObjectIdSetter}. */
    private static ObjectIdSetter buildObjectIdSetter(final Class<?> beanClass, final String propName, final Method setMethod) {
        final ParserUtil.BeanInfo beanInfo = readBeanInfo(beanClass);
        PropInfo propInfo = beanInfo.getPropInfo(propName);

        if (propInfo == null) {
            propInfo = beanInfo.getPropInfo(Beans.getPropNameByMethod(setMethod));
        }

        final Map<String, Method> getters = Beans.getPropGetters(beanClass);
        final String canonicalName;

        if (propInfo != null && getters.containsKey(propInfo.name)) {
            canonicalName = propInfo.name;
        } else if (getters.containsKey(propName)) {
            canonicalName = propName;
        } else {
            String matched = null;

            for (final Map.Entry<String, Method> entry : Beans.getPropSetters(beanClass).entrySet()) {
                if (setMethod.equals(entry.getValue()) && getters.containsKey(entry.getKey())) {
                    matched = entry.getKey();
                    break;
                }
            }

            canonicalName = matched != null ? matched : (propInfo != null ? propInfo.name : Beans.getPropNameByMethod(setMethod));
        }

        final Class<?> rawParameterType = setMethod.getParameterTypes()[0];
        final boolean genericOrBridge = setMethod.isBridge() || setMethod.getGenericParameterTypes()[0] instanceof TypeVariable
                || (propInfo != null && isNarrowedTypeVariable(propInfo));
        // WHY: when Entity extends Base<String> overrides setId(String), or inherits Base<K>'s erased setter/bridge, resolve the
        // bound property type from BeanInfo while keeping a genuinely Object-typed non-bridge setter as Object.
        final Class<?> parameterType = genericOrBridge ? idSetterType(rawParameterType, propInfo) : rawParameterType;
        // WHY canonicalName (the getter's name, the key toDocument writes) and not the name derived from the setter: earlier
        // versions looked the id up in the written document by the setter-derived name, which for an acronym id (getID/setID,
        // getURLId/setURLId) was the lower-cased "id"/"urlId" (see legacyIdLookupName). The written document never contains
        // that key, so resetObjectId found no id and the id was stored as an ordinary "ID" field next to a server-generated
        // _id, while the read side set that generated _id into it. The id is now written as _id, like every other id
        // property, so write and read agree; legacyNamedField lets the read side recover the id of such an older document
        // (see legacyStoredId).
        // WHY the key earlier versions wrote, not canonicalName: the two differ where abacus-common 8.3.5 names the getter
        // otherwise than 8.3.4 did (a getID() over a field "Object ID" of another type: "ID" now, "id" then); earlier versions
        // then wrote the id under the very name they looked it up by, so stored it as _id, and a document holding an
        // unrelated "ID" field next to its _id had that field read as the id.
        final String legacyLookupName = legacyIdLookupName(setMethod);
        final boolean legacyNamedField = !legacyWrittenKey(beanClass, canonicalName, getters.get(canonicalName)).equals(legacyLookupName);

        return new ObjectIdSetter(canonicalName, setMethod, propInfo == null ? null : propInfo.name, rawParameterType, parameterType, genericOrBridge,
                legacyNamedField, legacyLookupName);
    }

    /**
     * Returns the name under which earlier versions of this class looked the id of {@code setMethod} up in a written document:
     * the property name abacus-common derived from an accessor method up to 8.3.4. That is the name of a field of the method's
     * declaring class (of any modifier, static too) whose type accepts the setter's argument, tried in this order: the method
     * name, {@code "_"} + the method name, the name after {@code set} with its first letter in lower case ({@code iD} for
     * {@code setID}), that with a leading {@code "_"}, the name after {@code set} as {@link Beans#normalizePropName(String)}
     * spells it ({@code id} for {@code setID}, {@code urlId} for {@code setURLId}), that with a leading {@code "_"}; and
     * without such a field the normalized name ({@code id}, {@code urlId}).
     *
     * <p><b>WHY not {@link Beans#getPropNameByMethod(Method)}:</b> which documents earlier versions wrote is history, and it
     * must not follow the library. abacus-common 8.3.5 tries the name after {@code set} verbatim first, so it answers
     * {@code ID} for {@code setID} over a field {@code ID}: taken for the legacy name, that equals the key the id was written
     * under, no class had a legacy form any more, and the generated {@code _id} silently replaced the stored id of every
     * entity read from a document of an earlier version.</p>
     *
     * <p>Applied to a getter (no parameter: its return type is the type a field must accept, as 8.3.4 took it), it gives the
     * name 8.3.4 derived from that getter, see {@link #legacyWrittenKey(Class, String, Method)}.</p>
     */
    private static String legacyIdLookupName(final Method setMethod) {
        final String methodName = setMethod.getName();
        final Class<?> declaringClass = setMethod.getDeclaringClass();
        final Class<?> argumentType = setMethod.getParameterCount() == 0 ? setMethod.getReturnType() : setMethod.getParameterTypes()[0];

        if (isLegacyNameField(declaringClass, methodName, argumentType)) {
            return methodName;
        } else if (isLegacyNameField(declaringClass, "_" + methodName, argumentType)) {
            return "_" + methodName;
        }

        final int prefixLength = methodName.startsWith("is") ? 2
                : methodName.startsWith("get") || methodName.startsWith("set") || methodName.startsWith("has") ? 3 : 0;

        if (prefixLength == 0 || methodName.length() <= prefixLength) {
            return methodName;
        }

        final String suffix = methodName.substring(prefixLength);
        final int firstLength = Character.charCount(suffix.codePointAt(0));
        final String uncapitalized = suffix.substring(0, firstLength).toLowerCase(Locale.ROOT) + suffix.substring(firstLength);
        final String normalized = Beans.normalizePropName(suffix);
        final boolean prefixable = suffix.charAt(0) != '_';

        if (isLegacyNameField(declaringClass, uncapitalized, argumentType)) {
            return uncapitalized;
        } else if (prefixable && isLegacyNameField(declaringClass, "_" + uncapitalized, argumentType)) {
            return "_" + uncapitalized;
        } else if (isLegacyNameField(declaringClass, normalized, argumentType)) {
            return normalized;
        } else if (prefixable && isLegacyNameField(declaringClass, "_" + normalized, argumentType)) {
            return "_" + normalized;
        }

        return normalized;
    }

    /**
     * Returns the key earlier versions of this class (abacus-common up to 8.3.4) wrote the id property {@code canonicalName}
     * of {@code beanClass} under, whose getter is {@code getter}: the name of the field that getter reads, a field of
     * {@code beanClass} or a superclass named as the getter's property (case aside, or with a leading {@code "_"}, or the
     * method's own name) whose type the getter returns, which is {@code canonicalName} itself (abacus-common 8.3.5 pairs a
     * getter with its field by the same rule); and for a getter that reads no such field, the name 8.3.4 derived from the
     * getter method, see {@link #legacyIdLookupName(Method)}. {@code canonicalName} when there is no getter.
     */
    private static String legacyWrittenKey(final Class<?> beanClass, final String canonicalName, final Method getter) {
        if (getter == null) {
            return canonicalName;
        }

        final String methodName = getter.getName();
        final String suffix = methodName.startsWith("is") ? methodName.substring(2)
                : methodName.startsWith("get") || methodName.startsWith("has") ? methodName.substring(3) : methodName;
        final boolean namesTheGetter = canonicalName.equals(methodName) || canonicalName.equalsIgnoreCase(suffix)
                || canonicalName.startsWith("_") && canonicalName.substring(1).equalsIgnoreCase(suffix);

        if (namesTheGetter) {
            for (Class<?> cls = beanClass; cls != null && cls != Object.class; cls = cls.getSuperclass()) {
                try {
                    final Field field = cls.getDeclaredField(canonicalName);

                    if (!Modifier.isStatic(field.getModifiers())) {
                        return getter.getReturnType().isAssignableFrom(field.getType()) ? canonicalName : legacyIdLookupName(getter);
                    }
                } catch (final NoSuchFieldException | SecurityException | LinkageError e) {
                    // not declared at this level
                }
            }
        }

        return legacyIdLookupName(getter);
    }

    /** Tells whether {@code cls} itself declares a field {@code name} whose type accepts a value of {@code argumentType}, see {@link #legacyIdLookupName(Method)}. */
    private static boolean isLegacyNameField(final Class<?> cls, final String name, final Class<?> argumentType) {
        try {
            return cls.getDeclaredField(name).getType().isAssignableFrom(argumentType);
        } catch (final NoSuchFieldException | SecurityException | LinkageError e) {
            return false;
        }
    }

    /** Returns the (cached) setter of {@code rowType}'s {@code String} or {@code ObjectId} id property that {@code _id} maps to, or {@code null}. */
    private static ObjectIdSetter getObjectIdSetter(final Class<?> rowType) {
        return classIdSetterPool.get(rowType).get();
    }

    private static ObjectIdSetter findObjectIdSetter(final Class<?> rowType, final String fieldName) {
        final Method setter = Beans.getPropSetter(rowType, fieldName);

        if (setter == null) {
            return null;
        }

        // The setter of an inherited generic id may accept Object after erasure. Inspect the type bound by rowType.
        final ObjectIdSetter candidate = buildObjectIdSetter(rowType, fieldName, setter);
        return candidate.parameterType() == String.class || candidate.parameterType() == ObjectId.class ? candidate : null;
    }

    private static String idPropertyNameOf(final Object obj) {
        final Class<?> cls = obj.getClass();

        if (Beans.isBeanClass(cls)) {
            final ObjectIdSetter idSetter = getObjectIdSetter(cls);

            if (idSetter != null) {
                // WHY propName (the key toDocument wrote) and not the setter's lower-cased name: for an acronym id (getID/setID)
                // that name is "id", which the document does not contain, so the id was kept as an ordinary "ID" field next to a
                // server-generated _id (see buildObjectIdSetter).
                // WHY an @Entity Map subclass with an id accessor pair (getId/setId) too, by the entry name earlier versions
                // looked up: they wrote its "id" entry as _id, and skipping it changed the identity of every such document
                // written since (its "id" kept as an ordinary field next to a server-generated _id: an insert no longer
                // conflicted on the id, and a lookup by _id no longer found it). Its entries are the document's fields, not
                // its accessors, so the key is the name of the entry, not of the getter. Read back as that Map class, the
                // document gives its _id entry, as it always did (readRow copies a document's fields into such a map as they are).
                return obj instanceof Map ? idSetter.legacyLookupName() : idSetter.propName();
            }
        }

        return _ID;
    }

    private static void resetObjectId(final Object obj, final Map<String, Object> doc) {
        final String idPropertyName = idPropertyNameOf(obj);

        if (idPropertyName != null && doc.containsKey(idPropertyName)) {
            Object id = doc.get(idPropertyName);

            // Convert to ObjectId only when the value unambiguously is one: a 24-hex-char String or a
            // 12-byte array. Any other legal _id value (an arbitrary String, a Date, other byte arrays)
            // is stored as-is. Converting unconditionally made any non-hex String id fail the whole write
            // with an IllegalArgumentException, and silently replaced a Date id with a freshly generated
            // (non-deterministic) ObjectId.
            if (id instanceof final String str && ObjectId.isValid(str)) {
                id = new ObjectId(str);
            } else if (id instanceof final byte[] bytes && bytes.length == 12) {
                id = new ObjectId(bytes);
            }

            if (id != null) {
                if (!_ID.equals(idPropertyName)) {
                    doc.remove(idPropertyName);
                }

                doc.put(_ID, id);
            } else {
                doc.remove(idPropertyName);
                doc.remove(_ID);
            }
        }
    }

    /**
     * Validates the supported Dataset row types before a query is constructed or executed: a class
     * {@link Beans#isBeanClass(Class)} accepts, or a Map type. That rule, not a list of classes, decides: besides entities it
     * accepts the single-value classes it takes for beans, getter-only value classes included: the BSON value classes
     * {@code Binary}, {@code Code}, {@code CodeWithScope}, {@code Symbol}, {@code BsonString}, {@code BsonInt32},
     * {@code BsonInt64}, {@code BsonDouble}, {@code BsonBoolean}, {@code BsonDateTime}, {@code BsonBinary},
     * {@code BsonDecimal128}, {@code BsonRegularExpression}, {@code BsonJavaScript}, {@code BsonJavaScriptWithScope},
     * {@code BsonSymbol} and {@code BsonDbPointer} (not {@code BsonObjectId}, {@code BsonNull}, {@code BsonTimestamp},
     * {@code BsonMinKey}, {@code BsonMaxKey}, {@code BsonUndefined}, {@code BsonValue}, {@code BsonNumber} nor
     * {@code BSONTimestamp}, which it rejects), and {@code Holder}, {@code MutableBoolean}, {@code AtomicBoolean},
     * {@code Triple}, {@code GregorianCalendar}, {@code ByteBuffer} and {@code TimeZone}, each of which {@code extractData}
     * reads from the one field of each document into a single column (see {@link #extractData(Collection, List, Class)}). A
     * class {@code Beans.isBeanClass} does not accept is rejected: one without a getter and setter pair ({@code Object}, an array
     * type), and, whatever properties it has, a {@code CharSequence} ({@code String}), a {@code Number} ({@code Integer},
     * {@code MutableInt}, {@code AtomicInteger}), a {@code Map.Entry} ({@code Pair}) or a {@code Collection} (a Map type is
     * accepted on its own). So is a {@code TimeZone} subclass that no stored time zone id is read as (such as
     * {@code SimpleTimeZone}: only the id of a time zone is stored, and it is read as the zone
     * {@code TimeZone.getTimeZone(id)} gives; use {@code TimeZone} as the row type).
     *
     * @param rowType the requested row type
     * @throws IllegalArgumentException if rowType is null, is neither a bean class nor assignable to Map, or is a
     *         {@code TimeZone} subclass that no stored time zone id is read as
     */
    protected static void checkResultClass(final Class<?> rowType) throws IllegalArgumentException {
        N.checkArgNotNull(rowType, cs.rowType);

        if (!(Beans.isBeanClass(rowType) || Map.class.isAssignableFrom(rowType))) {
            throw new IllegalArgumentException("The target class must be an entity class with getter/setter methods or Map.class/Document.class. But it is: "
                    + ClassUtil.getCanonicalClassName(rowType));
        }

        // A TimeZone subclass no stored id is read as (SimpleTimeZone): rejected here, before the query is sent, rather than
        // for each row once the rows are fetched.
        checkTimeZoneTarget(rowType);
    }

    /**
     * Internal {@link CodecRegistry} that lazily creates {@link GeneralCodec} instances for arbitrary Java
     * types (caching those of direct {@link #get(Class)} lookups; a calling registry caches the codecs it
     * obtains through {@link #get(Class, CodecRegistry)}). Combined with the MongoDB default codec registry, this allows
     * arbitrary bean classes (and other types) to be (de)serialized to/from BSON.
     */
    static class GeneralCodecRegistry implements CodecRegistry {

        /** Keeps a codec for the lifetime of its class, including classes from temporary class loaders. */
        private static final ClassValue<Codec<?>> pool = new ClassValue<>() {
            @Override
            protected Codec<?> computeValue(final Class<?> clazz) {
                return new GeneralCodec<>(clazz);
            }
        };

        /**
         * Returns a {@link Codec} for {@code clazz}, creating and caching a new {@link GeneralCodec}
         * on the first lookup. Subsequent calls return the same cached instance.
         *
         * @param <T> the encoded Java type
         * @param clazz the class to obtain a codec for
         * @return a codec that handles {@code clazz}; never {@code null}
         * @throws IllegalArgumentException if {@code clazz} is null
         */
        @Override
        public <T> Codec<T> get(final Class<T> clazz) throws IllegalArgumentException {
            N.checkArgNotNull(clazz, cs.clazz);

            // ClassValue cannot express the link between its key and the type argument of the codec.
            // computeValue always constructs GeneralCodec with the lookup class itself.
            @SuppressWarnings("unchecked")
            final Codec<T> codec = (Codec<T>) pool.get(clazz);
            return codec;
        }

        /**
         * Returns a {@link GeneralCodec} for {@code clazz} that resolves the codecs of nested values (the
         * property values of a bean) through {@code registry}, the registry performing the lookup. A
         * {@code null} registry is equivalent to {@link #get(Class)}. The calling registry caches the result.
         *
         * @param <T> the encoded Java type
         * @param clazz the class to obtain a codec for
         * @param registry the registry performing the lookup; may be null
         * @return a codec that handles {@code clazz}; never {@code null}
         * @throws IllegalArgumentException if {@code clazz} is null
         */
        @Override
        public <T> Codec<T> get(final Class<T> clazz, final CodecRegistry registry) throws IllegalArgumentException {
            // A collection's registry applies the client's UuidRepresentation (and any other codec overrides) to the codecs it
            // hands out. Resolving a bean's property values through the static registry instead ignored them, so a UUID inside
            // a nested bean failed with "The uuidRepresentation has not been specified" although a top-level UUID was written.
            if (registry == null) {
                return get(clazz);
            }

            N.checkArgNotNull(clazz, cs.clazz);

            return new GeneralCodec<>(clazz, registry);
        }
    }

    /**
     * Supplies the codec of each subclass of {@link Date} ({@link java.sql.Timestamp}, {@link java.sql.Date}, a user class).
     *
     * <p><b>WHY ahead of the driver's registry:</b> its {@code DateCodec} accepts these classes too, but decodes a plain
     * {@code Date}. {@code distinct("at", Timestamp.class)} then returned objects that are no {@code Timestamp}, and a record
     * with a {@code Timestamp} component could not be constructed.</p>
     */
    private static final class DateSubclassCodecProvider implements CodecProvider {
        @Override
        public <T> Codec<T> get(final Class<T> clazz, final CodecRegistry registry) {
            return clazz != Date.class && Date.class.isAssignableFrom(clazz) ? new DateSubclassCodec<>(clazz) : null;
        }
    }

    /** Stores a {@link Date} subclass as the driver does (a BSON date) and reads it back as {@code cls}. */
    private record DateSubclassCodec<T>(Class<T> cls) implements Codec<T> {
        @Override
        public void encode(final BsonWriter writer, final T value, final EncoderContext encoderContext) {
            writer.writeDateTime(((Date) value).getTime());
        }

        @Override
        public T decode(final BsonReader reader, final DecoderContext decoderContext) {
            return convertBsonValue(new Date(reader.readDateTime()), cls);
        }

        @Override
        public Class<T> getEncoderClass() {
            return cls;
        }
    }

    /**
     * Generic {@link Codec} that encodes bean-style entities as BSON documents (via
     * {@link MongoDBBase#toDocument(Object)}), a value of a BSON value class that has a driver codec ({@link Binary},
     * {@link Code}, {@code BsonInt64}, ...) through that codec, a {@link ByteBuffer} or {@code byte[]} as BSON binary, other arrays as BSON
     * arrays whose elements are encoded through the codec registry exactly as the elements of a {@code List} are, a
     * {@link TimeZone} of any class as a BSON string of its id ({@code "Europe/Paris"}; earlier versions wrote the document of
     * its accessor pairs, {@code {rawOffset, _id}} or {@code {rawOffset, ID}}, which is still read; only the id is kept, so the
     * value is read back as the zone {@code TimeZone.getTimeZone} gives that id, and the codec of a {@code TimeZone} subclass
     * such a zone is not, {@code SimpleTimeZone}, rejects every value it decodes with {@code IllegalArgumentException}), and other
     * types (including value types with bean accessors, such as {@code GregorianCalendar}) as their {@link N#stringOf(Object)}
     * string form, or as BSON null when that form is {@code null} (an empty {@code Optional}, a {@code Holder} of {@code null},
     * ...). The codec of a non-bean type that receives a value of another class (the driver hands the codec of a declared type,
     * such as {@code Object} or {@code Number} for a record component, values of any class) encodes it through the registry's
     * codec for the value's own class, as a {@link Document} field holding that value is encoded, except a {@link ByteBuffer},
     * a {@code byte[]} or another array, which it writes itself as above. Decoding mirrors this: entity classes are read as
     * Documents and then mapped to the bean, a BSON value class with a driver codec is read with that codec (and from a BSON
     * string only as the text earlier versions wrote for it), while other types parse a BSON string via {@link N#valueOf(String, Class)} (which
     * also reads the JSON text earlier versions wrote for an array) and convert any other BSON value (as decoded for a
     * {@link Document} field, a BSON array as a {@code List}) to the target type.
     *
     * @param <T> the Java type encoded and decoded by this codec
     */
    static class GeneralCodec<T> implements Codec<T>, OverridableUuidRepresentationCodec<T> {

        /** Default {@link DocumentCodec}, resolving nested values through {@link MongoDBBase#codecRegistry}. */
        private static final DocumentCodec defaultDocumentCodec = new DocumentCodec(codecRegistry, new BsonTypeClassMap());

        /** Reads a single non-string BSON value of any type during {@link #decode(BsonReader, DecoderContext)}. */
        private static final BsonValueCodec bsonValueCodec = new BsonValueCodec();

        /** Field name of the one-entry holder document used to decode a single value into its plain Java form. */
        private static final String VALUE_FIELD = "v";

        /** The {@code BsonTimestamp.toString()} text earlier versions stored: {@code Timestamp{value=V, seconds=S, inc=I}}. */
        private static final Pattern LEGACY_TIMESTAMP_TEXT = Pattern.compile("Timestamp\\{value=(-?\\d{1,19}), seconds=(-?\\d{1,10}), inc=(-?\\d{1,10})\\}");

        /** The deepest nesting of legacy container text that is parsed (MongoDB itself allows documents 100 levels deep). */
        private static final int MAX_LEGACY_CONTAINER_DEPTH = 200;

        /** The 24 lower-case hex digits of an {@code ObjectId} as {@code N.stringOf} wrote it inside legacy container text. */
        private static final Pattern LEGACY_HEX_OBJECT_ID = Pattern.compile("[0-9a-f]{24}");

        /** The {@code BsonObjectId.toString()} text earlier versions stored: {@code BsonObjectId{value=<24 lower-case hex digits>}}. */
        private static final Pattern LEGACY_OBJECT_ID_TEXT = Pattern.compile("BsonObjectId\\{value=([0-9a-f]{24})\\}");

        /**
         * The {@code BSONTimestamp.toString()} text earlier versions stored: {@code TS time:<Date.toString()> inc:<int>}, the date
         * as {@code EEE MMM dd HH:mm:ss <zone name> yyyy} (groups: local part, zone name, year, increment), or {@code null}.
         */
        private static final Pattern LEGACY_BSON_TIMESTAMP_TEXT = Pattern
                .compile("TS time:(?:null|([A-Z][a-z]{2} [A-Z][a-z]{2} \\d{2} \\d{2}:\\d{2}:\\d{2}) (\\S+) (\\d{4})) inc:(-?\\d{1,10})");

        /** The local date-time part of {@code Date.toString()} text, with the zone name removed: always US-English names. */
        private static final DateTimeFormatter DATE_TO_STRING_LOCAL_FORMAT = DateTimeFormatter.ofPattern("EEE MMM dd HH:mm:ss uuuu", Locale.US)
                .withResolverStyle(ResolverStyle.STRICT);

        /** The name {@code Date.toString()} writes for a custom offset zone or one without a short name: {@code GMT+05:45}, ... */
        private static final Pattern LEGACY_GMT_OFFSET_NAME = Pattern.compile("GMT[+-]\\d{2}:\\d{2}");

        /** The context the elements of an array are encoded with: the child context a {@code List}'s codec passes its elements. */
        private static final EncoderContext ELEMENT_CONTEXT = DEFAULT_ENCODER_CONTEXT;

        /**
         * The codec the driver's default registry has for each class ({@link #driverCodec(Class)}), cached because a failed
         * lookup throws: consulted by encode for every value of a subclass of a BSON value class.
         */
        private static final ClassValue<Optional<Codec<?>>> DRIVER_CODECS = new ClassValue<>() {
            @Override
            protected Optional<Codec<?>> computeValue(final Class<?> type) {
                return Optional.ofNullable(driverCodec(type));
            }
        };

        /** The Java class this codec handles. */
        private final Class<T> cls;

        /** {@code true} when {@link #cls} is a bean class, encoded in the document form; other values use the binary, array or string form. */
        private final boolean isEntityClass;

        /** {@link DocumentCodec} used to encode/decode the BSON document representation of beans. */
        private final DocumentCodec documentCodec;

        /** Registry resolving the codec of each element of an array value, the registry {@link #documentCodec} resolves through. */
        private final CodecRegistry registry;

        /**
         * The driver's default codec for a BSON value class ({@link Binary}, {@link Code}, {@code BsonInt64}, ...) that has one,
         * which every value of such a class is encoded and decoded with (for a user subclass of {@link Binary}, {@link Code} or
         * {@link Symbol}, the codec of its nearest superclass that has one, see {@link #superclassCodec}); {@code null} for any
         * other class.
         */
        private final Codec<?> bsonValueClassCodec;

        /**
         * {@code true} when {@link #bsonValueClassCodec} is the driver codec of a superclass of {@link #cls}, whose decoded value
         * is then an instance of that superclass (see {@link #toBsonValueSubclass(Object, Class, BsonValue, Codec)}).
         */
        private final boolean superclassCodec;

        /**
         * The codec a {@link CodeWithScope} value (of a user subclass too) is encoded and decoded with by the codec of
         * {@link Code} or a subclass of it: the driver's {@link CodeWithScopeCodec} over {@link #documentCodec}, so its scope is
         * resolved through this codec's registry; {@code null} for any other class.
         */
        private final CodeWithScopeCodec codeWithScopeCodec;

        /**
         * Creates a codec for the specified Java type.
         *
         * <p>The codec serializes bean-style entity classes as BSON documents, a {@link ByteBuffer} or {@code byte[]} as BSON
         * binary, a BSON value class that has a driver default codec ({@link Binary}, {@link Code}, {@code BsonInt64}, ...)
         * through that codec, other arrays as BSON arrays (each element encoded through {@link MongoDBBase#codecRegistry}), a
         * {@link TimeZone} as a string holding its id, and other values as strings using {@code N.stringOf(Object)}, except a
         * value of another class and an empty value wrapper (see
         * {@link #encode(BsonWriter, Object, EncoderContext)}).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Codec<MyEntity> codec = new MongoDBBase.GeneralCodec<>(MyEntity.class);
         * }</pre>
         *
         * @param cls the target Java type to encode/decode; must not be {@code null}
         * @throws IllegalArgumentException if {@code cls} is {@code null}
         */
        public GeneralCodec(final Class<T> cls) {
            this(cls, codecRegistry, defaultDocumentCodec);
        }

        /**
         * Creates a codec for the specified Java type that resolves nested values through {@code registry}.
         *
         * @param cls the target Java type to encode/decode; must not be {@code null}
         * @param registry the registry used for the codecs of a bean's property values and of an array's elements
         * @throws IllegalArgumentException if {@code cls} is {@code null}
         */
        GeneralCodec(final Class<T> cls, final CodecRegistry registry) {
            this(cls, registry, new DocumentCodec(registry, new BsonTypeClassMap()));
        }

        private GeneralCodec(final Class<T> cls, final CodecRegistry registry, final DocumentCodec documentCodec) {
            this.cls = N.checkArgNotNull(cls, cs.cls);
            // Beans.isBeanClass is also true for value types with getters/setters (GregorianCalendar, ByteBuffer, BSON value
            // classes): encoding those as a document of their bean properties dropped or corrupted the value itself (a Binary
            // could not be read back, its bean document lacking the data).
            // WHY not a TimeZone either: the classes of a java.util.TimeZone (TimeZone itself, sun.util.calendar.ZoneInfo, ...)
            // have a bean Type of the accessor pairs getID/setID and getRawOffset/setRawOffset, so a TimeZone-typed property
            // was written as the document {rawOffset, _id: <its id>} (earlier versions: {rawOffset, ID}), which no reader could
            // turn back into a time zone (TimeZone is abstract). It is a value: written as its id, read back from that text.
            isEntityClass = Beans.isBeanClass(cls) && isBeanRowType(cls);
            this.documentCodec = documentCodec;
            this.registry = registry;
            // WHY: earlier versions wrote a BSON value class in the document form, as the document of its bean properties
            // (GeneralCodec(BsonInt64) wrote {value: 5}, not the int64 5; a Binary {type, data}, which it could not read back).
            // Excluded from that form, it would reach the N.stringOf form, the JSON text of those properties as a BSON string.
            // The driver's own codec writes such a value as itself (a BSON int64, binary, JavaScript code, ...) and reads it
            // back; every such document written before is still read (see decode and readBeanDocument), and so is the
            // toString text written then for a class whose bean form had no properties ("BsonNull", "BsonMinKey",
            // "Timestamp{value=..., seconds=..., inc=...}", "BsonObjectId{value=<hex>}", ...; see parseWrittenText), which
            // earlier versions read back as a String. Looked up in the driver's default
            // registry, never in this codec's registry, which may resolve the class back to a GeneralCodec. A user subclass of
            // Binary, Code or Symbol (class MyBinary extends Binary), which has no driver codec, is written with the codec of
            // its nearest superclass that has one (Binary, Code, CodeWithScope, Symbol), as a value of such a subclass passed to
            // the codec of its superclass is (see encode), and read back as an instance of the subclass when one can be built
            // (see toBsonValueSubclass). WHY: the regular forms wrote it as its toString text ("org.bson.types.Binary@20",
            // its bytes lost) or as JSON text of its bean properties. Any other class without a driver codec (BsonNumber, ...)
            // keeps the regular forms, which encode a value of another class
            // through the codec of its own class. So are BsonDocument, RawBsonDocument, BsonArray and RawBsonArray: as a Map or
            // List they are no BSON value class elsewhere, but their N.stringOf form was the JSON text of the bean form of each
            // value ({"a": {"value": 1}}), which failed to read back (ClassCastException, "No default constructor found").
            // So is BSONTimestamp, which has no bean form: its N.stringOf text ("TS time:Wed Dec 31 16:00:07 PST 1969 inc:3", in
            // the JVM's default time zone) could not be read back at all, while the driver's codec writes it as a BSON timestamp.
            final Codec<T> ownDriverCodec = isBsonValueClass(cls) || isBsonContainerClass(cls) || cls == BSONTimestamp.class ? driverCodec(cls) : null;
            Codec<?> superclassDriverCodec = null;

            if (ownDriverCodec == null && (Binary.class.isAssignableFrom(cls) || Code.class.isAssignableFrom(cls) || Symbol.class.isAssignableFrom(cls))) {
                // the walk ends at Binary, Code or Symbol at the latest, each of which has a driver codec
                for (Class<?> superclass = cls.getSuperclass(); superclass != null && superclassDriverCodec == null; superclass = superclass.getSuperclass()) {
                    superclassDriverCodec = DRIVER_CODECS.get(superclass).orElseNull();
                }
            }

            // WHY CodeWithScope (and a user subclass of it) through this codec's own DocumentCodec: the driver's codec from its
            // default registry encodes and decodes the scope document through that default registry, so a scope value only this
            // codec's registry can encode (a BigInteger, a bean, a TimeZone, ...) failed with CodecConfigurationException, and the
            // UUID representation of the collection's registry (withUuidRepresentation) was ignored, where a plain CodeWithScope
            // value resolved through the registry keeps both.
            final Codec<?> driverValueCodec = ownDriverCodec != null ? ownDriverCodec : superclassDriverCodec;
            final CodeWithScopeCodec scopeCodec = Code.class.isAssignableFrom(cls) ? new CodeWithScopeCodec(documentCodec) : null;

            this.bsonValueClassCodec = driverValueCodec != null && CodeWithScope.class.isAssignableFrom(cls) ? scopeCodec : driverValueCodec;
            this.superclassCodec = superclassDriverCodec != null;
            this.codeWithScopeCodec = scopeCodec;
        }

        /** Returns the codec the driver's default registry has for {@code cls}, or {@code null} when it has none. */
        private static <T> Codec<T> driverCodec(final Class<T> cls) {
            try {
                return MongoClientSettings.getDefaultCodecRegistry().get(cls);
            } catch (final CodecConfigurationException e) {
                return null;
            }
        }

        /**
         * Returns a codec that encodes and decodes BSON binary UUID values (inside a bean document, inside an array such
         * as {@code UUID[]}, or as the value of a non-bean type such as {@code Object}) with {@code uuidRepresentation}.
         *
         * @param uuidRepresentation the UUID representation to use; must not be {@code null}
         * @return this codec if it already uses {@code uuidRepresentation}, otherwise a new codec for the same type
         * @throws IllegalArgumentException if {@code uuidRepresentation} is {@code null}
         */
        @Override
        public Codec<T> withUuidRepresentation(final UuidRepresentation uuidRepresentation) throws IllegalArgumentException {
            // The driver's DocumentCodec does not reject null itself: it returned a codec holding a null representation.
            N.checkArgNotNull(uuidRepresentation, cs.uuidRepresentation);

            final Codec<Document> codec = documentCodec.withUuidRepresentation(uuidRepresentation);

            return codec == documentCodec ? this
                    : new GeneralCodec<>(cls, CodecRegistries.withUuidRepresentation(registry, uuidRepresentation), (DocumentCodec) codec);
        }

        /**
         * Encodes {@code value} into the supplied BSON writer. Beans are first converted with
         * {@link MongoDBBase#toDocument(Object)} and written through this codec's {@link DocumentCodec}; a value of a BSON value
         * class that has a driver codec ({@link Binary}, {@code BsonInt64}, ..., and {@link BSONTimestamp}, as a BSON timestamp)
         * through that codec, as itself (a value of a
         * subclass that has a driver codec of its own, such as a {@code CodeWithScope} passed to the codec of {@link Code},
         * through that subclass's codec, so its scope is kept; a codec of a user subclass of {@link Binary}, {@link Code} or
         * {@link Symbol}, which has no driver codec, through the codec of its nearest superclass that has one); the remaining
         * bytes of a {@link ByteBuffer}, and a {@code byte[]}, are written as BSON binary; a {@link TimeZone} as a BSON string of
         * its id ({@code TimeZone.getID()}); any other array is written as a BSON
         * array, each element through the codec its class has in this codec's registry (as the codec of a {@code List} writes
         * the same element: a {@code char} as a one-character string, a nested array as a nested BSON array, {@code null} as
         * BSON null); a value of another class than this codec's (passed to the codec of a declared type such as {@code Object}
         * or {@code Number}) through the codec its own class has in this codec's registry, as a {@link Document} field holding it
         * is written; and all other values as their {@code N.stringOf(Object)} string representation, or as BSON null when
         * that representation is {@code null} (an empty {@code Optional}, {@code Nullable} or {@code OptionalInt}, a
         * {@code Holder} of {@code null}, ...).
         *
         * @param writer destination writer; must not be null
         * @param value the value to encode; must not be null for bean types, while null scalar values are forwarded to the writer
         * @param encoderContext encoder context required for bean values and ignored for scalar and array values
         * @throws IllegalArgumentException if {@code writer} is null, or this codec handles a bean type and {@code value} or
         *         {@code encoderContext} is null, or a bean value cannot be converted to a BSON document, or a scalar value is null
         *         and the writer rejects the resulting null string
         * @throws BsonInvalidOperationException if the writer is not positioned to accept the encoded value
         * @throws CodecConfigurationException if a bean property value, an array element or a value of another class than this
         *         codec's has no usable BSON codec (for example a {@code UUID} when the registry specifies no UUID representation)
         * @throws RuntimeException if a bean getter or nested codec throws while converting or encoding {@code value}
         */
        @Override
        public void encode(final BsonWriter writer, final T value, final EncoderContext encoderContext)
                throws IllegalArgumentException, BsonInvalidOperationException, CodecConfigurationException, RuntimeException {
            N.checkArgNotNull(writer, cs.writer);

            if (isEntityClass) {
                N.checkArgNotNull(value, cs.value);
                N.checkArgNotNull(encoderContext, cs.encoderContext);

                documentCodec.encode(writer, toDocument(value), encoderContext);
            } else if (bsonValueClassCodec != null && cls.isInstance(value)) {
                // A BSON value class with a driver codec: written as itself (see the constructor). WHY: a value of a subclass
                // that has a driver codec of its own is written with that codec, not this class's: GeneralCodec<Code> wrote a
                // CodeWithScope with the Code codec, dropping its scope. A subclass without one (an anonymous Binary subclass)
                // keeps this class's codec, which writes all it has.
                // (A CodeWithScope, also of a user subclass, with the codec over this codec's own registry: see the constructor.)
                final Codec<?> ownCodec = value instanceof CodeWithScope && codeWithScopeCodec != null ? codeWithScopeCodec
                        : value.getClass() == cls ? null : DRIVER_CODECS.get(value.getClass()).orElseNull();

                final Codec<?> codec = ownCodec == null ? bsonValueClassCodec : ownCodec;
                encodeDriverValue(codec, writer, value, encoderContext == null ? DEFAULT_ENCODER_CONTEXT : encoderContext);
            } else if (value instanceof final ByteBuffer buffer) {
                // N.stringOf does not render a buffer's remaining bytes (a freshly wrapped buffer became ""). Store them as
                // BSON binary, like a byte[]; reads convert a Binary back into a readable ByteBuffer.
                final byte[] bytes = new byte[buffer.remaining()];
                buffer.duplicate().get(bytes);
                writer.writeBinaryData(new BsonBinary(bytes));
            } else if (value instanceof final byte[] bytes) {
                // BSON binary, as the driver's ByteArrayCodec writes it (that codec precedes this one in codecRegistry, so only
                // a direct use of this codec gets here), not a BSON array of int32 values like the other arrays below.
                writer.writeBinaryData(new BsonBinary(bytes));
            } else if (value instanceof final TimeZone zone) {
                // Its id, which names the zone ("Europe/Paris", "GMT+05:30"): N.stringOf gives the JSON text of its accessor
                // pairs ({"rawOffset": 3600000, "ID": "Europe/Paris"}), which nothing reads back (see the constructor).
                writer.writeString(zone.getID());
            } else if (value != null && value.getClass().isArray()) {
                // WHY: the driver has no codec for a Java array, so the registry resolves every array type but byte[] to this
                // codec, which wrote the array's N.stringOf JSON text as a BSON string: a query on an element (eq("tags", "a"))
                // matched nothing, $push/$addToSet failed on the field, and a ByteBuffer[] lost its bytes ([""]). Write a BSON
                // array instead, each element encoded through the registry exactly as the codec of a List encodes the same
                // element (null as BSON null, a nested array through this codec again). Text written before is still read back
                // (see convertBsonValue).
                writer.writeStartArray();

                // Resolve the boxed codec once per array. Direct BSON writes silently ignored client codecs
                // and made primitive arrays differ from boxed arrays and lists of the same values.
                if (value instanceof final int[] ints) {
                    final Codec<Integer> codec = registry.get(Integer.class);
                    for (final int element : ints) {
                        codec.encode(writer, element, ELEMENT_CONTEXT);
                    }
                } else if (value instanceof final long[] longs) {
                    final Codec<Long> codec = registry.get(Long.class);
                    for (final long element : longs) {
                        codec.encode(writer, element, ELEMENT_CONTEXT);
                    }
                } else if (value instanceof final double[] doubles) {
                    final Codec<Double> codec = registry.get(Double.class);
                    for (final double element : doubles) {
                        codec.encode(writer, element, ELEMENT_CONTEXT);
                    }
                } else if (value instanceof final float[] floats) {
                    final Codec<Float> codec = registry.get(Float.class);
                    for (final float element : floats) {
                        codec.encode(writer, element, ELEMENT_CONTEXT);
                    }
                } else if (value instanceof final short[] shorts) {
                    final Codec<Short> codec = registry.get(Short.class);
                    for (final short element : shorts) {
                        codec.encode(writer, element, ELEMENT_CONTEXT);
                    }
                } else if (value instanceof final boolean[] booleans) {
                    final Codec<Boolean> codec = registry.get(Boolean.class);
                    for (final boolean element : booleans) {
                        codec.encode(writer, element, ELEMENT_CONTEXT);
                    }
                } else if (value instanceof final char[] chars) {
                    final Codec<Character> codec = registry.get(Character.class);
                    for (final char element : chars) {
                        codec.encode(writer, element, ELEMENT_CONTEXT);
                    }
                } else {
                    // Cache the last element codec for homogeneous Object[] arrays to avoid repeated registry lookups.
                    Class<?> lastClass = null;
                    Codec<?> lastCodec = null;

                    for (final Object element : (Object[]) value) {
                        if (element == null) {
                            writer.writeNull();
                        } else {
                            final Class<?> elementClass = element.getClass();
                            if (elementClass != lastClass) {
                                lastClass = elementClass;
                                lastCodec = registry.get(elementClass);
                            }
                            encodeWithCodec(lastCodec, writer, element);
                        }
                    }
                }

                writer.writeEndArray();
            } else if (value != null && value.getClass() != cls) {
                // WHY: the codec registry resolves a value by its own class (in a Document, a List, an array), so this codec only
                // sees a value of another class when the driver looks a codec up by a DECLARED type: the record codec encodes each
                // component (and the elements of a component's typed container) with the codec of its declared type, and Object,
                // Number, an interface, ... have no driver codec. Rendered through N.stringOf, a Number component holding 11 was
                // stored as the text "11", which then failed to read back ("No public static method or constructor found in
                // java.lang.Number"), and the values of a Map<String, Object> component turned into text (1 -> "1"). Encode the
                // value as a Document field holding it is encoded, with the registry's codec for its own class.
                encodeElement(writer, value, value.getClass());
            } else {
                final String text = N.stringOf(value);

                if (text == null && value != null) {
                    // WHY: an empty Optional/Nullable/OptionalInt/... or a Holder of null has no string form, and writeString(null)
                    // failed the whole write ("value can not be null"). Store BSON null, as DynamoDB stores NULL for such a value.
                    writer.writeNull();
                } else {
                    writer.writeString(text);
                }
            }
        }

        // A driver's codec can encode a superclass and return that superclass on decode. Keep its
        // declared type independent of T until the subclass has been reconstructed and checked.
        private static <E> void encodeDriverValue(final Codec<E> codec, final BsonWriter writer, final Object value, final EncoderContext context) {
            codec.encode(writer, codec.getEncoderClass().cast(value), context);
        }

        private <E> void encodeElement(final BsonWriter writer, final Object value, final Class<E> type) {
            registry.get(type).encode(writer, type.cast(value), ELEMENT_CONTEXT);
        }

        @SuppressWarnings({ "rawtypes", "unchecked" })
        private static void encodeWithCodec(final Codec codec, final BsonWriter writer, final Object value) {
            codec.encode(writer, value, ELEMENT_CONTEXT);
        }

        /**
         * Decodes the next BSON value into an instance of {@link #cls}. Beans are read as a
         * {@link Document} through this codec's {@link DocumentCodec} and then mapped via
         * {@link MongoDBBase#readRow(Document, Class)}. A BSON value class that has a driver codec (and {@link BSONTimestamp})
         * reads a value of its own BSON type with that codec (a BSON int64 as a {@code BsonInt64}, a BSON timestamp as a
         * {@code BSONTimestamp}; a user subclass of {@link Binary}, {@link Code} or {@link Symbol}: with the codec of its nearest
         * superclass that has one, as an instance of the subclass built by its public constructor taking that state, such as
         * {@code MyBinary(byte, byte[])}, or {@code IllegalArgumentException} when no such constructor preserves the value).
         * A JavaScript scope must retain its fields and their order, including nested documents. The same
         * constructor checks apply to values stored in the earlier document form.
         * The codec also reads the document of bean properties that earlier
         * versions wrote ({@code {value: 5}} for a {@code BsonInt64} 5, {@code {value: <long>}} for a {@code BsonDateTime},
         * {@code {code}}, {@code {symbol}}, {@code {pattern, options}}, {@code {type, data}} for a {@link Binary} or
         * {@code BsonBinary}, {@code {code, scope}} (for a {@code Code}, the {@code CodeWithScope} it was written from),
         * {@code {namespace, id}}) as that value, and the {@code toString} text they
         * wrote for {@code BsonTimestamp}, {@code BsonObjectId}, {@code BsonNull}, {@code BsonMinKey}, {@code BsonMaxKey},
         * {@code BsonUndefined} and {@code BSONTimestamp} (whose date text is in the writing JVM's time zone, see
         * {@link #parseLegacyBsonTimestampText(String)}), and the JSON text they wrote for {@code BsonDocument}, {@code RawBsonDocument}, {@code BsonArray}
         * and {@code RawBsonArray} (each of which is otherwise read with the driver's codec, as encode writes it), too; a BSON null
         * read for {@code BsonNull} or {@code BsonValue} is {@code BsonNull.VALUE} (the value encode writes as BSON null), and
         * any other BSON string read for such a class ({@code "5"}, {@code "{}"} or the JSON of its bean properties such as
         * {@code {"value": 5}} for {@code BsonInt64}, which no version wrote) is rejected with an
         * {@code IllegalArgumentException}. For all other types (and
         * other BSON types) a BSON string is parsed using {@code N.valueOf(String, Class)} or, for a class it has no parser for,
         * with the parser matching the text encode writes ({@code Year.parse}, {@code Locale}, {@code Charset.forName}, ..., see
         * {@link #valueOfText(String)}) ({@link Number} itself: as a number, see
         * {@link MongoDBBase#convertBsonValue(Object, Class)}), and any other BSON value (number, document, array, null, ...) is
         * decoded to the plain Java value a {@link Document} field would hold and then converted to the target
         * type (so an {@code Object} target receives that value unchanged).
         *
         * @param reader BSON reader positioned at the value to decode; must not be null
         * @param decoderContext decoder context forwarded to the underlying document codec for bean values; ignored for scalar values
         *        and may be null when no nested bean-field codec requires it
         * @return the decoded value
         * @throws IllegalArgumentException if {@code reader} is null or a decoded value cannot be converted to the target Java type
         *         (also a value the conversion returns as another class, such as a BSON string read for {@code BsonObjectId}, which
         *         {@code N.valueOf} cannot parse and returns as the {@code String} itself), or a BSON string is not valid text of the
         *         target type: a {@code java.time} value ({@code ZonedDateTime}, {@code OffsetDateTime}, ...) whose parser fails, or
         *         a number, {@code Duration} or {@code Decimal128} it cannot hold (for {@code BigDecimal}, {@code Long},
         *         {@code BigInteger}, {@code Duration}, ... the {@code NumberFormatException} subclass of it)
         * @throws BsonInvalidOperationException if a bean value is not a BSON document, or the reader is not yet positioned on a value
         *         and that value is not a BSON string
         * @throws CodecConfigurationException if a nested BSON value has no usable codec
         * @throws NullPointerException if {@code decoderContext} is null and a nested field codec needs that context while decoding a bean document
         * @throws RuntimeException if a decoded value overflows its target numeric range, a registered converter or type handler throws,
         *         or a nested codec, bean constructor, or bean setter throws while decoding the value
         */
        @Override
        public T decode(final BsonReader reader, final DecoderContext decoderContext)
                throws IllegalArgumentException, BsonInvalidOperationException, CodecConfigurationException, NullPointerException, RuntimeException {
            N.checkArgNotNull(reader, cs.reader);

            if (isEntityClass) {
                return readRow(documentCodec.decode(reader, decoderContext), cls);
            }

            final BsonType bsonType = reader.getCurrentBsonType();

            if (bsonType == BsonType.NULL && BsonValue.class.isAssignableFrom(cls) && cls.isAssignableFrom(BsonNull.class)) {
                // encode writes BsonNull.VALUE as BSON null; read it back as that value, as the driver's BsonValueCodec does.
                // WHY also for BsonValue: GeneralCodec<BsonValue> wrote BsonNull.VALUE as BSON null and read it back as null,
                // so it did not round-trip its own output. Object (also a supertype of BsonNull) keeps null, as a Document field.
                reader.readNull();
                return cls.cast(BsonNull.VALUE);
            } else if (bsonValueClassCodec != null && bsonType == null && (cls == BsonDocument.class || cls == RawBsonDocument.class)) {
                // A fresh BsonDocumentReader starts at State.INITIAL with getCurrentBsonType() == null (top-level document);
                // delegate directly to the driver's document codec just as DocumentCodec does for beans.
                final Object decoded = bsonValueClassCodec.decode(reader, decoderContext == null ? DEFAULT_DECODER_CONTEXT : decoderContext);

                return cls.isInstance(decoded) ? cls.cast(decoded) : checkDecoded(convertBsonValue(decoded, cls), BsonType.DOCUMENT);
            } else if (bsonValueClassCodec != null && bsonType != null && bsonType != BsonType.NULL) {
                // A BSON value class with a driver codec reads its own BSON type with that codec, as encode writes it (a
                // BsonString would otherwise be parsed from its text as a bean). Any other BSON type (an int32 for BsonInt64:
                // MongoDB mixes int32 and int64 values of one field, or the text an earlier version wrote) is read below as
                // for any other class.
                final BsonValue bsonValue = bsonValueCodec.decode(reader, DEFAULT_DECODER_CONTEXT);
                final BsonDocumentReader valueReader = new BsonDocumentReader(new BsonDocument(VALUE_FIELD, bsonValue));
                valueReader.readStartDocument();
                valueReader.readName();

                try {
                    final Object decoded = bsonValueClassCodec.decode(valueReader, DEFAULT_DECODER_CONTEXT);

                    if (superclassCodec) {
                        // the codec of cls's superclass returns an instance of that superclass
                        return checkDecoded(toBsonValueSubclass(decoded, cls, bsonValue, documentCodec), bsonType);
                    }

                    // The driver's codec for RawBsonArray is the BsonArrayCodec, which returns a BsonArray.
                    return cls.isInstance(decoded) ? cls.cast(decoded) : checkDecoded(convertBsonValue(decoded, cls), bsonType);
                } catch (final BsonInvalidOperationException e) {
                    // not the class's own BSON type: converted below
                }

                if (bsonValue instanceof final BsonString text) {
                    // only the text an earlier version wrote for cls (see valueOfText); other text ("5" or {"value": 5} for
                    // BsonInt64) is rejected by checkDecoded with an IllegalArgumentException, as documented
                    return checkDecoded(valueOfText(text.getValue()), bsonType);
                } else if (bsonValue instanceof final BsonDocument document) {
                    // WHY: earlier versions encoded a BSON value class as the document of its bean properties ({value: 5} for a
                    // BsonInt64 5, {code: "x"} for a BsonJavaScript, {type: 0, data: <binary>} for a Binary); converted as an
                    // embedded document, such a stored value failed ("it is stored as a BSON DOCUMENT").
                    final Object legacy = readBeanDocument(document);

                    if (legacy != null) {
                        return checkDecoded(legacy, bsonType);
                    } else if (BsonValue.class.isAssignableFrom(cls) && !isBsonContainerClass(cls)) {
                        // {value: x} of BsonInt64, BsonString, ...: read as a single-value row of that sole field, as they were.
                        // WHY only a document of the class's own properties (or an empty one): the sole field was read whatever
                        // its name, so a document describing another value ({x: 1}, {flag: true}) silently became a BsonInt64 1
                        // or a BsonBoolean true, where the same document is rejected for a Code or Symbol.
                        checkOwnPropertyDocument(document);

                        return checkDecoded(readRow(documentCodec.decode(new BsonDocumentReader(document), DEFAULT_DECODER_CONTEXT), cls), bsonType);
                    }
                }

                return checkDecoded(decodeHeldValue(bsonValue), bsonType);
            }

            // Types without a driver codec (e.g. Object, Number) resolve to this codec, so the driver's
            // distinct(field, Object.class) hands it values of any BSON type; readString only accepts a BSON string.
            // Decode any other value the way a Document field value is decoded, then convert it to cls. A string (or a
            // reader not yet positioned on a value) keeps the string-parsing path that mirrors encode.
            if (bsonType == null || bsonType == BsonType.STRING) {
                // Number itself: the text encode writes for a value without a driver codec (see convertBsonValue).
                return checkDecoded(cls == Number.class ? convertBsonValue(reader.readString(), cls) : valueOfText(reader.readString()), BsonType.STRING);
            }

            return checkDecoded(decodeHeldValue(bsonValueCodec.decode(reader, DEFAULT_DECODER_CONTEXT)), bsonType);
        }

        /**
         * Rejects a non-empty {@code document} that holds none of the bean properties of the BSON value class {@link #cls}
         * ({@code value} of a {@code BsonInt64} or {@code BsonString}, ...), by the rule of
         * {@link MongoDBBase#toBsonValueClassFromDocument(Map, Class, Type)}: no version wrote such a document for the class.
         *
         * @throws IllegalArgumentException if {@code document} is not empty and none of its keys names a property of the class
         */
        private void checkOwnPropertyDocument(final BsonDocument document) throws IllegalArgumentException {
            if (document.isEmpty()) {
                return;
            }

            final ParserUtil.BeanInfo beanInfo = Beans.isBeanClass(cls) ? ParserUtil.getBeanInfo(cls) : null;

            if (beanInfo != null) {
                for (final String key : document.keySet()) {
                    if (beanInfo.getPropInfo(key) != null) {
                        return;
                    }
                }
            }

            throw new IllegalArgumentException("Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(cls) + ": it holds none of the "
                    + cls.getSimpleName() + " properties " + (beanInfo == null ? List.of() : beanInfo.propNameList) + ": " + safeDescribe(document));
        }

        /** Decodes {@code bsonValue} to the plain Java value a {@link Document} field holding it has, then converts it to {@link #cls}. */
        private T decodeHeldValue(final BsonValue bsonValue) {
            final BsonDocument holder = new BsonDocument(VALUE_FIELD, bsonValue);

            return convertBsonValue(documentCodec.decode(new BsonDocumentReader(holder), DEFAULT_DECODER_CONTEXT).get(VALUE_FIELD), cls);
        }

        /**
         * Returns the value of {@link #cls} that {@code document} describes when it is the document of bean properties earlier
         * versions wrote for that BSON value class (see the constructor): {@code {value: <long>}} for {@code BsonDateTime},
         * {@code {code}} for {@code BsonJavaScript}, {@code {symbol}} for {@code BsonSymbol}, {@code {pattern, options}} for
         * {@code BsonRegularExpression}, {@code {type, data}} for {@link Binary} (or a user subclass of it, as an instance of it
         * when one can be built, see {@link #toBsonValueSubclass(Binary, Class)}) and {@code BsonBinary}, {@code {code, scope}} for
         * {@code BsonJavaScriptWithScope}, and as a {@link CodeWithScope} for {@link Code} or {@code CodeWithScope}, and
         * {@code {namespace, id}} for {@code BsonDbPointer}; otherwise {@code null} (the
         * {@code {value: x}} document of {@code BsonInt64}, {@code BsonString}, ... is read by {@code decode} itself).
         */
        private Object readBeanDocument(final BsonDocument document) {
            final int size = document.size();
            final BsonValue value = document.get("value");
            final BsonValue code = document.get("code");
            final BsonValue type = document.get("type");
            final BsonValue data = document.get("data");

            if (cls == BsonDateTime.class && size == 1 && value != null && (value.isInt64() || value.isInt32())) {
                return new BsonDateTime(value.asNumber().longValue());
            } else if (cls == BsonJavaScript.class && size == 1 && code != null && code.isString()) {
                return new BsonJavaScript(code.asString().getValue());
            } else if (cls == BsonSymbol.class && size == 1 && document.get("symbol") instanceof final BsonString symbol) {
                return new BsonSymbol(symbol.getValue());
            } else if (cls == BsonRegularExpression.class && size == 2 && document.get("pattern") instanceof final BsonString pattern
                    && document.get("options") instanceof final BsonString options) {
                return new BsonRegularExpression(pattern.getValue(), options.getValue());
            } else if ((Binary.class.isAssignableFrom(cls) || cls == BsonBinary.class) && size == 2 && type != null && type.isInt32() && data != null
                    && data.isBinary() && type.asInt32().getValue() >= Byte.MIN_VALUE && type.asInt32().getValue() <= 0xFF) {
                // the subtype byte, written as the signed byte getType() returns, or read as unsigned (0x80 as 128)
                final byte subType = (byte) type.asInt32().getValue();
                final byte[] bytes = data.asBinary().getData();

                // a user subclass of Binary (written in this form by earlier versions as well): an instance of it, when one can be
                // built (see toBsonValueSubclass), which decode's checkDecoded otherwise rejects
                return cls == BsonBinary.class ? new BsonBinary(subType, bytes) : toBsonValueSubclass(new Binary(subType, bytes), cls);
            } else if (cls == BsonJavaScriptWithScope.class && size == 2 && code != null && code.isString()
                    && document.get("scope") instanceof final BsonDocument scope) {
                return new BsonJavaScriptWithScope(code.asString().getValue(), scope);
            } else if (Code.class.isAssignableFrom(cls) && size == 2 && code != null && code.isString()
                    && document.get("scope") instanceof final BsonDocument scope) {
                // The legacy document stores both the code and the scope, even for a Code-typed value.
                // Use this registry for both scope decodes so UUID representations agree.
                final String text = code.asString().getValue();
                final CodeWithScope decoded = new CodeWithScope(text, documentCodec.decode(new BsonDocumentReader(scope), DEFAULT_DECODER_CONTEXT));
                return cls.isInstance(decoded) ? decoded : toBsonValueSubclass(decoded, cls, new BsonJavaScriptWithScope(text, scope), documentCodec);
            } else if (cls == BsonDbPointer.class && size == 2 && document.get("namespace") instanceof final BsonString namespace
                    && document.get("id") instanceof final BsonObjectId id) {
                return new BsonDbPointer(namespace.getValue(), id.getValue());
            }

            return null;
        }

        /**
         * Returns {@code true} when the JSON {@code text} nests objects and arrays more than {@code maxDepth} levels deep,
         * counting the brackets outside string literals.
         */
        private static boolean exceedsJsonDepth(final String text, final int maxDepth) {
            int depth = 0;
            boolean inString = false;

            for (int i = 0, len = text.length(); i < len; i++) {
                final char ch = text.charAt(i);

                if (inString) {
                    if (ch == '\\') {
                        i++; // the escaped character
                    } else if (ch == '"') {
                        inString = false;
                    }
                } else if (ch == '"') {
                    inString = true;
                } else if (ch == '{' || ch == '[') {
                    if (++depth > maxDepth) {
                        return true;
                    }
                } else if (ch == '}' || ch == ']') {
                    depth--;
                }
            }

            return false;
        }

        /** Returns {@code true} for the BSON container classes GeneralCodec encodes with the driver's codec: see the constructor. */
        private static boolean isBsonContainerClass(final Class<?> cls) {
            return cls == BsonDocument.class || cls == RawBsonDocument.class || cls == BsonArray.class || cls == RawBsonArray.class;
        }

        /**
         * Parses the {@code N.stringOf(Object)} text earlier versions wrote for a {@link BsonDocument}, {@link RawBsonDocument},
         * {@link BsonArray}, {@link RawBsonArray} or {@link BsonJavaScriptWithScope}: the JSON in which every value is the bean
         * form of a BSON value ({@code {"a": {"value": 1}, "b": [{"value": "x"}]}}). Returns {@code null} for any other text.
         * Only text that {@code N.stringOf} renders again exactly from the parsed container is accepted. The bean forms read are those that text
         * held: {@code {"value": <number, string or boolean>}} (an int32, int64 or double as the JSON number is written, so the
         * text is lossy: an int64, an integral Decimal128 or a date-time that fits an int32 comes back as an int32, a larger one
         * as an int64, and a non-integral Decimal128 as a double), {@code {"code": s}}, {@code {"code": s, "scope": {...}}},
         * {@code {"symbol": s}}, {@code {"pattern": s, "options": s}}, {@code {"namespace": s, "id": "<hex>"}} and
         * {@code {"type": n, "data": [bytes]}}. Text nested deeper than {@link #MAX_LEGACY_CONTAINER_DEPTH} is rejected.
         */
        private static Object parseLegacyContainerText(final String text, final Class<?> cls) {
            final boolean document = cls == BsonDocument.class || cls == RawBsonDocument.class;

            // WHY: parsing, unwrapping and rendering recurse once per level, so deeply nested text ({"a": {"a": ... 5000 times)
            // failed with a StackOverflowError instead of being rejected.
            if (exceedsJsonDepth(text, MAX_LEGACY_CONTAINER_DEPTH)) {
                return null;
            }

            try {
                final BsonValue parsed;

                if (cls == BsonJavaScriptWithScope.class) {
                    parsed = text.startsWith("{") ? unwrapLegacyValue(BsonDocument.parse(text)) : null;
                    if (!(parsed instanceof BsonJavaScriptWithScope)) {
                        return null;
                    }
                } else if (document) {
                    parsed = text.startsWith("{") ? unwrapLegacyDocument(BsonDocument.parse(text)) : null;
                } else {
                    parsed = text.startsWith("[") ? unwrapLegacyValue(BsonArray.parse(text)) : null;
                }

                if (parsed == null || !N.stringOf(parsed).equals(text)) {
                    return null;
                } else if (cls == RawBsonDocument.class) {
                    return new RawBsonDocument((BsonDocument) parsed, BSON_DOCUMENT_CODEC);
                } else if (cls == RawBsonArray.class) {
                    return convertBsonValue(parsed, RawBsonArray.class);
                }

                return parsed;
            } catch (final RuntimeException e) {
                // not JSON (JsonParseException, ...) or not renderable: not the text this class wrote
                return null;
            }
        }

        /** Unwraps the bean form of each value of a legacy container document (see {@link #parseLegacyContainerText}), or returns {@code null}. */
        private static BsonDocument unwrapLegacyDocument(final BsonDocument document) {
            final BsonDocument result = new BsonDocument();

            for (final Map.Entry<String, BsonValue> entry : document.entrySet()) {
                final BsonValue value = unwrapLegacyValue(entry.getValue());

                if (value == null) {
                    return null;
                }

                result.append(entry.getKey(), value);
            }

            return result;
        }

        /**
         * Unwraps one value position of a legacy container: an array (each element unwrapped), the bean form of a BSON value, or
         * a nested document; {@code null} for anything else (such as a bare scalar, which that text never held).
         */
        private static BsonValue unwrapLegacyValue(final BsonValue node) {
            if (node instanceof final BsonArray array) {
                final List<BsonValue> values = new ArrayList<>(array.size());

                for (final BsonValue element : array) {
                    final BsonValue value = unwrapLegacyValue(element);

                    if (value == null) {
                        return null;
                    }

                    values.add(value);
                }

                return new BsonArray(values);
            }

            if (!(node instanceof final BsonDocument document)) {
                return null;
            }

            // A nested document holds bean forms, documents and arrays only, never a bare scalar, so a document with a bare
            // scalar value is the bean form of a value.
            final int size = document.size();
            final BsonValue value = document.get("value");

            if (size == 1 && value != null && (value.isNumber() || value.isString() || value.isBoolean())) {
                return value;
            } else if (size == 1 && document.get("code") instanceof final BsonString code) {
                return new BsonJavaScript(code.getValue());
            } else if (size == 1 && document.get("symbol") instanceof final BsonString symbol) {
                return new BsonSymbol(symbol.getValue());
            } else if (size == 2 && document.get("pattern") instanceof final BsonString pattern
                    && document.get("options") instanceof final BsonString options) {
                return new BsonRegularExpression(pattern.getValue(), options.getValue());
            } else if (size == 2 && document.get("type") instanceof final BsonInt32 type && document.get("data") instanceof final BsonArray data) {
                return legacyBinary(type.getValue(), data);
            } else if (size == 2 && document.get("code") instanceof final BsonString code && document.get("scope") instanceof final BsonDocument scope) {
                final BsonDocument unwrappedScope = unwrapLegacyDocument(scope);

                return unwrappedScope == null ? null : new BsonJavaScriptWithScope(code.getValue(), unwrappedScope);
            } else if (size == 2 && document.get("namespace") instanceof final BsonString namespace && document.get("id") instanceof final BsonString id
                    && LEGACY_HEX_OBJECT_ID.matcher(id.getValue()).matches()) {
                return new BsonDbPointer(namespace.getValue(), new ObjectId(id.getValue()));
            }

            return unwrapLegacyDocument(document);
        }

        /** The {@code {"type": n, "data": [bytes]}} bean form of a BSON binary as a {@link BsonBinary}, or {@code null} if out of byte range. */
        private static BsonBinary legacyBinary(final int type, final BsonArray data) {
            if (type < Byte.MIN_VALUE || type > Byte.MAX_VALUE) {
                return null;
            }

            final byte[] bytes = new byte[data.size()];

            for (int i = 0; i < bytes.length; i++) {
                if (!(data.get(i) instanceof final BsonInt32 b) || b.getValue() < Byte.MIN_VALUE || b.getValue() > Byte.MAX_VALUE) {
                    return null;
                }

                bytes[i] = (byte) b.getValue();
            }

            return new BsonBinary((byte) type, bytes);
        }

        /**
         * Parses {@code text} as {@link #cls} with {@code N.valueOf(String, Class)}, or, when that yields a value of another class
         * (the text itself, for a class it has no parser for), with the parser matching the text {@code N.stringOf(Object)}
         * writes for {@link #cls}: {@link OffsetTime}, {@link Period}, {@link Year}, {@link YearMonth}, {@link MonthDay},
         * {@link ZoneId}, {@link ZoneOffset}, {@link Locale}, {@link Charset}, {@link BitSet}, {@link MinKey} and {@link MaxKey}, the
         * id encode writes for a {@link TimeZone} (read before {@code N.valueOf}, see {@link #parseTimeZone(String)}), and
         * the exact {@code toString} text earlier versions wrote for {@code BsonTimestamp}, {@code BsonObjectId}, {@code BsonNull},
         * {@code BsonMinKey}, {@code BsonMaxKey} and {@code BsonUndefined} (matched literally, never by loading a named class), and
         * for {@link BSONTimestamp} (see {@link #parseLegacyBsonTimestampText(String)}), and
         * the JSON text they wrote for {@code BsonDocument}, {@code RawBsonDocument}, {@code BsonArray} and {@code RawBsonArray}
         * (see {@link #parseLegacyContainerText(String, Class)}). Text that is not a decimal number a {@link Decimal128} can
         * hold is rejected with an {@code IllegalArgumentException} (empty text is decoded as {@code null}). A BSON value class
         * (or {@code BSONTimestamp}) that has a driver codec (which encode
         * never writes as text) reads only that earlier text, never through {@code N.valueOf}, which would parse the JSON of its
         * bean properties ({@code "{}"} as a {@code BsonInt64} 0); {@code BsonString} and {@code BsonValue} read any text as a
         * {@code BsonString}.
         * Text that still does not parse is returned as that other value, for {@link #checkDecoded} to reject. A {@link Class} is
         * never parsed from its text: that would load and initialise any class named by stored data.
         */
        private Object valueOfText(final String text) {
            if (bsonValueClassCodec != null) {
                if (cls.isAssignableFrom(BsonString.class)) {
                    // BsonString or BsonValue: the text itself, as the driver's codec reads a BSON string for either.
                    return new BsonString(text);
                }

                // WHY: encode writes a value of a BSON value class with a driver codec as itself, never as text, and the only
                // text an earlier version wrote for one is the toString or JSON text read below (earlier versions wrote BsonInt64,
                // Binary, Code, ... in the document form). N.valueOf parsed any text as the JSON of the class's bean properties and
                // fabricated a value from it ("{}" as BsonInt64 0, BsonBoolean false or Code{code=null}, {"value": 5} as
                // BsonInt64 5) or failed with a ParsingException or NullPointerException ("{}" as Binary). Other text is
                // returned as is, for checkDecoded to reject.
                Object parsed = null;

                try {
                    // N.valueOf fails on the containers with a ClassCastException (HashMap cannot be cast to BsonValue)
                    parsed = isBsonContainerClass(cls) ? parseLegacyContainerText(text, cls) : parseWrittenText(text, cls);
                } catch (final DateTimeException | IllegalArgumentException e) {
                    // a (BSON)Timestamp part out of range (NumberFormatException, DateTimeException): not text an earlier version wrote
                }

                return parsed != null ? parsed : text;
            } else if (TimeZone.class.isAssignableFrom(cls)) {
                // WHY before N.valueOf: it parses the text as the JSON of TimeZone's accessor pairs, and the id encode writes
                // ("Europe/Paris") failed with the abacus ParsingException ("Can't parse: Europe/Paris"). (A subclass the zone
                // of an id cannot be, such as SimpleTimeZone, is rejected: only the id was stored.)
                checkTimeZoneTarget(cls);

                try {
                    return parseWrittenText(text, cls);
                } catch (final DateTimeException e) {
                    // no time zone id: rejected by checkDecoded
                    return text;
                }
            }

            final Object value;

            try {
                value = (cls.isArray() && wrapsDateTimeValue(N.typeOf(cls)) || isTypedJsonLiteral(cls, text)) ? convertBsonValue(text, cls)
                        : N.valueOf(text, cls);
            } catch (final NumberFormatException e) {
                if (cls != Decimal128.class) {
                    throw e;
                }

                // WHY: Decimal128.parse failed on text that is no decimal number, or one a Decimal128 cannot hold ("1e6145"),
                // with a bare NumberFormatException ("Character a is neither a decimal digit number, ..."), not the
                // IllegalArgumentException convertBsonValue gives the same value (as do the BSON value classes here).
                throw new IllegalArgumentException("Cannot decode a BSON STRING value as " + ClassUtil.getCanonicalClassName(cls) + ": java.lang.String value "
                        + text + " is not a decimal number a Decimal128 can hold (" + e.getMessage() + ")", e);
            } catch (final DateTimeException e) {
                // WHY: N.valueOf parses a java.time value (ZonedDateTime, OffsetDateTime, ...) with the class's own parser, which
                // fails on malformed text with a DateTimeParseException, not an IllegalArgumentException as decode documents. A
                // NumberFormatException (BigDecimal, Long, BigInteger, Duration, ...) is one already and is rethrown as is above.
                throw new IllegalArgumentException("Cannot decode a BSON STRING value as " + ClassUtil.getCanonicalClassName(cls) + ": java.lang.String value "
                        + text + " is not a valid " + cls.getSimpleName() + " (" + e.getMessage() + ")", e);
            }

            if (value instanceof ByteBuffer || value instanceof ByteBuffer[]) {
                // the base64 text earlier versions wrote for a buffer (or an array of them): ready for reading, see readableBuffer
                return readableBuffers(value);
            } else if (value == null || (cls.isPrimitive() ? ClassUtil.wrap(cls) : cls).isInstance(value)) {
                return value;
            }

            // WHY: encode writes such a value as its N.stringOf text, but N.valueOf has no parser for these classes and returned
            // the String itself, so distinct(field, Year.class), for example, emitted Strings typed as Year.
            Object parsed = null;

            try {
                parsed = parseWrittenText(text, cls);
            } catch (final DateTimeException | IllegalArgumentException | IndexOutOfBoundsException e) {
                // not the text encode writes for cls (malformed text must not escape as another exception): rejected by checkDecoded
            }

            return parsed != null ? parsed : value;
        }

        /** Parses the {@code N.stringOf(Object)} text of a value of {@code cls} (see {@link #valueOfText(String)}), or returns {@code null}. */
        private static Object parseWrittenText(final String text, final Class<?> cls) throws DateTimeException, IllegalArgumentException {
            if (cls == OffsetTime.class) {
                return OffsetTime.parse(text);
            } else if (cls == Period.class) {
                return Period.parse(text);
            } else if (cls == Year.class) {
                return Year.parse(text);
            } else if (cls == YearMonth.class) {
                // YearMonth.toString writes a year above 9999 without the '+' sign that YearMonth.parse requires ("10000-01").
                return YearMonth.parse(text.indexOf('-') > 4 && Character.isDigit(text.charAt(0)) ? "+" + text : text);
            } else if (cls == MonthDay.class) {
                return MonthDay.parse(text);
            } else if (cls == ZoneOffset.class) {
                return ZoneOffset.of(text);
            } else if (cls == ZoneId.class) {
                return ZoneId.of(text);
            } else if (cls == Locale.class) {
                return parseLocale(text);
            } else if (cls == Charset.class) {
                return Charset.forName(text);
            } else if (cls == BitSet.class) {
                return parseBitSet(text);
            } else if (TimeZone.class.isAssignableFrom(cls)) {
                // (a target class the zone of an id cannot be is rejected by the callers, see checkTimeZoneTarget)
                final TimeZone zone = parseTimeZone(text);

                return cls.isInstance(zone) ? zone : null;
            } else if (cls == MinKey.class) {
                return "MinKey".equals(text) ? new MinKey() : null;
            } else if (cls == MaxKey.class) {
                return "MaxKey".equals(text) ? new MaxKey() : null;
            } else if (cls == BsonNull.class) {
                return "BsonNull".equals(text) ? BsonNull.VALUE : null;
            } else if (cls == BsonMinKey.class) {
                return "BsonMinKey".equals(text) ? new BsonMinKey() : null;
            } else if (cls == BsonMaxKey.class) {
                return "BsonMaxKey".equals(text) ? new BsonMaxKey() : null;
            } else if (cls == BsonUndefined.class) {
                // Object.toString of a BsonUndefined, whose hashCode is always 0
                return "org.bson.BsonUndefined@0".equals(text) ? new BsonUndefined() : null;
            } else if (cls == BsonObjectId.class) {
                final Matcher matcher = LEGACY_OBJECT_ID_TEXT.matcher(text);

                return matcher.matches() ? new BsonObjectId(new ObjectId(matcher.group(1))) : null;
            } else if (cls == BsonTimestamp.class) {
                final Matcher matcher = LEGACY_TIMESTAMP_TEXT.matcher(text);

                if (!matcher.matches()) {
                    return null;
                }

                final BsonTimestamp timestamp = new BsonTimestamp(Long.parseLong(matcher.group(1)));

                // only the exact text toString writes: parts that disagree with value, leading zeros or "-0" were never written
                return timestamp.toString().equals(text) ? timestamp : null;
            } else if (cls == BSONTimestamp.class) {
                return parseLegacyBsonTimestampText(text);
            }

            return null;
        }

        /**
         * Returns the {@link TimeZone} of the id {@code text}, the text encode writes for one ({@code TimeZone.getID()}): an id
         * {@link TimeZone#getTimeZone(String)} knows by that exact spelling ({@code "Europe/Paris"}, {@code "PST"},
         * {@code "GMT+05:30"}), or one only {@link ZoneId#of(String)} knows ({@code "+05:30"}, {@code "UTC+5"}), as the zone
         * {@code TimeZone.getTimeZone(ZoneId)} gives it. Text starting with <code>{</code> is read as the {@code N.stringOf} JSON
         * text of a {@code TimeZone}'s accessor pairs, <code>{"ID": "PST", "rawOffset": -28800000}</code>, which is what a wrapper
         * written as its value's text (an {@code Optional<TimeZone>}) holds: the zone its {@code ID} names.
         *
         * <p><b>WHY not {@code TimeZone.getTimeZone(text)} alone:</b> it answers GMT for every id it does not know, so text that
         * names no zone (also the id of a custom {@code SimpleTimeZone}, which only the JVM that created it knows) would read
         * silently as GMT.</p>
         *
         * @throws DateTimeException if {@code text} is no time zone id (nor such JSON text naming one)
         */
        private static TimeZone parseTimeZone(final String text) throws DateTimeException {
            String id = text;

            if (text.startsWith("{")) {
                Object jsonId = null;

                try {
                    final Map<String, Object> pairs = new HashMap<>();
                    jsonParser.parseInto(text, pairs);

                    jsonId = pairs.containsKey("rawOffset") ? pairs.get("ID") : null;
                } catch (final RuntimeException e) {
                    // no JSON text: rejected below
                }

                if (!(jsonId instanceof String)) {
                    throw new DateTimeException("Not the id or the JSON text of a time zone: " + text);
                }

                id = (String) jsonId;
            }

            final TimeZone zone = TimeZone.getTimeZone(id);

            return zone.getID().equals(id) ? zone : TimeZone.getTimeZone(ZoneId.of(id));
        }

        /**
         * Parses the {@code BSONTimestamp.toString()} text earlier versions stored ({@code "TS time:" + Date.toString() + " inc:" +
         * increment}, such as {@code "TS time:Wed Dec 31 16:00:07 PST 1969 inc:3"}, or {@code "TS time:null inc:0"} for
         * {@code new BSONTimestamp()}), or returns {@code null} for any other text. {@code Date.toString} writes the local date-time
         * in the JVM's default time zone with that zone's short US-English name, to whole seconds; the text does not name the
         * zone itself.
         *
         * <p><b>Which JDK wrote the text does not matter</b>, as far as that can be told: the short names changed between JDK
         * releases (JDK 21 writes Europe/Istanbul's time as {@code "TRT"}, JDK 25, which dropped most such names, as
         * {@code "GMT+03:00"}), so a zone is taken to render a name when the running JDK or another supported one gives it that
         * name (see {@link LegacyZoneNames}: the names of JDK 21, also under its {@code COMPAT} locale provider, and of JDK 25).
         * The same text therefore reads as the same instant under every such JDK. Not covered: a name only a JDK other than
         * those (JDK 22 to 24, or a later one) gives a zone, and time-zone rules that differ between the writing and the reading
         * JDK's time-zone data.</p>
         *
         * <p>When the reading JVM's default zone renders exactly that text at some instant (under any of those JDKs' names), the
         * text is read as that instant: exact for text written in the same zone, whichever JDK wrote it, but wrong for text
         * written in another zone that uses the same name (America/Chicago's {@code "CST"} read in Asia/Shanghai, whose
         * {@code "CST"} is China Standard Time, is 14 hours off).
         * Otherwise a literal {@code "GMT"}, {@code "UTC"} or {@code "GMT+hh:mm"} name is read at that offset. That is exact for text
         * written in a zone whose offset at that instant was the one the name states (a custom offset zone such as
         * {@code GMT+05:30}, UTC), but not for a zone whose offset changed: {@code Date.toString} writes the name of a zone
         * without a short name from its current offset at every instant, so such text written at an instant when the zone's
         * offset differed is read at the literal offset, as another instant (Europe/Istanbul's text of January 2011 written
         * under JDK 25, a local time at +02:00 named {@code "GMT+03:00"} after the zone's move to +03:00, is read an hour early
         * in another zone, and so is Asia/Almaty's of 2023 an hour late); read in the writing zone it is exact (see above), and
         * so is the {@code "TRT"} text JDK 21 wrote for the same instant, in any zone. Any other name
         * is resolved against every time zone that uses it under any of those JDKs, and the text is read only when all zones that
         * render exactly that text agree on the instant (a name such as {@code "IST"}, shared by India and Israel, {@code "PST"},
         * shared by the US Pacific zones and Manila, or {@code "AST"}, which JDK 21 gives the Atlantic and the Arabian zones, is
         * then not read rather than read as another instant; so is {@code "MDT"} for the summers of 2015 to 2020, when JDK 21
         * names both the US Mountain zones and the Yukon so at different offsets). A name no zone has under any of those JDKs is not read. Only text
         * {@code Date.toString} and {@code Integer.toString} write is read: another day of the week, a field out of range
         * ({@code 24:00:00}), a local time skipped by a daylight-saving transition, or an increment with a leading zero,
         * {@code -0} or beyond {@code int} is not.</p>
         */
        private static BSONTimestamp parseLegacyBsonTimestampText(final String text) {
            final Matcher matcher = LEGACY_BSON_TIMESTAMP_TEXT.matcher(text);

            if (!matcher.matches()) {
                return null;
            }

            final int inc;
            final LocalDateTime local;

            try {
                inc = Integer.parseInt(matcher.group(4));

                if (!String.valueOf(inc).equals(matcher.group(4))) {
                    return null; // "003", "-0", "00": never written by toString
                }

                if (matcher.group(1) == null) {
                    // "TS time:null inc:0": the no-argument constructor, the only one that leaves the date null (and inc 0)
                    return inc == 0 ? new BSONTimestamp() : null;
                }

                // STRICT: a field out of range (24:00:00, Feb 30) is a DateTimeException, not resolved into the next day; EEE is
                // cross-checked against the date, so a wrong day of the week is one too
                local = LocalDateTime.parse(matcher.group(1) + " " + matcher.group(3), DATE_TO_STRING_LOCAL_FORMAT);
            } catch (final NumberFormatException | DateTimeException e) {
                return null;
            }

            final String zoneName = matcher.group(2);
            final Set<Long> seconds = new HashSet<>();

            addLegacyBsonTimestampSeconds(TimeZone.getDefault(), local, zoneName, seconds);

            if (seconds.isEmpty()) {
                if ("GMT".equals(zoneName) || "UTC".equals(zoneName) || LEGACY_GMT_OFFSET_NAME.matcher(zoneName).matches()) {
                    // WHY: a literal GMT, UTC or GMT+hh:mm name (the one Date.toString writes for a custom offset zone,
                    // -Duser.timezone=GMT+05:30) is read at that offset. Requiring every zone that renders the name to agree let
                    // a few outlier zones block the common text: Antarctica/Troll renders its +02:00 summer time as "GMT", and
                    // America/Asuncion and America/Coyhaique render other offsets as "GMT-03:00". The price: text a zone whose
                    // offset changed (Europe/Istanbul before 2016, under a JDK that has no short name for it) wrote under its
                    // current offset's name is read at that literal offset, not the zone's offset at the instant (documented
                    // above; exact when read in the writing zone, under any supported JDK).
                    addLegacyBsonTimestampSeconds(TimeZone.getTimeZone(zoneName), local, zoneName, seconds);
                } else {
                    // only the zones whose standard or daylight name is zoneName, under this JDK or another supported one, can
                    // render it (indexed once, not scanned per value)
                    for (final ZoneId zoneId : LegacyZoneNames.zonesNamed(zoneName)) {
                        addLegacyBsonTimestampSeconds(TimeZone.getTimeZone(zoneId), local, zoneName, seconds);
                    }
                }
            }

            return seconds.size() == 1 ? new BSONTimestamp(seconds.iterator().next().intValue(), inc) : null;
        }

        /**
         * Adds to {@code seconds} the epoch seconds (within {@code int} range) of each instant at which {@code Date.toString} in
         * {@code zone} renders {@code local} with {@code zoneName}, under this JDK or another supported one (see
         * {@link LegacyZoneNames}): one, or both at a daylight-saving overlap when the zone's standard and daylight names are
         * the same.
         */
        private static void addLegacyBsonTimestampSeconds(final TimeZone zone, final LocalDateTime local, final String zoneName, final Set<Long> seconds) {
            final ZoneId zoneId;

            try {
                zoneId = zone.toZoneId();
            } catch (final DateTimeException e) {
                // A custom SimpleTimeZone with a non-standard ID has no ZoneId; skip it cleanly.
                return;
            }

            final ZonedDateTime zoned = ZonedDateTime.ofLocal(local, zoneId, null);

            for (final ZonedDateTime candidate : new ZonedDateTime[] { zoned.withEarlierOffsetAtOverlap(), zoned.withLaterOffsetAtOverlap() }) {
                final long epochSecond = candidate.toEpochSecond();

                // a local time in a daylight-saving gap is shifted by ofLocal: never rendered by Date.toString
                if (epochSecond == (int) epochSecond && candidate.toLocalDateTime().equals(local)
                        && LegacyZoneNames.isNamed(zone, zone.inDaylightTime(new Date(epochSecond * 1000L)), zoneName)) {
                    seconds.add(epochSecond);
                }
            }
        }

        /**
         * The time zones by the short US-English names {@code Date.toString} writes for them (standard and daylight), built once
         * on first use (class initialization is thread-safe) and read-only afterwards: scanning every zone per value took about
         * 2 ms. The names are those of the running JDK and, in addition, those another supported JDK gives a zone
         * ({@link #OTHER_JDK_SHORT_NAMES}).
         *
         * <p><b>WHY the other JDKs' names:</b> the text was written by whatever JDK ran then, and the short names changed with
         * the JDK's locale data: JDK 21 names Europe/Istanbul {@code "TRT"}, JDK 25 names it {@code "GMT+03:00"} and knows no
         * {@code "TRT"}. Resolved against the reading JDK's names alone, text written under JDK 21 was no longer read after an
         * upgrade to JDK 25 (not even in Istanbul), and text written under JDK 25 was read at the literal offset under JDK 21 in
         * Istanbul, an hour off for a date before the zone's move to +03:00.</p>
         */
        private static final class LegacyZoneNames {
            /**
             * The {@code standard|daylight} short names of the zones that the supported JDKs do not name alike, one row per name
             * pair (or several, to keep the lines short): {@code standard|daylight=zone id,zone id,...}.
             *
             * <p>Generated, not hand-written: under Oracle JDK 21.0.11 (default locale providers, and again with
             * {@code -Djava.locale.providers=COMPAT}) and Oracle JDK 25 (GA), for every id of
             * {@code ZoneId.getAvailableZoneIds()}, the pair
             * {@code TimeZone.getTimeZone(id).getDisplayName(false|true, TimeZone.SHORT, Locale.US)} was printed; for each zone
             * the three runs do not name alike, every run's pair is listed. To regenerate after a JDK changes its names, repeat
             * that with the JDKs to support. (The names JDK 22 to 24 used were not available when this was generated; a name
             * only one of those used for a zone is not listed.)</p>
             */
            private static final String OTHER_JDK_SHORT_NAMES = """
                    ACT|ACST=America/Eirunepe,America/Porto_Acre,America/Rio_Branco,Brazil/Acre
                    ACWST|ACWDT=Australia/Eucla
                    AFT|AFST=Asia/Kabul
                    AKST|AKDT=SystemV/YST9
                    AKST|AKST=SystemV/YST9
                    ALMT|ALMST=Asia/Almaty
                    AMT|AMST=America/Boa_Vista,America/Campo_Grande,America/Cuiaba,America/Manaus,America/Porto_Velho,Asia/Yerevan
                    AMT|AMST=Brazil/West
                    ANAT|ANAST=Asia/Anadyr
                    AQTT|AQTST=Asia/Aqtau,Asia/Aqtobe
                    ART|ARST=America/Argentina/Buenos_Aires,America/Argentina/Catamarca,America/Argentina/ComodRivadavia
                    ART|ARST=America/Argentina/Cordoba,America/Argentina/Jujuy,America/Argentina/La_Rioja,America/Argentina/Mendoza
                    ART|ARST=America/Argentina/Rio_Gallegos,America/Argentina/Salta,America/Argentina/San_Juan,America/Argentina/San_Luis
                    ART|ARST=America/Argentina/Tucuman,America/Argentina/Ushuaia,America/Buenos_Aires,America/Catamarca,America/Cordoba
                    ART|ARST=America/Jujuy,America/Mendoza,America/Rosario
                    AST|ADT=Asia/Aden,Asia/Baghdad,Asia/Bahrain,Asia/Kuwait,Asia/Qatar,Asia/Riyadh
                    AZOT|AZOST=Atlantic/Azores
                    AZT|AZST=Asia/Baku
                    BDT|BDST=Asia/Dacca,Asia/Dhaka
                    BNT|BNST=Asia/Brunei
                    BOT|BOST=America/La_Paz
                    BRT|BRST=America/Araguaina,America/Bahia,America/Belem,America/Fortaleza,America/Maceio,America/Recife
                    BRT|BRST=America/Santarem,America/Sao_Paulo,Brazil/East
                    BST|BST=Pacific/Bougainville
                    BTT|BTST=Asia/Thimbu,Asia/Thimphu
                    CAT|CAST=Africa/Blantyre,Africa/Bujumbura,Africa/Gaborone,Africa/Harare,Africa/Juba,Africa/Khartoum,Africa/Kigali
                    CAT|CAST=Africa/Lubumbashi,Africa/Lusaka,Africa/Maputo
                    CAT|CAT=Africa/Blantyre,Africa/Bujumbura,Africa/Gaborone,Africa/Harare,Africa/Juba,Africa/Khartoum,Africa/Kigali
                    CAT|CAT=Africa/Lubumbashi,Africa/Lusaka,Africa/Maputo,Africa/Windhoek
                    CAT|WAT=Africa/Windhoek
                    CCT|CCST=Indian/Cocos
                    CHAST|CHADT=NZ-CHAT,Pacific/Chatham
                    CHOT|CHOST=Asia/Choibalsan
                    CHUT|CHUST=Pacific/Chuuk,Pacific/Truk,Pacific/Yap
                    CKT|CKHST=Pacific/Rarotonga
                    CLT|CLST=America/Santiago,Antarctica/Palmer,Chile/Continental
                    COT|COST=America/Bogota
                    CVT|CVST=Atlantic/Cape_Verde
                    CXT|CXST=Indian/Christmas
                    ChST|ChDT=Pacific/Guam,Pacific/Saipan
                    ChST|ChST=Pacific/Guam,Pacific/Saipan
                    DAVT|DAVST=Antarctica/Davis
                    DDUT|DDUST=Antarctica/DumontDUrville
                    EAST|EASST=Chile/EasterIsland,Pacific/Easter
                    EAT|EAST=Africa/Addis_Ababa,Africa/Asmara,Africa/Asmera,Africa/Dar_es_Salaam,Africa/Djibouti,Africa/Kampala
                    EAT|EAST=Africa/Mogadishu,Africa/Nairobi,Indian/Antananarivo,Indian/Comoro,Indian/Mayotte
                    EAT|EAT=Africa/Addis_Ababa,Africa/Asmara,Africa/Asmera,Africa/Dar_es_Salaam,Africa/Djibouti,Africa/Kampala
                    EAT|EAT=Africa/Mogadishu,Africa/Nairobi,Indian/Antananarivo,Indian/Comoro,Indian/Mayotte
                    ECT|ECST=America/Guayaquil
                    EET|EEST=Asia/Amman,Asia/Damascus
                    EGT|EGST=America/Scoresbysund
                    FJT|FJST=Pacific/Fiji
                    FKT|FKST=Atlantic/Stanley
                    FNT|FNST=America/Noronha,Brazil/DeNoronha
                    GALT|GALST=Pacific/Galapagos
                    GAMT|GAMST=Pacific/Gambier
                    GET|GEST=Asia/Tbilisi
                    GFT|GFST=America/Cayenne
                    GILT|GILST=Pacific/Tarawa
                    GMT|CEST=Antarctica/Troll
                    GMT|GHST=Africa/Accra
                    GMT|GMT=Africa/Accra,Antarctica/Troll
                    GMT|GMT+01:00=Africa/Casablanca,Africa/El_Aaiun
                    GMT+03:00|GMT+03:00=Antarctica/Syowa,Asia/Aden,Asia/Bahrain,Asia/Kuwait,Asia/Qatar,Asia/Riyadh
                    GMT+03:00|GMT+04:00=Asia/Amman,Asia/Baghdad,Asia/Damascus,Asia/Istanbul,Europe/Istanbul,Turkey
                    GMT+03:30|GMT+04:30=Asia/Tehran,Iran
                    GMT+04:00|GMT+04:00=Asia/Dubai,Asia/Muscat,Europe/Astrakhan,Europe/Saratov,Europe/Ulyanovsk,Indian/Mahe
                    GMT+04:00|GMT+04:00=Indian/Reunion
                    GMT+04:00|GMT+05:00=Asia/Baku,Asia/Tbilisi,Asia/Yerevan,Europe/Astrakhan,Europe/Samara,Europe/Saratov
                    GMT+04:00|GMT+05:00=Europe/Ulyanovsk,Indian/Mauritius
                    GMT+04:30|GMT+04:30=Asia/Kabul
                    GMT+05:00|GMT+05:00=Antarctica/Mawson,Antarctica/Vostok,Asia/Atyrau,Indian/Kerguelen,Indian/Maldives
                    GMT+05:00|GMT+06:00=Asia/Almaty,Asia/Aqtau,Asia/Aqtobe,Asia/Ashgabat,Asia/Ashkhabad,Asia/Atyrau,Asia/Dushanbe
                    GMT+05:00|GMT+06:00=Asia/Oral,Asia/Qostanay,Asia/Qyzylorda,Asia/Samarkand,Asia/Tashkent,Asia/Yekaterinburg
                    GMT+05:45|GMT+05:45=Asia/Kathmandu,Asia/Katmandu
                    GMT+06:00|GMT+06:00=Asia/Kashgar,Asia/Thimbu,Asia/Thimphu,Asia/Urumqi,Indian/Chagos
                    GMT+06:00|GMT+07:00=Asia/Bishkek,Asia/Dacca,Asia/Dhaka,Asia/Omsk
                    GMT+06:30|GMT+06:30=Asia/Rangoon,Asia/Yangon,Indian/Cocos
                    GMT+07:00|GMT+07:00=Antarctica/Davis,Asia/Bangkok,Asia/Barnaul,Asia/Ho_Chi_Minh,Asia/Phnom_Penh,Asia/Saigon
                    GMT+07:00|GMT+07:00=Asia/Tomsk,Asia/Vientiane,Indian/Christmas
                    GMT+07:00|GMT+08:00=Asia/Barnaul,Asia/Hovd,Asia/Krasnoyarsk,Asia/Novokuznetsk,Asia/Novosibirsk,Asia/Tomsk
                    GMT+08:00|GMT+08:20=Asia/Brunei,Asia/Kuala_Lumpur,Asia/Kuching,Asia/Singapore,Singapore
                    GMT+08:00|GMT+09:00=Asia/Choibalsan,Asia/Irkutsk,Asia/Ulaanbaatar,Asia/Ulan_Bator
                    GMT+08:45|GMT+09:45=Australia/Eucla
                    GMT+09:00|GMT+09:00=Asia/Dili,Pacific/Palau
                    GMT+09:00|GMT+10:00=Asia/Chita,Asia/Khandyga,Asia/Yakutsk
                    GMT+10:00|GMT+10:00=Antarctica/DumontDUrville,Pacific/Chuuk,Pacific/Port_Moresby,Pacific/Truk,Pacific/Yap
                    GMT+10:00|GMT+11:00=Asia/Ust-Nera,Asia/Vladivostok
                    GMT+10:30|GMT+11:00=Australia/LHI,Australia/Lord_Howe
                    GMT+11:00|GMT+11:00=Pacific/Bougainville,Pacific/Guadalcanal,Pacific/Kosrae,Pacific/Pohnpei,Pacific/Ponape
                    GMT+11:00|GMT+12:00=Asia/Magadan,Asia/Sakhalin,Asia/Srednekolymsk,Pacific/Efate,Pacific/Norfolk,Pacific/Noumea
                    GMT+12:00|GMT+12:00=Kwajalein,Pacific/Funafuti,Pacific/Kwajalein,Pacific/Majuro,Pacific/Nauru,Pacific/Tarawa
                    GMT+12:00|GMT+12:00=Pacific/Wake,Pacific/Wallis
                    GMT+12:00|GMT+13:00=Asia/Anadyr,Asia/Kamchatka,Pacific/Fiji
                    GMT+12:45|GMT+13:45=NZ-CHAT,Pacific/Chatham
                    GMT+13:00|GMT+13:00=Pacific/Enderbury,Pacific/Fakaofo,Pacific/Kanton
                    GMT+13:00|GMT+14:00=Pacific/Apia,Pacific/Tongatapu
                    GMT+14:00|GMT+14:00=Pacific/Kiritimati
                    GMT-01:00|GMT=Atlantic/Azores,Atlantic/Cape_Verde
                    GMT-02:00|GMT-01:00=America/Godthab,America/Noronha,America/Nuuk,America/Scoresbysund,Brazil/DeNoronha
                    GMT-02:00|GMT-02:00=Atlantic/South_Georgia
                    GMT-03:00|GMT-02:00=America/Araguaina,America/Argentina/Buenos_Aires,America/Argentina/Catamarca
                    GMT-03:00|GMT-02:00=America/Argentina/ComodRivadavia,America/Argentina/Cordoba,America/Argentina/Jujuy
                    GMT-03:00|GMT-02:00=America/Argentina/La_Rioja,America/Argentina/Mendoza,America/Argentina/Rio_Gallegos
                    GMT-03:00|GMT-02:00=America/Argentina/Salta,America/Argentina/San_Juan,America/Argentina/San_Luis
                    GMT-03:00|GMT-02:00=America/Argentina/Tucuman,America/Argentina/Ushuaia,America/Asuncion,America/Bahia,America/Belem
                    GMT-03:00|GMT-02:00=America/Buenos_Aires,America/Catamarca,America/Cordoba,America/Coyhaique,America/Fortaleza
                    GMT-03:00|GMT-02:00=America/Jujuy,America/Maceio,America/Mendoza,America/Miquelon,America/Montevideo
                    GMT-03:00|GMT-02:00=America/Punta_Arenas,America/Recife,America/Rosario,America/Santarem,America/Sao_Paulo
                    GMT-03:00|GMT-02:00=Antarctica/Palmer,Atlantic/Stanley,Brazil/East
                    GMT-03:00|GMT-03:00=America/Cayenne,America/Coyhaique,America/Paramaribo,America/Punta_Arenas,Antarctica/Rothera
                    GMT-04:00|GMT-03:00=America/Boa_Vista,America/Campo_Grande,America/Cuiaba,America/La_Paz,America/Manaus
                    GMT-04:00|GMT-03:00=America/Porto_Velho,America/Santiago,Brazil/West,Chile/Continental
                    GMT-04:00|GMT-04:00=America/Caracas,America/Guyana
                    GMT-05:00|GMT-04:00=America/Bogota,America/Eirunepe,America/Guayaquil,America/Lima,America/Porto_Acre
                    GMT-05:00|GMT-04:00=America/Rio_Branco,Brazil/Acre
                    GMT-06:00|GMT-05:00=Chile/EasterIsland,Pacific/Easter,Pacific/Galapagos
                    GMT-08:00|GMT-08:00=Pacific/Pitcairn,SystemV/PST8
                    GMT-09:00|GMT-09:00=Pacific/Gambier,SystemV/YST9
                    GMT-09:30|GMT-09:30=Pacific/Marquesas
                    GMT-10:00|GMT-09:30=Pacific/Rarotonga
                    GMT-10:00|GMT-10:00=Pacific/Tahiti
                    GMT-11:00|GMT-11:00=Pacific/Niue
                    GST|GDT=Asia/Dubai,Asia/Muscat,Atlantic/South_Georgia
                    GYT|GYST=America/Guyana
                    HAST|HADT=America/Adak,America/Atka,Pacific/Johnston,US/Aleutian
                    HOVT|HOVST=Asia/Hovd
                    HST|HDT=America/Adak,America/Atka,Pacific/Johnston,US/Aleutian
                    ICT|ICST=Asia/Bangkok,Asia/Ho_Chi_Minh,Asia/Phnom_Penh,Asia/Saigon,Asia/Vientiane
                    IOT|IOST=Indian/Chagos
                    IRKT|IRKST=Asia/Irkutsk
                    IRST|IRDT=Asia/Tehran,Iran
                    IST|IDT=Asia/Calcutta,Asia/Colombo,Asia/Kolkata
                    IST|IST=Asia/Calcutta,Asia/Colombo,Asia/Kolkata
                    KGT|KGST=Asia/Bishkek
                    KOST|KOSST=Pacific/Kosrae
                    KRAT|KRAST=Asia/Krasnoyarsk,Asia/Novokuznetsk
                    KST|KDT=Asia/Pyongyang,Asia/Seoul,ROK
                    KST|KST=Asia/Pyongyang,Asia/Seoul,ROK
                    LHST|LHDT=Australia/LHI,Australia/Lord_Howe
                    LINT|LINST=Pacific/Kiritimati
                    MAGT|MAGST=Asia/Magadan
                    MART|MARST=Pacific/Marquesas
                    MAWT|MAWST=Antarctica/Mawson
                    MHT|MHST=Kwajalein,Pacific/Kwajalein,Pacific/Majuro
                    MMT|MMST=Asia/Rangoon,Asia/Yangon
                    MSK|MSD=Europe/Kirov,Europe/Minsk,Europe/Moscow,Europe/Simferopol,Europe/Volgograd,W-SU
                    MSK|MSK=Europe/Kirov,Europe/Minsk,Europe/Moscow,Europe/Simferopol,Europe/Volgograd,W-SU
                    MST|MDT=America/Dawson,America/Whitehorse,Canada/Yukon
                    MST|MST=America/Dawson,America/Whitehorse,Canada/Yukon
                    MUT|MUST=Indian/Mauritius
                    MVT|MVST=Indian/Maldives
                    MYT|MYST=Asia/Kuala_Lumpur,Asia/Kuching
                    NCT|NCST=Pacific/Noumea
                    NFT|NFST=Pacific/Norfolk
                    NOVT|NOVST=Asia/Novosibirsk
                    NPT|NPST=Asia/Kathmandu,Asia/Katmandu
                    NRT|NRST=Pacific/Nauru
                    NUT|NUST=Pacific/Niue
                    OMST|OMSST=Asia/Omsk
                    ORAT|ORAST=Asia/Oral
                    PET|PEST=America/Lima
                    PETT|PETST=Asia/Kamchatka
                    PGT|PGST=Pacific/Port_Moresby
                    PHOT|PHOST=Pacific/Enderbury,Pacific/Kanton
                    PMST|PMDT=America/Miquelon
                    PONT|PONST=Pacific/Pohnpei,Pacific/Ponape
                    PST|PDT=Pacific/Pitcairn,SystemV/PST8
                    PST|PST=SystemV/PST8
                    PWT|PWST=Pacific/Palau
                    PYT|PYST=America/Asuncion
                    QOST|QOSST=Asia/Qostanay
                    QYZT|QYZST=Asia/Qyzylorda
                    RET|REST=Indian/Reunion
                    ROTT|ROTST=Antarctica/Rothera
                    SAKT|SAKST=Asia/Sakhalin
                    SAMT|SAMST=Europe/Samara
                    SBT|SBST=Pacific/Guadalcanal
                    SCT|SCST=Indian/Mahe
                    SGT|SGST=Asia/Singapore,Singapore
                    SRET|SREDT=Asia/Srednekolymsk
                    SRT|SRST=America/Paramaribo
                    SST|SDT=Pacific/Midway,Pacific/Pago_Pago,Pacific/Samoa,US/Samoa
                    SST|SST=Pacific/Midway,Pacific/Pago_Pago,Pacific/Samoa,US/Samoa
                    SYOT|SYOST=Antarctica/Syowa
                    TAHT|TAHST=Pacific/Tahiti
                    TFT|TFST=Indian/Kerguelen
                    TJT|TJST=Asia/Dushanbe
                    TKT|TKST=Pacific/Fakaofo
                    TLT|TLST=Asia/Dili
                    TMT|TMST=Asia/Ashgabat,Asia/Ashkhabad
                    TOT|TOST=Pacific/Tongatapu
                    TRT|TRST=Asia/Istanbul,Europe/Istanbul,Turkey
                    TVT|TVST=Pacific/Funafuti
                    ULAT|ULAST=Asia/Ulaanbaatar,Asia/Ulan_Bator
                    UTC|CEST=Antarctica/Troll
                    UYT|UYST=America/Montevideo
                    UZT|UZST=Asia/Samarkand,Asia/Tashkent
                    VET|VEST=America/Caracas
                    VLAT|VLAST=Asia/Ust-Nera,Asia/Vladivostok
                    VOST|VOSST=Antarctica/Vostok
                    VUT|VUST=Pacific/Efate
                    WAKT|WAKST=Pacific/Wake
                    WAT|WAST=Africa/Bangui,Africa/Brazzaville,Africa/Douala,Africa/Kinshasa,Africa/Lagos,Africa/Libreville,Africa/Luanda
                    WAT|WAST=Africa/Malabo,Africa/Ndjamena,Africa/Niamey,Africa/Porto-Novo
                    WAT|WAT=Africa/Bangui,Africa/Brazzaville,Africa/Douala,Africa/Kinshasa,Africa/Lagos,Africa/Libreville,Africa/Luanda
                    WAT|WAT=Africa/Malabo,Africa/Ndjamena,Africa/Niamey,Africa/Porto-Novo
                    WET|WEST=Africa/Casablanca,Africa/El_Aaiun
                    WFT|WFST=Pacific/Wallis
                    WGT|WGST=America/Godthab,America/Nuuk
                    WIB|WIB=Asia/Jakarta,Asia/Pontianak
                    WIB|WIST=Asia/Jakarta,Asia/Pontianak
                    WIT|EIST=Asia/Jayapura
                    WIT|WIT=Asia/Jayapura
                    WITA|CIST=Asia/Makassar,Asia/Ujung_Pandang
                    WITA|WITA=Asia/Makassar,Asia/Ujung_Pandang
                    WSST|WSDT=Pacific/Apia
                    XJT|XJDT=Asia/Kashgar,Asia/Urumqi
                    YAKT|YAKST=Asia/Chita,Asia/Khandyga,Asia/Yakutsk
                    YEKT|YEKST=Asia/Yekaterinburg
                    """;

            /** Per zone id: the {@code {standard, daylight}} name pairs of {@link #OTHER_JDK_SHORT_NAMES} the running JDK does not give it. */
            private static final Map<String, List<String[]>> OTHER_NAMES_BY_ZONE_ID;

            /** Per short name: the zones the running JDK or another supported one names so, as standard or daylight name. */
            private static final Map<String, List<ZoneId>> ZONES_BY_SHORT_NAME;

            static {
                final Map<String, Set<ZoneId>> zonesByName = new HashMap<>();
                final Map<String, List<String[]>> otherNames = new HashMap<>();

                for (final String id : ZoneId.getAvailableZoneIds()) {
                    final ZoneId zoneId = ZoneId.of(id);
                    final TimeZone zone = TimeZone.getTimeZone(zoneId);

                    zonesByName.computeIfAbsent(zone.getDisplayName(false, TimeZone.SHORT, Locale.US), k -> new LinkedHashSet<>()).add(zoneId);
                    zonesByName.computeIfAbsent(zone.getDisplayName(true, TimeZone.SHORT, Locale.US), k -> new LinkedHashSet<>()).add(zoneId);
                }

                for (final String row : OTHER_JDK_SHORT_NAMES.split("\n")) {
                    final int bar = row.indexOf('|');
                    final int equal = row.indexOf('=');

                    if (bar < 0 || equal < bar) {
                        continue; // a blank line
                    }

                    final String[] names = { row.substring(0, bar), row.substring(bar + 1, equal) };

                    for (final String id : row.substring(equal + 1).trim().split(",")) {
                        final ZoneId zoneId;

                        try {
                            zoneId = ZoneId.of(id);
                        } catch (final DateTimeException e) {
                            continue; // a zone the running JDK's time-zone data does not have
                        }

                        final TimeZone zone = TimeZone.getTimeZone(zoneId);

                        if (names[0].equals(zone.getDisplayName(false, TimeZone.SHORT, Locale.US))
                                && names[1].equals(zone.getDisplayName(true, TimeZone.SHORT, Locale.US))) {
                            continue; // the running JDK's own names
                        }

                        otherNames.computeIfAbsent(id, k -> new ArrayList<>()).add(names);
                        zonesByName.computeIfAbsent(names[0], k -> new LinkedHashSet<>()).add(zoneId);
                        zonesByName.computeIfAbsent(names[1], k -> new LinkedHashSet<>()).add(zoneId);
                    }
                }

                final Map<String, List<ZoneId>> zones = new HashMap<>();

                for (final Map.Entry<String, Set<ZoneId>> entry : zonesByName.entrySet()) {
                    zones.put(entry.getKey(), List.copyOf(entry.getValue()));
                }

                for (final Map.Entry<String, List<String[]>> entry : otherNames.entrySet()) {
                    entry.setValue(List.copyOf(entry.getValue()));
                }

                ZONES_BY_SHORT_NAME = Map.copyOf(zones);
                OTHER_NAMES_BY_ZONE_ID = Map.copyOf(otherNames);
            }

            private LegacyZoneNames() {
            }

            /** Returns the zones whose standard or daylight short name is {@code zoneName} under a supported JDK (possibly empty). */
            static List<ZoneId> zonesNamed(final String zoneName) {
                return ZONES_BY_SHORT_NAME.getOrDefault(zoneName, List.of());
            }

            /**
             * Tells whether {@code zoneName} is the short name {@code Date.toString} writes for {@code zone} in standard or
             * daylight time ({@code daylight}), under the running JDK or another supported one.
             */
            static boolean isNamed(final TimeZone zone, final boolean daylight, final String zoneName) {
                if (zone.getDisplayName(daylight, TimeZone.SHORT, Locale.US).equals(zoneName)) {
                    return true;
                }

                List<String[]> otherNames = OTHER_NAMES_BY_ZONE_ID.get(zone.getID());

                if (otherNames == null) {
                    // WHY: the table is keyed by region ids, but a default zone can be one of the old three-letter TimeZone ids
                    // (-Duser.timezone=AGT, BET, NET, VST, MIT, ...), which are no key: text written in such a zone under another
                    // JDK was unread, or read at its literal GMT offset. Its region id (America/Argentina/Buenos_Aires) is the key.
                    try {
                        otherNames = OTHER_NAMES_BY_ZONE_ID.get(zone.toZoneId().getId());
                    } catch (final DateTimeException e) {
                        // a zone without a ZoneId: the running JDK's name is the only one known for it
                    }
                }

                if (otherNames != null) {
                    for (final String[] names : otherNames) {
                        if (names[daylight ? 1 : 0].equals(zoneName)) {
                            return true;
                        }
                    }
                }

                return false;
            }
        }

        /**
         * Parses {@link Locale#toString()} text ({@code "en_US"}, {@code "de__POSIX"}, {@code "zh_CN_#Hans"},
         * {@code "th_TH_TH_#u-nu-thai"}, {@code "sr_RS_#Latn_u-nu-latn-x-private"}), or returns {@code null} when no locale
         * renders as {@code text} again.
         */
        private static Locale parseLocale(final String text) {
            // toString: language + "_" + country + "_" + (variant + "_#" | "#") + script + "_" + extensions
            final int hash = text.indexOf('#');
            final String head = hash < 0 ? text : text.substring(0, hash > 0 && text.charAt(hash - 1) == '_' ? hash - 1 : hash);
            final String[] parts = head.split("_", 3);
            final String language = parts[0];
            final String country = parts.length > 1 ? parts[1] : "";
            final String variant = parts.length > 2 ? parts[2] : "";

            // Locale.of adds the extensions of the legacy th_TH_TH and ja_JP_JP locales itself (th_TH_TH_#u-nu-thai).
            final Locale plain = Locale.of(language, country, variant);

            if (plain.toString().equals(text)) {
                return plain;
            } else if (hash < 0) {
                return null;
            }

            // The script and extensions after '#' ("Hant_x-java", "u-nu-thai-x-java"): rebuilt as a language tag.
            final String[] tail = text.substring(hash + 1).split("_", -1);
            final boolean hasScript = tail[0].length() == 4 && tail[0].chars().allMatch(Character::isLetter);
            final StringBuilder tag = new StringBuilder(language.isEmpty() ? "und" : language);

            if (hasScript) {
                tag.append('-').append(tail[0]);
            }

            if (!country.isEmpty()) {
                tag.append('-').append(country);
            }

            if (!variant.isEmpty()) {
                // Locale#toString joins multiple BCP 47 variants with '_' (e.g. "sl_SI_rozaj_biske_#Latn"),
                // whereas Locale#forLanguageTag expects '-' separators ("sl-Latn-SI-rozaj-biske").
                tag.append('-').append(variant.replace('_', '-'));
            }

            for (int i = hasScript ? 1 : 0; i < tail.length; i++) {
                if (tail[i].isEmpty()) {
                    return null; // an empty segment is never written
                }

                tag.append('-').append(tail[i]);
            }

            final Locale tagged = Locale.forLanguageTag(tag.toString());

            return tagged.toString().equals(text) ? tagged : null;
        }

        /** Parses {@link BitSet#toString()} text ({@code "{0, 2}"}), or returns {@code null} for other text. */
        private static BitSet parseBitSet(final String text) throws NumberFormatException {
            if (text.length() < 2 || text.charAt(0) != '{' || text.charAt(text.length() - 1) != '}') {
                return null;
            }

            // A large index allocates its words, as the BitSet that was written held them too.
            final BitSet bitSet = new BitSet();
            int start = 1;
            final int end = text.length() - 1;

            while (start < end && text.charAt(start) <= ' ') {
                start++;
            }

            if (start == end) {
                return bitSet;
            }

            // Parse directly from the text. String.split used to discard an empty final index in "{1,}".
            while (true) {
                final int comma = text.indexOf(',', start);
                int stop = comma < 0 ? end : comma;

                while (stop > start && text.charAt(stop - 1) <= ' ') {
                    stop--;
                }

                final int bit = Integer.parseInt(text, start, stop, 10);

                if (bit < 0) {
                    return null;
                }

                bitSet.set(bit);

                if (comma < 0) {
                    break;
                }

                start = comma + 1;
                while (start < end && text.charAt(start) <= ' ') {
                    start++;
                }
            }

            return bitSet;
        }

        /**
         * The public constructors of a class that {@link #toBsonValueSubclass(Object, Class, BsonValue, Codec)} may build an instance with, each
         * {@code null} when the class has none: {@code (byte, byte[])} ({@code typeAndData}) and {@code (byte[])} ({@code data})
         * for a {@link Binary}, {@code (String, Document)} ({@code codeAndScope}) for a {@link CodeWithScope}, and
         * {@code (String)} ({@code text}) for a {@link Code} or {@link Symbol}.
         */
        private record BsonValueSubclassConstructors(Constructor<?> typeAndData, Constructor<?> data, Constructor<?> codeAndScope, Constructor<?> text) {
        }

        /**
         * Per class: its {@link BsonValueSubclassConstructors}, looked up once. A {@link ClassValue} keeps them with the class
         * itself, so a user class (and its class loader) is not kept reachable by this cache.
         */
        private static final ClassValue<BsonValueSubclassConstructors> bsonValueSubclassConstructorsPool = new ClassValue<>() {
            @Override
            protected BsonValueSubclassConstructors computeValue(final Class<?> cls) {
                return new BsonValueSubclassConstructors(publicConstructor(cls, byte.class, byte[].class), publicConstructor(cls, byte[].class),
                        publicConstructor(cls, String.class, Document.class), publicConstructor(cls, String.class));
            }
        };

        /** Returns the public constructor of {@code cls} taking {@code parameterTypes}, or {@code null} when it has none. */
        private static Constructor<?> publicConstructor(final Class<?> cls, final Class<?>... parameterTypes) {
            try {
                return cls.getConstructor(parameterTypes);
            } catch (final NoSuchMethodException e) {
                return null;
            }
        }

        /**
         * Returns {@code decoded}, a {@link Binary}, {@link Code} or {@link Symbol} value (such as the one the driver codec of a
         * superclass of {@code cls} decoded, see {@link #superclassCodec}), as an instance of the user subclass {@code cls}: built
         * by the public constructor of {@code cls} that takes the superclass's state ({@code (byte, byte[])}, or {@code (byte[])}
         * for the generic binary subtype, for a {@link Binary}; {@code (String, Document)} for a {@link CodeWithScope};
         * {@code (String)} for a {@link Code} or {@link Symbol}), provided the instance it builds holds exactly that state.
         * Otherwise {@code decoded} itself is returned, for the caller ({@link #checkDecoded}) to reject with an
         * {@code IllegalArgumentException}: no instance of a subclass is fabricated from state it does not hold.
         *
         * @throws RuntimeException if the constructor of {@code cls} throws
         */
        private static Object toBsonValueSubclass(final Object decoded, final Class<?> cls, final BsonValue source, final Codec<Document> scopeCodec) {
            if (decoded instanceof final Binary binary) {
                return toBsonValueSubclass(binary, cls);
            }

            if (decoded == null || cls.isInstance(decoded) || Modifier.isAbstract(cls.getModifiers())) {
                return decoded;
            }

            // WHY cached: this runs for every decoded value of such a class (each row of an entity with a MyBinary property or
            // List<MyBinary> element), and looking the constructors up searched the public constructors of the class every time.
            final BsonValueSubclassConstructors constructors = bsonValueSubclassConstructorsPool.get(cls);

            if (decoded instanceof final CodeWithScope code) {
                if (constructors.codeAndScope() != null) {
                    // A constructor can change nested fields of its scope. Decode an independent argument
                    // so the state comparison still sees the original document, even after such a change.
                    try (var reader = new BsonDocumentReader(source.asJavaScriptWithScope().getScope())) {
                        final Document scope = scopeCodec.decode(reader, DEFAULT_DECODER_CONTEXT);
                        return constructSubclass(decoded, constructors.codeAndScope(), code.getCode(), scope);
                    }
                }
            } else if (decoded instanceof final Code code && !CodeWithScope.class.isAssignableFrom(cls)) {
                // A constructor taking only the code must not invent a scope for plain JavaScript.
                return constructSubclass(decoded, constructors.text(), code.getCode());
            } else if (decoded instanceof final Symbol symbol) {
                return constructSubclass(decoded, constructors.text(), symbol.getSymbol());
            }

            return decoded;
        }

        private static Object toBsonValueSubclass(final Binary binary, final Class<?> cls) {
            if (cls.isInstance(binary) || Modifier.isAbstract(cls.getModifiers())) {
                return binary;
            }

            final BsonValueSubclassConstructors constructors = bsonValueSubclassConstructorsPool.get(cls);
            // Binary.getData() returns a copy. Request it only for an available constructor, and defer the second
            // copy until a fallback is needed. A constructor is allowed to modify the array it receives.
            if (constructors.typeAndData() != null) {
                final Object instance = constructSubclass(binary, constructors.typeAndData(), binary.getType(), binary.getData());
                if (instance != binary) {
                    return instance;
                }
            }

            return constructors.data() != null && binary.getType() == BsonBinarySubType.BINARY.getValue()
                    ? constructSubclass(binary, constructors.data(), binary.getData())
                    : binary;
        }

        private static Object constructSubclass(final Object decoded, final Constructor<?> constructor, final Object... arguments) {
            if (constructor == null) {
                return decoded;
            }

            try {
                final Object instance = constructor.newInstance(arguments);
                return holdsSameState(decoded, instance) ? instance : decoded;
            } catch (final InvocationTargetException e) {
                if (e.getCause() instanceof final Error error) {
                    throw error; // no conversion failure (OutOfMemoryError, StackOverflowError, ...)
                }

                throw e.getCause() instanceof final RuntimeException re ? re : new IllegalArgumentException(e.getCause());
            } catch (final ReflectiveOperationException e) {
                return decoded; // public constructor on an inaccessible class
            }
        }

        /** Returns {@code true} when {@code instance} holds the BSON state of {@code decoded} (equals compares the classes too). */
        private static boolean holdsSameState(final Object decoded, final Object instance) {
            if (decoded instanceof final Binary binary) {
                return instance instanceof final Binary other && other.getType() == binary.getType() && Arrays.equals(other.getData(), binary.getData());
            } else if (decoded instanceof final CodeWithScope code) {
                return instance instanceof final CodeWithScope other && Objects.equals(other.getCode(), code.getCode())
                        && sameScopeValue(code.getScope(), other.getScope());
            } else if (decoded instanceof final Code code) {
                return instance instanceof final Code other && Objects.equals(other.getCode(), code.getCode());
            } else {
                return decoded instanceof final Symbol symbol && instance instanceof final Symbol other
                        && Objects.equals(other.getSymbol(), symbol.getSymbol());
            }
        }

        // Map.equals ignores field order, including in documents inside arrays. A constructor
        // that changes that order also changes the BSON value. The decoder supplies a finite
        // original tree, so the comparison can follow it without tracking the new object's graph.
        private static boolean sameScopeValue(final Object original, final Object candidate) {
            if (original == candidate) {
                return true;
            } else if (original instanceof final Map<?, ?> fields) {
                if (!(candidate instanceof final Map<?, ?> other) || fields.size() != other.size()) {
                    return false;
                }
                final var entries = other.entrySet().iterator();
                for (final var field : fields.entrySet()) {
                    final var entry = entries.next();
                    if (!Objects.equals(field.getKey(), entry.getKey()) || !sameScopeValue(field.getValue(), entry.getValue())) {
                        return false;
                    }
                }
                return true;
            } else if (original instanceof final List<?> items) {
                if (!(candidate instanceof final List<?> other) || items.size() != other.size()) {
                    return false;
                }
                final var elements = other.iterator();
                for (final Object item : items) {
                    if (!sameScopeValue(item, elements.next())) {
                        return false;
                    }
                }
                return true;
            } else if (original instanceof CodeWithScope) {
                return holdsSameState(original, candidate);
            }
            return Objects.deepEquals(original, candidate);
        }

        /**
         * Returns {@code value}, the value decoded from a BSON value of {@code bsonType}, as an instance of {@link #cls}.
         *
         * @throws IllegalArgumentException if {@code value} is not {@code null} and not an instance of {@link #cls}
         */
        private T checkDecoded(final Object value, final BsonType bsonType) throws IllegalArgumentException {
            // WHY: N.valueOf returns the text itself for a class it has no parser for, so GeneralCodec<BsonObjectId> (or
            // BsonTimestamp, ...) handed a BSON string back as a java.lang.String, which failed later with a ClassCastException
            // far from the read, wherever the caller used it as the declared class.
            // A primitive Class<T> also represents its boxed T, but Class.cast rejects the boxed instance.
            @SuppressWarnings("unchecked")
            final Class<T> expected = cls.isPrimitive() ? (Class<T>) ClassUtil.wrap(cls) : cls;
            if (value != null && !expected.isInstance(value)) {
                throw new IllegalArgumentException("Cannot decode a BSON " + bsonType + " value as " + ClassUtil.getCanonicalClassName(cls) + ": "
                        + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + safeDescribe(value));
            }

            return expected.cast(value);
        }

        /**
         * Returns the Java class this codec encodes.
         *
         * @return the encoded class supplied to this codec's constructor
         */
        @Override
        public Class<T> getEncoderClass() {
            return cls;
        }
    }

}
