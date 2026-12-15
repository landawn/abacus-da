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

import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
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
import java.util.Objects;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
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
import com.landawn.abacus.da.cs;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.parser.JsonParser;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Dates;
import com.landawn.abacus.util.Fn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Numbers;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.stream.Stream;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoException;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoIterable;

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
 *       hold {@code List<Long>} elements. <b>Limit:</b> where such an inner class reaches a property only through a type
 *       argument of a generic bean ({@code Box<Outer<Long>.Rows>} with {@code class Box<T> { T value; }}), or through a
 *       field declared {@code Outer<T>.Rows} whose {@code T} a subclass binds ({@code LongBox extends Box<Long>}), the
 *       enclosing type's arguments are not known: the container is created, but its elements are kept as decoded (an
 *       {@code Integer} where the enclosing type says {@code Long}, which fails with a {@link ClassCastException} only when
 *       the element is read as a {@code Long}). Declare the property with the parameterized inner type itself
 *       ({@code Outer<Long>.Rows rows}), or use a subclass without type parameters ({@code class LongRows extends
 *       Outer<Long>.Rows}) as the property type or type argument, to have the elements converted.</li>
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
 *       with {@link IllegalArgumentException}. (A single value stored for an ordinary property, a
 *       {@code List<String>}, {@code List<Long>} or {@code String[]}, which involves no such class, is wrapped by the bean
 *       mapping as it always was; only a BSON date or a number stored for a collection or array of a date-time class is
 *       wrapped as its element, see <a href="#date-time">Date-Time Conversion</a>.)</li>
 *   <li><b>Limit:</b> a type that the type system used here cannot express is not bound: a map class with one type
 *       parameter or a collection class with two, named as the element or value type of a container class
 *       ({@code AttrRows extends ArrayList<Attrs<Long>>} with {@code Attrs<V> extends HashMap<String, V>}), leaves that
 *       position unresolved, and its values are kept as decoded (the {@code Attrs} elements are the decoded documents); so
 *       does the class {@code Enum} itself, which a type parameter {@code E extends Enum<E>} is read as. Only that part is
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
     * {@link GeneralCodecRegistry}. Subclasses use this registry when configuring collections so
     * arbitrary POJOs can be transparently (de)serialized to/from BSON.
     */
    protected static final CodecRegistry codecRegistry = CodecRegistries.fromRegistries(MongoClientSettings.getDefaultCodecRegistry(),
            new GeneralCodecRegistry());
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
     * {@link #legacyStoredId(Map, ParserUtil.BeanInfo, ObjectIdSetter, PropInfo, Object)}).
     *
     * <p><b>WHY a name, not the {@link PropInfo}:</b> this is cached for the life of the class, but abacus-common (since 8.3.5)
     * keeps a bounded pool of {@code BeanInfo}s and builds a new one, with new {@code PropInfo} instances, for a type it has
     * evicted (as {@code ParserUtil.refreshBeanPropInfo} always did). A cached instance then no longer was the one
     * {@code BeanInfo.getPropInfo} returns, and every comparison with it silently failed: the {@code _id} of an embedded
     * document replaced the document's own id field, and a legacy stored id was no longer recovered. The property is looked up
     * by this name in the {@code BeanInfo} of each read instead.</p>
     */
    private record ObjectIdSetter(String propName, Method setMethod, String beanPropName, Class<?> rawParameterType, Class<?> parameterType,
            boolean genericOrBridge, boolean legacyNamedField) {
    }

    /** Cached in {@link #classIdSetterPool} for a class without a {@code String} or {@code ObjectId} id setter. */
    private static final ObjectIdSetter NO_OBJECT_ID_SETTER = new ObjectIdSetter(null, null, null, null, null, false, false);
    /** Per bean class: its id setter, or {@link #NO_OBJECT_ID_SETTER}, see {@link #getObjectIdSetter(Class)}. */
    private static final Map<Class<?>, ObjectIdSetter> classIdSetterPool = new ConcurrentHashMap<>();
    /** Marks a type whose decoded values need no conversion beyond the regular pass, see {@link #propConversions(Type)}. */
    private static final PropConversions NO_PROP_CONVERSIONS = new PropConversions(Map.of(), false, null, null);
    /** Per parameterized bean type, see {@link #propConversions(Type)}. */
    private static final Map<Type<?>, PropConversions> propConversionsPool = new ConcurrentHashMap<>();

    /**
     * What {@link #normalizeDecodedProperties} needs to know about a class's properties: their {@code propConversions}, and
     * whether any needs legacy array/Number text parsing or the parsing of the text GeneralCodec writes for an
     * {@code OffsetTime}, {@code Year}, {@code Locale}, ... ({@code parseText}), or {@link BsonValue} re-encoding,
     * {@link Decimal128} validation, the conversion of an {@code Optional}-like value of such a type, the reading of a number
     * stored for a {@code Year}, {@code ZoneOffset}, ... ({@link #isWrittenTextClass(Class)}), the rejection of a value that
     * is no text of such a class, no number of a {@code Number} property or no binary data or text of a {@code ByteBuffer}
     * property, or the reading of an {@code Iterable<T>} property as a {@code List<T>} one (see {@link #iterableAsList(Type)},
     * whose {@code List<T>} decides the sets below for it): the names of the properties
     * whose every value is inspected ({@code convertedProps}, empty when none is). {@code ownerBoundProps} holds, by property
     * name, the declared reflection type of each property whose type names an inner class of a parameterized enclosing type
     * ({@code Outer<Long>.Rows}, also as a type argument or array component), see {@link #ownerBoundDeclaredType(PropInfo)}
     * (empty when none does). {@code typedWrapProps} names the collection, array and Optional-like properties for which a
     * single value (a document too) is wrapped and converted by the declared type instead of by Beans.mapToBean, see
     * {@link #needsTypedWrap(Type)} (empty when there is none; they are among {@code convertedProps}). {@code dateTimeWrapProps}
     * names the collection, array, Optional-like and Holder properties of a date-time class for which a single BSON date or
     * number is wrapped and converted as an element, and single text read by {@link #dateTimeCollectionOfText(String, Type,
     * java.lang.reflect.Type)}, see {@link #wrapsDateTimeValue(Type)} (empty when there is none; they are among
     * {@code convertedProps}). {@code numberProps} names the writable properties of a date-time class a stored number is read
     * into in UTC (or an {@code Optional} or {@code Holder} of one, see {@link #readsNumberInUtc(Type)}), or of a {@link Date}
     * or {@link Instant} class (or a wrapper of one, see {@link #epochNumberClass(Type)}), a number for which must be epoch
     * milliseconds a {@code long} can hold: only a number stored under one of these names, or under a key that names no
     * writable property itself ({@code propNames}: an alias or a case variant, resolved by the BeanInfo), is among the values
     * inspected, as text is for {@code parseText}. {@code iterableListTypes} holds, by property name, the {@code List<T>} type
     * of each property whose type names an {@code Iterable<T>} (see {@link #iterableAsList(Type)}; empty when none does).
     *
     * <p><b>Known limit:</b> the enclosing type's arguments are recovered only from a property's own declared type. Where such
     * an inner class reaches a property through a type argument of a generic bean ({@code Box<Outer<Long>.Rows>} with
     * {@code Box<T> { T value; }}, or a field declared {@code Outer<T>.Rows} that a subclass {@code LongBox extends Box<Long>}
     * binds), the property's type is resolved from abacus {@code Type}s ({@code propConversions}), which do not carry the
     * enclosing type's arguments: the container's elements are then kept as decoded (an {@code Integer} where the enclosing
     * type says {@code Long}), without failure. Declare the property with the parameterized inner type itself, or use a
     * non-generic subclass of it ({@code class LongRows extends Outer<Long>.Rows}), to have the elements converted. (Stated
     * publicly in the class description, "Container Classes That Bind Their Types", and in {@link #toEntity(Document, Class)}.)</p>
     */
    private record BeanReadMeta(PropConversions propConversions, boolean parseText, Set<String> convertedProps,
            Map<String, java.lang.reflect.Type> ownerBoundProps, Set<String> typedWrapProps, Set<String> dateTimeWrapProps, Set<String> numberProps,
            Set<String> propNames, Map<String, Type<?>> iterableListTypes) {

        /**
         * Tells whether a number stored under {@code key} is inspected by {@link #normalizeDecodedProperties}: {@code key} names
         * one of {@link #numberProps}, or names no writable property itself while some property is one of them.
         */
        boolean inspectsNumber(final String key) {
            return !numberProps.isEmpty() && (numberProps.contains(key) || !propNames.contains(key));
        }
    }

    /** The {@link BeanReadMeta} of a class that is not a bean (or is a Map): nothing to convert. */
    private static final BeanReadMeta NON_BEAN_READ_META = new BeanReadMeta(NO_PROP_CONVERSIONS, false, Set.of(), Map.of(), Set.of(), Set.of(), Set.of(),
            Set.of(), Map.of());
    /**
     * Per class: its {@link BeanReadMeta} (the plain-class {@link PropConversions} and what {@link #normalizeDecodedProperties}
     * inspects of its writable properties, as that record states), avoiding separate {@link ClassValue} lookups per decoded
     * entity.
     */
    private static final ClassValue<BeanReadMeta> beanReadMetaPool = new ClassValue<>() {
        @Override
        protected BeanReadMeta computeValue(final Class<?> cls) {
            if (!Beans.isBeanClass(cls) || Map.class.isAssignableFrom(cls)) {
                return NON_BEAN_READ_META;
            }

            final PropConversions conversions = N.typeOf(cls).isBean() ? resolvePropConversions(cls, cls) : NO_PROP_CONVERSIONS;
            boolean parseText = false;
            final Set<String> convertedProps = new HashSet<>();
            final Map<String, java.lang.reflect.Type> ownerBoundProps = new HashMap<>();
            final Set<String> typedWrapProps = new HashSet<>();
            final Set<String> dateTimeWrapProps = new HashSet<>();
            final Set<String> numberProps = new HashSet<>();
            final Set<String> propNames = new HashSet<>();
            final Map<String, Type<?>> iterableListTypes = new HashMap<>();

            for (final PropInfo propInfo : ParserUtil.getBeanInfo(cls).propInfoList) {
                if (!propInfo.isReadOnlyProperty) {
                    propNames.add(propInfo.name);

                    // (an Iterable<T> property is read exactly as a List<T> property, see iterableAsList; so is its declared
                    // reflection type, which carries the arguments of an enclosing type: Iterable<Outer<Long>.Rows>)
                    final java.lang.reflect.Type ownerBoundType = iterableAsList(ownerBoundDeclaredType(propInfo));

                    if (ownerBoundType != null) {
                        ownerBoundProps.put(propInfo.name, ownerBoundType);
                    }

                    final Type<?> propType = iterableAsList(propInfo.jsonXmlType);

                    if (propType != propInfo.jsonXmlType) {
                        iterableListTypes.put(propInfo.name, propType);
                    }

                    // a List<LocalDate>, Calendar[], ... property: a single date or number stored for it is wrapped as an element
                    final boolean dateTimeWrap = wrapsDateTimeValue(propType);

                    if (dateTimeWrap) {
                        dateTimeWrapProps.add(propInfo.name);
                    }

                    // WHY by name, not one flag for the bean: a flag sent every number of a bean with one date-time property
                    // through the conversion branches (a Date property more than doubled the cost of reading such a bean).
                    // (A Date or Instant property, or a wrapper of one, too: a number stored for it must be epoch milliseconds a
                    // long can hold.)
                    if (readsNumberInUtc(propType) || epochNumberClass(propType) != null) {
                        numberProps.add(propInfo.name);
                    }

                    if (!parseText && (isStringElementArrayType(propInfo.clazz) || Number.class.equals(propInfo.clazz) || isWrittenTextClass(propInfo.clazz)
                            || ByteBuffer[].class.equals(propInfo.clazz))) {
                        parseText = true;
                    }

                    // a Decimal128 property too: a value that is no number is rejected by convertBsonValue (see normalizeDecodedProperties);
                    // an Optional-like property whose T needs a conversion (see isConvertedOptionalType); and a Year, ZoneOffset, ...
                    // property, whose stored number convertBsonValue reads or rejects. WHY the names, not one flag: a flag sent every
                    // field of every row of such a bean (Decimal128 is common) through the conversion branches.
                    // A Binary, Code, CodeWithScope or Symbol property as well (isBsonValueClass): its every value is checked by
                    // convertBsonValue, as is a user subclass's.
                    // A collection, array or Optional-like property whose type involves a container class binding its types or a
                    // typed nested container too (needsTypedWrap): a single value stored for it is wrapped and converted by the
                    // declared type.
                    // WHY one naming an inner class of a parameterized enclosing type too (Outer<Long>.Rows, a List or Optional
                    // of one): its Type lost the enclosing type's arguments, so needsTypedWrap could not see them, and
                    // Beans.mapToBean wrapped a single value unconverted (an Integer among the Longs of Outer<Long>.Rows, a Date
                    // among the LocalDates of Outer<LocalDate>.Rows); it is wrapped and converted by the declared reflection type.
                    // Only where such an inner class is a container (bindsOwnerContainer): a List of an inner bean class
                    // (List<Outer<Long>.Cell>) loses no element type and keeps the regular conversion, as a List<Inner> does.
                    final boolean typedWrap = needsTypedWrap(propType)
                            || ownerBoundType != null && bindsOwnerContainer(ownerBoundType) && wrapsSingleValue(propType);

                    if (typedWrap) {
                        typedWrapProps.add(propInfo.name);
                    }

                    // (a Number or ByteBuffer property too: its every value that is no number, or no binary data or text, is rejected
                    // by convertBsonValue; an Iterable<T> property, whose every value is read as for a List<T> property; and a
                    // List<ByteBuffer> or Set<ByteBuffer> property, whose single base64 text is read into buffers ready for reading)
                    if (BsonValue.class.isAssignableFrom(propInfo.clazz) || isConvertedOptionalType(propType) || isBsonValueClass(propInfo.clazz)
                            || isWrittenTextClass(propInfo.clazz) || Number.class.equals(propInfo.clazz) || ByteBuffer.class.equals(propInfo.clazz)
                            || propType != propInfo.jsonXmlType || typedWrap || dateTimeWrap || isByteBufferCollectionType(propType)) {
                        convertedProps.add(propInfo.name);
                    }
                }
            }

            return new BeanReadMeta(conversions, parseText, Set.copyOf(convertedProps), Map.copyOf(ownerBoundProps), Set.copyOf(typedWrapProps),
                    Set.copyOf(dateTimeWrapProps), Set.copyOf(numberProps), numberProps.isEmpty() ? Set.of() : Set.copyOf(propNames),
                    Map.copyOf(iterableListTypes));
        }
    };

    /** Per class: how it gives {@link Collection} its element type or {@link Map} its key and value types, see {@link ContainerArguments}. */
    private static final ClassValue<ContainerArguments> containerArgumentsPool = new ClassValue<>() {
        @Override
        protected ContainerArguments computeValue(final Class<?> cls) {
            try {
                return resolveContainerArguments(cls);
            } catch (final RuntimeException | LinkageError e) {
                // Class metadata must never fail a read (it is computed for every bean with a property of the class): a
                // declaration reflection cannot resolve binds nothing, and its values are kept as decoded.
                return new ContainerArguments(null, true, List.of(), false, null);
            }
        }
    };

    /** The Type of {@code Object}: a position that is not resolved, whose values are kept as decoded. */
    private static final Type<?> OBJECT_TYPE = N.typeOf(Object.class);

    /** The Type of {@code List<ByteBuffer>}, which base64 text stored for a collection of buffers is read as. */
    private static final Type<?> LIST_OF_BYTE_BUFFER_TYPE = N.typeOf("java.util.List<java.nio.ByteBuffer>");

    /** Per container class: the type arguments it binds itself, see {@link #boundTypeArguments(Class)}. */
    private static final ClassValue<List<Type<?>>> boundTypeArgumentsPool = new ClassValue<>() {
        @Override
        protected List<Type<?>> computeValue(final Class<?> cls) {
            return boundTypeArguments(cls);
        }
    };

    /**
     * Per parameterized container type whose class does not pass its own type parameters straight on to {@link Collection} or
     * {@link Map} ({@code Nested<Long>} of {@code class Nested<T> extends ArrayList<List<T>>}): its element type or its key and
     * value types, see {@link #containerTypeArguments(Type)}.
     */
    private static final Map<Type<?>, List<Type<?>>> containerTypeArgumentsPool = new ConcurrentHashMap<>();
    /** Per {@code Iterable<T>} Type: the {@code List<T>} Type it is read as, see {@link #iterableAsList(Type)}. */
    private static final Map<Type<?>, Type<?>> iterableListTypePool = new ConcurrentHashMap<>();

    /** Per collection type a single value was stored for: whether wrapping it would never end, see {@link #wrapsWithoutEnd(Type)}. */
    private static final Map<Type<?>, Boolean> wrapsWithoutEndPool = new ConcurrentHashMap<>();
    /** The most entries {@link #wrapsWithoutEndPool} keeps; further types are examined each time. */
    private static final int MAX_WRAP_POOL_SIZE = 4096;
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
     */
    static List<String> splitPath(final String path) {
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

        if (fieldName.indexOf('.') < 0) {
            final Object existing = groupFields.get(fieldName);

            if (existing instanceof Document && !isGroupFieldLeaf(existing)) {
                throw new IllegalArgumentException("Overlapping group field paths: " + fieldName);
            }

            groupFields.put(fieldName, new Document(_$IF_NULL, Arrays.asList("$" + fieldName, null)));
            return;
        }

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

                // In a $group _id expression object the server omits a field that is missing from the document, but keeps an
                // explicit null: a bare "$a" put {b: "z"} (a missing) and {a: null, b: "z"} into different groups, whereas a
                // single-field _id: "$a" merges them into the one null-key group. $ifNull turns "missing" into null, so every
                // grouping overload yields that single null-key group.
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

        classIdSetterPool.put(documentClass, idSetter);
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

        if (rowType.equals(Bson.class) || rowType.equals(Document.class)) {
            final Document doc = new Document();
            jsonParser.parseInto(json, doc);
            return (T) doc;
        } else if (rowType.equals(BasicBSONObject.class)) {
            final BasicBSONObject result = new BasicBSONObject();
            jsonParser.parseInto(json, result);
            return (T) result;
        } else if (rowType.equals(BasicDBObject.class)) {
            final BasicDBObject result = new BasicDBObject();
            jsonParser.parseInto(json, result);
            return (T) result;
        } else {
            throw new IllegalArgumentException("Unsupported type: " + ClassUtil.getCanonicalClassName(rowType));
        }
    }

    /**
     * Converts a BSON object to its JSON string representation.
     *
     * <p>This method converts a BSON object to a JSON string using MongoDB's codec registry.
     * If the BSON object is a plain Map (such as a {@link Document}), it's converted directly. Otherwise
     * (a driver-built filter/update/sort/projection, or a {@link BsonDocument}), it's first rendered to a
     * BsonDocument, decoded to a {@link Document} of plain Java values, and then converted. The output
     * follows standard JSON format (not MongoDB Extended JSON).</p>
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
     * @throws CodecConfigurationException if a non-Map BSON value or one of its fields has no usable codec
     * @throws ParsingException if a document value has an unsupported or cyclic structure during JSON serialization
     * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader while generating JSON
     * @throws RuntimeException if the supplied BSON implementation or one of its codecs throws while materializing the document
     * @see Document
     * @see org.bson.conversions.Bson
     */
    public static String toJson(final Bson bson)
            throws IllegalArgumentException, CodecConfigurationException, ParsingException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(bson, cs.bson);

        if (bson instanceof Map && !(bson instanceof BsonDocument)) {
            return N.toJson(bson);
        }

        // A BsonDocument (also what driver builders such as Filters/Updates render to) holds BsonValue wrappers,
        // which N.toJson would serialize as beans ({"a": {"value": 1}}). Decode it to a plain Document first.
        final BsonDocument bsonDocument = bson instanceof final BsonDocument bd ? bd : bson.toBsonDocument(Document.class, codecRegistry);

        return N.toJson(jsonDocumentCodec.decode(new BsonDocumentReader(bsonDocument), DEFAULT_DECODER_CONTEXT));
    }

    /**
     * Converts a BSONObject to its JSON string representation.
     *
     * <p>This method converts a BSONObject to a JSON string. If the BSONObject is already a Map,
     * it's converted directly. Otherwise, it's first converted to a Map and then to JSON format.
     * The output follows standard JSON format.</p>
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
     * @throws ParsingException if a document value has an unsupported or cyclic structure during JSON serialization
     * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader while generating JSON
     * @see org.bson.BSONObject
     */
    public static String toJson(final BSONObject bsonObject) throws IllegalArgumentException, ParsingException, UncheckedIOException {
        N.checkArgNotNull(bsonObject, cs.bsonObject);

        return bsonObject instanceof Map ? N.toJson(bsonObject) : N.toJson(bsonObject.toMap());
    }

    /**
     * Converts a BasicDBObject to its JSON string representation.
     *
     * <p>This method converts a MongoDB BasicDBObject to a JSON string using the standard JSON
     * serialization format. BasicDBObject is part of the legacy MongoDB Java driver and is
     * equivalent to a Map&lt;String, Object&gt; with BSON type awareness. The method handles all
     * standard BSON types and produces human-readable JSON output.</p>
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
     * }</pre>
     *
     * @param bsonObject the BasicDBObject to convert to JSON; may be {@code null}
     * @return the JSON string representation of the BasicDBObject, or an empty string if
     *         {@code bsonObject} is {@code null}
     * @throws ParsingException if a document value has an unsupported or cyclic structure during JSON serialization
     * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader while generating JSON
     * @see com.mongodb.BasicDBObject
     * @see #toJson(BSONObject)
     */
    public static String toJson(final BasicDBObject bsonObject) throws ParsingException, UncheckedIOException {
        return N.toJson(bsonObject);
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
     * @throws IllegalArgumentException if {@code obj} is null or is not a Map, bean, or name/value array, or if a name/value array has an odd
     *         length or a name that is not a String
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
     * @throws IllegalArgumentException if exactly one argument is supplied and that argument is null, if a single argument is not a supported Map,
     *         bean, or name/value array, or if the name/value array has an odd length or a name that is not a String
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
     * with getter/setter methods, Maps, or arrays of property name-value pairs. The conversion handles
     * ObjectId mapping and ensures proper BSON type compatibility. This is the preferred method for
     * converting Java objects to MongoDB documents.</p>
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
     * @throws IllegalArgumentException if {@code obj} is null or is not a Map, bean, or name/value array, or if a name/value array has an odd
     *         length or a name that is not a String
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see Document
     * @see #toBson(Object)
     */
    public static Document toDocument(final Object obj) throws IllegalArgumentException, RuntimeException {
        return toDocument(obj, false);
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
     * @throws IllegalArgumentException if exactly one argument is supplied and that argument is null, if a single argument is not a supported Map,
     *         bean, or name/value array, or if the name/value array has an odd length or a name that is not a String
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

    /**
     * Internal conversion helper that converts {@code obj} into a MongoDB {@link Document} and
     * applies ObjectId normalization to the resulting document.
     *
     * <p>Supported input types: {@link Map}, bean-style entities (via {@code Beans.isBeanClass}),
     * and {@code Object[]} containing alternating property-name / value pairs. After population the
     * helper invokes {@code resetObjectId} so that the document's id field is materialized as a
     * proper {@link ObjectId} when possible.</p>
     *
     * @param obj the source value; must not be {@code null}
     * @param isForUpdate reserved for callers that build {@code $set}-style update documents; currently unused
     * @return a {@link Document} populated from {@code obj}
     * @throws IllegalArgumentException if {@code obj} is null or is not a Map, bean, or name/value array, or if a name/value array has an odd
     *         length or a name that is not a String
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     */
    protected static Document toDocument(final Object obj, @SuppressWarnings("unused") final boolean isForUpdate)
            throws IllegalArgumentException, RuntimeException { //NOSONAR
        N.checkArgNotNull(obj, cs.obj);

        final Document result;

        if (obj instanceof Map) {
            result = new Document((Map<String, Object>) obj);
        } else if (Beans.isBeanClass(obj.getClass())) {
            result = new Document();
            final Map<String, Method> getterMethodList = Beans.getPropGetters(obj.getClass());

            if (getterMethodList.isEmpty()) {
                throw new IllegalArgumentException("No property getter/setter method found in the specified entity: " + obj.getClass().getCanonicalName());
            }

            String propName = null;
            Object propValue = null;

            for (final Map.Entry<String, Method> entry : getterMethodList.entrySet()) {
                propName = entry.getKey();
                propValue = Beans.getPropValue(obj, entry.getValue());

                if (propValue == null) {
                    continue;
                }

                result.put(propName, propValue);
            }
        } else if (obj instanceof final Object[] a) {
            if ((a.length % 2) != 0) {
                throw new IllegalArgumentException("Parameters must be property name-value pairs, a Map, or an entity with getter/setter methods");
            }

            for (int i = 0; i < a.length; i += 2) {
                // Validate eagerly so a non-String name surfaces as the documented IllegalArgumentException
                // instead of a raw ClassCastException.
                if (!(a[i] instanceof String)) {
                    throw new IllegalArgumentException("Parameters must be property name-value pairs whose names are Strings, but found "
                            + (a[i] == null ? "null" : a[i].getClass().getName()) + " at index " + i);
                }

            }

            result = new Document();

            for (int i = 0; i < a.length; i += 2) {
                result.put((String) a[i], a[i + 1]);
            }
        } else {
            throw new IllegalArgumentException("Parameters must be a Map or an entity with getter/setter methods");
        }

        resetObjectId(obj, result);

        return result;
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
     * {@code toDocument} writes. Its {@code null} property values are left out, and its id and {@code _id} are handled as by
     * {@link #toDocument(Object)}.</p>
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
     * @throws IllegalArgumentException if {@code obj} is null or is not a Map, bean, or name/value array, or if a name/value array has an odd
     *         length or a name that is not a String
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see BasicBSONObject
     * @see #toBSONObject(Object...)
     * @see #toDocument(Object)
     */
    public static BasicBSONObject toBSONObject(final Object obj) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(obj, cs.obj);

        final BasicBSONObject result = new BasicBSONObject();

        if (obj instanceof Map) {
            result.putAll((Map<String, Object>) obj);
        } else if (Beans.isBeanClass(obj.getClass())) {
            putDeepBeanProperties(obj, result, new IdentityHashMap<>());
        } else if (obj instanceof final Object[] a) {
            if ((a.length % 2) != 0) {
                throw new IllegalArgumentException("Parameters must be property name-value pairs, a Map, or an entity with getter/setter methods");
            }

            for (int i = 0; i < a.length; i += 2) {
                // Validate eagerly so a non-String name surfaces as the documented IllegalArgumentException
                // instead of a raw ClassCastException.
                if (!(a[i] instanceof String)) {
                    throw new IllegalArgumentException("Parameters must be property name-value pairs whose names are Strings, but found "
                            + (a[i] == null ? "null" : a[i].getClass().getName()) + " at index " + i);
                }

            }

            for (int i = 0; i < a.length; i += 2) {
                result.put((String) a[i], a[i + 1]);
            }
        } else {
            throw new IllegalArgumentException("Parameters must be a Map or an entity with getter/setter methods");
        }

        resetObjectId(obj, result);

        return result;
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
     * @throws IllegalArgumentException if exactly one argument is supplied and that argument is null, if a single argument is not a supported Map,
     *         bean, or name/value array, or if the name/value array has an odd length or a name that is not a String
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see #toBSONObject(Object)
     * @see BasicBSONObject
     */
    public static BasicBSONObject toBSONObject(final Object... a) throws IllegalArgumentException, RuntimeException {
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
     * {@code toDocument} writes. Its {@code null} property values are left out, and its id and {@code _id} are handled as by
     * {@link #toDocument(Object)}.</p>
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
     * @throws IllegalArgumentException if {@code obj} is null or is not a Map, bean, or name/value array, or if a name/value array has an odd
     *         length or a name that is not a String
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see BasicDBObject
     * @see #toDBObject(Object...)
     * @see #toBSONObject(Object)
     */
    public static BasicDBObject toDBObject(final Object obj) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(obj, cs.obj);

        final BasicDBObject result = new BasicDBObject();

        if (obj instanceof Map) {
            result.putAll((Map<String, Object>) obj);
        } else if (Beans.isBeanClass(obj.getClass())) {
            putDeepBeanProperties(obj, result, new IdentityHashMap<>());
        } else if (obj instanceof final Object[] a) {
            if ((a.length % 2) != 0) {
                throw new IllegalArgumentException("Parameters must be property name-value pairs, a Map, or an entity with getter/setter methods");
            }

            for (int i = 0; i < a.length; i += 2) {
                // Validate eagerly so a non-String name surfaces as the documented IllegalArgumentException
                // instead of a raw ClassCastException.
                if (!(a[i] instanceof String)) {
                    throw new IllegalArgumentException("Parameters must be property name-value pairs whose names are Strings, but found "
                            + (a[i] == null ? "null" : a[i].getClass().getName()) + " at index " + i);
                }

            }

            for (int i = 0; i < a.length; i += 2) {
                result.put((String) a[i], a[i + 1]);
            }
        } else {
            throw new IllegalArgumentException("Parameters must be a Map or an entity with getter/setter methods");
        }

        resetObjectId(obj, result);

        return result;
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
     * @throws IllegalArgumentException if exactly one argument is supplied and that argument is null, if a single argument is not a supported Map,
     *         bean, or name/value array, or if the name/value array has an odd length or a name that is not a String
     * @throws RuntimeException if a bean property getter cannot be accessed or throws while the document is being constructed
     * @see #toDBObject(Object)
     * @see BasicDBObject
     */
    public static BasicDBObject toDBObject(final Object... a) throws IllegalArgumentException, RuntimeException {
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
     * {@link #isNestedEntity(Object)}.
     *
     * <p><b>WHY:</b> {@code deepBeanToMap} turned every value whose class has bean accessors into the map of them, value
     * classes included: a {@link Binary} into {@code {type, data}}, a {@code BsonString} into {@code {value}}, a {@link Code}
     * into {@code {code}}, a {@link TimeZone} into {@code {ID, rawOffset}} (the form this class no longer writes), a
     * {@code JsonObject} into {@code {json}}, where {@code toDocument} keeps them and the codecs write them as BSON binary,
     * a string, JavaScript code, the zone's id or the JSON's document. Inserted, or used as a filter, such a map never
     * matched the documents {@code toDocument} writes.</p>
     *
     * @param path the beans being converted on the way to {@code bean}, to reject a cycle
     * @throws IllegalArgumentException if the beans reference each other in a cycle
     */
    private static void putDeepBeanProperties(final Object bean, final Map<String, Object> output, final IdentityHashMap<Object, Boolean> path)
            throws IllegalArgumentException {
        if (path.put(bean, Boolean.TRUE) != null) {
            throw new IllegalArgumentException("Cyclic bean reference cannot be converted to a map: " + ClassUtil.getCanonicalClassName(bean.getClass()));
        }

        try {
            for (final PropInfo propInfo : ParserUtil.getBeanInfo(bean.getClass()).propInfoList) {
                final Object value = propInfo.getPropValue(bean);

                if (value == null) {
                    continue;
                }

                if (propInfo.jsonXmlType.isBean() && isNestedEntity(value)) {
                    final Map<String, Object> nested = new LinkedHashMap<>();
                    putDeepBeanProperties(value, nested, path);
                    output.put(propInfo.name, nested);
                } else {
                    output.put(propInfo.name, value);
                }
            }
        } finally {
            path.remove(bean);
        }
    }

    /**
     * Tells whether {@link #toBSONObject(Object)} and {@link #toDBObject(Object)} convert {@code value}, the value of a property
     * declared as a bean type, to the map of its properties: an entity the codec registry writes as the document of its
     * properties, as {@link GeneralCodec} writes a bean (a record too, which the driver's codec writes so); not a BSON value
     * class ({@link Binary}, {@link Code}, {@link Symbol}, a {@link BsonValue}), a {@link TimeZone}, nor any other class with a
     * driver codec of its own ({@code JsonObject}, ...).
     */
    private static boolean isNestedEntity(final Object value) {
        final Class<?> cls = value.getClass();

        return Beans.isBeanClass(cls) && N.typeOf(cls).isBean() && !isBsonValueClass(cls) && !TimeZone.class.isAssignableFrom(cls)
                && (cls.isRecord() || GeneralCodec.DRIVER_CODECS.get(cls).isEmpty());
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
     * between them as needed. The conversion never mutates the source document, including while
     * the bean is being populated, so a document can safely be shared with concurrent readers.</p>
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
     * <p>BSON {@link Binary} values and byte arrays are converted to readable {@link ByteBuffer} properties when requested.
     * Binary values can also populate byte-array properties; converting an existing buffer to a byte array copies only its
     * remaining bytes without advancing it. The same rules apply to nested bean maps, dotted bean-property paths,
     * collections and arrays with an explicit byte-array or ByteBuffer element type, and String-keyed maps with either
     * binary value type. A binary collection property can be populated from a source collection or reference array.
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
     * <p>A dotted key ({@code "address.city"}) that names no property itself is written into the nested property it names,
     * its value converted as for that property named directly. A missing intermediate bean is created through its no-args
     * constructor and assigned first; an intermediate whose accessors copy it (a getter returning a copy, a setter storing
     * one) is written and then set on its owner again, so the value is kept. In a builder-based target bean the first
     * intermediate of a path is the one created for an earlier dotted key of the document (a plain key of that property
     * before it is replaced). A path through an intermediate of an immutable class (a record, a bean built through its
     * builder or all-arguments constructor), which cannot be written into, is rejected with
     * {@link IllegalArgumentException} (store the embedded document instead), and so is a path through a collection of such a
     * class ({@code "recs.t"} for a {@code List<Rec>}). A
     * path through a collection property ({@code "addresses.city"} for a {@code List<Address>}) is
     * left whole to the dependency's path setter, which writes into the first element of the collection, or into a new bean it
     * adds when the collection is missing or empty; in a builder-based target bean it reads the first property of the path
     * from the builder and fails with {@link ClassCastException}.</p>
     *
     * <p>The elements of typed collection, array and map properties are converted to their declared types (for example
     * embedded documents into the beans of a {@code List<Address>} property, or {@code Integer} values into a
     * {@code List<Long>}); an element that cannot be converted fails the conversion, as a property value of that type would.
     * The type arguments of a generic bean type are honored as well, in container elements and in a bean property itself:
     * given {@code class Box<T> { T value; }}, every {@code Box} of a {@code List<Box<Long>>} or {@code Box<Long>} property
     * receives a {@code Long} value (and a {@code Box<Address>} an {@code Address} bean), as does a {@code LongBox extends Box<Long>},
     * whether it is an element, a property or {@code rowType} itself; so is the type argument of an {@code Optional<T>},
     * {@code Nullable<T>} or {@code u.Optional<T>} (a {@code Box<Optional<Long>>} receives an {@code Optional<Long>}). A
     * property of a collection or map class that binds its element, key or value types itself ({@code LongList extends
     * ArrayList<Long>}, the raw type of a generic {@code Fixed<T> extends ArrayList<Long>}, an inner class of a parameterized
     * enclosing type declared as {@code Outer<Long>.Rows}) receives them converted to those types, by the rules of the
     * <a href="#container-classes">class description</a>; a single value or an embedded document stored for such a property
     * (or for an array, collection or {@code Optional} of such a class) is wrapped and converted to the element type, or
     * rejected by it, while a single value stored for an ordinary collection or array property ({@code List<String>},
     * {@code Long[]}) is wrapped by the bean mapping as before (but a single BSON date or number stored for a collection or
     * array of a date-time class, such as {@code List<LocalDate>}, is wrapped as its element, see below, and a single embedded
     * document stored for a collection or array of a bean class, such as {@code List<Address>} or {@code Address[]}, is its
     * one element, read as such an element is). An {@code Iterable<T>} property, element or record component (also inside a
     * collection or an {@code Optional}) is read exactly as the same position declared {@code List<T>}. A
     * {@link Number} property, and a property of a class this class writes as its text ({@link TimeZone}, {@link ZoneId},
     * {@link Year}, {@link Locale}, ...), rejects a stored value it cannot hold (a boolean, a list, an embedded document, ...)
     * with {@link IllegalArgumentException}, as {@link #convertBsonValue(Object, Class)} does. Two cases are not honored: an inner class of a parameterized
     * enclosing type that reaches a property through a type argument of a generic bean ({@code Box<Outer<Long>.Rows>}, or a
     * field declared {@code Outer<T>.Rows} bound by {@code LongBox extends Box<Long>}) is created with its elements as decoded
     * (an {@code Integer} where the enclosing type says {@code Long}); declare the property as {@code Outer<Long>.Rows} itself,
     * or use a subclass without type parameters ({@code class LongRows extends Outer<Long>.Rows}), to have them converted. And
     * a container class whose element type is a map class with one type parameter or a collection class with two keeps those
     * elements as decoded. A
     * {@link LocalDate}, {@link LocalDateTime}, {@link LocalTime}, {@link ZonedDateTime}, {@link OffsetDateTime},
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
     * (an int32 read into a {@code BsonInt64} property becomes a {@code BsonInt64}). Embedded bean and record documents, including typed container elements,
     * support the same String/ObjectId identifier mapping as the outer document, but an embedded document's own id field (including an alias or explicit null)
     * takes precedence over {@code _id}. When that mapping does not apply, embedded documents retain {@code _id}
     * for ordinary bean-property mapping, including numeric and UUID identifiers. Source maps are not modified.</p>
     *
     * <p>Immutable beans such as records, at the top level, as property values and as container elements, receive every
     * value converted to its declared component type the way a bean setter's value is (for example an {@code int32}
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
     * @throws IllegalArgumentException if {@code rowType} is null, or a non-null {@code doc} cannot be mapped to its bean properties or identifier
     *         (also a value that cannot be read as the {@code java.time} class of its property, element or component, with the
     *         {@link DateTimeException} as its cause)
     *         type, or {@code doc} is non-null and {@code rowType} is a {@link Map} type (also an {@code @Entity}-annotated {@code Map}
     *         subclass), which is no entity: {@link #toMap(Document, IntFunction)} copies a document into a map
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
    public static <T> T toEntity(final Document doc, final Class<T> rowType) throws IllegalArgumentException, RuntimeException {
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
     * Maps an outer or embedded document, retaining embedded _id fields for ordinary bean mapping when no specialized
     * identifier mapping applies. The caller supplies the declared type's conversions so a nested parameterized bean
     * keeps its type arguments instead of being reduced to its raw class.
     */
    private static <T> T toEntity(final Map<String, Object> doc, final Class<T> rowType, final PropConversions propConversions, final boolean embedded)
            throws IllegalArgumentException, RuntimeException {
        final ParserUtil.BeanInfo beanInfo = ParserUtil.getBeanInfo(rowType);
        final ObjectIdSetter idSetter = getObjectIdSetter(rowType);
        final Method idSetMethod = idSetter == null ? null : idSetter.setMethod();
        // WHY looked up by name in the BeanInfo of this read: the keys of the document are matched to the id property by the
        // PropInfo instance beanInfo.getPropInfo returns (an alias resolves to the same instance), and a BeanInfo evicted from
        // abacus-common's bounded pool is built again with new instances, which an instance cached with the id setter or the
        // conversions no longer was (see ObjectIdSetter). (Only a document with an _id needs it.)
        final boolean hasId = doc.containsKey(_ID);
        final String idPropName = !hasId ? null : idSetter != null ? idSetter.beanPropName() : propConversions == null ? null : propConversions.idPropName();
        final PropInfo idPropInfo = idPropName == null ? null : beanInfo.getPropInfo(idPropName);
        final Class<?> parameterType = idSetter == null ? null : idSetter.parameterType();
        final Object objectId = doc.get(_ID);
        final Map<String, Object> beanProperties;

        if (hasId && (!embedded || idSetMethod != null || idPropInfo != null)) {
            // Do not temporarily remove _id from the caller's Document. Apart from surprising callers,
            // that made this otherwise stateless converter unsafe when the same Document was observed
            // by another thread while Beans.mapToBean was running.
            beanProperties = new LinkedHashMap<>(doc);
            beanProperties.remove(_ID);

            // A record (immutable bean) has no id setter to receive _id once it is built, so _id is passed as its id
            // component, converted like a setter's value would be (an ObjectId into a String id becomes its hex string).
            // A record written by this class stores the component under its own field, which then takes precedence.
            if (objectId != null && idSetMethod == null && idPropInfo != null && !containsProperty(beanProperties, beanInfo, idPropInfo)) {
                beanProperties.put(idPropInfo.name,
                        idPropInfo.clazz.isAssignableFrom(objectId.getClass()) || !idPropInfo.clazz.isAssignableFrom(String.class) ? objectId
                                : objectId.toString());
            }
        } else {
            beanProperties = doc;
        }

        // The copy made above is private, so the normalizations convert values in it instead of copying the row again.
        final boolean owned = beanProperties != doc;
        final Map<String, Object> binaryNormalized = normalizeBinaryProperties(beanProperties, beanInfo, owned);
        final T entity;

        try {
            entity = mapToBean(normalizeDecodedProperties(binaryNormalized, rowType, beanInfo, propConversions, owned || binaryNormalized != beanProperties),
                    rowType, beanInfo, propConversions);
        } catch (final DateTimeException e) {
            // WHY: a value that cannot be read as the java.time class of a plain property (the text "abc" of a LocalDate, an
            // Instant, an Optional<LocalDate>, a List<LocalDate>) failed with the bare DateTimeParseException of the bean
            // mapping, where the same value of a record component, an element or a single value is rejected with the
            // documented IllegalArgumentException (see convertBsonValue).
            throw new IllegalArgumentException("Cannot read a property of " + ClassUtil.getCanonicalClassName(rowType) + ": " + e.getMessage(), e);
        }

        // An embedded document's own id property wins, including aliases and explicit nulls. Check the map after removing
        // _id so its implicit alias for id cannot suppress the fallback. Outer documents retain their existing _id precedence,
        // except for a legacy document of a generic-superclass or acronym id, whose stored id is set instead (see legacyStoredId).
        final Object legacyId = embedded || objectId == null || idSetter == null ? null
                : legacyStoredId(beanProperties, beanInfo, idSetter, idPropInfo, objectId);
        final Object idValue = legacyId != null ? legacyId : objectId;

        if (idValue != null && parameterType != null && entity != null
                && (!embedded || idPropInfo == null || !containsProperty(beanProperties, beanInfo, idPropInfo))) {
            if (parameterType.isAssignableFrom(idValue.getClass()) || !parameterType.isAssignableFrom(String.class)) {
                // WHY: the erased Object parameter of a generic superclass's id setter (see idSetterType) accepts any value,
                // and Beans.setPropValue of abacus-common up to 8.3.4 never converted it, so a String or Integer _id was stored
                // in an ObjectId-bound id (ClassCastException only where the id was read). Convert it to the bound type here,
                // whatever the library version does, as Beans.setPropValue converts it for the setter of a non-generic ObjectId
                // id (a hex String into its ObjectId, other values rejected).
                Beans.setPropValue(entity, idSetMethod,
                        parameterType.isInstance(idValue) || parameterType == idSetter.rawParameterType() ? idValue : N.convert(idValue, parameterType));
            } else {
                Beans.setPropValue(entity, idSetMethod, idValue.toString());
            }
        }

        return entity;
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
        // WHY: overwriting the stored id with the generated _id silently changed the identity of every entity read from such a
        // document after an upgrade (and a replace then dropped the stored id field for good). Only a generated (ObjectId) _id
        // can be such a document's: a user-supplied _id stays the identity, as in earlier versions.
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
            if (entry.getKey() != null && (aliasesMatch ? beanInfo.getPropInfo(entry.getKey()) == idPropInfo : entry.getKey().equals(idSetter.propName()))) {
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
     * {@link Beans#mapToBean(Map, Class)}, except for a dotted key ({@code "address.city"}) whose path goes through an intermediate
     * bean: the dependency's path setter writes the remaining path into the instance it created or its getter returned, so with
     * an accessor that copies (a setter storing a copy of its argument, as PropInfo calls the setter of an
     * {@code @AccessFieldByMethod} bean, or a getter returning one) the value was silently lost, and a builder-built bean failed
     * with {@code ClassCastException}. A map without such a key (the common case) is mapped by the dependency itself; otherwise
     * its loop is repeated here with each writable path written by {@link #setDottedPathValue(Object, List, Object, Map)}.
     * The path of a dotted key is resolved through the BeanInfo of {@code propConversions}' parameterized type when there is
     * one (see below), through {@code beanInfo} otherwise.
     */
    @SuppressWarnings("unchecked")
    private static <T> T mapToBean(final Map<String, Object> properties, final Class<T> rowType, final ParserUtil.BeanInfo beanInfo,
            final PropConversions propConversions) {
        if (!hasUnmatchedDottedKey(properties, beanInfo)) {
            return Beans.mapToBean(properties, rowType);
        }

        final Object result = beanInfo.createBeanResult();
        final Map<PropInfo, Object> builderIntermediates = newBuilderIntermediates(beanInfo, result);
        // WHY the BeanInfo of the parameterized type for the path of a dotted key: the raw class's path stops at a property
        // typed by a type variable (the T value of a Box<T> is Object there), so the key "value.id" inside the embedded
        // document of a Box<Inner> was silently dropped (after normalizeDecodedProperties had converted its value by that very
        // path), where the same key from the outer document ("box.value.id") and the document {value: {id: 7}} give an Inner.
        final ParserUtil.BeanInfo pathInfo = propConversions == null || propConversions.parameterizedType() == null ? beanInfo
                : ParserUtil.getBeanInfo(propConversions.parameterizedType());

        for (final Map.Entry<String, Object> entry : properties.entrySet()) {
            final String propName = entry.getKey();
            final Object propValue = entry.getValue();

            if (propName == null) {
                continue;
            }

            final PropInfo propInfo = beanInfo.getPropInfo(propName);

            if (propInfo == null || propInfo.isReadOnlyProperty) {
                boolean written = false;

                if (propInfo == null && propName.indexOf('.') > 0) {
                    final List<PropInfo> chain = pathInfo.getPropInfoChain(propName);

                    if (chain.size() > 1 && !chain.get(chain.size() - 1).isReadOnlyProperty) {
                        written = setDottedPathValue(result, chain, propValue, builderIntermediates);
                    }
                }

                if (!written) {
                    (propInfo == null ? pathInfo : beanInfo).setPropValue(result, propName, propValue, true);
                }
            } else if (propValue != null && propInfo.jsonXmlType.isBean() && Type.of(propValue.getClass()).isMap()) {
                // normalizeDecodedProperties already builds nested bean maps it can instantiate, so this mirror of the
                // dependency's nested-map branch (which also keeps the property's type arguments) only sees the others.
                propInfo.setPropValue(result, Beans.mapToBean((Map<String, Object>) propValue, true, propInfo.clazz));
            } else {
                propInfo.setPropValue(result, propValue);
            }
        }

        return (T) beanInfo.finishBeanResult(result);
    }

    private static boolean hasUnmatchedDottedKey(final Map<String, Object> properties, final ParserUtil.BeanInfo beanInfo) {
        for (final String key : properties.keySet()) {
            if (key != null && key.indexOf('.') > 0 && beanInfo.getPropInfo(key) == null) {
                return true;
            }
        }

        return false;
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
     * read gave a detached instance to every key after the first one through it. Here an intermediate whose getter returns the
     * same instance twice is written in place; any other is written and then set on its owner again, innermost first, so the
     * owner stores it through its setter (a copying setter stores a copy that holds the value). A getter's copy replaces the
     * stored instance this way, so it must copy every property. A read-only intermediate whose getter copies cannot be set
     * again, and the value is lost there as before.
     * <p>
     * For an immutable bean built through its builder, {@code entity} is the builder, which has none of the bean's getters, so
     * the first intermediate of each path is the one created for an earlier dotted key of the same document, kept in
     * {@code builderIntermediates} (see {@link #newBuilderIntermediates(ParserUtil.BeanInfo, Object)}) and set on the builder
     * after each write; a plain key of that property read before the dotted key is replaced by it.
     *
     * @return {@code true} if the value was written, {@code false} if the path is left to the path setter
     * @throws IllegalArgumentException if an intermediate of the path is of a concrete immutable class (a record, a bean built
     *         through its builder or all-arguments constructor), which cannot be written into, or is a collection of one
     * @throws RuntimeException if reading or writing a property, or creating an intermediate bean, fails (as in the path setter)
     */
    private static boolean setDottedPathValue(final Object entity, final List<PropInfo> chain, final Object value,
            final Map<PropInfo, Object> builderIntermediates) {
        final int last = chain.size() - 1;

        for (int i = 0; i < last; i++) {
            // WHY up front: an immutable intermediate (a record, a bean built through its builder or all-arguments
            // constructor) cannot be written into, so such a key always failed, with a misleading "No default constructor
            // found" when the intermediate was missing, or a bare ClassCastException ("R cannot be cast to
            // [Ljava.lang.Object;") when an earlier key had set it; so did a path through a collection of such beans
            // ("recs.t" of a List<Rec>), which the path setter writes into its first element. (An abstract intermediate class,
            // which the BeanInfo reports immutable too, is left as it was: an earlier key may have set an instance of a
            // mutable subclass.)
            final Type<?> intermediateType = chain.get(i).type;
            final Class<?> intermediateClass = !intermediateType.isCollection() ? chain.get(i).clazz
                    : intermediateType.parameterTypes().isEmpty() ? Object.class
                            : intermediateType.parameterTypes().get(intermediateType.parameterTypes().size() - 1).javaType();

            if (intermediateClass != Object.class && !Modifier.isAbstract(intermediateClass.getModifiers()) && N.typeOf(intermediateClass).isBean()
                    && ParserUtil.getBeanInfo(intermediateClass).isImmutable) {
                throw new IllegalArgumentException("Cannot write the dotted key " + dottedName(chain) + ": its intermediate property " + chain.get(i).name
                        + (intermediateType.isCollection() ? " holds elements of" : " is of") + " the immutable class "
                        + ClassUtil.getCanonicalClassName(intermediateClass)
                        + " (a record, or a bean built through its builder or all-arguments constructor), which cannot be written into; store the"
                        + " embedded document instead");
            }
        }

        // A collection intermediate leaves the whole path to the path setter before anything is created here: stopping part-way
        // left beans created here for the path setter to walk again through getters, and a getter that returns a copy then
        // lost the value the path setter alone used to keep.
        for (int i = 0; i < last; i++) {
            if (chain.get(i).type.isCollection()) {
                return false;
            }
        }

        // path[i] holds path[i + 1] through chain.get(i); setAgain[i] marks an intermediate that is not known to be the
        // instance its owner stores, which must be set on its owner again once the value is written into it (avoiding a 64-bit
        // shift mask that wraps on paths deeper than 64 segments).
        final Object[] path = new Object[last + 1];
        boolean[] setAgain = null;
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

                if (setAgain == null) {
                    setAgain = new boolean[last];
                }

                setAgain[i] = true;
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

                        if (setAgain == null) {
                            setAgain = new boolean[last];
                        }

                        setAgain[i] = true;
                    }
                } else if (propInfo.getPropValue(owner) != intermediate) {
                    // A copying getter: the copy read first is written and then set again.
                    if (setAgain == null) {
                        setAgain = new boolean[last];
                    }

                    setAgain[i] = true;
                }
            }

            path[i + 1] = intermediate;
        }

        chain.get(last).setPropValue(path[last], value);

        if (setAgain != null) {
            for (int i = last - 1; i >= 0; i--) {
                if (setAgain[i] && !chain.get(i).isReadOnlyProperty) {
                    chain.get(i).setPropValue(path[i], path[i + 1]);
                }
            }
        }

        return true;
    }

    /** Returns the dotted key the property chain {@code chain} spells. */
    private static String dottedName(final List<PropInfo> chain) {
        final StringBuilder sb = new StringBuilder();

        for (final PropInfo propInfo : chain) {
            sb.append(sb.isEmpty() ? "" : ".").append(propInfo.name);
        }

        return sb.toString();
    }

    /**
     * Returns the map in which {@link #setDottedPathValue(Object, List, Object, Map)} keeps the first intermediates of the
     * dotted paths of one document when {@code entity}, the result of {@code BeanInfo.createBeanResult()}, is the builder of an
     * immutable bean, or {@code null} for any other result (a mutable bean, or the constructor arguments of a record).
     */
    private static Map<PropInfo, Object> newBuilderIntermediates(final ParserUtil.BeanInfo entityInfo, final Object entity) {
        return entityInfo.isImmutable && !(entity instanceof Object[]) ? new HashMap<>() : null;
    }

    /**
     * Prepares binary bean properties without changing the supplied document (unless it is an owned copy) or its nested maps.
     * Other property values retain the normal {@link Beans#mapToBean(Map, Class)} conversion rules.
     *
     * @param properties the source bean properties
     * @param beanInfo the metadata of the bean class that defines the target property types
     * @param owned whether {@code properties} is a private copy whose values may be replaced in place
     * @return {@code properties} if no binary conversion is needed or it is owned, otherwise a copy with converted values
     * @throws IllegalArgumentException if the bean metadata or a binary property type cannot be resolved, or a binary container cannot be created
     * @throws RuntimeException if constructing a requested collection or map invokes a failing constructor, or the container rejects a converted value
     */
    private static Map<String, Object> normalizeBinaryProperties(final Map<String, Object> properties, final ParserUtil.BeanInfo beanInfo, final boolean owned)
            throws IllegalArgumentException, RuntimeException {
        Map<String, Object> result = properties;

        for (final Map.Entry<String, Object> entry : properties.entrySet()) {
            final Object value = entry.getValue();

            if (!(value instanceof byte[] || value instanceof Binary || value instanceof ByteBuffer || value instanceof Map || value instanceof Collection
                    || value instanceof Object[])) {
                continue;
            }

            final PropInfo propInfo = binaryPropertyInfo(beanInfo, entry.getKey());
            Object converted = value;

            // As in normalizeDecodedProperties: Beans.mapToBean skips a read-only property, so its stored value is not converted
            // here either. Converting it made an unconvertible stored value (a list of text for a getter-only byte[]/ByteBuffer
            // property of an @AccessFieldByMethod bean) fail the whole row.
            if (propInfo != null && !propInfo.isReadOnlyProperty) {
                if ((byte[].class.equals(propInfo.clazz) || ByteBuffer.class.equals(propInfo.clazz)) && !(value instanceof Map)) {
                    converted = convertBsonValue(value, propInfo.clazz);
                } else if (value instanceof Map && propInfo.jsonXmlType.isBean()) {
                    // WHY jsonXmlType.isBean() rather than Beans.isBeanClass (as in normalizeDecodedProperties): an @Entity-annotated
                    // Map subclass passes Beans.isBeanClass, but its entries are map entries, not bean properties, so it must not be
                    // normalized through a BeanInfo of its class; it reaches the Map branch below like any other map.
                    converted = normalizeBinaryProperties((Map<String, Object>) value, ParserUtil.getBeanInfo(propInfo.clazz), false);
                } else if (value instanceof final Map<?, ?> values && propInfo.jsonXmlType.isMap()) {
                    final List<Type<?>> mapTypes = propInfo.jsonXmlType.parameterTypes();

                    if (mapTypes.size() == 2 && mapTypes.get(0).javaType() == String.class
                            && (mapTypes.get(1).javaType() == byte[].class || mapTypes.get(1).javaType() == ByteBuffer.class)) {
                        final Class<?> targetValType = mapTypes.get(1).javaType();
                        boolean allStringKeys = true;
                        Map<Object, Object> entries = null;
                        int index = 0;

                        for (final Map.Entry<?, ?> item : values.entrySet()) {
                            final Object key = item.getKey();

                            if (key != null && !(key instanceof String)) {
                                allStringKeys = false;
                                break;
                            }

                            final Object element = item.getValue();
                            final Object normalized = element instanceof byte[] || element instanceof Binary || element instanceof ByteBuffer
                                    ? convertBsonValue(element, targetValType)
                                    : element;

                            if (entries == null && normalized != element) {
                                entries = N.newLinkedHashMap(values.size());
                                final Iterator<? extends Map.Entry<?, ?>> unchanged = values.entrySet().iterator();

                                for (int i = 0; i < index; i++) {
                                    final Map.Entry<?, ?> prior = unchanged.next();
                                    entries.put(prior.getKey(), prior.getValue());
                                }
                            }

                            if (entries != null) {
                                entries.put(key, normalized);
                            }

                            index++;
                        }

                        if (allStringKeys && entries != null) {
                            // WHY the LinkedHashMap itself where the declared class accepts one: N.newMap creates a HashMap for a
                            // declared Map, which lost the document's key order that every other map property keeps (see
                            // toDeclaredType).
                            if (propInfo.clazz.isAssignableFrom(LinkedHashMap.class)) {
                                converted = entries;
                            } else {
                                final Map<Object, Object> map = N.newMap((Class<? extends Map<Object, Object>>) (Class<?>) propInfo.clazz);
                                map.putAll(entries);
                                converted = map;
                            }
                        }
                    }
                } else if (!propInfo.clazz.isInstance(value) && (value instanceof Collection || value instanceof Object[])
                        && (byte[][].class.equals(propInfo.clazz) || ByteBuffer[].class.equals(propInfo.clazz))) {
                    final Collection<?> values = value instanceof Collection ? (Collection<?>) value : Arrays.asList((Object[]) value);
                    final Class<?> elementType = propInfo.clazz.getComponentType();
                    // Assign in separate branches: a conditional over byte[][] / ByteBuffer[] has an intersection type
                    // (Object[] & Serializable & Cloneable) that some compilers (e.g. ECJ) emit invalid stack-map frames for.
                    final Object[] elements;

                    if (elementType == byte[].class) {
                        elements = new byte[values.size()][];
                    } else {
                        elements = new ByteBuffer[values.size()];
                    }
                    int index = 0;

                    for (final Object element : values) {
                        elements[index++] = convertBsonValue(element, elementType);
                    }

                    converted = elements;
                } else if ((value instanceof Collection || value instanceof Object[]) && propInfo.jsonXmlType.isCollection()) {
                    // Documents constructed in memory can hold arrays even though decoded BSON arrays are Lists.
                    // Normalize their binary elements before the generic array-to-collection conversion runs.
                    final Collection<?> values = value instanceof Collection ? (Collection<?>) value : Arrays.asList((Object[]) value);
                    final List<Type<?>> elementTypes = propInfo.jsonXmlType.parameterTypes();

                    if (elementTypes.size() == 1 && (elementTypes.get(0).javaType() == byte[].class || elementTypes.get(0).javaType() == ByteBuffer.class)) {
                        final Class<?> targetElemType = elementTypes.get(0).javaType();
                        List<Object> elements = null;
                        int index = 0;

                        for (final Object element : values) {
                            final Object normalized = element instanceof byte[] || element instanceof Binary || element instanceof ByteBuffer
                                    ? convertBsonValue(element, targetElemType)
                                    : element;

                            if (elements == null && normalized != element) {
                                elements = new ArrayList<>(values.size());
                                final Iterator<?> unchanged = values.iterator();

                                for (int i = 0; i < index; i++) {
                                    elements.add(unchanged.next());
                                }
                            }

                            if (elements != null) {
                                elements.add(normalized);
                            }

                            index++;
                        }

                        if (elements != null) {
                            // (in the elements' order where the declared class accepts that, as for the map above)
                            if (propInfo.clazz.isAssignableFrom(ArrayList.class)) {
                                converted = elements;
                            } else if (propInfo.clazz.isAssignableFrom(LinkedHashSet.class)) {
                                converted = N.newLinkedHashSet(elements);
                            } else {
                                final Collection<Object> collection = N.newCollection((Class<? extends Collection<Object>>) (Class<?>) propInfo.clazz);
                                collection.addAll(elements);
                                converted = collection;
                            }
                        }
                    }
                }
            }

            if (converted != value) {
                if (owned) {
                    entry.setValue(converted);
                } else {
                    if (result == properties) {
                        result = new LinkedHashMap<>(properties);
                    }

                    result.put(entry.getKey(), converted);
                }
            }
        }

        return result;
    }

    /**
     * Resolves a direct or dotted bean property using the same property aliases as bean mapping, including paths whose
     * intermediates are typed bean collections (such as {@code "children.data"} for a {@code List<Child>}) where
     * {@code BeanInfo.setPropValue} creates and appends an element bean.
     *
     * @param beanInfo the bean metadata containing the property
     * @param propName the direct property name or dotted path
     * @return the property metadata, or null when the path does not identify a bean property
     * @throws IllegalArgumentException if the bean metadata cannot be resolved
     */
    private static PropInfo binaryPropertyInfo(final ParserUtil.BeanInfo beanInfo, final String propName) throws IllegalArgumentException {
        // A null key names no property, and Beans.mapToBean skips it; BeanInfo.getPropInfo(null) would throw instead.
        if (propName == null) {
            return null;
        }

        final PropInfo propInfo = beanInfo.getPropInfo(propName);

        return propInfo != null ? propInfo : nestedPropertyInfo(beanInfo, propName);
    }

    /**
     * Resolves the dotted path {@code propName}, which is no property (or alias) of the bean itself, to the property of the
     * nested bean it names, see {@link #binaryPropertyInfo(ParserUtil.BeanInfo, String)}; {@code null} when it names none.
     */
    private static PropInfo nestedPropertyInfo(final ParserUtil.BeanInfo beanInfo, final String propName) throws IllegalArgumentException {
        if (propName.indexOf('.') > 0) {
            final List<PropInfo> chain = beanInfo.getPropInfoChain(propName);

            if (chain != null && chain.size() > 1) {
                for (int i = 0, last = chain.size() - 1; i < last; i++) {
                    final PropInfo intermediate = chain.get(i);

                    if (!(intermediate.type.isCollection() || intermediate.jsonXmlType.isBean())) {
                        return null;
                    }
                }

                return chain.get(chain.size() - 1);
            }
        }

        return null;
    }

    /**
     * Tells whether the property {@code typed}, resolved through the BeanInfo of a parameterized bean type, has another type
     * than {@code raw}, the same path resolved through the raw class's BeanInfo, or, when that resolves none (the path goes
     * through a property typed by a type variable, the {@code T value} of a {@code Box<Inner>}), than the property as its
     * declaring class declares it.
     * <p><b>WHY the declaring class's property:</b> taking every such path for one whose type comes from a type argument
     * converted a property of a fully declared type ({@code "value.nums"}, the {@code List<Long>} of {@code Inner}) as a type
     * argument is converted, so the key read otherwise than the same key from the outer document ({@code "box.value.nums"})
     * and the embedded document {@code {value: {nums: ...}}} (a single date was wrapped as an element there, and rejected here).</p>
     */
    private static boolean isResolvedOtherwise(final PropInfo typed, final PropInfo raw) {
        final PropInfo reference = raw != null ? raw : ParserUtil.getBeanInfo(typed.declaringClass).getPropInfo(typed.name);

        return reference == null || !typed.jsonXmlType.equals(reference.jsonXmlType);
    }

    /**
     * Tells whether a key of {@code properties} names {@code propInfo} (directly or through an alias, as bean mapping resolves it).
     */
    private static boolean containsProperty(final Map<String, Object> properties, final ParserUtil.BeanInfo beanInfo, final PropInfo propInfo) {
        for (final String key : properties.keySet()) {
            if (key != null && beanInfo.getPropInfo(key) == propInfo) {
                return true;
            }
        }

        return false;
    }

    /**
     * Converts decoded values to their declared property types where {@link Beans#mapToBean(Map, Class)} would not:
     * the elements, keys and values of typed collection, array and map properties (including nested bean maps),
     * {@link Date} values of {@link LocalDate}, {@link LocalDateTime} and {@link LocalTime} properties (read in UTC, like
     * the driver's codecs write them) and of {@link ZonedDateTime}, {@link OffsetDateTime}, {@link OffsetTime},
     * {@link Calendar} and {@link XMLGregorianCalendar} properties (in UTC too), a number stored for one of these properties
     * other than an {@code OffsetTime} (the instant of its epoch milliseconds in UTC; numbers are inspected only for a bean
     * having such a property, see {@link BeanReadMeta}), a single BSON date or number stored for a collection or array property
     * of a date-time class (wrapped and converted as its element, see {@link #wrapsDateTimeValue(Type)}),
     * any decoded value of an {@code Optional<T>}-like property whose {@code T} needs one of
     * these conversions (a container, a {@code Date} or BSON value {@code T}, or one {@link #isConvertedOptionalType(Type)} names),
     * the text GeneralCodec writes for an {@code OffsetTime}, {@code Year}, {@code Locale}, ... property ({@link #isWrittenTextClass(Class)})
     * and a number stored for one (an integral one is read as a {@code Year} or {@code ZoneOffset}, and rejected otherwise),
     * {@link BsonRegularExpression} values of {@link Pattern} properties and {@link BsonTimestamp} values of {@link BSONTimestamp}
     * properties (as the driver's codecs read them), any value of a {@link Decimal128} or {@code Optional<Decimal128>}-like
     * property (a value that is no number is
     * rejected with an {@link IllegalArgumentException}, while empty text reads as {@code null}, see
     * {@link #convertBsonValue(Object, Class)}), any value of a {@link Binary}, {@link Code}, {@link CodeWithScope} or
     * {@link Symbol} property that is not of that class (a {@code byte[]} into a {@code Binary} and a value of another class
     * rejected with an {@link IllegalArgumentException}, as {@link #convertBsonValue(Object, Class)} converts it, and an
     * embedded document read as {@link #toBsonValueClassFromDocument(Map, Class, Type)} reads it), the JSON text
     * earlier versions of {@link GeneralCodec} stored for a {@code String[]}/{@code Object[]}-like array property, any value of
     * a property whose type comes from a type argument of a generic bean, the text a {@link Number} property holding a number
     * without a driver codec is stored as, any decoded value (a
     * {@code Long}, a {@code String}, a {@code Document}, ...) of a writable property of a {@link BsonValue} class, which is
     * converted into that class as {@link #convertBsonValue(Object, Class)} converts it (an embedded document of a bean-like
     * class such as {@code BsonInt64} keeps the bean mapping), and every value of an immutable bean (a record). The value of
     * every dotted key ({@code "child.count"}), of any type, is inspected against the nested property it names, since the
     * flags of {@code beanType} do not describe a nested bean's properties. The supplied map is modified only when
     * {@code owned}; its nested maps are never modified.
     *
     * @param properties the source bean properties
     * @param beanType the bean class that defines the target property types
     * @param beanInfo the resolved metadata for {@code beanType}
     * @param propConversions the extra conversions the declared bean type needs (from {@link #propConversions(Type)});
     *        {@code null} when it needs none
     * @param owned whether {@code properties} is a private copy whose values may be replaced in place
     * @return {@code properties} if nothing needs converting or it is owned, otherwise a copy with converted values
     * @throws IllegalArgumentException if the bean metadata cannot be resolved, or a value cannot be converted to its declared type
     * @throws RuntimeException if a conversion overflows its target numeric range, a registered converter or type handler throws,
     *         or a required collection, map or bean cannot be constructed or populated
     */
    private static Map<String, Object> normalizeDecodedProperties(final Map<String, Object> properties, final Class<?> beanType,
            final ParserUtil.BeanInfo beanInfo, final PropConversions propConversions, final boolean owned) throws IllegalArgumentException, RuntimeException {
        Map<String, Object> result = properties;
        final BeanReadMeta readMeta = beanReadMetaPool.get(beanType);
        final boolean parseText = readMeta.parseText();
        final Set<String> convertedProps = readMeta.convertedProps();

        for (final Map.Entry<String, Object> entry : properties.entrySet()) {
            final Object value = entry.getValue();

            if (value == null) {
                continue;
            }

            final String key = entry.getKey();
            final boolean dottedKey = key != null && key.indexOf('.') > 0;
            // A dotted key ("child.tags") names a property of a nested bean, which the flags of beanType do not cover: without
            // this, such a key's array text was parsed only when beanType itself happened to have a String[]-like property.
            final boolean anyProperty = propConversions != null || dottedKey || value instanceof Map || value instanceof Collection || value instanceof Object[]
                    || value instanceof Date || value instanceof BsonRegularExpression || value instanceof BsonTimestamp || value instanceof String && parseText
                    || value instanceof Number && readMeta.inspectsNumber(key);

            if (!anyProperty && convertedProps.isEmpty()) {
                continue;
            }

            // As binaryPropertyInfo resolves it. A dotted key that is no property (or alias) of the bean itself names a property
            // of a nested bean, resolved through the path: neither the conversions nor the meta of beanType describe it.
            final PropInfo ownPropInfo = key == null ? null : beanInfo.getPropInfo(key);
            final boolean nestedProperty = ownPropInfo == null && dottedKey;
            // WHY the BeanInfo of the parameterized type for the path of a nested property: beanInfo is that of the raw class,
            // whose path knows none of the type arguments, so a dotted key inside the embedded document of a parameterized
            // bean ({node: {"next.value": 6}} for a Node<Long> node) kept its decoded Integer, where the embedded document
            // {next: {value: 6}} and the same path from the outer bean ("node.next.value") give a Long. (Looked up only for
            // such a key; the path decides the conversion, the value is still written through beanInfo.)
            final ParserUtil.BeanInfo typedBeanInfo = nestedProperty && propConversions != null && propConversions.parameterizedType() != null
                    ? ParserUtil.getBeanInfo(propConversions.parameterizedType())
                    : null;
            final PropInfo typedPropInfo = typedBeanInfo == null ? null : nestedPropertyInfo(typedBeanInfo, key);
            final PropInfo propInfo = !nestedProperty ? ownPropInfo : typedPropInfo != null ? typedPropInfo : nestedPropertyInfo(beanInfo, key);

            // Beans.mapToBean skips a read-only property (one without a supported write path), so its stored value need not convert.
            // Use the library's own (public since abacus-common 8.2) flag: it also covers a field-backed getter-only property of
            // an @AccessFieldByMethod bean, which the former field/expose heuristic missed, so an unconvertible value stored for
            // such a property failed the whole row. Any other value of a property not in convertedProps is left to
            // Beans.mapToBean, as the branches below would leave it.
            if (propInfo == null || propInfo.isReadOnlyProperty || !anyProperty && !convertedProps.contains(propInfo.name)) {
                continue;
            }

            // WHY for a nested property the type the PropInfo itself resolved: the type arguments of a bean reached through a
            // dotted key are known to that PropInfo alone (the T items of Parent<T> is a LongList for Child extends
            // Parent<LongList> and for a Parent<LongList> property), so the value of "kid.items" was assigned to the erased
            // field unconverted, where the embedded document {kid: {items: ...}} is converted by the conversions of the nested
            // bean type. (By name for a property of the bean itself, see PropConversions.) Under a parameterized bean type, so
            // is every type that the path through its BeanInfo resolves otherwise than the raw class's path does (the
            // List<T> items of "box.items" in a GenHolder<Long>), as the conversions of a parameterized type are told.
            final Type<?> typeArgumentType = !nestedProperty ? (propConversions == null ? null : propConversions.typeArgumentTypes().get(propInfo.name))
                    : propInfo.jsonXmlType.javaType() != Object.class
                            && (isNarrowedTypeVariable(propInfo) || typedPropInfo != null && isResolvedOtherwise(propInfo, nestedPropertyInfo(beanInfo, key)))
                                    ? propInfo.jsonXmlType
                                    : null;
            // WHY: the Type of a property declared as Outer<Long>.Rows (an inner class of a parameterized enclosing type) does
            // not carry the enclosing type's arguments, so its elements, List<T> with the T of Outer, kept their decoded
            // Integers; the declared reflection type does. (For a nested property, that of the class declaring it.)
            final BeanReadMeta propMeta = nestedProperty ? beanReadMetaPool.get(propInfo.declaringClass) : readMeta;
            final Map<String, java.lang.reflect.Type> ownerBoundProps = propMeta.ownerBoundProps();
            final java.lang.reflect.Type declaredType = ownerBoundProps.isEmpty() ? null : ownerBoundProps.get(propInfo.name);
            // An Iterable<T> property is read exactly as a List<T> property, see iterableAsList (any other type is itself): the
            // List<T> type kept for a property of the bean itself, computed for a nested property, whose type its path resolved.
            final Type<?> propType = nestedProperty ? iterableAsList(propInfo.jsonXmlType)
                    : readMeta.iterableListTypes().isEmpty() ? propInfo.jsonXmlType
                            : readMeta.iterableListTypes().getOrDefault(propInfo.name, propInfo.jsonXmlType);
            Object converted;
            Class<?> epochClass;

            if (typeArgumentType != null) {
                // Beans.mapToBean misses a type that comes from a type argument: it only knows the raw class (where the T of a
                // Box<T> is Object), and for a class binding T itself (LongBox extends Box<Long>) it assigns any value the erased
                // field accepts. Either way the decoded Integer would stay; convert it to the resolved type (Long) here.
                converted = toDeclaredElement(value, typeArgumentType);
            } else if (propConversions != null && propConversions.convertEveryValue()) {
                // Beans.mapToBean passes the values of an immutable bean (a record) to its constructor without any conversion
                // (a setter's value is converted once assigning it fails), so an int32 Integer for a Long or BigDecimal component,
                // a String for an enum one, ... failed with "argument type mismatch". Convert each one to its declared type (to the
                // wrapper of a primitive one: the constructor call unboxes it).
                final Class<?> declaredClass = propInfo.jsonXmlType.javaType();
                converted = toDeclaredElement(value, declaredClass.isPrimitive() ? N.typeOf(ClassUtil.wrap(declaredClass)) : propInfo.jsonXmlType,
                        declaredType);
            } else if (value instanceof String && (isStringElementArrayType(propInfo.clazz) || ByteBuffer[].class.equals(propInfo.clazz))
                    || (Number.class.equals(propInfo.clazz) || isWrittenTextClass(propInfo.clazz)) && !propInfo.clazz.isInstance(value)) {
                // (a ByteBuffer[] property's text too: the JSON array of base64 text earlier versions wrote, whose buffers the
                // bean mapping left positioned after their bytes, see readableBuffer)
                // Earlier versions of GeneralCodec wrote the array as its JSON text; Beans.mapToBean would wrap that text as the
                // single element. A Number property's text (see convertBsonValue) failed Beans.mapToBean, and so the whole row, as
                // did the text GeneralCodec writes for an OffsetTime, Year, Locale, ... property (see isWrittenTextClass) and a
                // number stored for one (an int32 Year, a ZoneOffset's total seconds: "Conversion returned java.lang.String").
                // WHY any other value of such a property too (a boolean, a date, a list, an ObjectId, ...): Beans.mapToBean
                // rejected it with an UnsupportedOperationException (Number: "No public static method or constructor found") or
                // a ParsingException (TimeZone: "Can't parse: true"), where convertBsonValue rejects it with the documented
                // IllegalArgumentException (and reads the earlier document form of a TimeZone, and a date as an OffsetTime).
                converted = convertBsonValue(value, propInfo.clazz);
            } else if (BsonValue.class.isAssignableFrom(propInfo.clazz) && !(value instanceof Map && propInfo.jsonXmlType.isBean())) {
                // WHY: a Document holds the decoded Java value (a Long, a String, a Document, ...), never the BsonInt64, BsonString or
                // BsonDocument such a property declares, and Beans.mapToBean parsed it as that class's JSON ("Can't parse: 5") or put
                // Java values into a BsonDocument: an entity written with such a property could never be read back. Encode the value
                // into its class, as toDeclaredElement does for an element or record component of that class (which also keeps
                // reading an embedded document into a bean-like class such as BsonInt64 as a bean, below).
                converted = propInfo.clazz.isInstance(value) ? value : convertBsonValue(value, propInfo.clazz);
            } else if (isUserBsonValueSubclass(propInfo.clazz) && !(value instanceof Map)) {
                // WHY: GeneralCodec writes a MyBinary extends Binary as BSON binary (see its constructor), which a Document holds
                // as a plain Binary; Beans.mapToBean failed on it ("Conversion returned java.lang.String"). An embedded document
                // (the form earlier versions wrote) keeps the bean mapping.
                converted = propInfo.clazz.isInstance(value) ? value : convertBsonValue(value, propInfo.clazz);
            } else if (Binary.class.equals(propInfo.clazz) || Code.class.equals(propInfo.clazz) || CodeWithScope.class.equals(propInfo.clazz)
                    || Symbol.class.equals(propInfo.clazz)) {
                // WHY: Beans.mapToBean parsed any other value as the JSON of the class's bean properties: a String, an ObjectId, an
                // Integer or a byte[] stored for a Binary (and a String for a Code or Symbol) failed with a ParsingException ("Can't
                // parse: xy"), and the text "{}" silently became Code{code=null}. Convert it as a List<Binary> element or a single
                // value is converted: a byte[] becomes a Binary, a value of another class is rejected with an
                // IllegalArgumentException naming it, and an embedded document is read as such an element reads it (see
                // toBsonValueClassFromDocument: rejected only when it holds none of the class's own property keys, {x: 1}).
                converted = propInfo.clazz.isInstance(value) ? value
                        : value instanceof Map ? toDeclaredElement(value, propInfo.jsonXmlType) : convertBsonValue(value, propInfo.clazz);
            } else if (Decimal128.class.equals(propInfo.clazz)) {
                // WHY: Beans.mapToBean converts a value that is no number (an ObjectId, a Boolean, the text "abc") with a bare
                // NumberFormatException; convertBsonValue rejects it with the IllegalArgumentException naming the value.
                converted = value instanceof Decimal128 ? value : convertBsonValue(value, Decimal128.class);
            } else if (ByteBuffer.class.equals(propInfo.clazz) && !(value instanceof ByteBuffer)) {
                // WHY: Beans.mapToBean read the text of any value as base64 (true became a 3-byte buffer, an ObjectId one of 18
                // bytes); convertBsonValue reads binary data and the base64 text earlier versions wrote, and rejects the rest.
                converted = convertBsonValue(value, ByteBuffer.class);
            } else if (value instanceof final String text && isByteBufferCollectionType(propType)) {
                // WHY: the bean mapping read the base64 text earlier versions wrote for a buffer, stored for a List<ByteBuffer> or
                // Set<ByteBuffer> property (also inside value wrappers: Optional<List<ByteBuffer>>, List<Optional<ByteBuffer>>),
                // into buffers positioned after their bytes, with nothing remaining; they are made ready for reading, as a buffer
                // read from that text in any other position is (see readableBuffer). Blank text is no buffer.
                converted = buffersOfText(text, propType);
            } else if (value instanceof final Number number && (epochClass = epochNumberClass(propType)) != null && !fitsEpochMillis(number)) {
                // a number no long holds (1e300, NaN) for a Date, Instant, ... property, or an Optional, Holder or Nullable of one:
                // rejected by convertBsonValue (the bean mapping saturated it to the millisecond Long.MAX_VALUE, or read NaN as the
                // epoch)
                converted = convertBsonValue(value, epochClass);
            } else if (value instanceof Number && readsNumberInUtc(propType)) {
                // WHY: Beans.mapToBean reads a number stored for a Calendar, LocalDate, ZonedDateTime, ... property as epoch
                // milliseconds in the JVM's default time zone, where a BSON date stored for the same property is read in UTC: the
                // same instant came back with another zone (and a LocalDate as another day) depending on how it was stored and
                // on the reading machine. Read it as that instant in UTC, as convertBsonValue reads it as a single value.
                converted = toDeclaredType(value, propType, declaredType);
            } else if (isConvertedOptionalType(propType)) {
                // An Optional<Decimal128>-like property (or an Optional-like of another type see isConvertedOptionalType names):
                // toDeclaredType converts the value to T as above and wraps it.
                converted = propInfo.clazz.isInstance(value) ? value : toDeclaredType(value, propType, declaredType);
            } else if (!(value instanceof Collection || value instanceof Object[])
                    && (nestedProperty ? needsTypedWrap(propType) || declaredType != null && bindsOwnerContainer(declaredType) && wrapsSingleValue(propType)
                            : !readMeta.typedWrapProps().isEmpty() && readMeta.typedWrapProps().contains(propInfo.name))) {
                // WHY for a nested property (a dotted key) the type its PropInfo resolved, not the meta of the class declaring
                // it: a generic superclass declares the property with its type variable (the List<T> items of Parent<T>, read
                // through Child extends Parent<LongList>), which names no container class, so the single value of "kid.items"
                // was wrapped unconverted (an Integer in a LongList) where {kid: {items: 5}} is wrapped and converted.
                // WHY: Beans.mapToBean wraps a single value stored for a collection property without converting it to the element
                // type the property's class binds: the int32 5 of a LongList (or raw Fixed) property stayed an Integer in it (heap
                // pollution), where convertBsonValue(5, LongList.class) and readRow give [5L]. Wrap and convert it as those do.
                // A document is such a single value ({a: 1} for a LongList property was kept as its element; for a SubL extends
                // ArrayList<Sub> it is one Sub). So is a value stored for a property whose type only contains such a class or
                // a typed container (5 for a List<LongList>, an Optional<LongList> or a LongList[] left an Integer in the
                // LongList). An ordinary property (List<String>, List<Long>, String[], ...) is not among these: its single
                // value is wrapped by Beans.mapToBean as ever.
                converted = !isValueWrapper(propType) ? toDeclaredElement(value, propType, declaredType)
                        : propInfo.clazz.isInstance(value) ? value : toDeclaredType(value, propType, declaredType);
            } else if ((value instanceof Date || value instanceof Number || value instanceof String) && (nestedProperty ? wrapsDateTimeValue(propType)
                    : !readMeta.dateTimeWrapProps().isEmpty() && readMeta.dateTimeWrapProps().contains(propInfo.name))) {
                // WHY: Beans.mapToBean wraps a single BSON date stored for a List<LocalDate>, Calendar[], ... property by parsing
                // its text as JSON (a ParsingException), and a single number by reading it in the JVM's default time zone, where
                // the same value as an element of that list is read in UTC. Wrap it and convert it as such an element (see
                // wrapsDateTimeValue). Single text too: Beans.mapToBean read it as JSON only (ISO date-time text failed), where a
                // record component, an Optional or a type argument read it as one element; it is read by the one rule of
                // dateTimeCollectionOfText wherever it is.
                converted = !isValueWrapper(propType) ? toDeclaredElement(value, propType, declaredType) : toDeclaredType(value, propType, declaredType);
            } else if (!propInfo.clazz.isInstance(value) && isUnreadableTimeZoneClass(propInfo.clazz)) {
                // a SimpleTimeZone property: any value is rejected as convertBsonValue rejects it (a boolean, a date, an
                // ObjectId or a list failed with the bean mapping's ParsingException or UnsupportedOperationException)
                converted = convertBsonValue(value, propInfo.clazz);
            } else if (!(value instanceof Map || value instanceof Collection || value instanceof Object[] || value instanceof Date
                    || value instanceof BsonRegularExpression || value instanceof BsonTimestamp)) {
                if (propType == propInfo.jsonXmlType) {
                    continue;
                }

                // (an Iterable<T> property: converted below as the bean mapping converts it for a List<T> property)
                converted = value;
            } else if (value instanceof Map && holdsBeanElements(propType)) {
                // WHY: a single embedded document stored for a List<Inner>, Set<Inner> or Inner[] property was wrapped and mapped
                // onto the bean by Beans.mapToBean, which skips the rules every other read of a document as a bean applies
                // (toEntity): a LocalDate inside came back in the JVM's default time zone, where the same document stored as a
                // one-element array, or read as an Inner property, gives the UTC day. It is the one element of that container,
                // read as such an element is.
                final List<Object> single = new ArrayList<>(1);
                single.add(value);

                converted = toDeclaredType(single, propType, declaredType);
            } else if (value instanceof Map && propType.isBean()) {
                // Beans.mapToBean alone does not apply MongoDB's _id mapping to an embedded document. Checking jsonXmlType.isBean()
                // rather than Beans.isBeanClass keeps an @Entity-annotated Map subclass from being normalized as a bean: it reaches
                // toDeclaredType below, whose Map branch converts its values only to the value type it binds (LongMap extends
                // LinkedHashMap<String, Long>, see boundTypeArguments); one binding Object keeps its values as decoded.
                converted = toDeclaredElement(value, propType);
            } else {
                converted = toDeclaredType(value, propType, declaredType);
            }

            if (propType != propInfo.jsonXmlType && converted != null && !propType.javaType().isInstance(converted)) {
                // A property whose type names an Iterable<T> (Iterable<T>, List<Iterable<T>>, Optional<Iterable<T>>, ...): a value
                // that is not yet of the type's class is converted as the bean mapping converts the value of the property with
                // List<T> in its place (the bean mapping would convert it to the declared type, and it cannot create an Iterable
                // from a single value or an array: "Conversion returned java.lang.String for java.lang.Iterable").
                converted = N.convert(converted, propType);
            }

            if (converted != value) {
                if (owned) {
                    entry.setValue(converted);
                } else {
                    if (result == properties) {
                        result = new LinkedHashMap<>(properties);
                    }

                    result.put(key, converted);
                }
            }
        }

        return result;
    }

    /**
     * Tells whether {@code type} is {@link Decimal128}, or an {@code Optional<T>}, {@code Nullable<T>} or {@code u.Optional<T>}
     * whose {@code T} needs a conversion Beans.mapToBean does not apply: a property whose values
     * {@link #normalizeDecodedProperties} converts itself. {@code T} is {@link Decimal128} (a value that is no number is rejected
     * with an {@link IllegalArgumentException} rather than Beans.mapToBean's bare {@link NumberFormatException}; empty text reads
     * as {@code null}: an empty {@code Optional}, a {@code Nullable} of {@code null}), a BSON value
     * class ({@link BsonValue}, {@code BsonInt64}, {@link Binary}, {@link Code}, {@link Symbol}, ...; not a BSON document or
     * array), {@link Number} itself, a {@code String[]}-like array, {@code byte[]}, {@link ByteBuffer}, or a class whose written
     * text {@code N.convert} cannot read ({@link #isWrittenTextClass(Class)}). WHY: Beans.mapToBean converted such a value
     * through the raw {@code Optional} type, so an {@code Optional<BsonValue>} of an int32 held the String {@code "5"} (heap
     * pollution), an {@code Optional<BsonInt64>} failed with a ParsingException, an {@code Optional<Number>} of the text of a
     * BigInteger with an UnsupportedOperationException, and an {@code Optional<byte[]>} of BSON binary with a
     * NumberFormatException. A {@link Holder}{@code <T>} is such a wrapper too (see {@link #isValueWrapper(Type)}): a
     * {@code Holder<OffsetTime>} held the String of its text.
     */
    private static boolean isConvertedOptionalType(final Type<?> type) {
        if (type.javaType() == Decimal128.class) {
            return true;
        } else if (!isValueWrapper(type) || type.parameterTypes().size() != 1) {
            return false;
        }

        final Class<?> valueClass = type.parameterTypes().get(0).javaType();

        return valueClass == Decimal128.class || isBsonValueClass(valueClass) || valueClass == Number.class || isStringElementArrayType(valueClass)
                || valueClass == byte[].class || valueClass == ByteBuffer.class || isWrittenTextClass(valueClass);
    }

    /**
     * Converts the elements of a decoded container (also of an {@code Iterable<T>}), or a decoded {@link Date},
     * {@link BsonRegularExpression} or {@link BsonTimestamp}, to the declared {@code type}, a decoded number declared as a
     * date-time class a number is read into in UTC ({@link Calendar}, {@link LocalDate}, {@link ZonedDateTime}, ...: the instant
     * of its epoch milliseconds in UTC, see {@link #readsNumberInUtc(Type)}), and any decoded value of an {@code Optional<T>},
     * {@code Nullable<T>}, {@code u.Optional<T>} or {@link Holder}{@code <T>} type to {@code T} (as an element of that type)
     * wrapped into it. Beans.mapToBean assigns a decoded List/Map to a typed collection or map property as-is (its container class
     * already matches), which left Documents, Integers or Strings in a {@code List<Bean>}, {@code List<Long>} or
     * {@code List<Enum>} property, so reading an element failed later with a ClassCastException.
     *
     * @return {@code value} itself when nothing needs converting
     */
    private static Object toDeclaredType(final Object value, final Type<?> type) throws IllegalArgumentException, RuntimeException {
        return toDeclaredType(value, type, null);
    }

    /**
     * As {@link #toDeclaredType(Object, Type)}, for a type whose reflection form is known and states more than {@code type}.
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
     *        see {@link #containerReflectArguments(Type, java.lang.reflect.Type)}
     */
    private static Object toDeclaredType(final Object value, final Type<?> type, final java.lang.reflect.Type reflectType)
            throws IllegalArgumentException, RuntimeException {
        if (isIterableType(type)) {
            // read exactly as a List<T> in the same position (see iterableAsList)
            return toDeclaredType(value, iterableAsList(type), iterableAsList(reflectType));
        }

        final Class<?> cls = type.javaType();

        if (isValueWrapper(type) && type.parameterTypes().size() == 1 && type.parameterTypes().get(0).javaType() != Object.class && !cls.isInstance(value)) {
            // An Optional<T>, Nullable<T> or u.Optional<T> (as a property, element or the type argument of a generic bean):
            // convert the value to T by the rules here (a Date in UTC, a Document into a bean, ...) and wrap it. The fallback of
            // toDeclaredElement converted through the raw class alone, which loses T: a Box<Optional<Long>>'s int32 became an
            // Optional of the text "5", and a Date in an Optional<LocalDate> failed to parse its default-zone text. (A raw or
            // Optional<Object> type names no T to convert to and keeps the regular conversion.)
            // WHY a Holder<T> too: the regular conversion read a date or a number of a Holder<Calendar>/Holder<LocalDate>
            // property in the JVM's default time zone (a plain property of T reads it in UTC), and as an element or record
            // component it was wrapped by the raw class: a Holder of the Date, Long or String itself.
            final java.lang.reflect.Type argumentType = reflectType instanceof final ParameterizedType parameterized
                    && parameterized.getActualTypeArguments().length == 1 ? substituteTypeVariables(parameterized.getActualTypeArguments()[0], Map.of(), true)
                            : null;

            return wrapOptional(toDeclaredElement(value, type.parameterTypes().get(0), argumentType), type);
        } else if (value instanceof Date) {
            return isUtcDateTimeClass(cls) ? convertBsonValue(value, cls) : value;
        } else if (value instanceof Number) {
            // a number stored for a Calendar, LocalDate, ZonedDateTime, ...: that instant in UTC, as a BSON date is read
            return readsNumberInUtc(type) && !isValueWrapper(type) ? convertBsonValue(value, cls) : value;
        } else if (value instanceof BsonRegularExpression) {
            return cls == Pattern.class ? convertBsonValue(value, cls) : value;
        } else if (value instanceof BsonTimestamp) {
            // The driver's BSONTimestampCodec writes a BSONTimestamp as the BSON timestamp a Document holds as a BsonTimestamp,
            // which Beans.mapToBean cannot convert ("Conversion returned java.lang.String").
            return cls == BSONTimestamp.class ? convertBsonValue(value, cls) : value;
        } else if ((value instanceof Collection || value instanceof Object[]) && (type.isCollection() || type.isObjectArray())) {
            // The array type's own element type keeps generic arguments (Box<Long> of a Box<Long>[]); the component class does not.
            // A collection's element type is the one its class gives Collection (the type argument of a List<Long>, the bound
            // Long of a LongList extends ArrayList<Long>, the List<Long> of a Nested<Long>), see containerTypeArguments.
            // An element type naming an inner class of a parameterized enclosing type (Outer<Long>.Rows) is also kept in its
            // reflection form, which alone carries the enclosing type's arguments, see containerReflectArguments.
            final java.lang.reflect.Type[] reflectArguments = type.isObjectArray() ? null : containerReflectArguments(type, reflectType);
            final List<Type<?>> elementTypes = type.isObjectArray() ? List.of()
                    : reflectArguments != null ? toContainerTypes(reflectArguments, Map.of()) : containerTypeArguments(type);
            final Type<?> elementType = type.isObjectArray() ? type.elementType() : elementTypes.size() == 1 ? elementTypes.get(0) : null;
            final java.lang.reflect.Type elementReflectType = type.isObjectArray()
                    ? reflectType instanceof final GenericArrayType arrayType ? arrayType.getGenericComponentType() : null
                    : reflectArguments != null && reflectArguments.length == 1 ? reflectArguments[0] : null;

            final Collection<?> values = value instanceof Collection ? (Collection<?>) value : Arrays.asList((Object[]) value);
            // WHY: the regular conversion (Beans.mapToBean, N.convert) takes the type argument of a Nested<Long>, whose class
            // extends ArrayList<List<T>>, for its element type and fails on the inner lists ("[1, 2] is not a valid Long"), so a
            // container of such a type is always created here, from its class alone.
            final boolean createdHere = !type.isObjectArray() && !readsOwnTypeArguments(cls) && !cls.isInstance(value);

            if (elementType == null || elementType.javaType() == Object.class) {
                return createdHere ? N.convert(values, cls) : value;
            }

            // Allocated only once an element actually changes: this runs for every container property of every row read,
            // and most containers already hold their declared element type.
            final Class<?> elementClass = elementType.javaType();
            List<Object> elements = null;
            int index = 0;

            for (final Object element : values) {
                // The common case inline (this loop runs for every element of every container read): an instance of the declared
                // class that holds no nested values needs nothing.
                final Object converted = element == null
                        || elementClass.isInstance(element) && !(element instanceof Collection || element instanceof Map || element instanceof Object[])
                                ? element
                                : toDeclaredElement(element, elementType, elementReflectType);

                if (elements == null && converted != element) {
                    elements = new ArrayList<>(values.size());
                    final Iterator<?> unchanged = values.iterator();

                    for (int i = 0; i < index; i++) {
                        elements.add(unchanged.next());
                    }
                }

                if (elements != null) {
                    elements.add(converted);
                }

                index++;
            }

            if (elements == null) {
                // Beans.mapToBean still converts the container itself when its class differs (e.g. a List into a Set).
                return createdHere ? N.convert(values, cls) : value;
            } else if (type.isObjectArray()) {
                final Object[] array = N.newArray(cls.getComponentType(), elements.size());

                return elements.toArray(array);
            } else if (cls.isAssignableFrom(ArrayList.class)) {
                return elements;
            } else if (cls.isAssignableFrom(LinkedHashSet.class)) {
                return N.newLinkedHashSet(elements);
            }

            // Other declared containers (EnumSet, SortedSet, Queue, ...) are created by the regular conversion.
            return readsOwnTypeArguments(cls) ? N.convert(elements, type) : N.convert(elements, cls);
        } else if (value instanceof final Map<?, ?> values && type.isMap()) {
            // The key and value types the map's class gives Map: the type arguments of a Map<String, Long>, the bound ones of a
            // LongMap extends LinkedHashMap<String, Long> (an @Entity Map subclass too) or of a Swapped<Long, String> whose class
            // extends HashMap<K, V> with its parameters swapped, see containerTypeArguments.
            final java.lang.reflect.Type[] reflectArguments = containerReflectArguments(type, reflectType);
            final List<Type<?>> mapTypes = reflectArguments != null ? toContainerTypes(reflectArguments, Map.of()) : containerTypeArguments(type);
            // WHY: as for collections above (the regular conversion reads the Long and String of a Rev<Long, String>, whose class
            // extends HashMap<K, V> with its parameters swapped, as its key and value types: "k is not a valid Long").
            final boolean createdHere = !readsOwnTypeArguments(cls) && !cls.isInstance(value);

            if (mapTypes.size() != 2) {
                return createdHere ? N.convert(value, cls) : value;
            }

            final Type<?> keyType = mapTypes.get(0);
            final Type<?> valueType = mapTypes.get(1);

            if (valueType.javaType() == Object.class && (keyType.javaType() == Object.class || keyType.javaType() == String.class)) {
                return createdHere ? N.convert(value, cls) : value;
            }

            final java.lang.reflect.Type keyReflectType = reflectArguments == null ? null : reflectArguments[0];
            final java.lang.reflect.Type valueReflectType = reflectArguments == null ? null : reflectArguments[1];
            final Class<?> keyClass = keyType.javaType();
            final Class<?> valueClass = valueType.javaType();
            // Allocated only once a key or value actually changes, as for collections above.
            Map<Object, Object> entries = null;
            // The stored key of each key that differs from it, allocated with the first one (for the message of a collision).
            Map<Object, Object> storedKeys = null;
            int index = 0;

            for (final Map.Entry<?, ?> item : values.entrySet()) {
                // (the common case inline, as for collections above)
                final Object rawKey = item.getKey();
                final Object rawValue = item.getValue();
                final Object key = rawKey == null
                        || keyClass.isInstance(rawKey) && !(rawKey instanceof Collection || rawKey instanceof Map || rawKey instanceof Object[]) ? rawKey
                                : toDeclaredElement(rawKey, keyType, keyReflectType);
                final Object element = rawValue == null
                        || valueClass.isInstance(rawValue) && !(rawValue instanceof Collection || rawValue instanceof Map || rawValue instanceof Object[])
                                ? rawValue
                                : toDeclaredElement(rawValue, valueType, valueReflectType);

                if (entries == null && (key != item.getKey() || element != item.getValue())) {
                    entries = N.newLinkedHashMap(values.size());
                    final Iterator<? extends Map.Entry<?, ?>> unchanged = values.entrySet().iterator();

                    for (int i = 0; i < index; i++) {
                        final Map.Entry<?, ?> prior = unchanged.next();
                        entries.put(prior.getKey(), prior.getValue());
                    }
                }

                if (entries != null) {
                    // WHY: two stored keys read as the same key ("1" and "01" as the Integer 1) kept only the later entry, silently;
                    // a stored map cannot be read into such a map without losing one.
                    if (entries.containsKey(key)) {
                        final Object earlier = storedKeys == null ? key : storedKeys.getOrDefault(key, key);

                        throw new IllegalArgumentException("Cannot read the map keys " + describeStoredKey(earlier) + " and " + describeStoredKey(rawKey)
                                + " as keys of " + type.name() + ": both are read as the key " + describeStoredKey(key) + ", so an entry would be lost");
                    } else if (key != rawKey) {
                        (storedKeys == null ? storedKeys = new HashMap<>() : storedKeys).put(key, rawKey);
                    }

                    entries.put(key, element);
                }

                index++;
            }

            if (entries == null) {
                return createdHere ? N.convert(value, cls) : value;
            }

            return cls.isAssignableFrom(LinkedHashMap.class) ? entries : readsOwnTypeArguments(cls) ? N.convert(entries, type) : N.convert(entries, cls);
        }

        return value;
    }

    /** {@code key} as a collision message names it: text in double quotes, any other value as its text. */
    private static String describeStoredKey(final Object key) {
        return key instanceof String ? "\"" + key + "\"" : String.valueOf(key);
    }

    /**
     * Returns the element type ({@link Collection}) or the key and value types ({@link Map}) that the container class {@code cls}
     * binds itself through its generic superclass or interfaces ({@code Long} for {@code LongList extends ArrayList<Long>},
     * {@code String} and {@code Long} for {@code LongMap extends LinkedHashMap<String, Long>}, {@code List<Long>} for
     * {@code LongLists extends Nested<Long>} with {@code Nested<T> extends ArrayList<List<T>>}), or an empty list when it binds
     * none (a container class handing its own type parameters on when none of them has a bound, one with a raw supertype, or
     * one whose arguments are all {@code Object}). A generic class binds its template with each of its own type parameters
     * taken as its bound, {@code Object} without one ({@code Long} for {@code Fixed<T> extends ArrayList<Long>}, {@code Long}
     * keys and {@code List<Object>} values for {@code Half<T> extends HashMap<Long, List<T>>}, {@code List<Object>} for
     * {@code Nested<T> extends ArrayList<List<T>>}, {@code List<Number>} for
     * {@code GNum<T extends Number> extends ArrayList<List<T>>}, {@code Number} for
     * {@code NumList<T extends Number> extends ArrayList<T>}): the types of its raw type, those of the class bound to its
     * bounds. WHY: the Type
     * of such a class reports {@code Object} type arguments, so the int32 {@code Integer} values of a {@code LongMap} or
     * {@code LongList} property stayed Integers (heap pollution, a ClassCastException where a value was read as a Long). A
     * {@link BsonValue} class binds none either: {@code BsonDocument} (a {@code Map<String, BsonValue>}), {@code BsonArray} (a
     * {@code List<BsonValue>}) and their raw forms are built from a decoded document or list by
     * {@link #convertBsonValue(Object, Class)}, which encodes it.
     */
    private static List<Type<?>> boundTypeArguments(final Class<?> cls) {
        return containerArgumentsPool.get(cls).bound();
    }

    /**
     * How a class gives {@link Collection} its element type or {@link Map} its key and value types.
     *
     * @param template the type arguments the class gives {@code Collection} or {@code Map} through its superclass and
     *        interface chain, expressed in the class's own type parameters ({@code [List<T>]} for
     *        {@code Nested<T> extends ArrayList<List<T>>}, {@code [E]} for {@code ArrayList<E>}, {@code [String, Long]} for a
     *        {@code LongMap}); {@code null} when it gives none: no container class, a raw supertype on the way, or a
     *        {@link BsonValue} class
     * @param ownParameters whether the type arguments of a parameterized type of the class are themselves the element or the
     *        key and value types: the class hands its own type parameters on in order ({@code ArrayList<E>}, {@code Map<K, V>},
     *        {@code GenericList<T> extends ArrayList<T>}), or it has no template
     * @param bound the template as Types with each of the class's own type parameters (and any other unbound type variable)
     *        taken as its bound, {@code Object} without one ({@code [Long]} for a {@code LongList} and for
     *        {@code Fixed<T> extends ArrayList<Long>}, {@code [Long, List<Object>]} for
     *        {@code Half<T> extends HashMap<Long, List<T>>}, {@code [List<Object>]} for
     *        {@code Nested<T> extends ArrayList<List<T>>}, {@code [List<Number>]} for
     *        {@code GNum<T extends Number> extends ArrayList<List<T>>}, {@code [Number]} for
     *        {@code NumList<T extends Number> extends ArrayList<T>}, which hands its parameter on): the types of a class
     *        without type parameters and of the raw type of a generic one, which is read exactly as the class bound to its
     *        bounds is; an empty list when all of them are {@code Object} (so for a class handing on type parameters
     *        without bounds, {@code ArrayList<E>}), or without a template
     * @param bindsOwner whether the template names an inner class of a parameterized enclosing type at any depth
     *        ({@code [Outer<T>.Rows]} for {@code Table extends ArrayList<Rows>} in {@code Outer<T>}), whose enclosing type
     *        arguments a Type does not carry, see {@link #containerReflectArguments(Type, java.lang.reflect.Type)}
     * @param erased the reflection types {@code bound} was made from (not emptied), or {@code null} without a template
     */
    private record ContainerArguments(java.lang.reflect.Type[] template, boolean ownParameters, List<Type<?>> bound, boolean bindsOwner,
            java.lang.reflect.Type[] erased) {
    }

    /** Computes the {@link ContainerArguments} of {@code cls}. */
    private static ContainerArguments resolveContainerArguments(final Class<?> cls) {
        final Class<?> target = Map.class.isAssignableFrom(cls) ? Map.class : Collection.class.isAssignableFrom(cls) ? Collection.class : null;

        // WHY BsonValue: converting the values of a decoded document or list to the BsonValue its BsonDocument/BsonArray class
        // binds, then copying them into that class, rejected a null field ("The value for key a can not be null"), put a Java
        // null into a BsonArray, and could not create the immutable RawBsonDocument/RawBsonArray ("Not able to create instance").
        if (target == null || BsonValue.class.isAssignableFrom(cls)) {
            return new ContainerArguments(null, true, List.of(), false, null);
        }

        final TypeVariable<?>[] variables = cls.getTypeParameters();
        // a generic class is resolved as the type of its own parameters (Nested<T>), which the template is expressed in
        final java.lang.reflect.Type[] template = resolveTypeArguments(variables.length == 0 ? cls : new ResolvedParameterizedType(cls, List.of(variables)),
                target, Map.of());

        if (template == null) {
            return new ContainerArguments(null, true, List.of(), false, null);
        }

        boolean bindsOwner = false;
        final java.lang.reflect.Type[] erased = new java.lang.reflect.Type[template.length];

        for (int i = 0; i < template.length; i++) {
            bindsOwner |= bindsOwnerArguments(template[i]);
            erased[i] = substituteTypeVariables(template[i], Map.of(), true);
        }

        if (variables.length > 0 && Arrays.equals(template, variables)) {
            // WHY the bounds of a class that hands its type parameters on: a raw or wildcard use of
            // NumList<T extends Number> extends ArrayList<T> states no element type, so its elements were kept as decoded
            // (the text "x" in a container whose every element is a Number, a ClassCastException where one was read
            // through the class), where the class bound to its bound (NumNumList extends NumList<Number>) converts or
            // rejects them. Empty without a bound (ArrayList<E>, Map<K, V>): the type arguments alone are read.
            return new ContainerArguments(template, true, toContainerTypes(erased, Map.of()), false, erased);
        }

        // WHY for a generic class too: the raw type, a wildcard type and one whose arguments are all Object (Fixed, Fixed<?>,
        // Fixed<Object> of a Fixed<T> extends ArrayList<Long>) were taken to state no type at all, which dropped what the class
        // fixes without its parameters: the decoded Integers stayed in a container whose every element is a Long. Such a type
        // is read exactly as the class with each of its parameters bound to its bound, Object without one (raw
        // Nested<T> extends ArrayList<List<T>> as an ObjNested extends Nested<Object>): that its elements are lists is fixed
        // by the class whatever T is.
        // (The unbound type variables of enclosing classes are their bounds as well: an Outer.Rows requested by its class.)
        return new ContainerArguments(template, false, toContainerTypes(erased, Map.of()), bindsOwner, erased);
    }

    /**
     * Tells whether a single value (a document too) stored for the collection, object array or Optional-like type {@code type}
     * must be wrapped and converted by the type, because the regular conversion (Beans.mapToBean, N.convert) wraps it by the
     * class alone and would leave a value of the wrong class inside: the type is, or holds at any depth, a container class
     * that binds its types itself or does not hand its type parameters on ({@code LongList}, raw {@code Fixed},
     * {@code Nested<Long>}, {@code List<LongList>}, {@code LongList[]}, {@code LongMap[]}, {@code Optional<LongList>}),
     * see {@link #involvesBoundContainer(Type)}. It is not for any other type ({@code List<String>}, {@code List<Long>},
     * {@code Set<Enum>}, {@code List<Object>}, a raw {@code List}, {@code List<List<Long>>}, {@code String[]},
     * {@code Long[]}, {@code Object[]}), whose type arguments the regular conversion reads: a field that is sometimes a single
     * value and sometimes an array is common, and reads as it always did. (A BSON date or a number stored for a collection or
     * array of a date-time class is wrapped by its own rule, see {@link #wrapsDateTimeValue(Type)}.)
     */
    private static boolean needsTypedWrap(final Type<?> type) {
        if (isValueWrapper(type)) {
            final List<Type<?>> arguments = type.parameterTypes();

            return arguments.size() == 1 && (arguments.get(0).isCollection() || arguments.get(0).isObjectArray()) && involvesBoundContainer(arguments.get(0));
        }

        return (type.isCollection() || type.isObjectArray()) && involvesBoundContainer(type);
    }

    /**
     * Tells whether a single BSON date or number stored for {@code type} is wrapped and converted as an element of it: the
     * type is a collection or object-array type whose elements are of a {@link #isDateTimeClass(Class) date-time class},
     * also through further collection, array, {@code Optional}-like and {@code Holder} levels ({@code List<LocalDate>},
     * {@code Calendar[]}, {@code Set<Date>}, {@code List<List<ZonedDateTime>>}, {@code List<Optional<Instant>>},
     * {@code List<Holder<LocalDate>>}), or an {@code Optional}-like or {@code Holder} of such a type
     * ({@code Optional<List<LocalDate>>}, {@code Holder<Calendar[]>}), see {@link #isValueWrapper(Type)}.
     * <p><b>WHY:</b> the regular conversion wraps such a value by its own rules: a BSON date failed with a ParsingException
     * (its text was parsed as JSON), and a number was read in the JVM's default time zone, where the same value as an element
     * of that list is read in UTC (see the class description, "Date-Time Conversion"). Single text stored for such a type is
     * read by {@link #dateTimeCollectionOfText(String, Type, java.lang.reflect.Type)}, as in every other position.</p>
     */
    private static boolean wrapsDateTimeValue(final Type<?> type) {
        if (isValueWrapper(type)) {
            return type.parameterTypes().size() == 1 && (type.parameterTypes().get(0).isCollection() || type.parameterTypes().get(0).isObjectArray())
                    && holdsDateTimeElements(type.parameterTypes().get(0));
        }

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
            // WHY not N.convert for a collection class binding its element type (LocalDates extends ArrayList<LocalDate>): it
            // wraps the blank text as the one element ("" became [null], " " failed to parse); for every other type it is null
            return bindsDateTimeElements(type) ? null : N.convert(text, type);
        }

        if (text.strip().startsWith("[")) {
            Object parsed = null;
            boolean array = false;

            // WHY not N.convert for elements read from a number in UTC (List<LocalDate>, Calendar[]): it reads a number in the
            // JVM's default time zone ("[0]" was 1969-12-31 in Los Angeles), where the same text for a LocalDates extends
            // ArrayList<LocalDate>, and a number stored as the element itself, are read in UTC like a BSON date.
            if (!bindsDateTimeElements(type) && !hasUtcNumberElements(type)) {
                try {
                    // N.convert, as the bean mapping converts it (Type.valueOf creates a HashSet for a Set); its elements are
                    // then converted by the declared type, so none of another class can stay (elements it created of their class
                    // are kept as they are)
                    parsed = N.convert(text, type);
                    array = true;
                } catch (final ParsingException | IllegalArgumentException e) {
                    // see below
                }
            }

            if (!array) {
                // WHY: N.convert rejects the JSON array text of an element class it has no text conversion for ("Conversion
                // returned java.lang.String for java.time.OffsetTime" for a List<OffsetTime>, also as a ParsingException for an
                // OffsetTime[]), and reads a collection class binding its element type itself (LocalDates) by its Object type
                // arguments. Parsed as a JSON array of any elements, the elements are converted by the declared type below;
                // text that is no JSON array is the one element, as any other text.
                try {
                    // (N.valueOf parses the JSON text; N.convert would wrap the String as the one element of a raw List)
                    parsed = N.valueOf(text, type.isObjectArray() ? Object[].class : List.class);
                    array = true;
                } catch (final ParsingException e) {
                    // not the JSON text of an array
                }
            }

            if (array) {
                final Object typed = parsed == null ? null : toDeclaredType(parsed, type, reflectType);

                // an array or collection none of whose elements needed converting is still of the parsed class (Object[], List)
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
     * Tells whether {@code type} is a collection or object-array type, or an {@code Optional}-like or {@code Holder} of one
     * (see {@link #isValueWrapper(Type)}): a type a single stored value is wrapped into.
     */
    private static boolean wrapsSingleValue(final Type<?> type) {
        final Type<?> container = isValueWrapper(type) && type.parameterTypes().size() == 1 ? type.parameterTypes().get(0) : type;

        return container.isCollection() || container.isObjectArray();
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

        final List<Type<?>> bound = boundTypeArgumentsPool.get(type.javaType());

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
        @SuppressWarnings({ "rawtypes", "unchecked" })
        final Collection<Object> c = N.newCollection((Class<Collection>) type.javaType());

        for (final Object buffer : buffers) {
            c.add(wrappedElement(buffer, elementType));
        }

        return c;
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
        // WHY at any depth: unwrapped one level, an Optional<Optional<Instant>> or Holder<Optional<Instant>> property read NaN as the
        // epoch and 1e300 as Long.MAX_VALUE milliseconds, which a property of one wrapper rejects.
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
            // WHY not doubleValue() for these: a MutableLong of Long.MAX_VALUE is 2^63 as a double, which no long holds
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

        // 2^63 is the first double above Long.MAX_VALUE. WHY a class this method does not know is checked too, not taken for an
        // integral one (a floating Number of another library holding 1e300 or NaN was read as the epoch or saturated to the
        // millisecond Long.MAX_VALUE): its value of 2^63 itself is kept, as an integral one of Long.MAX_VALUE is that double.
        final boolean knownFloating = number instanceof Double || number instanceof Float || number instanceof java.util.concurrent.atomic.DoubleAdder
                || number instanceof java.util.concurrent.atomic.DoubleAccumulator || number instanceof com.landawn.abacus.util.MutableDouble
                || number instanceof com.landawn.abacus.util.MutableFloat;

        return !Double.isNaN(value) && value >= Long.MIN_VALUE && (value < 9.223372036854775807E18 || !knownFloating && value == 9.223372036854775807E18);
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

            final List<Type<?>> bound = boundTypeArgumentsPool.get(cls);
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
     * Returns the element type ({@link Collection}) or the key and value types ({@link Map}) of the container type {@code type}
     * as reflection types, when they are to be resolved that way, otherwise {@code null} (the regular case: see
     * {@link #containerTypeArguments(Type)}):
     * <ul>
     * <li>those {@code reflectType}, the reflection type {@code type} was made from, gives {@code Collection} or {@code Map},
     * when it names an inner class of a parameterized enclosing type at any depth ({@code List<Long>} for
     * {@code Outer<Long>.Rows} of {@code class Outer<T> { class Rows extends ArrayList<List<T>> }}, {@code Outer<Long>.Rows}
     * for a {@code List<Outer<Long>.Rows>});</li>
     * <li>the class's template, with the type arguments of {@code type} substituted, when the template names such an inner
     * class ({@code Outer<Long>.Rows} for {@code LongTable extends Outer<Long>.Table}, {@code Table extends ArrayList<Rows>}).</li>
     * </ul>
     * An unbound type variable is its bound ({@code Object} without one), as for {@link #toContainerTypes}.
     *
     * <p><b>WHY:</b> a Type made from {@code Outer<Long>.Rows} keeps the class {@code Outer.Rows} alone: the arguments of the
     * enclosing type, which bind the {@code T} its elements are declared with, exist only in the reflection type, so the inner
     * lists of such a property or element kept their decoded Integers (heap pollution).</p>
     */
    private static java.lang.reflect.Type[] containerReflectArguments(final Type<?> type, final java.lang.reflect.Type reflectType) {
        final Class<?> cls = type.javaType();
        final ContainerArguments arguments = containerArgumentsPool.get(cls);

        // the regular case: this runs for every container value read
        if (arguments.template() == null || reflectType == null && !arguments.bindsOwner()) {
            return null;
        }

        java.lang.reflect.Type[] result = null;

        if (reflectType instanceof final ParameterizedType parameterized && parameterized.getRawType() == cls && bindsOwnerArguments(parameterized)) {
            result = resolveTypeArguments(reflectType, Map.class.isAssignableFrom(cls) ? Map.class : Collection.class, Map.of());
        }

        if (result == null) {
            if (!arguments.bindsOwner()) {
                return null;
            }

            final Map<TypeVariable<?>, java.lang.reflect.Type> bindings = new HashMap<>();
            final TypeVariable<?>[] variables = cls.getTypeParameters();
            final List<Type<?>> actual = type.parameterTypes();

            if (variables.length == 0 || actual.size() != variables.length) {
                // a class without type parameters, or a type without arguments for them: the class bound to its bounds
                return arguments.erased();
            }

            for (int i = 0; i < variables.length; i++) {
                // an open position (a wildcard, reported as Object) stays unbound: erased to its bound below, see containerTypeArguments
                if (actual.get(i).javaType() != Object.class) {
                    bindings.put(variables[i], toReflectType(actual.get(i)));
                }
            }

            result = arguments.template().clone();

            for (int i = 0; i < result.length; i++) {
                result[i] = substituteTypeVariables(result[i], bindings, false);
            }
        }

        for (int i = 0; i < result.length; i++) {
            result[i] = substituteTypeVariables(result[i], Map.of(), true);
        }

        return result;
    }

    /**
     * Tells whether {@code type} names, at any depth (as a type argument, an array component or a wildcard's upper bound), an
     * inner class of a parameterized enclosing type ({@code Outer<Long>.Rows}): a parameterized type whose owner type is
     * parameterized.
     */
    private static boolean bindsOwnerArguments(final java.lang.reflect.Type type) {
        if (type instanceof final ParameterizedType parameterized) {
            if (parameterized.getOwnerType() instanceof ParameterizedType) {
                return true;
            }

            for (final java.lang.reflect.Type argument : parameterized.getActualTypeArguments()) {
                if (bindsOwnerArguments(argument)) {
                    return true;
                }
            }
        } else if (type instanceof final GenericArrayType array) {
            return bindsOwnerArguments(array.getGenericComponentType());
        } else if (type instanceof final WildcardType wildcard) {
            for (final java.lang.reflect.Type bound : wildcard.getUpperBounds()) {
                if (bindsOwnerArguments(bound)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * Tells whether {@code type} names, at any depth (as a type argument, an array component or a wildcard's upper bound), an
     * inner class of a parameterized enclosing type that is itself a {@link Collection} or {@link Map}
     * ({@code Outer<Long>.Rows} with {@code class Rows extends ArrayList<T>}): one whose elements, keys or values only the
     * enclosing type's arguments tell, unlike an inner bean class ({@code Outer<Long>.Cell}), which is an element like any
     * other bean.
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
        } else if (type instanceof final WildcardType wildcard) {
            for (final java.lang.reflect.Type bound : wildcard.getUpperBounds()) {
                if (bindsOwnerContainer(bound)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * Returns the declared reflection type of the property, with its type variables taken as their bounds ({@code Object}
     * without one), when it names an
     * inner class of a parameterized enclosing type at any depth (see {@link #bindsOwnerArguments}) and is a type of the
     * property's class, otherwise {@code null}. It is the type of the field, or of the getter's result for a property without
     * a field.
     */
    private static java.lang.reflect.Type ownerBoundDeclaredType(final PropInfo propInfo) {
        final java.lang.reflect.Type declared = propInfo.field != null ? propInfo.field.getGenericType()
                : propInfo.getMethod != null ? propInfo.getMethod.getGenericReturnType() : null;

        if (declared == null || declared instanceof Class || !bindsOwnerArguments(declared)) {
            return null;
        }

        final boolean ofPropertyClass = declared instanceof final ParameterizedType parameterized ? parameterized.getRawType() == propInfo.clazz
                : declared instanceof GenericArrayType && propInfo.clazz.isArray();

        return ofPropertyClass ? substituteTypeVariables(declared, Map.of(), true) : null;
    }

    /**
     * Returns the reflection form of the type {@code index} of {@link #boundTypeArguments(Class)} when the class's template
     * names an inner class of a parameterized enclosing type (see {@link ContainerArguments}), otherwise {@code null}.
     */
    private static java.lang.reflect.Type boundReflectArgument(final Class<?> cls, final int index) {
        final ContainerArguments arguments = containerArgumentsPool.get(cls);

        return arguments.bindsOwner() ? arguments.erased()[index] : null;
    }

    /**
     * Returns the element type ({@link Collection}) or the key and value types ({@link Map}) of the container type {@code type},
     * as its class gives them to {@code Collection} or {@code Map}, or an empty list when it states none:
     * <ul>
     * <li>the type arguments themselves for a class that hands its type parameters on ({@code Long} of a {@code List<Long>} or
     * of a {@code GenericList<Long>} with {@code GenericList<T> extends ArrayList<T>}), except that a position the type
     * leaves open (the raw type, a wildcard) is the type parameter's bound when it has one ({@code Number} of a raw
     * {@code NumList} with {@code NumList<T extends Number> extends ArrayList<T>}, as of a
     * {@code NumNumList extends NumList<Number>});</li>
     * <li>the types a class without type parameters binds ({@code Long} of {@code LongList extends ArrayList<Long>},
     * {@code List<Long>} of {@code LongLists extends Nested<Long>}), see {@link #boundTypeArguments(Class)};</li>
     * <li>for a parameterized type of any other generic class, the class's template with the type arguments substituted
     * ({@code List<Long>} of a {@code Nested<Long>} with {@code Nested<T> extends ArrayList<List<T>>}, {@code String} and
     * {@code Long} of a {@code Swapped<Long, String>} with {@code Swapped<V, K> extends HashMap<K, V>}; a map class with one
     * type parameter cannot be declared so: the Type of a map takes two type arguments or none). A raw type, a wildcard
     * type or one whose arguments are all {@code Object} has the types of the class with each of its own type parameters
     * bound to its bound, {@code Object} without one ({@code Long} of a raw {@code Fixed}, a {@code Fixed<?>} or a
     * {@code Fixed<Object>} with {@code Fixed<T> extends ArrayList<Long>}; {@code List<Object>} of a raw {@code Nested}, as
     * of an {@code ObjNested extends Nested<Object>}; {@code List<Number>} of a raw
     * {@code GNum<T extends Number> extends ArrayList<List<T>>}), see {@link ContainerArguments}; so has each open position
     * (a wildcard) of a type that states its other arguments ({@code List<Number>} values of a {@code Pair<String, ?>} with
     * {@code Pair<A, B extends Number> extends HashMap<String, List<B>>}).</li>
     * </ul>
     *
     * <p><b>WHY:</b> the type argument of such a type was taken for its element type, so the inner lists of a {@code Nested<Long>}
     * property were converted to {@code Long} and the row failed ("[1, 2] is not a valid Long"), and a type variable nested in
     * a parameterized supertype argument was left unresolved, so the inner lists of a {@code LongLists} kept their decoded
     * Integers (heap pollution, a ClassCastException where an element was read as a Long). A raw or all-{@code Object} type of
     * a generic class was taken to state nothing, so a {@code Fixed<Object>} property kept decoded Integers as its {@code Long}
     * elements.</p>
     */
    private static List<Type<?>> containerTypeArguments(final Type<?> type) {
        final Class<?> cls = type.javaType();
        final ContainerArguments arguments = containerArgumentsPool.get(cls);

        if (arguments.ownParameters()) {
            final List<Type<?>> stated = type.parameterTypes();
            final List<Type<?>> bounds = arguments.bound();

            // (the common case first, a List<E> or Map<K, V>: this runs for every container value read)
            if (bounds.isEmpty()) {
                return stated;
            } else if (stated.size() != bounds.size()) {
                return bounds;
            }

            // A class handing its bounded type parameters on (NumList<T extends Number> extends ArrayList<T>): a position
            // the type leaves open (the raw type, a wildcard) is the parameter's bound, as for the class bound to its bounds.
            // A stated argument is within its bound, so only an open position reads Object where the bound is narrower.
            for (int i = 0, size = stated.size(); i < size; i++) {
                if (stated.get(i).javaType() == Object.class && bounds.get(i).javaType() != Object.class) {
                    return containerTypeArgumentsPool.computeIfAbsent(type, k -> {
                        final List<Type<?>> types = new ArrayList<>(k.parameterTypes());

                        for (int j = 0; j < types.size(); j++) {
                            if (types.get(j).javaType() == Object.class) {
                                types.set(j, bounds.get(j));
                            }
                        }

                        return List.copyOf(types);
                    });
                }
            }

            return stated;
        }

        final TypeVariable<?>[] variables = cls.getTypeParameters();

        if (variables.length == 0) {
            return arguments.bound();
        }

        final List<Type<?>> actual = type.parameterTypes();
        boolean stated = false;

        for (final Type<?> argument : actual) {
            stated |= argument.javaType() != Object.class;
        }

        if (actual.size() != variables.length || !stated) {
            // No type argument to substitute (the raw type, a wildcard one, Fixed<Object>): the class with its own parameters
            // bound to their bounds (Object without one), see ContainerArguments.bound.
            return arguments.bound();
        }

        // This runs for every such container value read, so the substituted types are computed once per type.
        return containerTypeArgumentsPool.computeIfAbsent(type, k -> {
            final Map<TypeVariable<?>, java.lang.reflect.Type> bindings = new HashMap<>();

            for (int i = 0; i < variables.length; i++) {
                // WHY not an open position (a wildcard, which the Type reports as Object): bound to Object, it dropped the
                // parameter's bound, so the List<B> values of a Pair<String, ?> with Pair<A, B extends Number> kept text where
                // a Pair<?, ?> reads Numbers. Left unbound, the variable is erased to its bound by toContainerTypes, as for the
                // raw type. (A stated Object argument is the bound itself: an argument is always within its bound.)
                if (k.parameterTypes().get(i).javaType() != Object.class) {
                    bindings.put(variables[i], toReflectType(k.parameterTypes().get(i)));
                }
            }

            return toContainerTypes(arguments.template(), bindings);
        });
    }

    /**
     * Tells whether the regular conversion to a type of the container class {@code cls} reads the type's arguments as what they
     * are: {@code cls} has no type parameters, or hands them on to {@link Collection} or {@link Map} in order (see
     * {@link ContainerArguments}).
     */
    private static boolean readsOwnTypeArguments(final Class<?> cls) {
        // (the common case first, a List or Map: Class.getTypeParameters copies its array at each call, and this runs for
        // every container value read)
        return containerArgumentsPool.get(cls).ownParameters() || cls.getTypeParameters().length == 0;
    }

    /**
     * Returns {@code template} (see {@link ContainerArguments}) as Types, with its type variables replaced by {@code bindings}
     * and any other one by its bound ({@code Object} without one), or an empty list when all of them are {@code Object}. The
     * part of a type that a Type cannot express is {@code Object} (see {@link #toExpressibleType(java.lang.reflect.Type)}):
     * unresolved, its values are kept as decoded, inside the containers declared around it.
     *
     * <p><b>WHY never an exception:</b> this runs once per class for every bean that has a property of the class, whether a
     * document holds the property or not. A map class with one type parameter ({@code Attrs<Long>} of
     * {@code Attrs<V> extends HashMap<String, V>}; a map Type takes two type arguments or none), named as the element type of
     * a container class ({@code AttrRows extends ArrayList<Attrs<Long>>}), made every bean with an {@code AttrRows} property
     * unreadable ("Incorrect type parameters").</p>
     */
    private static List<Type<?>> toContainerTypes(final java.lang.reflect.Type[] template, final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        final List<Type<?>> types = new ArrayList<>(template.length);
        boolean stated = false;

        for (final java.lang.reflect.Type argument : template) {
            final java.lang.reflect.Type substituted = substituteTypeVariables(argument, bindings, true);
            Type<?> type;

            try {
                type = TypeFactory.getType(substituted);
            } catch (final RuntimeException e) {
                // WHY not Object for the whole position: only the part no Type expresses is unresolved. The shape declared
                // around it still holds: the List<Enum> values of a raw Enums<E extends Enum<E>> extends HashMap<String, List<E>>
                // (no Type is made of the class Enum itself) were taken as Object, so a single value stored where the list is
                // declared was kept unwrapped.
                final java.lang.reflect.Type expressible = toExpressibleType(substituted);

                type = expressible == Object.class ? OBJECT_TYPE : TypeFactory.getType(expressible);
            }

            stated |= type.javaType() != Object.class;
            types.add(type);
        }

        return stated ? List.copyOf(types) : List.of();
    }

    /**
     * Returns {@code type} with each innermost part that no Type expresses replaced by {@code Object}, so that the result is
     * a type {@link TypeFactory#getType(java.lang.reflect.Type)} accepts: {@code List<Object>} for {@code List<Enum>} (the
     * class {@code Enum} itself is no enum type) and for {@code List<Attrs<Long>>} with a map class {@code Attrs<V>} of one
     * type parameter, {@code Object} for {@code Attrs<Long>} itself. What a container declares around such a part is kept.
     */
    private static java.lang.reflect.Type toExpressibleType(final java.lang.reflect.Type type) {
        if (isExpressibleType(type)) {
            return type;
        }

        java.lang.reflect.Type candidate = Object.class;

        if (type instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> raw) {
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();
            boolean changed = false;

            for (int i = 0; i < arguments.length; i++) {
                final java.lang.reflect.Type argument = toExpressibleType(arguments[i]);

                changed |= argument != arguments[i];
                arguments[i] = argument;
            }

            if (changed) {
                candidate = new ResolvedParameterizedType(raw, List.of(arguments), parameterized.getOwnerType());
            }
        } else if (type instanceof final GenericArrayType array) {
            final java.lang.reflect.Type component = toExpressibleType(array.getGenericComponentType());

            candidate = component instanceof final Class<?> componentClass ? componentClass.arrayType() : new ResolvedGenericArrayType(component);
        }

        return candidate == Object.class || isExpressibleType(candidate) ? candidate : Object.class;
    }

    /** Tells whether a Type is made of {@code type}, see {@link #toExpressibleType(java.lang.reflect.Type)}. */
    private static boolean isExpressibleType(final java.lang.reflect.Type type) {
        try {
            return TypeFactory.getType(type) != null;
        } catch (final RuntimeException e) {
            return false;
        }
    }

    /**
     * Returns the reflection type of {@code type}, with its type arguments: a Type reports only its class as
     * {@link Type#reflectType()} when it was made from a declaration such as {@code Nested<Long>}.
     */
    private static java.lang.reflect.Type toReflectType(final Type<?> type) {
        final Class<?> cls = type.javaType();

        if (type.isObjectArray() && cls.isArray()) {
            final java.lang.reflect.Type component = toReflectType(type.elementType());

            return component instanceof Class ? cls : new ResolvedGenericArrayType(component);
        }

        final List<Type<?>> actual = type.parameterTypes();

        if (actual.isEmpty() || actual.size() != cls.getTypeParameters().length) {
            return cls;
        }

        final List<java.lang.reflect.Type> arguments = new ArrayList<>(actual.size());
        boolean stated = false;

        for (final Type<?> argument : actual) {
            stated |= argument.javaType() != Object.class;
            arguments.add(toReflectType(argument));
        }

        return stated ? new ResolvedParameterizedType(cls, List.copyOf(arguments)) : cls;
    }

    /**
     * Returns {@code type} with each type variable replaced by its type in {@code bindings}, at any depth: as the argument of a
     * parameterized type ({@code List<T>}, {@code Map<String, List<T>>}) or of its owner type ({@code Outer<T>.Rows}), as the
     * component of a generic array ({@code T[]},
     * {@code List<T>[]}) and as the bound of a wildcard. A wildcard is replaced by its upper bound, the type every value read
     * from the container has ({@code Long} for {@code ? extends T} with {@code T} bound to {@code Long}; {@code Object} for
     * {@code ?} and {@code ? super T}). A type variable without a binding stays as it is, or becomes its (first) bound when
     * {@code eraseUnbound}: {@code Number} for {@code T extends Number}, {@code Object} without one (nothing is converted to
     * it), the raw {@code Comparable} for the self-referential {@code T extends Comparable<T>}. Returns {@code type} itself
     * when nothing was replaced.
     */
    private static java.lang.reflect.Type substituteTypeVariables(final java.lang.reflect.Type type,
            final Map<TypeVariable<?>, java.lang.reflect.Type> bindings, final boolean eraseUnbound) {
        if (type instanceof final TypeVariable<?> variable) {
            final java.lang.reflect.Type bound = bindings.get(variable);

            if (bound != null || !eraseUnbound) {
                return bound != null ? bound : type;
            }

            // WHY its bound, not Object: the List<T> elements of a raw GNum<T extends Number> extends ArrayList<List<T>> kept
            // the text "7" as a String, where the class bound to its bound (NumGNum extends GNum<Number>) reads the number.
            final java.lang.reflect.Type[] bounds = variable.getBounds();
            final java.lang.reflect.Type first = bounds.length == 0 ? Object.class : bounds[0];

            if (first instanceof Class) {
                return first;
            }

            // A bound that mentions the variable itself (T extends Comparable<T>, E extends Enum<E>) is its raw class
            // (Comparable, Enum: no Type expresses an Enum<Object>). Any other one is erased in turn, the variable taken as
            // Object inside it, which ends the recursion: each variable is erased inside a bound at most once.
            if (first instanceof final ParameterizedType parameterizedBound && parameterizedBound.getRawType() instanceof final Class<?> rawBound
                    && mentionsVariable(first, variable)) {
                return rawBound;
            }

            final Map<TypeVariable<?>, java.lang.reflect.Type> inner = new HashMap<>(bindings);
            inner.put(variable, Object.class);

            return substituteTypeVariables(first, inner, true);
        } else if (type instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> raw) {
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();
            boolean changed = false;

            for (int i = 0; i < arguments.length; i++) {
                final java.lang.reflect.Type argument = substituteTypeVariables(arguments[i], bindings, eraseUnbound);

                changed |= argument != arguments[i];
                arguments[i] = argument;
            }

            // WHY the owner type: it binds the type variables an inner class takes from its enclosing classes (Outer<T>.Rows),
            // which were left unresolved there: the Rows elements of a LongTable extends Outer<Long>.Table (Table extends
            // ArrayList<Rows>) stayed Outer<T>.Rows, their inner lists the decoded Integers.
            final java.lang.reflect.Type owner = parameterized.getOwnerType();
            final java.lang.reflect.Type resolvedOwner = owner instanceof ParameterizedType ? substituteTypeVariables(owner, bindings, eraseUnbound) : owner;

            changed |= resolvedOwner != owner;

            return changed ? new ResolvedParameterizedType(raw, List.of(arguments), resolvedOwner) : type;
        } else if (type instanceof final GenericArrayType array) {
            final java.lang.reflect.Type component = substituteTypeVariables(array.getGenericComponentType(), bindings, eraseUnbound);

            return component == array.getGenericComponentType() ? type
                    : component instanceof final Class<?> componentClass ? componentClass.arrayType() : new ResolvedGenericArrayType(component);
        } else if (type instanceof final WildcardType wildcard) {
            final java.lang.reflect.Type[] upperBounds = wildcard.getUpperBounds();

            return wildcard.getLowerBounds().length == 0 && upperBounds.length == 1 ? substituteTypeVariables(upperBounds[0], bindings, eraseUnbound)
                    : Object.class;
        }

        return type;
    }

    /** Tells whether {@code type} mentions the type variable {@code variable} as a type argument, array component or wildcard bound. */
    private static boolean mentionsVariable(final java.lang.reflect.Type type, final TypeVariable<?> variable) {
        if (type instanceof TypeVariable) {
            return type.equals(variable);
        } else if (type instanceof final ParameterizedType parameterized) {
            for (final java.lang.reflect.Type argument : parameterized.getActualTypeArguments()) {
                if (mentionsVariable(argument, variable)) {
                    return true;
                }
            }
        } else if (type instanceof final GenericArrayType array) {
            return mentionsVariable(array.getGenericComponentType(), variable);
        } else if (type instanceof final WildcardType wildcard) {
            for (final java.lang.reflect.Type bound : wildcard.getUpperBounds()) {
                if (mentionsVariable(bound, variable)) {
                    return true;
                }
            }

            for (final java.lang.reflect.Type bound : wildcard.getLowerBounds()) {
                if (mentionsVariable(bound, variable)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * A parameterized type built by {@link #substituteTypeVariables}: {@code raw<arguments>} of the owner type {@code owner},
     * equal to another one of the same class, arguments and owner type, and named as the JDK names its own
     * ({@code java.util.List<java.lang.Long>}, {@code Outer$Inner<java.lang.Long>}, {@code Outer<java.lang.Long>$Rows}).
     */
    private record ResolvedParameterizedType(Class<?> raw, List<java.lang.reflect.Type> arguments, java.lang.reflect.Type owner) implements ParameterizedType {

        /** A type whose owner type is the class declaring {@code raw}, without type arguments. */
        ResolvedParameterizedType(final Class<?> raw, final List<java.lang.reflect.Type> arguments) {
            this(raw, arguments, raw.getDeclaringClass());
        }

        @Override
        public java.lang.reflect.Type[] getActualTypeArguments() {
            return arguments.toArray(new java.lang.reflect.Type[0]);
        }

        @Override
        public java.lang.reflect.Type getRawType() {
            return raw;
        }

        /** The declaring class of {@code raw}, or its parameterized type ({@code Outer<Long>} of {@code Outer<Long>.Rows}). */
        @Override
        public java.lang.reflect.Type getOwnerType() {
            return owner;
        }

        @Override
        public String toString() {
            final StringBuilder sb = new StringBuilder(owner == null ? raw.getName() : owner.getTypeName() + "$" + raw.getSimpleName());

            // as the JDK: no brackets for an inner class without type parameters of its own (Outer<java.lang.Long>$Rows)
            for (int i = 0; i < arguments.size(); i++) {
                sb.append(i == 0 ? "<" : ", ").append(arguments.get(i).getTypeName());
            }

            return arguments.isEmpty() ? sb.toString() : sb.append('>').toString();
        }
    }

    /** A generic array type built by {@link #substituteTypeVariables}: {@code component[]}, such as {@code List<Long>[]}. */
    private record ResolvedGenericArrayType(java.lang.reflect.Type component) implements GenericArrayType {
        @Override
        public java.lang.reflect.Type getGenericComponentType() {
            return component;
        }

        @Override
        public String toString() {
            return component.getTypeName() + "[]";
        }
    }

    /**
     * Returns the type arguments {@code type} (a class without type parameters, or a parameterized type, whose class is a
     * subtype of {@code target}) gives {@code target}, with the type variables of {@code type}'s class replaced by
     * {@code bindings} at any depth and through every level of the superclass and interface chain (see
     * {@link #substituteTypeVariables}), or {@code null} when it gives it none (a raw supertype, whose inherited type arguments
     * are erased). The type variables of the classes enclosing an inner class are bound by the owner types of a parameterized
     * type ({@code Outer<Long>.Rows}, {@code A<String>.B<Long>.C}); those of a plain inner class type stay unresolved.
     */
    private static java.lang.reflect.Type[] resolveTypeArguments(final java.lang.reflect.Type type, final Class<?> target,
            final Map<TypeVariable<?>, java.lang.reflect.Type> bindings) {
        final Class<?> raw;
        final Map<TypeVariable<?>, java.lang.reflect.Type> own = new HashMap<>();

        if (type instanceof final Class<?> c) {
            if (c.getTypeParameters().length > 0) {
                return null; // a raw supertype
            }

            raw = c;
        } else if (type instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> c) {
            raw = c;
            final TypeVariable<?>[] variables = c.getTypeParameters();
            final java.lang.reflect.Type[] actual = parameterized.getActualTypeArguments();

            for (int i = 0; i < variables.length && i < actual.length; i++) {
                // WHY at any depth: only a bare type variable was replaced, so the T of the List<T> a Nested<T> gives ArrayList
                // stayed unresolved and a LongLists extends Nested<Long> bound no element type at all.
                own.put(variables[i], substituteTypeVariables(actual[i], bindings, false));
            }

            // WHY the owner types: an inner class also uses the type variables of its enclosing classes, which a parameterized
            // type binds in its owner type (the Long of Outer<Long>.Rows, of class Outer<T> { class Rows extends
            // ArrayList<List<T>> }; A<String>.B<Long>.C has two such owners). Only the class's own parameters were bound, so
            // the T of a LongRows extends Outer<Long>.Rows stayed unresolved and its inner lists kept their decoded Integers.
            for (java.lang.reflect.Type owner = parameterized.getOwnerType(); owner instanceof final ParameterizedType enclosing
                    && enclosing.getRawType() instanceof final Class<?> enclosingClass; owner = enclosing.getOwnerType()) {
                final TypeVariable<?>[] enclosingVariables = enclosingClass.getTypeParameters();
                final java.lang.reflect.Type[] enclosingActual = enclosing.getActualTypeArguments();

                for (int i = 0; i < enclosingVariables.length && i < enclosingActual.length; i++) {
                    own.put(enclosingVariables[i], substituteTypeVariables(enclosingActual[i], bindings, false));
                }
            }
        } else {
            return null;
        }

        if (raw == target) {
            if (!(type instanceof ParameterizedType)) {
                return null;
            }

            final TypeVariable<?>[] variables = raw.getTypeParameters();
            final java.lang.reflect.Type[] result = new java.lang.reflect.Type[variables.length];

            for (int i = 0; i < variables.length; i++) {
                result[i] = own.get(variables[i]);
            }

            return result;
        }

        final List<java.lang.reflect.Type> supertypes = new ArrayList<>();

        if (raw.getGenericSuperclass() != null) {
            supertypes.add(raw.getGenericSuperclass());
        }

        supertypes.addAll(Arrays.asList(raw.getGenericInterfaces()));

        for (final java.lang.reflect.Type supertype : supertypes) {
            final Class<?> supertypeClass = supertype instanceof final Class<?> c ? c
                    : supertype instanceof final ParameterizedType p && p.getRawType() instanceof final Class<?> c ? c : null;

            if (supertypeClass != null && target.isAssignableFrom(supertypeClass)) {
                final java.lang.reflect.Type[] result = resolveTypeArguments(supertype, target, own);

                if (result != null) {
                    return result;
                }
            }
        }

        return null;
    }

    /**
     * Converts one element (or map key/value) of a decoded container to {@code type}: a bean from its Map, the same way
     * Beans.mapToBean converts a nested bean property but honoring the type arguments of a parameterized bean type, and any
     * other value that is not yet an instance of the type. An interface or abstract element type (other than an enum, a
     * container or array type, an {@code Iterable<T>} (read as a {@code List<T>}), ByteBuffer, {@link Number}, a class
     * {@link GeneralCodec} writes as its text such as {@link ZoneId}, {@link TimeZone} or {@link Charset} (whatever the value),
     * a {@link BsonValue} class, or the abstract date-time classes {@link Calendar} and {@link XMLGregorianCalendar}, which are
     * converted or rejected as a plain property of that class is) cannot be
     * instantiated, so such an element is left as-is. {@code type} must
     * not be primitive (a primitive class is never an instance of anything and reports itself as abstract).
     */
    private static Object toDeclaredElement(final Object element, final Type<?> type) throws IllegalArgumentException, RuntimeException {
        return toDeclaredElement(element, type, null);
    }

    /**
     * As {@link #toDeclaredElement(Object, Type)}, with the reflection form of {@code type} for a container type that names an
     * inner class of a parameterized enclosing type, see {@link #toDeclaredType(Object, Type, java.lang.reflect.Type)};
     * {@code null} otherwise. (A bean type is read from {@code type} alone.)
     *
     * <p>The declared shape is enforced for every type, the raw type of a generic container class included (each of its type
     * parameters is its bound, {@code Object} without one): a single value stored where a collection type is declared is wrapped, and the wrapping
     * collection converted to {@code type} ({@code 2} of a {@code List<List<Long>>} becomes {@code [2L]}, "x" fails as an
     * element of a {@code List<Long>} does; {@code 2} of a raw {@code Nested<T> extends ArrayList<List<T>>} becomes {@code [2]});
     * a document is a single value there too (wrapped, and converted or rejected as an element of the declared type); a list
     * or a single value where a map is declared is rejected by its conversion. Only an {@code Object} type keeps the element
     * as decoded. <b>WHY:</b> a single value was
     * wrapped through the class alone, which lost the element type: {@code [[1], 2]} read as a {@code List<List<Long>>} held
     * {@code [Integer 2]}.</p>
     *
     * @throws IllegalArgumentException also if a single value is stored for a collection type whose element type is,
     *         recursively and without end, a collection type again ({@code Children extends ArrayList<Children>}, also through
     *         an {@code Optional}-like element type, {@code Rec extends ArrayList<Optional<Rec>>}): no finite value wraps it
     *         (the wrapping recursed until a StackOverflowError)
     */
    private static Object toDeclaredElement(final Object element, final Type<?> type, final java.lang.reflect.Type reflectType)
            throws IllegalArgumentException, RuntimeException {
        final Class<?> cls = type.javaType();

        if (element == null || cls == Object.class) {
            return element;
        } else if (isIterableType(type)) {
            // read exactly as a List<T> in the same position (see iterableAsList)
            return toDeclaredElement(element, iterableAsList(type), iterableAsList(reflectType));
        }

        // The common case: an instance of the declared type that holds no nested values needs nothing.
        if (cls.isInstance(element) && !(element instanceof Collection || element instanceof Map || element instanceof Object[])) {
            return element;
        }

        // Class.getModifiers reports every array class as abstract, but an array element (Integer[] of an Integer[][], byte[] of a
        // Map<Integer, byte[]>) must still be converted: leaving one List among converted arrays failed with ArrayStoreException.
        // Number itself is abstract too, but convertBsonValue parses the text a Number without a driver codec is stored as. So are
        // BsonValue and BsonNumber, which convertBsonValue encodes a value into: left as-is, the Integer of a List<BsonValue>
        // element stayed an Integer (ClassCastException where it was read) and a BsonValue record component failed the row.
        // So is ZoneId, whose written text ("Asia/Tokyo") convertBsonValue parses: left as-is, a List<ZoneId> held Strings (and
        // a number, which convertBsonValue rejects, Integers).
        // WHY Calendar and XMLGregorianCalendar (the abstract classes of the date-time rule): left as-is, the text of a
        // List<Calendar>, Optional<XMLGregorianCalendar>, record or Box<T> element stayed a String (and a Boolean or a
        // document stayed one) inside the typed container, where the same value of a plain property is converted by the
        // library's text conversion, or rejected. WHY Number for any value, not only text: a boolean, a date, a document or
        // a list stayed one inside a List<Number>, Optional<Number> or Holder<Number>, where a Number property or Number[]
        // element rejects it. WHY the abstract classes GeneralCodec writes as text (ZoneId, TimeZone, Charset) for any value,
        // not only text or a number: a boolean, a date or a list stayed one inside a List<ZoneId>, Optional<ZoneId> or
        // Holder<TimeZone>, where a plain property of the class rejects it (convertBsonValue rejects it the same way here).
        final boolean instantiable = cls.isEnum() || cls.isArray() || cls == ByteBuffer.class || type.isCollection() || type.isMap()
                || !Modifier.isAbstract(cls.getModifiers()) || cls == Number.class || isWrittenTextClass(cls) || BsonValue.class.isAssignableFrom(cls)
                || isUtcDateTimeClass(cls);

        if (element instanceof final Map<?, ?> map && type.isBean()) {
            // WHY: mapped as a bean, the legacy {code, scope} document of a Code or CodeWithScope (see legacyCodeWithScope)
            // silently lost its scope.
            final CodeWithScope codeWithScope = legacyCodeWithScope(map, cls);

            if (codeWithScope != null) {
                return codeWithScope;
            } else if (cls == Binary.class || cls == Code.class || cls == CodeWithScope.class || cls == Symbol.class
                    || BsonValue.class.isAssignableFrom(cls) && isBsonValueClass(cls)) {
                // WHY a BsonValue class too (BsonInt64, BsonString, ...: bean-like classes of a value property): mapped as a
                // bean, a document describing another value ({x: 1}) silently became a BsonInt64 of 0, where GeneralCodec
                // rejects it; only a document of the class's own properties ({value: 5}), or an empty one, is read.
                return toBsonValueClassFromDocument(map, cls, type);
            } else if (TimeZone.class.isAssignableFrom(cls)) {
                // the document earlier versions wrote for a TimeZone value: the zone its id names (TimeZone is no entity)
                return legacyTimeZone(map, cls);
            } else if (isUserBsonValueSubclass(cls)) {
                // WHY: a user subclass of Binary, Code or Symbol (MyBinary extends Binary) was mapped as a bean of its accessors,
                // so the legacy {type, data} document of a user-defined BSON subtype (200) failed with "byte overflow", and {}
                // or {type: 0} with a bare NullPointerException, where a Binary element or a MyBinary single value reads it.
                return convertBsonValue(element, cls);
            }

            return instantiable ? toEntity((Map<String, Object>) element, cls, propConversions(type), true) : element;
        }

        final Object converted = toDeclaredType(element, type, reflectType);

        if (converted != element || cls.isInstance(element) || !instantiable) {
            return converted;
        } else if ((type.isCollection() || type.isObjectArray()) && !(element instanceof Collection || element instanceof Object[])) {
            if (element instanceof final String text && holdsDateTimeElements(type) && !involvesBoundContainer(type)) {
                // single text where a collection or array of a date-time class is declared: by one rule wherever it is declared
                return dateTimeCollectionOfText(text, type, reflectType);
            }

            // a single value (a document too) where a collection or an array is declared: wrapped, then converted as type.
            // WHY a document too: wrapped through the class alone it stayed a Document in a List<Long> ([{a: 1}] read as a
            // List<List<Long>>). WHY an array too: its class alone loses the element type as well ("x" read as a List<Long>[]
            // element became an array of one list holding "x").
            if (wrapsWithoutEnd(type)) {
                throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(element.getClass()) + " value " + element + " to "
                        + type.name() + ": a single value cannot be wrapped into a collection type whose element type is a collection type without end");
            }

            final Object wrapped = convertBsonValue(element, cls);

            // convertBsonValue converts by the class alone, which is all a type without arguments of its own says (a
            // LongList, a raw Fixed): converting again by the type would walk every level below once more, at each level of a
            // long chain of such classes.
            if ((wrapped instanceof Collection || wrapped instanceof Object[]) && !(reflectType == null && type.equals(N.typeOf(cls)))) {
                final Object typed = toDeclaredType(wrapped, type, reflectType);

                return cls.isInstance(typed) ? typed : N.convert(typed, cls);
            }

            return wrapped;
        }

        return convertBsonValue(element, cls);
    }

    /**
     * Tells whether {@code type} is a parameterized collection type or an object-array type whose element type is a concrete
     * bean class ({@code List<Address>}, {@code Set<Address>}, {@code Address[]}; not a BSON value class nor a {@link TimeZone},
     * see {@link #isBeanRowType(Class)}): a single embedded document stored for a property of it is its one element.
     */
    private static boolean holdsBeanElements(final Type<?> type) {
        final Type<?> elementType = type.isObjectArray() ? type.elementType()
                : type.isCollection() && type.parameterTypes().size() == 1 ? type.parameterTypes().get(0) : null;

        return elementType != null && !Modifier.isAbstract(elementType.javaType().getModifiers()) && isBeanRowType(elementType.javaType());
    }

    /**
     * Tells whether {@code type} is an {@code Iterable<T>} or a raw {@code Iterable} (its Type is no collection type): a value
     * stored for it is read exactly as for a {@code List<T>} (a raw {@code List}) in the same position, see
     * {@link #iterableAsList(Type)}.
     */
    private static boolean isIterableType(final Type<?> type) {
        return type.javaType() == Iterable.class;
    }

    /**
     * Returns {@code type} with every {@code Iterable<T>} in it, at any depth ({@code Iterable<Long>},
     * {@code List<Iterable<Long>>}, {@code Optional<Iterable<Long>>}), replaced by {@code List<T>}: the type an
     * {@code Iterable<T>} property, element or record component is read as (cached per Type); {@code type} itself when it
     * names no {@code Iterable<T>} (or when the replaced type is no Type).
     *
     * <p><b>WHY:</b> the Type of an {@code Iterable<T>} is no collection type, so its elements were never converted to
     * {@code T} (the decoded Integers, Strings or Documents stayed in an {@code Iterable<Long>}, heap pollution), and the bean
     * mapping could create none from a single value or an array ("Conversion returned java.lang.String for
     * java.lang.Iterable"). A {@code List<T>} is an {@code Iterable<T>}, and reading the value as one in every position gives
     * exactly what a {@code List<T>} property, element or component holds.</p>
     */
    private static Type<?> iterableAsList(final Type<?> type) {
        if (!namesIterable(type)) {
            return type;
        }

        return iterableListTypePool.computeIfAbsent(type, k -> {
            try {
                return TypeFactory.getType(iterableAsList(toReflectType(k)));
            } catch (final RuntimeException e) {
                // per-type data never fails a read: such a type keeps its own Type
                return k;
            }
        });
    }

    /** Tells whether {@code type} is or holds, as a type argument or array component at any depth, an {@code Iterable<T>}. */
    private static boolean namesIterable(final Type<?> type) {
        if (isIterableType(type)) {
            return true;
        } else if (type.isObjectArray()) {
            return namesIterable(type.elementType());
        }

        // (finite: each step is a type argument of the type before it)
        for (final Type<?> argument : type.parameterTypes()) {
            if (namesIterable(argument)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Returns {@code reflectType} with every parameterized {@code Iterable<T>} in it, at any depth, replaced by {@code List<T>},
     * see {@link #iterableAsList(Type)}; {@code reflectType} itself when it names none (also {@code null}).
     */
    private static java.lang.reflect.Type iterableAsList(final java.lang.reflect.Type reflectType) {
        if (reflectType == Iterable.class) {
            // a raw Iterable (or Iterable<Object>, whose Type states no argument): a raw List
            return List.class;
        } else if (reflectType instanceof final ParameterizedType parameterized && parameterized.getRawType() instanceof final Class<?> raw) {
            final java.lang.reflect.Type[] arguments = parameterized.getActualTypeArguments();
            final List<java.lang.reflect.Type> replaced = new ArrayList<>(arguments.length);
            boolean changed = raw == Iterable.class;

            for (final java.lang.reflect.Type argument : arguments) {
                final java.lang.reflect.Type argumentAsList = iterableAsList(argument);
                changed |= argumentAsList != argument;
                replaced.add(argumentAsList);
            }

            return !changed ? reflectType
                    : raw == Iterable.class ? new ResolvedParameterizedType(List.class, replaced)
                            : new ResolvedParameterizedType(raw, replaced, parameterized.getOwnerType());
        } else if (reflectType instanceof final GenericArrayType arrayType) {
            final java.lang.reflect.Type component = iterableAsList(arrayType.getGenericComponentType());

            return component == arrayType.getGenericComponentType() ? reflectType : new ResolvedGenericArrayType(component);
        }

        return reflectType;
    }

    /**
     * Tells whether a single value wrapped into the collection type {@code type} would have to be wrapped again without end:
     * the element type of {@code type}, and its element type in turn, ... never reach a type that is no collection or array
     * type. An {@code Optional<T>}, {@code Nullable<T>} or {@code u.Optional<T>} element type counts as its {@code T}: a value
     * is wrapped into the collection type it holds too. That is so when a type comes round again
     * ({@code Children extends ArrayList<Children>}, {@code Rec extends ArrayList<Optional<Rec>>}), and when the types grow
     * without end ({@code G<T> extends ArrayList<G<List<T>>>}: {@code G<Object>}, {@code G<List<Object>>}, ...), which is
     * taken to be so once a type of the chain nested deeper than every type before it {@value #MAX_WRAP_TYPE_GROWTH} times
     * (or once a Type can no longer express the next one: it nests 64 levels at most). A finite chain never repeats a type,
     * and its types nest deeper only where a class declares a deeper type, however long it is. The answer is kept for every
     * type of the chain, see {@link #wrapsWithoutEndPool}.
     *
     * <p><b>Known limit:</b> a growing chain that starts at a type already nesting close to the 64 levels of a Type can be taken
     * for a finite one: its next type is then no Type before the growth is counted, and such a position is read as unresolved
     * (see {@link #toContainerTypes}). A single value stored for it is wrapped the few levels up to there and kept, not
     * rejected; nothing overflows.</p>
     *
     * <p><b>WHY not a number of steps:</b> a chain of 65 collection classes ending in {@code Long}
     * ({@code C1 extends ArrayList<C2>}, ...) was rejected as endless at a cutoff of 64 steps.</p>
     */
    private static boolean wrapsWithoutEnd(final Type<?> type) {
        final Boolean known = wrapsWithoutEndPool.get(type);

        if (known != null) {
            return known;
        }

        // Every type of the chain has the answer of the chain. A type that comes round again is told by its name, which
        // spells the whole type.
        final Map<String, Type<?>> chain = new LinkedHashMap<>();
        int deepest = typeNestingDepth(type.name());
        int growth = 0;
        Type<?> current = type;
        boolean endless;

        while (true) {
            final Boolean rest = wrapsWithoutEndPool.get(current);

            if (rest != null) {
                endless = rest;
                break;
            }

            final int depth = typeNestingDepth(current.name());

            if (depth > deepest) {
                deepest = depth;
                growth++;
            }

            if (chain.put(current.name(), current) != null || growth >= MAX_WRAP_TYPE_GROWTH) {
                endless = true;
                break;
            }

            Type<?> elementType;

            try {
                if (current.isObjectArray()) {
                    elementType = current.elementType();
                } else if (current.isCollection()) {
                    final List<Type<?>> elementTypes = containerTypeArguments(current);
                    elementType = elementTypes.size() == 1 ? elementTypes.get(0) : null;
                } else {
                    endless = false;
                    break;
                }
            } catch (final RuntimeException e) {
                // the next type cannot be expressed (TypeFactory: "nesting deeper than 64 levels"): the types grew that far
                endless = true;
                break;
            }

            // WHY through an Optional-like element type: a single value is wrapped into the collection type such an element
            // holds as well (toDeclaredType converts the value to the T of an Optional<T> element and wraps that), so a class
            // whose element type comes round again inside one (Rec extends ArrayList<Optional<Rec>>) was taken for a finite
            // chain, and wrapping a value recursed until a StackOverflowError. A Holder<T> element likewise (see isValueWrapper:
            // its T is converted as an Optional's is, so HRec extends ArrayList<Holder<HRec>> recursed the same way).
            while (elementType != null && isValueWrapper(elementType) && elementType.parameterTypes().size() == 1) {
                elementType = elementType.parameterTypes().get(0);
            }

            if (elementType == null || elementType.javaType() == Object.class) {
                endless = false;
                break;
            }

            current = elementType;
        }

        // Bounded: the Types themselves are kept by TypeFactory, but the growing types of an endless chain need not be kept here.
        if (wrapsWithoutEndPool.size() < MAX_WRAP_POOL_SIZE) {
            for (final Type<?> each : chain.values()) {
                if (wrapsWithoutEndPool.size() >= MAX_WRAP_POOL_SIZE) {
                    break;
                }

                wrapsWithoutEndPool.put(each, endless);
            }
        }

        return endless;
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
    @SuppressWarnings("unchecked")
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
                    + cls.getSimpleName() + " properties " + beanInfo.propNameList + ": " + map);
        }

        final Object data = cls == Binary.class ? map.get("data") : null;
        final Object value;

        try {
            value = toEntity((Map<String, Object>) map, cls, propConversions(type), true);
        } catch (final NullPointerException e) {
            // a Binary document without its data ({type: 0}, {}): the Binary constructor rejected the null data
            throw new IllegalArgumentException("Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(cls) + ": " + map, e);
        }

        if (data != null && !(data instanceof Binary || data instanceof byte[] || data instanceof ByteBuffer || data instanceof Collection
                || data instanceof Object[])) {
            // not binary data (a String, a number, a document), which bean mapping may have read as some bytes: rejected
            throw new IllegalArgumentException(
                    "Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(cls) + ": its data is no binary data: " + map);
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
    @SuppressWarnings("unchecked")
    private static CodeWithScope legacyCodeWithScope(final Map<?, ?> map, final Class<?> targetType) {
        if (map.size() == 2 && Code.class.isAssignableFrom(targetType) && targetType.isAssignableFrom(CodeWithScope.class)
                && map.get("code") instanceof final String code && map.get("scope") instanceof final Map<?, ?> scope) {
            return new CodeWithScope(code, scope instanceof final Document document ? document : new Document((Map<String, Object>) scope));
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
        final Object data = map.get("data");
        final Object type = map.get("type");

        if (!Binary.class.isAssignableFrom(targetType) || !(data instanceof Binary || data instanceof byte[])) {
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
                    + " is no binary subtype (-128..255): " + map);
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

        if (cls == java.util.Optional.class) {
            return java.util.Optional.ofNullable(value);
        } else if (cls == Optional.class) {
            return Optional.ofNullable(value);
        } else if (cls == com.landawn.abacus.util.u.Nullable.class) {
            return com.landawn.abacus.util.u.Nullable.of(value);
        } else if (cls == Holder.class) {
            return Holder.of(value);
        }

        return N.convert(value, type);
    }

    /**
     * Tells whether {@code type} is a wrapper of one value of a stated type {@code T}, whose content is converted to {@code T}
     * wherever it is declared: an {@code Optional<T>}, {@code Nullable<T>} or {@code u.Optional<T>}, or a {@link Holder}{@code <T>}
     * (which the bean mapping, like an {@code Optional}, fills with its value converted by {@code T}).
     */
    private static boolean isValueWrapper(final Type<?> type) {
        return type.isOptionalOrNullable() || type.javaType() == Holder.class;
    }

    /**
     * The conversions a bean type needs beyond the regular decoded-value pass of {@link #normalizeDecodedProperties}.
     *
     * <p><b>WHY names, not {@link PropInfo} instances:</b> these conversions are cached for the life of the type, while
     * abacus-common (since 8.3.5) evicts {@code BeanInfo}s from a bounded pool and builds a type's {@code BeanInfo}, with new
     * {@code PropInfo} instances, again on its next lookup. Keyed by instance, the map then answered nothing for the
     * properties of the new {@code BeanInfo}: the elements of a {@code Box<Long>}'s {@code List<T>} silently stayed the
     * decoded Integers (a ClassCastException where one was read), and a record's own id field lost to {@code _id}.</p>
     *
     * @param typeArgumentTypes the properties of a generic bean type whose values Beans.mapToBean would not convert to their
     *        declared type, because that type comes from a type argument. Each is mapped from the name of the raw class's
     *        PropInfo (the one bean mapping and {@link #binaryPropertyInfo(ParserUtil.BeanInfo, String)} resolve for a key of
     *        the bean itself) to its type with the type arguments substituted. Two cases:
     *        <ul>
     *        <li>a parameterized type such as {@code Box<Long>}: bean mapping only accepts the raw class, which types
     *        {@code T value} or {@code List<T> items} as {@code Object} or {@code List<Object>}; the resolved types come from the
     *        BeanInfo of the parameterized type itself.</li>
     *        <li>a type variable bound by a superclass ({@code class LongBox extends Box<Long>}): the property is typed
     *        {@code Long}, but its erased field or setter accepts any value, and bean mapping converts a value only when
     *        assigning it fails.</li>
     *        </ul>
     *        Properties that resolve to {@code Object} (a wildcard or an {@code Object} argument) are left out: nothing can be
     *        converted.
     * @param convertEveryValue whether every value must be converted to its declared type: bean mapping passes the values of
     *        an immutable bean (a record) to its constructor without any conversion
     * @param idPropName for an immutable bean, the name of its String- or ObjectId-typed id property, which receives a
     *        document's {@code _id} in {@link #toEntity(Document, Class)}; otherwise {@code null}
     * @param parameterizedType the parameterized type of the bean ({@code Node<Long>}) these conversions are for, or
     *        {@code null} for those of a plain class: a dotted key of a document read as that type is resolved against its
     *        {@code BeanInfo}, looked up at each such key (see {@link #normalizeDecodedProperties}), since the raw class's
     *        knows none of the type arguments ({@code "next.value"} of a {@code Node<Long>} is a {@code Long} only there)
     */
    private record PropConversions(Map<String, Type<?>> typeArgumentTypes, boolean convertEveryValue, String idPropName,
            java.lang.reflect.Type parameterizedType) {
    }

    /**
     * Returns the extra conversions the decoded values of {@code beanType} need (see {@link PropConversions}).
     *
     * @param beanType the declared type of a bean (for any other type the result is {@code null})
     * @return the conversions, or {@code null} when none is needed (every mutable non-generic bean)
     */
    private static PropConversions propConversions(final Type<?> beanType) {
        // This runs for every bean read (each row and each bean element), so the plain-class case is a ClassValue lookup.
        final PropConversions conversions = beanType.reflectType() instanceof ParameterizedType
                ? (beanType.isBean() ? propConversionsPool.computeIfAbsent(beanType, k -> resolvePropConversions(k.javaType(), k.reflectType()))
                        : NO_PROP_CONVERSIONS)
                : beanReadMetaPool.get(beanType.javaType()).propConversions();

        return conversions == NO_PROP_CONVERSIONS ? null : conversions;
    }

    /**
     * Computes {@link #propConversions(Type)} for a bean class and its (possibly parameterized) declared type.
     */
    private static PropConversions resolvePropConversions(final Class<?> beanClass, final java.lang.reflect.Type beanType) {
        final ParserUtil.BeanInfo rawBeanInfo = ParserUtil.getBeanInfo(beanClass);
        final java.lang.reflect.Type parameterizedType = beanType instanceof ParameterizedType ? beanType : null;
        final ParserUtil.BeanInfo resolvedBeanInfo = parameterizedType != null ? ParserUtil.getBeanInfo(beanType) : rawBeanInfo;
        // Keyed by the property's name in the raw BeanInfo, never by its PropInfo instance (see PropConversions). The name is
        // looked up only for a key that names a property of the bean itself: a dotted key resolves to a property of a nested
        // bean, which may share a name with one of these (see normalizeDecodedProperties).
        final Map<String, Type<?>> resolved = new HashMap<>();

        for (final PropInfo rawPropInfo : rawBeanInfo.propInfoList) {
            final PropInfo resolvedPropInfo = resolvedBeanInfo == rawBeanInfo ? rawPropInfo : resolvedBeanInfo.getPropInfo(rawPropInfo.name);

            if (resolvedPropInfo != null && resolvedPropInfo.jsonXmlType.javaType() != Object.class
                    && (!resolvedPropInfo.jsonXmlType.equals(rawPropInfo.jsonXmlType) || isNarrowedTypeVariable(rawPropInfo))) {
                resolved.put(rawPropInfo.name, resolvedPropInfo.jsonXmlType);
            }
        }

        if (!rawBeanInfo.isImmutable) {
            return resolved.isEmpty() ? NO_PROP_CONVERSIONS : new PropConversions(Map.copyOf(resolved), false, null, parameterizedType);
        }

        // The same id property rules as getObjectIdSetter, which finds no setter on an immutable bean.
        String idName = null;

        for (final String idPropName : rawBeanInfo.idPropNameList) {
            final PropInfo propInfo = rawBeanInfo.getPropInfo(idPropName);

            if (propInfo != null && (String.class.isAssignableFrom(propInfo.clazz) || ObjectId.class.isAssignableFrom(propInfo.clazz))) {
                idName = propInfo.name;
                break;
            }
        }

        if (idName == null) {
            final PropInfo propInfo = rawBeanInfo.getPropInfo(ID);

            if (propInfo != null && (String.class.isAssignableFrom(propInfo.clazz) || ObjectId.class.isAssignableFrom(propInfo.clazz))) {
                idName = propInfo.name;
            }
        }

        return new PropConversions(Map.copyOf(resolved), true, idName, parameterizedType);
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
     * Converts a BSON scalar value, preserving binary payloads for byte-array and ByteBuffer targets.
     * Newly created buffers are ready for reading; an input buffer is never advanced. A {@link ByteBuffer} is read from binary
     * data ({@link Binary}, {@code byte[]}, a buffer) or from text, the base64 text earlier versions wrote for one; any other
     * value (a boolean, a number, a date, an {@code ObjectId}, a list, a document) is rejected with an
     * {@link IllegalArgumentException}. A number requested as a date-time class ({@link Date}, {@link Instant} or one of
     * the classes below) is epoch milliseconds: one a {@code long} cannot hold ({@code 1e300}, {@code NaN}, an infinity) is
     * rejected with an {@link IllegalArgumentException}. A date-time class is read by the
     * three rules of the <a href="#date-time">class description</a>: a {@link Date} requested as
     * {@link LocalDate}, {@link LocalDateTime} or {@link LocalTime} is read in UTC, as the driver's codecs write those types,
     * and one requested as {@link ZonedDateTime}, {@link OffsetDateTime}, {@link OffsetTime}, {@link Calendar},
     * {@link GregorianCalendar} or {@link XMLGregorianCalendar} is read in UTC as well (with {@link ZoneOffset#UTC} as its zone
     * or offset, whatever the JVM's default time zone; a {@code Calendar} is a {@code GregorianCalendar}). A number requested
     * as one of these classes other than {@code OffsetTime} is read by the same rule: as the instant of its epoch milliseconds
     * (a fraction dropped), in UTC, not in the JVM's default time zone. Text requested as one of them is neither: it is
     * converted by the library's text conversion ({@code N.convert}), which reads ISO text by the class's own text rule, with
     * the zone or offset the text states, and reads the digits of epoch milliseconds such as {@code "31536000000"} (and, for
     * a {@code Calendar} or {@code XMLGregorianCalendar}, date-time text that states no zone) in the JVM's default time zone
     * (text requested as {@code OffsetTime} is parsed as the text this class writes for one, see below). A BSON date or a
     * number requested as an array of a date-time class ({@code LocalDate[]}, {@code Calendar[]}, {@code Date[]}) is an array
     * of that one element, read by these rules, and text requested as one is read as the class description states for such
     * an array (JSON array text as that array, other text as its one element), as is text requested as a collection class
     * that binds a date-time element type itself ({@code LocalDates extends ArrayList<LocalDate>}). A value that cannot be
     * read as a {@code java.time} class (the text {@code "abc"} as a {@code LocalDate}, {@code true} as a
     * {@code ZonedDateTime}) is rejected with an {@link IllegalArgumentException} whose cause is the
     * {@link DateTimeException} of that conversion.
     * A {@link BsonRegularExpression} requested as a {@link Pattern} is compiled with its options as flags, as the driver's
     * codec writes and reads a {@code Pattern} (other BSON value types such as {@link Code}, {@link Symbol} or a {@link BsonValue}
     * are not unwrapped). A {@link BsonTimestamp} requested as a {@link BSONTimestamp} is read as the driver's codec reads
     * the BSON timestamp it writes for one (the same seconds and increment). A {@link BsonDecimal128}, {@link BsonInt32},
     * {@link BsonInt64}, {@link BsonDouble} or {@link BsonString} requested as {@link Decimal128} is read as the number or text
     * it holds, and a value that is not a decimal number (an {@code ObjectId}, a {@code Boolean}, the text {@code "abc"} or
     * {@code " "}, ...) or is one a {@code Decimal128} cannot hold ({@code "1e6145"}, a {@code BigDecimal} 1E+7000) is rejected
     * with an {@link IllegalArgumentException}. Empty text ({@code ""}) is read as {@code null}, as it is for a
     * {@code BigDecimal} or any other number class (and as {@link GeneralCodec} decodes it).
     * A {@link String} enclosed in {@code [...]} requested as an array type whose element type accepts text ({@code String[]},
     * {@code Object[]}, ...) is parsed as the JSON text earlier versions of {@link GeneralCodec} wrote for an array (leniently:
     * unquoted elements, as in {@code [a, b]}, are read too); when it cannot be parsed as an array it becomes the array's
     * single element, like any other text. A {@link String} requested as {@link Number} itself is parsed as a number (an
     * {@code Integer}, {@code Long}, {@code BigInteger}, {@code Double}, ... as its text requires), since this class stores a
     * {@code Number}-typed value without a driver codec (such as a {@code BigInteger}) as its text; any other value that is
     * no {@code Number} (a boolean, a date, a document, a list, an {@code ObjectId}) is rejected with an
     * {@link IllegalArgumentException}, also as an element of a {@code Number[]} (a single such value requested as a
     * {@code Number[]} too). A {@link String} requested
     * as {@link OffsetTime}, {@link Period}, {@link Year}, {@link YearMonth}, {@link MonthDay}, {@link ZoneId},
     * {@link ZoneOffset}, {@link Locale}, {@link Charset} or {@link BitSet} is parsed as the text {@link GeneralCodec} writes for
     * one ({@code "09:00+09:00"}, {@code "2020"}, {@code "en_US"}, {@code "{2}"}, ...); other text, and a value of such a class
     * that is no text at all (a boolean, a list, a document other than the earlier {@code TimeZone} form below, an
     * {@code ObjectId}; a number only as stated below, a date only as an {@code OffsetTime}, see above), is rejected with an
     * {@link IllegalArgumentException}. A {@link String} requested as {@link TimeZone} is read as the time zone of that id
     * ({@code "Europe/Paris"}, {@code "GMT+05:30"}; the text {@link GeneralCodec} writes for a {@code TimeZone}), text that names
     * no zone being rejected with an {@link IllegalArgumentException} rather than read as GMT; the embedded document earlier
     * versions wrote for one ({@code {rawOffset, _id}} or {@code {rawOffset, ID}}, its id as text) is read as the zone its id
     * names. Only the id of a time zone is stored, so the result is the zone {@code TimeZone.getTimeZone} gives it, and a value
     * requested as a {@code TimeZone} subclass that zone is not (such as {@code SimpleTimeZone}) is rejected with an
     * {@link IllegalArgumentException}. An integral number ({@code Integer}, {@code Long}, {@code Short}, {@code Byte},
     * {@code BigInteger}, {@code AtomicInteger}, {@code AtomicLong}) requested as {@link Year} is that year, and as {@link ZoneOffset} that many total seconds; one out of
     * that class's range, any other number (a {@code Double}, a {@code Decimal128}) and a number requested as another of these
     * classes is rejected with an {@link IllegalArgumentException}. A Java value (not itself a
     * {@code BsonValue}) requested as a {@link BsonValue} class (a {@code String} as {@code BsonString}, an {@code Integer} as
     * {@code BsonInt32} or {@code BsonValue}) is encoded as a {@link Document} field holding it is written, and that BSON value is
     * returned when it is of the requested class; a number requested as another numeric BSON class ({@code BsonInt64},
     * {@code BsonDouble}, {@code BsonDecimal128}, ...) is converted to it, as a {@code BsonInt32} would be, by the rules of the
     * corresponding Java number type: a fraction is dropped ({@code 5.5} or a {@code Decimal128} 5.5 as {@code BsonInt64} is
     * {@code 5}, as for a {@code Long} property) and a value outside the target's range fails with {@link ArithmeticException}
     * ({@code Long.MAX_VALUE} as {@code BsonInt32}, as for an {@code Integer} property). An embedded
     * document requested as {@link RawBsonDocument}, or a list or array requested as {@link RawBsonArray} (a {@link BsonDocument}
     * or {@link BsonArray} value too), is returned as one holding its encoded bytes. An embedded document is
     * read as {@link Binary}, {@link Code} or {@link Symbol} only when it holds non-null values of that class's own properties
     * (such as {@code {code: "x"}} for {@code Code}, or {@code {type: 0, data: <binary>}} for {@code Binary}, its data decoded
     * as a {@code Binary} or bytes and its subtype signed or unsigned, as {@link GeneralCodec} reads it, a subtype outside
     * {@code -128..255} being rejected with an {@link IllegalArgumentException}), and is then read as the embedded document of
     * a bean property is read (a property, element or record component of one of these driver classes reads an embedded
     * document by the rule of {@link #toBsonValueClassFromDocument(Map, Class, Type)}, which also reads the empty document of a
     * {@code null} state and ignores other keys); any other value requested as one of these classes (or a subclass) is
     * read as the value a {@link Document} field holding it decodes to, so only a value stored as that class converts (a
     * {@code byte[]}, {@link ByteBuffer} or {@link BsonBinary} as {@code Binary}, a {@link BsonJavaScript} as {@code Code}, a
     * {@link BsonSymbol} as {@code Symbol}), while a {@code String}, an {@code ObjectId}, a number, ... is rejected rather than
     * parsed as the JSON of the class's properties (a {@code Code} or {@code BsonJavaScript} requested as {@code CodeWithScope}
     * is rejected too, rather than read as one with a {@code null} scope that could not be written back); a user subclass of
     * one of them ({@code MyBinary extends Binary}) receives an instance of it built by its public constructor taking that
     * value's state ({@code MyBinary(byte[])}, ...), and is rejected when it has none. An embedded document requested as a bean class (a record too) is read as
     * {@link #toEntity(Document, Class)} reads an embedded document of a bean property (typed container elements, UTC dates,
     * binary data, identifier mapping), and a collection or array requested as an object-array type (such as {@code Address[]}
     * or {@code LocalDate[]}) has each element converted to its component type by the rules above (a single embedded document
     * requested as an array of a bean class is the one element of that array, read so).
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
    protected static <T> T convertBsonValue(final Object value, final Class<T> targetType) throws IllegalArgumentException, RuntimeException {
        if (value != null && targetType != null && !targetType.isInstance(value)) {
            // WHY for every value: a TimeZone subclass no stored id is read as (SimpleTimeZone) was rejected for text, a number
            // or the earlier document form, but a boolean, a date, an ObjectId or a list failed with the abacus ParsingException
            // or an UnsupportedOperationException ("No all arguments constructor found") instead.
            checkTimeZoneTarget(targetType);
        }

        if (value instanceof final Binary binary && (targetType == byte[].class || targetType == ByteBuffer.class)) {
            return (T) (targetType == byte[].class ? binary.getData() : ByteBuffer.wrap(binary.getData()));
        } else if (value instanceof final byte[] bytes && targetType == ByteBuffer.class) {
            return (T) ByteBuffer.wrap(bytes);
        } else if (value instanceof final ByteBuffer buffer && targetType == byte[].class) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return (T) bytes;
        } else if (value != null && targetType == ByteBuffer.class && !(value instanceof ByteBuffer) && !(value instanceof String)) {
            // WHY: N.convert reads the text of any other value as base64, so true became a 3-byte buffer and an ObjectId one of
            // 18 bytes, silently, and a number, a date or a list failed with a misleading base64 error. Binary data (above) and
            // text, the base64 earlier versions wrote for a buffer (N.stringOf), are read; anything else is rejected.
            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value
                    + " to java.nio.ByteBuffer: only binary data or the base64 text of one is read as a ByteBuffer");
        } else if (value instanceof final String text && (targetType == ByteBuffer.class || targetType == ByteBuffer[].class)) {
            // the base64 text earlier versions wrote for a buffer (or the JSON array text of such text for a ByteBuffer[]), as
            // buffers ready for reading (see readableBuffer)
            return (T) readableBuffers(N.convert(text, targetType));
        } else if (value instanceof final Number number && targetType != null && targetType != OffsetTime.class && isDateTimeClass(targetType)
                && !fitsEpochMillis(number)) {
            // WHY: a number is read as the epoch milliseconds of the instant (see below), and N.convert saturated one a long
            // cannot hold (1e300 became the millisecond Long.MAX_VALUE, a year near 292278994) and read NaN as the epoch.
            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value + " to "
                    + ClassUtil.getCanonicalClassName(targetType) + ": not a number of epoch milliseconds a long can hold");
        } else if (value != null && isUtcDateTimeClass(targetType)
                && (value.getClass() == Date.class || value instanceof Number && targetType != OffsetTime.class)) {
            // The driver's LocalDate/LocalDateTime/LocalTime codecs write a BSON date-time in UTC and read it back in UTC.
            // N.convert would use the JVM's default time zone, shifting every value written through those codecs by the
            // zone offset (a LocalDate came back as the previous day west of UTC). A ZonedDateTime, OffsetDateTime or
            // OffsetTime is read in UTC as well: N.convert gave it the JVM's zone, so the same stored instant read back with a
            // different zone (and OffsetTime failed) depending on the reading machine, unlike the local types above. So is a
            // Calendar (a GregorianCalendar of the instant in the UTC zone, with the JVM's default locale and Julian-Gregorian
            // cutover, as N.convert creates one in the default zone).
            // WHY a number too: N.convert reads a number requested as one of these classes as epoch milliseconds, again in the
            // JVM's default zone, so an instant stored as a number (an int64 field, a numeric _id) came back with another zone
            // than the same instant stored as a BSON date, and as another day or time of day for the local classes. It is the
            // instant N.convert reads the number as (its epoch milliseconds, a fraction dropped), in UTC like the date. (A
            // number requested as OffsetTime stays rejected, see writtenTextClassOf.)
            final long millis = value instanceof final Date date ? date.getTime() : N.convert(value, Date.class).getTime();

            if (targetType == Calendar.class || targetType == GregorianCalendar.class) {
                final GregorianCalendar calendar = new GregorianCalendar(TimeZone.getTimeZone(ZoneOffset.UTC));
                calendar.setTimeInMillis(millis);

                return (T) calendar;
            } else if (targetType == XMLGregorianCalendar.class) {
                // WHY here, with the zone stated: N.convert read it in UTC with abacus-common up to 8.3.4 and reads it in the
                // JVM's default time zone since 8.3.5, so the same stored instant came back with another offset depending on
                // the reading machine. In UTC, as every other class of this branch, whatever the library version.
                return (T) Dates.createXMLGregorianCalendar(millis, TimeZone.getTimeZone(ZoneOffset.UTC));
            }

            final OffsetDateTime utc = Instant.ofEpochMilli(millis).atOffset(ZoneOffset.UTC);

            return (T) (targetType == LocalDate.class ? utc.toLocalDate()
                    : targetType == LocalDateTime.class ? utc.toLocalDateTime()
                            : targetType == LocalTime.class ? utc.toLocalTime()
                                    : targetType == ZonedDateTime.class ? utc.toZonedDateTime()
                                            : targetType == OffsetDateTime.class ? utc : utc.toOffsetTime());
        } else if (value instanceof final BsonRegularExpression regex && targetType == Pattern.class) {
            // The driver's PatternCodec writes a Pattern as a BSON regular expression, which a Document field holds as a
            // BsonRegularExpression. N.convert compiled the JSON text of that value ({"pattern": "a+b", "options": "i"}) and
            // failed, so a Pattern written through the codec registry could not be read back. Decode it as that codec does
            // (the options become the Pattern's flags).
            final BsonDocumentReader reader = new BsonDocumentReader(new BsonDocument(_ID, regex));
            reader.readStartDocument();
            reader.readName();

            return (T) PATTERN_CODEC.decode(reader, DEFAULT_DECODER_CONTEXT);
        } else if (value instanceof final BsonTimestamp timestamp && targetType == BSONTimestamp.class) {
            // WHY: the driver's BSONTimestampCodec writes a BSONTimestamp as a BSON timestamp, which a Document field holds as
            // a BsonTimestamp; N.convert returned that value's text ("Conversion returned java.lang.String"), so a BSONTimestamp
            // property, element or single value written through the codec registry could not be read back. Read it as that
            // codec does.
            return (T) new BSONTimestamp(timestamp.getTime(), timestamp.getInc());
        } else if (value instanceof final String text && targetType != null && isStringElementArrayType(targetType) && isArrayLiteral(text)) {
            // Earlier versions of GeneralCodec stored an array (the driver has no codec for one) as its N.stringOf JSON text,
            // e.g. ["a", "b"]; it now writes a BSON array, but such stored text must still read back. N.convert wraps a String
            // as the single element of an array type that accepts it (String[], Object[], ...), so a String[] written that way
            // was read back as [ "[\"a\", \"b\"]" ]. Parse it as GeneralCodec.decode does; text that is not a valid array
            // literal (so never written by this class) keeps the single-element wrapping below.
            try {
                return N.valueOf(text, targetType);
            } catch (final ParsingException e) {
                // Not an array literal written by this class: read it as the array's single element, as before.
            }
        } else if (value instanceof final String text && targetType == Number.class) {
            // GeneralCodec stores a Number without a driver codec (BigInteger, AtomicLong, ...) held by a Number-typed property,
            // component or element as its text, as earlier versions stored every value of a Number-typed record component.
            // N.convert cannot create the abstract Number from text ("No public static method or constructor found in
            // java.lang.Number"), so every such document failed to read; parse the number instead.
            return (T) Numbers.createNumber(text);
        } else if (value != null && targetType == Number.class && !(value instanceof Number)) {
            // WHY: N.convert takes the text of any other value (a boolean, a date, a document, a list, an ObjectId) for the
            // abstract Number and failed with UnsupportedOperationException ("No public static method or constructor found in
            // java.lang.Number"), where a value that cannot be converted is documented to be rejected with this exception.
            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value
                    + " to java.lang.Number: only a number or its text is read as a Number");
        } else if (value instanceof final String text && targetType != null && isWrittenTextClass(targetType)) {
            // WHY: GeneralCodec writes such a value as its N.stringOf text ("09:00+09:00", "2020", "en_US", "{2}"), which N.convert
            // cannot read back (it returns the String itself: "Conversion returned java.lang.String"), so an entity with such a
            // property, a List<Year> element or a single value written through the codec registry could not be read back from a
            // Document. Parse it as GeneralCodec.decode does.
            checkTimeZoneTarget(targetType);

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

            return (T) parsed;
        } else if (value instanceof final Number number && targetType != null && isWrittenTextClass(targetType)) {
            // WHY: N.convert returns the text of a number requested as such a class ("Conversion returned java.lang.String"): a
            // Year stored as an int32, or a ZoneOffset as its total seconds, could not be read. Read those; any other number is
            // rejected naming the class.
            return (T) writtenTextClassOf(number, targetType);
        } else if (value instanceof final Map<?, ?> map && targetType != null && TimeZone.class.isAssignableFrom(targetType)) {
            // WHY: earlier versions wrote a TimeZone as the document of its accessor pairs (see GeneralCodec), which N.convert
            // maps onto the abstract TimeZone ("Can't create instance for abstract class"). Read the zone its id names.
            return (T) legacyTimeZone(map, targetType);
        } else if (value != null && targetType != null && isWrittenTextClass(targetType) && !targetType.isInstance(value)
                && !(value instanceof Date && targetType == OffsetTime.class)) {
            // Any other value of a class GeneralCodec writes as text (a boolean, a date, a list, a document, an ObjectId, a
            // Binary; a date requested as an OffsetTime is read in UTC above). WHY: N.convert failed with a misleading
            // exception that depended on the value's class, for a TimeZone even with a ParsingException ("Can't parse: true")
            // or an UnsupportedOperationException ("No all arguments constructor found in class: java.util.TimeZone"), where
            // a value that cannot be converted is documented to be rejected with an IllegalArgumentException.
            throw nonTextValue(value, targetType);
        } else if ((value instanceof BsonDocument && targetType == RawBsonDocument.class || value instanceof BsonArray && targetType == RawBsonArray.class)
                && !targetType.isInstance(value)) {
            // WHY: N.convert tried to create the immutable RawBsonDocument/RawBsonArray (no no-arg constructor) and failed with
            // "Not able to create instance", so a BsonDocument or BsonArray held by a Document (or a BsonDocument row) could not
            // be read as its raw form. Encode it as readRow encodes such a row.
            final RawBsonDocument raw = new RawBsonDocument(value instanceof final BsonDocument document ? document : new BsonDocument(_ID, (BsonArray) value),
                    BSON_DOCUMENT_CODEC);

            return (T) (value instanceof BsonDocument ? raw : raw.get(_ID));
        } else if (value != null && targetType != null && BsonValue.class.isAssignableFrom(targetType) && !targetType.isInstance(value)
                && !(value instanceof BsonValue)) {
            // A Document field holds a decoded Java value (a String, an Integer, ...), never the BsonString/BsonInt32 the driver
            // read; N.convert parsed it as the JSON of that bean-like class ("Can't parse: a") or returned it unconverted for
            // BsonValue. Encode it as a Document field holding it is written, which yields the BSON value itself. Not for a
            // BsonValue of another class (a BsonInt32 of a BsonDocument row requested as BsonInt64): it encodes as itself, so
            // this would reject what N.convert converts (MongoDB mixes int32 and int64 values of the same field).
            final BsonDocument holder = new BsonDocument();
            DOCUMENT_CODEC.encode(new BsonDocumentWriter(holder), new Document(_ID, value), DEFAULT_ENCODER_CONTEXT);
            final BsonValue bsonValue = holder.get(_ID);

            if (targetType.isInstance(bsonValue)) {
                return (T) bsonValue;
            } else if (bsonValue instanceof final BsonDocument document && targetType == RawBsonDocument.class) {
                // A document encodes as a BsonDocument; a RawBsonDocument (as readRow returns for that row type) holds its bytes.
                return (T) new RawBsonDocument(document, BSON_DOCUMENT_CODEC);
            } else if (bsonValue instanceof BsonArray && targetType == RawBsonArray.class) {
                // WHY: a list or array encodes as a BsonArray, so a RawBsonArray property, toList element or single result failed
                // with "it is stored as a BSON ARRAY" although readRow returns RawBsonArray rows. Built as toBsonArrayRow builds
                // one: a RawBsonDocument reads an array field as a RawBsonArray over its own bytes.
                return (T) new RawBsonDocument(holder, BSON_DOCUMENT_CODEC).get(_ID);
            } else if (bsonValue instanceof BsonNumber && BsonNumber.class.isAssignableFrom(targetType)) {
                // WHY: a field of ordinary Document rows mixes Integer and Long values (MongoDB stores int32 and int64 for one
                // field), so an Integer requested as BsonInt64 must convert as the BsonInt32 of a BsonDocument row does below.
                return N.convert(bsonValue, targetType);
            }

            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value + " to "
                    + ClassUtil.getCanonicalClassName(targetType) + ": it is stored as a BSON " + bsonValue.getBsonType());
        } else if (value instanceof final Map<?, ?> map && targetType != null && !targetType.isInstance(value) && isBsonValueClass(targetType)) {
            // N.convert maps an embedded document onto the bean-like accessors of Binary, Code, ... and failed deep inside
            // (a NullPointerException for Binary's null data) or built an empty value (Code{code=null} for {x: 1}). A document
            // holding only non-null values of the class's own properties ({code: "x"} as Code) converted, and still does.
            final CodeWithScope codeWithScope = legacyCodeWithScope(map, targetType);
            final Binary binary = codeWithScope == null ? legacyBinary(map, targetType) : null;

            if (codeWithScope != null) {
                return (T) codeWithScope;
            } else if (binary != null) {
                // WHY: a decoded legacy {type, data} document holds its data as a Binary (BSON binary), which N.convert could not
                // turn into the byte[] property, so such a document was rejected as a single value. Read it as GeneralCodec reads
                // it (the subtype signed or unsigned), as an instance of a user subclass when one can be built.
                final Object subclassValue = GeneralCodec.toBsonValueSubclass(binary, targetType);

                if (targetType.isInstance(subclassValue)) {
                    return (T) subclassValue;
                }

                throw new IllegalArgumentException("Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(targetType) + ": " + value);
            } else if (!isBsonValueBeanDocument(map, targetType)) {
                throw new IllegalArgumentException("Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(targetType) + ": " + value);
            }

            // Read as the embedded document of a bean property is read (as a Binary, Code or Symbol element, property or record
            // component holding it is), not by N.convert, which skips the binary-data normalization of a bean document.
            try {
                return toEntity((Map<String, Object>) value, targetType, propConversions(N.typeOf(targetType)), true);
            } catch (final RuntimeException e) {
                throw new IllegalArgumentException("Cannot convert an embedded document to " + ClassUtil.getCanonicalClassName(targetType) + ": " + value, e);
            }
        } else if (value != null && targetType != null && !targetType.isInstance(value) && isBsonValueClass(targetType)
                && !BsonValue.class.isAssignableFrom(targetType)) {
            // WHY: N.convert parses the text of any other value as the JSON of the bean-like properties of Binary, Code or Symbol:
            // an ObjectId _id or a String read as Binary (an _id-only document of a projection read into a Binary Dataset column
            // or single value) failed with the abacus ParsingException ("Can't parse: ..."), not the documented
            // IllegalArgumentException, "{}" or a BsonString became Code{code=null} or a null Symbol, and a ByteBuffer null.
            // (An embedded document is handled by the branch above.) Encode the value as a Document field holding it is written
            // and read that BSON value back as a Document field: it is of the requested class only when the value is stored as
            // one (a byte[], ByteBuffer or BsonBinary as Binary, a BsonJavaScript as Code, a BsonSymbol as Symbol).
            final BsonDocument holder = new BsonDocument();
            DOCUMENT_CODEC.encode(new BsonDocumentWriter(holder), new Document(_ID, value), DEFAULT_ENCODER_CONTEXT);
            final Object decoded = DOCUMENT_CODEC.decode(new BsonDocumentReader(holder), DEFAULT_DECODER_CONTEXT).get(_ID);
            // a user subclass of Binary, Code or Symbol (written as its superclass, see GeneralCodec): an instance of it when
            // one can be built from the decoded value
            final Object subclassValue = GeneralCodec.toBsonValueSubclass(decoded, targetType);

            if (targetType.isInstance(subclassValue)) {
                return (T) subclassValue;
            }

            throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value + " to "
                    + ClassUtil.getCanonicalClassName(targetType) + ": it is stored as a BSON " + holder.get(_ID).getBsonType());
        } else if (value instanceof Map && targetType != null && !targetType.isInstance(value) && !Modifier.isAbstract(targetType.getModifiers())
                && N.typeOf(targetType).isBean()) {
            // WHY: N.convert maps an embedded document onto a bean with Beans.mapToBean, without the rules every other read of a
            // document as a bean applies (toEntity): a List<Long> property kept the stored Integers, a LocalDate was read in the
            // JVM's zone instead of UTC, a byte[] property holding BSON binary failed, and a record's components were not
            // converted. Read it as the embedded document of a bean property is read. (Many BSON value classes, such as Binary,
            // Code or BsonInt64, do report a bean Type; they never reach this branch only because the BsonValue and
            // isBsonValueClass branches above catch them first. Map types report no bean Type and keep N.convert below.)
            return toEntity((Map<String, Object>) value, targetType, propConversions(N.typeOf(targetType)), true);
        } else if ((value instanceof Collection || value instanceof Object[]) && targetType != null && targetType.isArray()
                && !targetType.getComponentType().isPrimitive() && !targetType.isInstance(value)) {
            // The elements of an array requested as a whole (a projected array field read as Inner[] or LocalDate[], a record
            // component of such a type) are converted as those of an array property are: each embedded document into a bean as
            // above, a date in UTC, ... N.convert converted each element with the plain rules described for the bean above.
            final Object converted = toDeclaredType(value, N.typeOf(targetType));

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

            return targetType.isInstance(converted) ? (T) converted : N.convert(converted, targetType);
        } else if (value instanceof final String text && targetType != null && targetType.isArray() && !targetType.getComponentType().isPrimitive()
                && wrapsDateTimeValue(N.typeOf(targetType)) && !needsTypedWrap(N.typeOf(targetType))) {
            // text requested as an array of a date-time class (LocalDate[], Calendar[]): read by the rule every position of
            // such a type reads it by (N.convert parsed it as JSON only, so ISO date-time text failed)
            try {
                return (T) dateTimeCollectionOfText(text, N.typeOf(targetType), null);
            } catch (final DateTimeException e) {
                throw dateTimeFailure(value, targetType, e);
            }
        } else if (value != null && targetType != null && targetType.isArray() && !targetType.getComponentType().isPrimitive() && !targetType.isInstance(value)
                && (needsTypedWrap(N.typeOf(targetType)) || (value instanceof Date || value instanceof Number) && wrapsDateTimeValue(N.typeOf(targetType))
                        || value instanceof Map && isBeanRowType(targetType.getComponentType()) || targetType.getComponentType() == Number.class
                                && !(value instanceof String || value instanceof Number || value.getClass().isArray()))) {
            // WHY: N.convert wraps a single value (a document too) requested as an array by the component class alone, which
            // left it unconverted inside a component that binds its types: 5 as a LongList[] was {LongList[Integer 5]}, {k: 5}
            // as a LongMap[] kept the Integer. Convert it as an element of the array type and wrap that. (An array of an
            // ordinary component class, String[], Long[], Object[], keeps the regular conversion below.) So is a BSON date or a
            // number requested as an array of a date-time class: N.convert failed on a date (a ParsingException) and read a
            // number in the JVM's default time zone, where the element rule reads both in UTC (see wrapsDateTimeValue).
            // WHY an embedded document requested as an array of a bean class (Inner[]) too: N.convert mapped it onto the bean
            // with plain bean mapping, which skips toEntity's rules (a LocalDate inside came back in the JVM's zone, not in
            // UTC as the same document stored as a one-element array or read as Inner gives it). And a value of another class
            // requested as a Number[] (a boolean, a date, a document): N.convert failed with a ParsingException or the
            // NumberFormatException of its text, where it is rejected as a Number element is.
            final Type<?> arrayType = N.typeOf(targetType);

            if (wrapsWithoutEnd(arrayType)) {
                throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value + " to "
                        + arrayType.name() + ": a single value cannot be wrapped into a collection type whose element type is a collection type without end");
            }

            final Object element = toDeclaredElement(value, arrayType.elementType());

            if (targetType.getComponentType().isInstance(element)) {
                final Object[] array = N.newArray(targetType.getComponentType(), 1);
                array[0] = element;

                return (T) array;
            }

            return N.convert(element, targetType);
        } else if (value instanceof final String text && targetType != null && bindsDateTimeElements(N.typeOf(targetType))) {
            // WHY: text requested as a collection class that binds a date-time element type itself (LocalDates extends
            // ArrayList<LocalDate>) was wrapped whole as its one element below, so the JSON-array text earlier versions wrote
            // for one ("[\"2020-01-01\"]") and blank text failed to parse, where a LocalDate[] or a List<LocalDate> reads it.
            // Read by the same rule as those.
            try {
                return (T) dateTimeCollectionOfText(text, N.typeOf(targetType), null);
            } catch (final DateTimeException e) {
                throw dateTimeFailure(value, targetType, e);
            }
        } else if (value != null && targetType != null && !boundTypeArgumentsPool.get(targetType).isEmpty()) {
            // A container class binding its element or value type (LongList extends ArrayList<Long>): N.convert kept the decoded
            // Integers, as its Type reports Object type arguments. Convert the elements as for such a bean property. A single
            // value (the int32 field of a document read by toList as a LongList) is first wrapped by N.convert, which kept it as an
            // Integer element. A document requested as such a collection class is a single value too: kept as the map it is, it
            // was wrapped unconverted afterwards (a Document in a LongList).
            final boolean ofTargetKind = Map.class.isAssignableFrom(targetType) ? value instanceof Map : value instanceof Collection;
            final Object container = ofTargetKind ? value : N.convert(value, targetType);
            final Object converted = toDeclaredType(container, N.typeOf(targetType));

            return targetType.isInstance(converted) ? (T) converted : N.convert(converted, targetType);
        } else if (value != null && targetType == Decimal128.class && !(value instanceof Decimal128)) {
            // WHY: N.convert parses the text of any value that is not a number as a decimal and failed with a bare
            // NumberFormatException ("Character array is missing \"e\" notation exponential mark." for an ObjectId, also for a
            // number a Decimal128 cannot hold, such as 1E+7000), where the BSON value classes, Binary, Code and Symbol are
            // rejected with an IllegalArgumentException naming the value and the class. (A value requested as another Java
            // number class, such as BigDecimal, Long or Integer, still fails with the NumberFormatException of that conversion.)
            // A numeric BsonValue or BsonString (of a BsonDocument row) is read as its number or text: its own toString text
            // ("BsonDecimal128{value=2}") is no number.
            final Object number = value instanceof final BsonDecimal128 decimal ? decimal.getValue()
                    : value instanceof final BsonInt32 int32 ? (Object) int32.getValue()
                            : value instanceof final BsonInt64 int64 ? (Object) int64.getValue()
                                    : value instanceof final BsonDouble bsonDouble ? (Object) bsonDouble.getValue()
                                            : value instanceof final BsonString string ? string.getValue() : value;

            try {
                return number instanceof Decimal128 ? (T) number : N.convert(number, targetType);
            } catch (final NumberFormatException e) {
                throw new IllegalArgumentException("Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value + " to "
                        + ClassUtil.getCanonicalClassName(targetType) + ": not a decimal number a Decimal128 can hold (" + e.getMessage() + ")", e);
            }
        }

        try {
            return N.convert(value, targetType);
        } catch (final DateTimeException e) {
            // WHY: a value that cannot be read as a java.time class (the text "abc" as a LocalDate, true as a ZonedDateTime)
            // failed with a bare DateTimeParseException, not the documented IllegalArgumentException that the same value
            // gets in a positional row or from the codec.
            throw dateTimeFailure(value, targetType, e);
        }
    }

    /**
     * Returns the {@link IllegalArgumentException} rejecting {@code value}, which cannot be read as the date-time class (or an
     * array or collection of one) {@code targetType}, with the {@link DateTimeException} of that conversion as its cause.
     */
    private static IllegalArgumentException dateTimeFailure(final Object value, final Class<?> targetType, final DateTimeException e) {
        return new IllegalArgumentException("Cannot convert " + (value == null ? "null" : ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value)
                + " to " + ClassUtil.getCanonicalClassName(targetType) + ": " + e.getMessage(), e);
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

        final Object id = map.get(_ID) instanceof String ? map.get(_ID) : map.get("ID");

        if (!(id instanceof String) || !map.containsKey("rawOffset")) {
            throw new IllegalArgumentException(
                    "Cannot convert an embedded document to java.util.TimeZone: it is no {rawOffset, _id} or {rawOffset, ID} document of a time zone: " + map);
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
        checkTimeZoneTarget(targetType);

        final String prefix = "Cannot convert " + ClassUtil.getCanonicalClassName(number.getClass()) + " value " + number + " to "
                + ClassUtil.getCanonicalClassName(targetType);

        if ((targetType == Year.class || targetType == ZoneOffset.class)
                && (number instanceof Integer || number instanceof Long || number instanceof Short || number instanceof Byte || number instanceof BigInteger
                        || number instanceof java.util.concurrent.atomic.AtomicInteger || number instanceof java.util.concurrent.atomic.AtomicLong)) {
            try {
                final int n = number instanceof final BigInteger big ? big.intValueExact() : Math.toIntExact(number.longValue());

                return targetType == Year.class ? Year.of(n) : ZoneOffset.ofTotalSeconds(n);
            } catch (final ArithmeticException | DateTimeException e) {
                throw new IllegalArgumentException(prefix + ": out of the range of a " + targetType.getSimpleName() + " (" + e.getMessage() + ")", e);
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
        return new IllegalArgumentException(
                "Cannot convert " + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value + " to " + ClassUtil.getCanonicalClassName(targetType)
                        + ": only " + (targetType == Year.class || targetType == ZoneOffset.class ? "an integral number or text" : "text") + " is read as "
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

    /**
     * Tells whether {@code type} is a collection or object array type whose element type reads a number in UTC
     * ({@link #readsNumberInUtc(Type)}): {@code List<LocalDate>}, {@code Calendar[]}, {@code Set<Optional<ZonedDateTime>>}.
     */
    private static boolean hasUtcNumberElements(final Type<?> type) {
        final Type<?> elementType = type.isObjectArray() ? type.elementType()
                : type.isCollection() && type.parameterTypes().size() == 1 ? type.parameterTypes().get(0) : null;

        return elementType != null && readsNumberInUtc(elementType);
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
     * implementations and bean rows may be mixed. A map target creates every row's map with one factory: when the first
     * non-null row is a Document, {@link IntFunctions#ofMap(Class)} with the row's size, including registered map
     * creators, as for a Document result; otherwise {@code N.newMap(Class)}, as for other rows. For an immutable map type (such
     * as {@code ImmutableMap}), whose factory creates a mutable map, each filled map is then converted to that type. A map class
     * that binds its key and value types itself ({@code LongMap extends LinkedHashMap<String, Long>}, an {@code @Entity} map
     * subclass too; see the {@link MongoDBBase class description} for generic classes and inner classes of parameterized
     * types) holds each row's keys and values converted to them, as {@link #readRow(Document, Class)} converts them; a
     * value that cannot be converted fails with the exception of that conversion (a {@link NumberFormatException} for the text
     * {@code "x"} of a {@code LongMap}). A
     * {@link BsonDocument} or {@link RawBsonDocument} target receives each row encoded through this class's codec registry,
     * as {@link #readRow(Document, Class)} does.</p>
     *
     * <p>When the rows are documents (maps), an object-array or {@link Collection} {@code rowType} is a single-value target like
     * a scalar one: each row's sole non-{@code _id} field (or its {@code _id}) is converted to it, so a projected BSON array
     * field reads into a {@code String[]} or {@code List} (into a collection class that binds its element type, such as
     * {@code LongList extends ArrayList<Long>}, with each element converted to that type), and a row with several non-{@code _id} fields is rejected with
     * {@link IllegalArgumentException}. {@link #stream(MongoCursor, Class)} instead returns the field values of each document
     * positionally for such a type ({@code {_id: 7, a: 1}} as {@code [7, 1]}). Other rows must already be instances of such a
     * {@code rowType}. A BSON value type with bean-like accessors ({@link Binary}, {@link Code}, {@link Symbol} or a
     * {@link BsonValue} that is neither a document nor an array) is a single-value target as well, not a bean.</p>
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
     *         collection or array result requested as a scalar type, or a map result with a {@code null} field value requested as a map
     *         type that rejects it, such as {@code ConcurrentHashMap})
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
            throws IllegalArgumentException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        N.checkArgNotNull(findIterable, cs.findIterable);
        N.checkArgNotNull(rowType, cs.rowType);

        // Convert rows as the cursor yields them: fetching everything with into(...) first held every fetched
        // Document and its converted row at the same time, about twice the result's memory.
        final RowListCollector collector = new RowListCollector(rowType);

        try (CursorScope<?> scope = new CursorScope<>(findIterable.iterator())) {
            final MongoCursor<?> cursor = scope.cursor;

            while (cursor.hasNext()) {
                collector.accept(cursor.next());
            }
        }

        return (List<T>) collector.finish();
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
     * Holds a cursor for a try-with-resources block that closes it through {@link #closeCursor(MongoCursor)}, so the block
     * keeps the try-with-resources semantics (a close failure propagates, or is suppressed onto the block's own failure).
     *
     * @param <T> the row type of the cursor
     */
    static final class CursorScope<T> implements AutoCloseable {
        /** The cursor, possibly {@code null} (then nothing is closed, as with a {@code null} resource). */
        final MongoCursor<T> cursor;

        CursorScope(final MongoCursor<T> cursor) {
            this.cursor = cursor;
        }

        @Override
        public void close() {
            closeCursor(cursor);
        }
    }

    /**
     * Fetches every row of {@code iterable} into a new list, exactly as {@code iterable.into(new ArrayList<>())} does (the
     * driver iterates {@code iterable.iterator()} in a try-with-resources block), but closes the cursor through
     * {@link #closeCursor(MongoCursor)}.
     *
     * @param <T> the row type
     * @param iterable the iterable to drain
     * @return the fetched rows
     */
    static <T> List<T> fetchAll(final MongoIterable<T> iterable) {
        final List<T> rows = new ArrayList<>();

        try (CursorScope<T> scope = new CursorScope<>(iterable.iterator())) {
            final MongoCursor<T> cursor = scope.cursor;

            while (cursor.hasNext()) {
                rows.add(cursor.next());
            }
        }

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
     * throws the first failure in row order. For a single-value target read from Map rows, every row is validated
     * before any value is used, so a validation failure wins over a conversion failure; the value field is the
     * first one found in any row, so earlier {@code _id}-only rows stay pending until it is found (or {@code _id} is
     * used when no row has one).</p>
     */
    private static final class RowListCollector {
        private static final int AS_IS = 0;
        private static final int BEAN_OR_MAP = 1;
        private static final int SCALAR_FROM_MAP = 2;
        private static final int SCALAR = 3;
        private static final int NOT_CONVERTIBLE = 4;

        private final Class<Object> rowType;
        private final Type<Object> targetType;
        private final List<Object> rows = new ArrayList<>();
        private int mode = AS_IS;
        private Object firstNonNull;
        private PropConversions conversions;
        private IntFunction<? extends Map<String, Object>> mapFactory;
        /** SCALAR_FROM_MAP: the projected value field, once a row has one (may itself be null for a null-keyed Map). */
        private String propName = NO_SINGLE_VALUE_PROP;
        // SCALAR_FROM_MAP: the first non-Map row, multi-field row or inconsistent value field.
        private RuntimeException validationFailure;
        // The first failure choosing or applying the conversion.
        private RuntimeException failure;

        @SuppressWarnings("unchecked")
        RowListCollector(final Class<?> rowType) {
            this.rowType = (Class<Object>) rowType;
            this.targetType = N.typeOf(this.rowType);
        }

        void accept(final Object row) {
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
                    convertFromMap(i);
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

        @SuppressWarnings({ "rawtypes", "unchecked" })
        private void startConversion() {
            try {
                // A BSON value type (Binary, Code, ...) is a single-value target although its Type reports a bean, as in readRow.
                // (So is a TimeZone, see isBeanRowType.)
                if (isBeanRowType(rowType) || targetType.isMap()) {
                    conversions = targetType.isBean() ? propConversions(targetType) : null;
                    // One map factory per result, chosen by the first non-null row: a Document result keeps its size-aware
                    // creators for every row, and other results their supplier, so a mixed result is not built two ways.
                    final Class<Map> mapType = (Class<Map>) (Class<?>) rowType;
                    mapFactory = !targetType.isMap() || BsonDocument.class.isAssignableFrom(rowType) ? null
                            : firstNonNull instanceof Document ? IntFunctions.ofMap(mapType) : size -> N.newMap(mapType);
                    mode = BEAN_OR_MAP;
                } else if (firstNonNull instanceof Map) {
                    mode = SCALAR_FROM_MAP;
                } else if (targetType.isObjectArray() || targetType.isCollection() || !isScalarRow(firstNonNull)) {
                    mode = NOT_CONVERTIBLE;
                    // Name the row that just started the conversion (the last one kept): when the first non-null row is already a
                    // rowType instance (a Code for Code.class, a List for List.class), naming it reported a row of the requested
                    // type as the one that "cannot be converted" instead of the later row that is not of that type.
                    failure = new IllegalArgumentException(
                            "Cannot convert document: " + rows.get(rows.size() - 1) + " to class: " + ClassUtil.getCanonicalClassName(rowType));
                } else {
                    mode = SCALAR;
                }
            } catch (final RuntimeException e) {
                mode = NOT_CONVERTIBLE;
                failure = e;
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

                validate(row);

                if (validationFailure == null && propName != NO_SINGLE_VALUE_PROP) {
                    // The value field was just found: the rows before this one were all pending.
                    for (int i = pending ? 0 : index; i <= index && failure == null; i++) {
                        convertFromMap(i);
                    }
                }

                return;
            }

            try {
                if (row != null) {
                    rows.set(index, mode == BEAN_OR_MAP ? convertBeanOrMapRow(row) : convertScalarRow(row));
                }
            } catch (final RuntimeException e) {
                failure = e;
            }
        }

        @SuppressWarnings("unchecked")
        private Object convertBeanOrMapRow(final Object row) {
            // A MongoIterable may contain different Map implementations. Dispatch each row independently;
            // choosing the Document branch from the first row made later maps fail a cast.
            if (mapFactory == null && targetType.isMap()) {
                // A BsonDocument row type holds BsonValues: see toBsonDocumentRow.
                return toBsonDocumentRow(row instanceof final Map<?, ?> map ? map : Beans.beanToMap(row), rowType);
            } else if (targetType.isMap() && row instanceof final Map<?, ?> map) {
                final Map<Object, Object> rowMap = (Map<Object, Object>) (Map<?, ?>) mapFactory.apply(map.size());

                putRowValues(rowMap, map);

                return asBoundMapRow(rowMap);
            } else if (targetType.isMap()) {
                return asBoundMapRow(Beans.beanToMap(row, mapFactory));
            } else if (row instanceof Map) {
                // Normalize map keys before resolving _id: identity or comparator-based maps otherwise
                // change field lookup semantics and may lose or overwrite the entity's identifier.
                final Document document = row instanceof final Document doc ? doc : new Document((Map<String, Object>) row);
                return toEntity(document, rowType, conversions, false);
            } else {
                return Beans.copyAs(row, rowType);
            }
        }

        /**
         * Returns the new row map as {@code rowType}, with its values converted to the value type a map class binding it
         * declares (LongMap extends LinkedHashMap&lt;String, Long&gt;, an @Entity Map subclass too), as readRow converts them.
         * WHY: toList/list kept the decoded Integers of a LongMap row, which readRow and stream converted to Long.
         */
        private Object asBoundMapRow(final Map<?, ?> rowMap) {
            return asRowType(boundTypeArgumentsPool.get(rowType).isEmpty() ? rowMap : toDeclaredType(rowMap, targetType), rowType);
        }

        private Object convertScalarRow(final Object row) {
            // Scalar rows (e.g. from a typed distinct/aggregate iterable) whose Java type differs from the requested
            // one: convert each row on its own, as MongoDB freely mixes BSON types (int32/int64) for the same field.
            if (!isScalarRow(row)) {
                throw new IllegalArgumentException("Cannot convert document: " + row + " to class: " + ClassUtil.getCanonicalClassName(rowType));
            }

            return convertBsonValue(row, rowType);
        }

        @SuppressWarnings("unchecked")
        private void validate(final Object row) {
            if (validationFailure != null) {
                return;
            }

            // The first row alone is not sufficient validation: aggregation/find results can have
            // heterogeneous shapes. Silently extracting one of several projected fields loses data.
            try {
                if (row != null && !(row instanceof Map)) {
                    throw new IllegalArgumentException("Cannot convert document: " + row + " to class: " + ClassUtil.getCanonicalClassName(rowType));
                }

                if (row instanceof Map) {
                    final String rowPropName = singleValuePropName((Map<String, Object>) row, rowType);

                    if (rowPropName != NO_SINGLE_VALUE_PROP) {
                        if (propName == NO_SINGLE_VALUE_PROP) {
                            propName = rowPropName;
                        } else if (!Objects.equals(propName, rowPropName)) {
                            throw new IllegalArgumentException("Cannot convert documents with inconsistent scalar fields '" + propName + "' and '" + rowPropName
                                    + "' to class: " + ClassUtil.getCanonicalClassName(rowType));
                        }
                    }
                }
            } catch (final RuntimeException e) {
                validationFailure = e;
            }
        }

        @SuppressWarnings("unchecked")
        private void convertFromMap(final int index) {
            final Object row = rows.get(index);

            if (row == null) {
                return;
            }

            // Decide per row, not from one sample value: MongoDB freely mixes BSON types for the same field
            // (e.g. int32 and int64), so a later Integer must still be converted for a Long target.
            try {
                final Object value = ((Map<String, Object>) row).get(propName);

                rows.set(index, value != null && rowType.isInstance(value) ? value : convertBsonValue(value, rowType));
            } catch (final RuntimeException e) {
                failure = e;
            }
        }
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
     *       naming its field (an overflow keeps its {@link ArithmeticException}, and a conversion the target class does not
     *       support at all, such as an embedded document of a {@code Number[]} row, the {@link UnsupportedOperationException}
     *       of that conversion). To read the elements of a single array field as the row, use {@link #toList(MongoIterable, Class)}.</li>
     *   <li>{@link BsonArray} or {@link RawBsonArray} &rarr; the row's values encoded through this class's codec registry (as when
     *       they are written); another {@code BsonArray} subclass is rejected with {@link IllegalArgumentException}.</li>
     *   <li>Another {@link Collection} type &rarr; a new collection of that type containing the row's values (an
     *       {@code ArrayBlockingQueue} with the row's size, at least 1, as its capacity). A collection class that binds its
     *       element type itself ({@code LongList extends ArrayList<Long>}, {@code LongSet extends TreeSet<Long>}; also a generic
     *       class for what it fixes without its type parameters, {@code Fixed<T> extends ArrayList<Long>}, and a subclass of an
     *       inner class of a parameterized enclosing type, see the {@link MongoDBBase class description}) receives
     *       each value converted to that type before it is added (so a sorted one also accepts the int32 and int64 values
     *       MongoDB mixes for one field); a value that cannot be converted fails with the exception of that conversion (a
     *       {@link NumberFormatException} for the text {@code "x"} of a {@code LongSet}).</li>
     *   <li>{@link BsonDocument} or {@link RawBsonDocument} &rarr; the row encoded through this class's codec registry (as when
     *       it is written); another {@code BsonDocument} subclass is rejected with {@link IllegalArgumentException}.</li>
     *   <li>A {@link Map} type &rarr; a new map of that type holding the row's fields, created as by {@link #toMap(Document, IntFunction)}
     *       with {@code IntFunctions.ofMap(rowType)} (but a {@code null} field value the map rejects is reported with
     *       {@link IllegalArgumentException}, see below). A map class that binds its key and value types itself
     *       ({@code LongMap extends LinkedHashMap<String, Long>}, an {@code @Entity} map subclass too; a generic class for what
     *       it fixes without its type parameters, see the {@link MongoDBBase class description}) holds the row's keys and
     *       values converted to them, a value that cannot be converted failing with the exception of that conversion. For an
     *       immutable collection or map type (such as {@code ImmutableList} or {@code ImmutableMap}) the filled collection or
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
     *         cannot compare, for example), if a bean {@code
     *         rowType} cannot be populated from the row, if a scalar target is requested for a row with multiple non-{@code _id} fields, if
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
    @SuppressWarnings("rawtypes")
    protected static <T> T readRow(final Document row, final Class<T> rowType) throws IllegalArgumentException, ArrayStoreException, RuntimeException {
        if (row == null) {
            return rowType == null ? null : N.defaultValueOf(rowType);
        }

        final Type<?> targetType = rowType == null ? null : N.typeOf(rowType);
        final int columnCount = row.size();

        if (targetType == null || targetType.isObjectArray()) {
            final Class<?> componentType = rowType == null ? Object.class : rowType.getComponentType();
            final Object[] a = rowType == null ? new Object[columnCount] : N.newArray(componentType, columnCount);
            int idx = 0;

            for (final Map.Entry<String, Object> entry : row.entrySet()) {
                final Object value = entry.getValue();

                // WHY: each positional value used to be stored as it was decoded, so any typed array row failed with
                // ArrayStoreException unless every field already held its component class: a BSON date in a ZonedDateTime[] or
                // LocalDate[], an int32 in a Long[], an ObjectId _id in a String[], an embedded document in a bean array. Convert
                // it as a single value of the component type is converted (a date in UTC, a document into a bean, ...).
                a[idx++] = value == null || componentType.isInstance(value) ? value : toPositionalValue(entry.getKey(), value, componentType);
            }

            return (T) a;
        } else if (BsonArray.class.isAssignableFrom(rowType)) {
            return (T) toBsonArrayRow(row, rowType);
        } else if (targetType.isCollection()) {
            // WHY: N.newCollection needs a no-argument constructor, which ArrayBlockingQueue lacks, so a document read as one always
            // failed with "Not able to create instance"; it is sized to the row, as the Cassandra and DynamoDB row readers do.
            final Collection<Object> c = rowType == ArrayBlockingQueue.class ? new ArrayBlockingQueue<>(Math.max(1, columnCount))
                    : N.newCollection((Class<Collection>) rowType);

            // a collection class binding its element type (LongList extends ArrayList<Long>): the values converted to it
            // WHY before they are added: a sorted collection class (LongSet extends TreeSet<Long>, a ConcurrentSkipListSet or
            // PriorityQueue subclass) compares each value it receives, and the int32 Integer and int64 Long MongoDB mixes for
            // such values cannot be compared, so {a: 1, b: 2L} was rejected before its values were converted to Long.
            final List<Type<?>> bound = boundTypeArgumentsPool.get(rowType);
            final Type<?> elementType = bound.size() == 1 ? bound.get(0) : null;
            final java.lang.reflect.Type elementReflectType = elementType == null ? null : boundReflectArgument(rowType, 0);

            for (final Map.Entry<String, Object> entry : row.entrySet()) {
                addRowValue(c, entry.getKey(), elementType == null ? entry.getValue() : toDeclaredElement(entry.getValue(), elementType, elementReflectType));
            }

            return (T) asRowType(c, rowType);
        } else if (BsonDocument.class.isAssignableFrom(rowType)) {
            return (T) toBsonDocumentRow(row, rowType);
        } else if (targetType.isMap()) {
            final Map<Object, Object> map = (Map<Object, Object>) IntFunctions.ofMap((Class<Map>) rowType).apply(columnCount);

            putRowValues(map, row);

            // a map class binding its value type (LongMap extends LinkedHashMap<String, Long>, an @Entity Map subclass too): the
            // values converted to it, as for such a bean property (see boundTypeArguments)
            return (T) asRowType(boundTypeArgumentsPool.get(rowType).isEmpty() ? map : toDeclaredType(map, targetType), rowType);
        } else if (isBeanRowType(rowType)) {
            // Not for Binary, Code, ... (Beans.isBeanClass is true for them): mapped as a bean of the row's fields, a Code came
            // back as Code{code=null} and a Binary failed with a NullPointerException, instead of the field's own value.
            // Nor for TimeZone, a value read from its id (mapped as a bean it failed: the class is abstract).
            return toEntity(row, rowType);
        } else {
            final String propName = singleValuePropName(row, rowType);

            return convertBsonValue(row.get(propName == NO_SINGLE_VALUE_PROP ? _ID : propName), rowType);
        }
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
            // WHY: a bare "Text '[1700000000000]' could not be parsed", "not a valid Long" or "Can't parse: 65530f..." (an
            // ObjectId _id read as a bean, an Integer as a Map) did not say that the row is read positionally, or which field did
            // not fit. An overflow (ArithmeticException) keeps its documented type.
            throw new IllegalArgumentException("Field (" + name + ", " + value + ") cannot be converted to the component type "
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
            // WHY: a bare NullPointerException or ClassCastException does not say which field the requested row type rejected (as
            // in the Cassandra, DynamoDB and BigQuery row readers).
            throw new IllegalArgumentException(
                    "Field (" + name + ", " + value + ") is not accepted by the row collection " + ClassUtil.getCanonicalClassName(c.getClass()), e);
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
            // WHY: as in addRowValue; a ClassCastException (a TreeMap row with incompatible keys) keeps its documented type.
            throw new IllegalArgumentException(
                    "Field (" + name + ", " + value + ") is not accepted by the row map " + ClassUtil.getCanonicalClassName(map.getClass()), e);
        }
    }

    /**
     * Copies the fields of {@code row} into the new row map {@code map} with {@link Map#putAll(Map)}.
     *
     * @throws IllegalArgumentException if {@code map} rejects a {@code null} key or value (see
     *         {@link #putRowValue(Map, Object, Object)}), naming the field, with the map's exception as the cause
     */
    private static void putRowValues(final Map<Object, Object> map, final Map<?, ?> row) throws IllegalArgumentException {
        try {
            // WHY putAll, not a put per field: the requested map type keeps its own copy semantics, as before (BasicDBObject turns
            // each key into its String form, a HashMap subclass's putAll does not go through its put).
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
     * @throws IllegalArgumentException if the row contains multiple projected value fields
     */
    private static String singleValuePropName(final Map<String, Object> row, final Class<?> rowType) throws IllegalArgumentException {
        String propName = NO_SINGLE_VALUE_PROP;

        for (final String candidate : row.keySet()) {
            if (!_ID.equals(candidate)) {
                if (propName != NO_SINGLE_VALUE_PROP) {
                    throw new IllegalArgumentException("Cannot convert document with multiple non-_id fields to single-value type "
                            + ClassUtil.getCanonicalClassName(rowType) + ": " + row);
                }

                propName = candidate;
            }
        }

        return propName;
    }

    /**
     * Returns {@code true} when {@code row} is a single value (not a bean, map, collection or object array)
     * that can be converted to a scalar target type as a whole.
     */
    private static boolean isScalarRow(final Object row) {
        if (row instanceof Binary) {
            // Binary has bean-like accessors but is a BSON scalar that convertBsonValue handles explicitly.
            // WHY not isBsonValueType: convertBsonValue does not unwrap Code, Symbol or a BsonValue (a BsonString read as a
            // String became the JSON text {"value": "x"}, a BsonInt32 read as an Integer threw NumberFormatException), so
            // such a row stays "not convertible" and is rejected with the clear IllegalArgumentException.
            return true;
        }

        final Type<?> rowType = N.typeOf(row.getClass());

        return !(rowType.isBean() || rowType.isMap() || rowType.isCollection() || rowType.isObjectArray());
    }

    /**
     * Returns {@code true} when {@code rowType} is read as a bean: a bean {@code Type} that is not a BSON value class such as
     * {@link Binary}, nor {@link TimeZone} or a subclass of it, which is a single value read from its id like the BSON value
     * classes (its bean {@code Type} of the accessor pairs {@code getID}/{@code setID} and
     * {@code getRawOffset}/{@code setRawOffset} cannot be instantiated: a document read as a {@code TimeZone} bean failed with
     * "Can't create instance for abstract class", as a {@code SimpleTimeZone} one with "No all arguments constructor found").
     */
    private static boolean isBeanRowType(final Class<?> rowType) {
        return N.typeOf(rowType).isBean() && !isBsonValueClass(rowType) && !TimeZone.class.isAssignableFrom(rowType);
    }

    /**
     * Returns {@code true} when {@code row} is a bean whose properties can be read with {@code Beans.beanToMap} or
     * {@code Beans.copyAs}: a {@link Beans#isBeanClass(Class) bean class} instance that is neither a {@link Map} nor a BSON value type.
     * {@code Beans.isBeanClass} is true for {@link Binary}, {@link Code}, {@link Symbol} and {@link BsonValue} classes such as
     * {@code BsonBinary} or {@code BsonString} (they have getters), but such a value is a single scalar: reading it as a bean
     * turned a {@code Binary} row into a {@code {type: 0, data: [...]}} map, or copied it into an empty target bean.
     */
    private static boolean isBeanRow(final Object row) {
        return !(row instanceof Map) && !isBsonValueType(row) && Beans.isBeanClass(row.getClass());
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
     * Returns {@code container}, a map or collection just filled for a row of {@code rowType}, as an instance of {@code rowType}.
     *
     * <p><b>WHY:</b> for an immutable row type ({@code ImmutableMap}, {@code ImmutableSortedMap}, {@code ImmutableList},
     * {@code ImmutableSet}, ...) the map and collection factories create a mutable {@code HashMap}, {@code TreeMap},
     * {@code ArrayList} or {@code HashSet}, which was returned as it was: a {@code List<ImmutableMap>} held {@code HashMap}s
     * and failed with {@code ClassCastException} only where the caller read a row. {@code N.convert} wraps the filled
     * container as the requested type and keeps its values; a container that it cannot turn into the row type (an
     * {@code EnumMap} row type, whose keys must be enums, or an {@code AbstractQueue}) now fails with
     * {@code IllegalArgumentException} instead of being returned as a row of another class (a {@code HashMap} or
     * {@code LinkedList}).</p>
     */
    private static Object asRowType(final Object container, final Class<?> rowType) {
        return rowType.isInstance(container) ? container : N.convert(container, rowType);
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
    @SuppressWarnings("unchecked")
    private static Object toBsonDocumentRow(final Map<?, ?> row, final Class<?> rowType) throws IllegalArgumentException, CodecConfigurationException {
        final Document doc = row instanceof final Document d ? d : new Document((Map<String, Object>) row);

        if (rowType == BsonDocument.class) {
            final BsonDocument result = new BsonDocument();
            DOCUMENT_CODEC.encode(new BsonDocumentWriter(result), doc, DEFAULT_ENCODER_CONTEXT);
            return result;
        } else if (rowType == RawBsonDocument.class) {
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
            final BsonDocument result = new BsonDocument();
            DOCUMENT_CODEC.encode(new BsonDocumentWriter(result), holder, DEFAULT_ENCODER_CONTEXT);
            return result.get(_ID);
        } else if (rowType == RawBsonArray.class) {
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
        if (map.isEmpty() || BsonValue.class.isAssignableFrom(targetType)) {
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
     * Returns the row the Dataset should read for a scalar position in {@code extractData}: any row other than a BSON value
     * type is returned as-is, while a {@link #isBsonValueType(Object) BSON value} is wrapped as the one-column map
     * {@code {<column>: value}}. The Dataset reads a scalar row into its single column, but {@code Beans.isBeanClass} is true
     * for {@link Binary}, {@link Code}, {@link Symbol} and the {@link BsonValue} classes, so passed as-is such a value would be
     * read as a bean of its own properties and leave the column {@code null}.
     *
     * @param row a non-null row
     * @param selectPropNames the selected column names, or null/empty when they are taken from {@code firstRow}
     * @param firstRow the first non-null row, whose keys or bean properties name the columns when {@code selectPropNames} is empty
     * @return {@code row}, or the one-column map holding a BSON value row
     * @throws IllegalArgumentException if {@code row} is a BSON value and the Dataset has more (or fewer) than one column, as for any
     *         other scalar row
     */
    private static Object asDatasetRow(final Object row, final Collection<String> selectPropNames, final Object firstRow) throws IllegalArgumentException {
        return isBsonValueType(row) ? asSingleColumnRow(row, selectPropNames, firstRow) : row;
    }

    /**
     * Returns the one-column map {@code {<column>: row}} holding {@code row} as the single cell of a Dataset row, the column
     * being the sole selected one or, without {@code selectPropNames}, the sole key or bean property of {@code firstRow}.
     *
     * @param row the cell value, possibly {@code null} (a {@code null} field value of a single-cell or BSON value row type)
     * @throws IllegalArgumentException if the Dataset has more (or fewer) than one column
     */
    private static Object asSingleColumnRow(final Object row, final Collection<String> selectPropNames, final Object firstRow) throws IllegalArgumentException {
        final Collection<String> columnNames = N.notEmpty(selectPropNames) ? selectPropNames
                : firstRow instanceof final Map<?, ?> map ? (Collection<String>) map.keySet()
                        : isBeanRow(firstRow) ? Beans.getPropNameList(firstRow.getClass()) : null;
        final String valueClassName = row == null ? "null" : ClassUtil.getCanonicalClassName(row.getClass());

        if (columnNames == null) {
            throw new IllegalArgumentException(
                    "Cannot read a single " + valueClassName + " value without selectPropNames: a scalar row needs exactly one selected column");
        } else if (columnNames.size() != 1) {
            throw new IllegalArgumentException(
                    "Cannot read a single " + valueClassName + " value against the columns " + columnNames + ": a scalar row needs exactly one column");
        }

        return new Document(columnNames.iterator().next(), row);
    }

    /**
     * Reads a Map row of {@code extractData} for a row type that is no single-value row type (see
     * {@link #readsSingleValueRows(Class, List)}): a bean, an array or collection, or a scalar type such as {@code String}
     * or {@code Integer}. For an array, collection or scalar row type with {@code selectPropNames}, the row is first reduced to
     * the selected fields, in their order (a missing one as {@code null}, a dotted name read through the embedded documents,
     * see {@link #selectedValue(Map, String)}); the row is then read by {@link #readRow(Document, Class)} (a bean by
     * {@link #toEntity(Document, Class)}, an array or collection row positionally, a scalar row type as the value of the
     * row's sole field). A {@code null} result stays a {@code null} row. A BSON value read for a scalar row type (a
     * {@code BsonTimestamp} as a {@code Comparable}), and an embedded document or array read as one, is the single cell of
     * its row (see {@link #asSingleColumnRow(Object, Collection, Object)}): passed as it is, the Dataset read it as a bean of
     * its own accessors or as a row of its own keys or elements; any other result is the row as it is.
     *
     * @param row the row to read, possibly {@code null}
     * @param rowType the requested row type
     * @param selectPropNames the selected column names, or null/empty when they are taken from {@code firstRow}
     * @param firstRow the first non-null row of the result
     * @return the row for the Dataset
     * @throws IllegalArgumentException if the row cannot be read as {@code rowType}, or a BSON value, embedded document or array
     *         read from it does not fit a single column
     */
    private static Object readDatasetRow(final Document row, final Class<?> rowType, final Collection<String> selectPropNames, final Object firstRow)
            throws IllegalArgumentException {
        Document source = row;

        // Duplicated names, and a Set row type with more than one selected column, are rejected up front by extractData.
        if (row != null && N.notEmpty(selectPropNames) && !Map.class.isAssignableFrom(rowType) && !isBeanRowType(rowType)) {
            // WHY: readRow places a document's fields positionally in the document's own key order, so a positional row was
            // matched to selectPropNames by position (columns silently swapped for {a, b} selected as [b, a]) and failed when
            // fewer names were selected than the document has fields; and a scalar row type read the document's sole field
            // whatever its name (a {zip: 9} row as 9 in the selected "age" column), or rejected a document with more fields than
            // the one selected. Read the selected fields, in their order (a missing one as null), as the row.
            source = new Document();

            for (final String propName : selectPropNames) {
                source.put(propName, selectedValue(row, propName));
            }
        }

        final Object value = readRow(source, rowType);

        if (value == null) {
            return null;
        } else if (isSingleCellRowType(rowType) && (value instanceof Map || value instanceof Collection || value instanceof Object[])) {
            // WHY: the Dataset read an embedded document (a Map) as a row of its own keys and a list as a positional row: the
            // single cell holds the whole value.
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
     * <p><b>WHY any row, not the first one:</b> the rows are in memory, and deciding by the first one made the result depend
     * on their order: {@code [BasicDBObject{a: 1, b: 2}, Document{a: 2}]} gave the columns {@code [a, b]} while the reverse
     * order was rejected, and {@code [99, Document{a: 1}]} was rejected while the reverse order gave the column {@code a}.</p>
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
     * <p><b>WHY one rule for every row:</b> the column was named by the first row's fields, and every later Map row was cut
     * down to them: a later row holding another or a second field ({@code {b: 4}} after {@code {a: 1}}, {@code {_id: 2, a: 5}}
     * after {@code {_id: 1}}, {@code {a: 2, b: 3}}) silently lost it, an empty or {@code null} first row failed the whole
     * result, a non-Map first row (an instance of the row type) left later documents unconverted, and the result depended
     * on the order of the documents.</p>
     *
     * @throws IllegalArgumentException as stated above, or if a selected name is {@code null}
     * @throws ClassCastException if a Map row's field name that names the column is no {@code String}
     * @throws CodecConfigurationException if a value requested as a BSON value class has no usable codec
     */
    @SuppressWarnings("unchecked")
    private static Dataset extractSingleValueData(final Collection<String> selectPropNames, final List<?> rowList, final Class<?> rowType)
            throws IllegalArgumentException, ClassCastException {
        final boolean selected = N.notEmpty(selectPropNames);

        if (selected && selectPropNames.size() > 1) {
            final List<Object> rows = new ArrayList<>(rowList.size());

            for (final Object row : rowList) {
                if (row instanceof final Map<?, ?> map) {
                    final Document source = new Document();

                    for (final String propName : selectPropNames) {
                        source.put(propName, selectedValue((Map<String, Object>) map, propName));
                    }

                    // two or more non-_id fields: "multiple non-_id fields"
                    singleValuePropName(source, rowType);

                    throw new IllegalArgumentException("Cannot read a single " + ClassUtil.getCanonicalClassName(rowType) + " value against the columns "
                            + selectPropNames + ": a scalar row needs exactly one column");
                }

                rows.add(row == null ? null : asSingleValueRow(row, selectPropNames));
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

        final List<String> columnNames = Collections.singletonList(column);
        final List<Object> rows = new ArrayList<>(rowList.size());

        for (final Object row : rowList) {
            if (row == null) {
                // a row of null cells
                rows.add(null);
            } else if (row instanceof final Map<?, ?> map) {
                final Object value;

                if (selected) {
                    value = selectedValue((Map<String, Object>) map, column);
                } else if (map.isEmpty()) {
                    value = null;
                } else {
                    final String field = soleFieldOf(map, rowType);

                    if (!N.equals(field, column)) {
                        throw new IllegalArgumentException("Cannot read the field " + field + " into the column " + column + " of single-value type "
                                + ClassUtil.getCanonicalClassName(rowType) + ": every row must hold the column's field or none (select the column to read "
                                + "it from rows holding other fields): " + row);
                    }

                    value = map.get(field);
                }

                rows.add(new Document(column, value == null ? null : toSingleValueCell(value, rowType, column)));
            } else {
                rows.add(asSingleValueRow(row, columnNames));
            }
        }

        return N.newDataset(columnNames, rows);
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
            throw new IllegalArgumentException(
                    "Cannot convert document with multiple non-_id fields to single-value type " + ClassUtil.getCanonicalClassName(rowType) + ": " + row);
        }

        throw new IllegalArgumentException("Cannot read a single " + ClassUtil.getCanonicalClassName(rowType) + " value against the columns " + row.keySet()
                + ": a scalar row needs exactly one column");
    }

    /**
     * Returns {@code value}, the non-null value of the column {@code column} of a Map row, converted to the single-value row
     * type {@code rowType} by {@link #convertBsonValue(Object, Class)}.
     *
     * @throws IllegalArgumentException if the value cannot be converted, wrapping a conversion failure of another type (a
     *         {@link ParsingException}, an {@link UnsupportedOperationException} or a {@link DateTimeException})
     */
    private static Object toSingleValueCell(final Object value, final Class<?> rowType, final String column) throws IllegalArgumentException {
        try {
            return convertBsonValue(value, rowType);
        } catch (final ParsingException | UnsupportedOperationException | DateTimeException e) {
            // WHY: every value a single-value row type cannot hold is rejected with IllegalArgumentException, as documented,
            // naming the column; the conversion's own exception type depended on the value class.
            throw new IllegalArgumentException("Cannot convert the value " + value + " (" + ClassUtil.getCanonicalClassName(value.getClass())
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
     * <p><b>WHY:</b> {@code N.newDataset} rejects rows whose first element is {@code null} ("Column name list cannot be
     * obtained from row list because its first element is null"), while a {@code null} row after the first one is a row of
     * {@code null} values: the same rows were read or rejected depending on their order.</p>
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
     * Tells whether {@code rowType} reads a document's single field into one Dataset cell whatever its value: neither an array,
     * a collection, a map, a bean nor a BSON value class ({@code Object}, {@code Serializable}, {@code Comparable}, ...).
     */
    private static boolean isSingleCellRowType(final Class<?> rowType) {
        return !rowType.isArray() && !Collection.class.isAssignableFrom(rowType) && !Map.class.isAssignableFrom(rowType) && !isBeanRowType(rowType)
                && !isBsonValueClass(rowType) && !BsonValue.class.isAssignableFrom(rowType);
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
    private static Object selectedValue(final Map<String, Object> row, final String propName) {
        if (propName == null || propName.indexOf('.') < 0 || row.containsKey(propName)) {
            return row.get(propName);
        }

        Object value = row;

        for (final String name : splitPath(propName)) {
            if (!(value instanceof final Map<?, ?> map)) {
                return null;
            }

            value = map.get(name);
        }

        return value;
    }

    /**
     * Rejects {@code selectPropNames} naming a column twice, with the Dataset's own message, before any row is converted (and,
     * from the {@code MongoIterable} overloads, before the cursor is opened).
     *
     * <p><b>WHY up front:</b> the Dataset rejected a duplicated name only after the rows were read, so for a non-empty result a
     * single-value row type failed first with an unrelated message ("Cannot convert ObjectId ... to Binary", "Unsupported row
     * type: Holder"), and the query had already run.</p>
     *
     * @throws IllegalArgumentException if a name occurs more than once
     */
    private static void checkNoDuplicatedSelectPropNames(final Collection<String> selectPropNames) throws IllegalArgumentException {
        if (N.notEmpty(selectPropNames) && N.newHashSet(selectPropNames).size() != selectPropNames.size()) {
            throw new IllegalArgumentException("Duplicated column names found in: " + selectPropNames);
        }
    }

    /**
     * Returns the Map row {@code row} of {@code extractData} with its values converted to {@code valueType}, the value type its
     * map row class binds, as {@link #readRow(Document, Class)} converts them; {@code row} itself when no value changes,
     * otherwise a {@link LinkedHashMap} copy with the same keys in the same order.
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
        // Allocated only once a value actually changes, as in toDeclaredType.
        Map<Object, Object> converted = null;
        int index = 0;

        for (final Map.Entry<?, ?> entry : row.entrySet()) {
            final Object value = selected == null || selected.contains(entry.getKey()) ? toDeclaredElement(entry.getValue(), valueType, valueReflectType)
                    : entry.getValue();

            if (converted == null && value != entry.getValue()) {
                converted = N.newLinkedHashMap(row.size());
                final Iterator<? extends Map.Entry<?, ?>> unchanged = row.entrySet().iterator();

                for (int i = 0; i < index; i++) {
                    final Map.Entry<?, ?> prior = unchanged.next();
                    converted.put(prior.getKey(), prior.getValue());
                }
            }

            if (converted != null) {
                converted.put(entry.getKey(), value);
            }

            index++;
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
            throws IllegalArgumentException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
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
     * @param selectPropNames collection of property names to include in the Dataset; null to include all. A name given twice is
     *        rejected ("Duplicated column names found in: [a, a]") before the cursor of {@code findIterable} is opened, once
     *        {@code findIterable} and {@code rowType} are validated
     * @param findIterable the MongoDB query result to extract data from; must not be {@code null}
     * @param rowType the target type for each row in the Dataset; must be non-null and be an entity class with getter/setter methods or assignable to Map
     *        (a single-value class that {@code Beans.isBeanClass} accepts, such as a BSON value class ({@code Binary},
     *        {@code BsonString}), {@code Holder} or {@code MutableBoolean}, passes this check as well: it is read from the one
     *        field of each document into a single column named by that field, see {@link #extractData(Collection, List, Class)})
     * @return a Dataset containing the selected properties with typed rows; when {@code findIterable} yields no document it is empty,
     *         with {@code selectPropNames} as its columns when that is not empty and no columns otherwise
     * @throws IllegalArgumentException if findIterable is null, or rowType is null or unsupported (not a bean class and not assignable
     *         to Map), or selectPropNames names a column twice (without running the query), or if the selected columns or fetched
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
            throws IllegalArgumentException, IllegalStateException, MongoException, ClassCastException, RuntimeException {
        N.checkArgNotNull(findIterable, cs.findIterable);
        checkResultClass(rowType);
        // before the cursor is opened: a duplicated name fails the Dataset anyway, so the query need not run
        checkNoDuplicatedSelectPropNames(selectPropNames);

        // Not findIterable.into(...): the driver closes that cursor itself, skipping killCursors on an interrupted thread.
        final List<?> rowList = fetchAll(findIterable);
        return extractData(selectPropNames, rowList, rowType);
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
            throws IllegalArgumentException, ClassCastException, ArrayStoreException, RuntimeException {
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
     * array or collection row holds those values in column order, and a scalar target ({@code String}, {@code Integer},
     * {@code Number}, ...) reads the single selected field. A {@code Comparable} or {@code CharSequence} target holds an
     * embedded document's or array's JSON text. Any {@code Set} row type ({@code HashSet}, {@code TreeSet}, a
     * {@code LinkedHashSet} too, since a set collapses equal values) with more than one selected column is rejected with
     * {@link IllegalArgumentException} (use a {@code List} or an {@code Object[]}). Without {@code selectPropNames} an array,
     * collection or scalar row type ({@code String}, {@code Integer}, {@code Number}, {@code Comparable}, ...) is rejected (a
     * scalar target needs exactly one selected column)</li>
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
     * <p>Rows may mix these shapes. With a Map target and a Map first row, bean rows are converted to maps and positional
     * rows and scalars are left as-is; but when {@code selectPropNames} is null or empty the column names are collected from
     * the keys of every row, so each row must then be a Map or a bean (a null row or any other row is rejected). With a
     * Document first row, each row is converted individually, other maps like documents (so a row type no Document row can
     * be read into is rejected for both alike); with a bean target and any other first row, Map rows are converted to the
     * bean, bean rows of another class are copied to it, and the remaining rows (instances of the target, positional rows,
     * scalars) are left as-is. Without {@code selectPropNames} the columns are named by the first non-null row, a
     * {@code null} row before it being a row of {@code null} values as any other {@code null} row. A BSON value type with
     * bean-like accessors (a {@link Binary}, {@link Code} or {@link Symbol}, or a {@link BsonValue} such as
     * {@code BsonBinary}) as a row is a scalar here, although {@code Beans.isBeanClass} is true for it: like any other scalar
     * row it fills the single column rather than being read as a bean of its own properties, and is rejected with
     * {@link IllegalArgumentException} unless the Dataset has exactly one column (so also when it is the first row and
     * {@code selectPropNames} is null or empty). With a Map target, a Map first row and no {@code selectPropNames} it is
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
     * @param selectPropNames collection of property names to include in the Dataset (null to include all); a name given twice is
     *        rejected before any row is converted, whatever {@code rowType} is ("Duplicated column names found in: [a, a]")
     * @param rowList the list of objects to extract data from; may be {@code null} or empty, in which
     *                case an empty Dataset is returned: its columns are {@code selectPropNames} when that is not empty (named,
     *                and rejected when duplicated or null, as with rows), and it has no columns otherwise. A list holding only
     *                {@code null} rows is read like an empty one when {@code selectPropNames} is null or empty, and gives one
     *                row of {@code null} values per element otherwise, as {@code null} rows do among other rows
     * @param rowType the target type for each row in the resulting Dataset; must not be {@code null}
     * @return a Dataset containing the extracted properties as typed rows
     * @throws IllegalArgumentException if {@code rowType} is null, {@code selectPropNames} names a column twice, a {@code Set} row
     *         type is requested for more than one selected column of Document rows, or the selected columns or row values cannot be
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
            throws IllegalArgumentException, ClassCastException, ArrayStoreException, RuntimeException {
        N.checkArgNotNull(rowType, cs.rowType);

        checkNoDuplicatedSelectPropNames(selectPropNames);

        final Optional<Object> first = N.firstNonNull(rowList);

        if (first.isPresent()) {
            if (readsSingleValueRows(rowType, rowList)) {
                // A BSON value class, a single-value class Beans.isBeanClass accepts (Holder, MutableBoolean, TimeZone, ...), and
                // a row type a decoded document, list or array is an instance of (Object, Serializable, Iterable, Cloneable,
                // RandomAccess, Bson) when any row is a Document: one column, see extractSingleValueData.
                return extractSingleValueData(selectPropNames, rowList, rowType);
            }

            if (Map.class.isAssignableFrom(rowType) && Map.class.isAssignableFrom(first.get().getClass())) {
                final boolean inferColumnNames = N.isEmpty(selectPropNames);
                List<?> mapRows = rowList;

                if (!rowList.stream().allMatch(row -> row == null || row instanceof Map)) {
                    // A result may mix map and bean rows, as toList accepts: bean rows become maps instead of failing a cast.
                    // Only real bean rows are converted (Beans.beanToMap rejects anything else with "Not a bean class"). With
                    // selectPropNames, positional rows (Object[], collections) and scalars are passed through and read by the
                    // Dataset against those names, as in the other branches; without them, every row must supply map keys.
                    final List<Object> converted = new ArrayList<>(rowList.size());

                    for (final Object row : rowList) {
                        if (row == null || row instanceof Map) {
                            converted.add(row);
                        } else if (isBeanRow(row)) {
                            converted.add(Beans.beanToMap(row));
                        } else if (inferColumnNames) {
                            throw new IllegalArgumentException("Cannot infer column names from a row of type " + ClassUtil.getCanonicalClassName(row.getClass())
                                    + ": without selectPropNames every non-null row must be a Map or a bean");
                        } else {
                            converted.add(asDatasetRow(row, selectPropNames, first.get()));
                        }
                    }

                    mapRows = converted;
                }

                final List<Type<?>> bound = boundTypeArgumentsPool.get(rowType);

                if (bound.size() == 2 && bound.get(1).javaType() != Object.class) {
                    // WHY: a map class binding its value type (LongMap extends LinkedHashMap<String, Long>, an @Entity Map subclass
                    // too) kept each row's decoded values, so a LongMap Dataset held the Integers of int32 fields, which readRow,
                    // toList and stream convert to Long. Convert the values of each Map row the same way (the keys, the columns,
                    // stay as they are); with selectPropNames only the selected ones, since the Dataset never reads another, and
                    // converting it would fail a row on a column that is not requested.
                    final Set<String> selected = inferColumnNames ? null : N.newHashSet(selectPropNames);
                    final List<Object> converted = new ArrayList<>(mapRows.size());
                    final java.lang.reflect.Type valueReflectType = boundReflectArgument(rowType, 1);

                    for (final Object row : mapRows) {
                        converted.add(row instanceof final Map<?, ?> map ? toBoundValueRow(map, bound.get(1), valueReflectType, selected) : row);
                    }

                    mapRows = converted;
                }

                if (inferColumnNames) {
                    @SuppressWarnings("rawtypes")
                    final List<Map<String, Object>> tmp = (List) mapRows;

                    for (final Map<String, Object> row : tmp) {
                        N.checkArgNotNull(row, cs.row);
                    }

                    final Set<String> columnNames = N.newLinkedHashSet();

                    for (final Map<String, Object> row : tmp) {
                        columnNames.addAll(row.keySet());
                    }

                    return N.newDataset(columnNames, mapRows);
                } else {
                    return N.newDataset(selectPropNames, mapRows);
                }
            } else if (first.get() instanceof Document) {
                if (N.notEmpty(selectPropNames) && selectPropNames.size() > 1 && Set.class.isAssignableFrom(rowType) && !isBeanRowType(rowType)) {
                    // WHY every Set, a LinkedHashSet too: a set collapses equal values ({a: 1, b: 1}, or two null fields), and an
                    // unordered or sorted one reorders them, so its values no longer match the selected columns. Checked once
                    // here, not per row.
                    throw new IllegalArgumentException(
                            "Row type " + ClassUtil.getCanonicalClassName(rowType) + " cannot hold the values of the " + selectPropNames.size()
                                    + " selected columns " + selectPropNames + " (a Set collapses equal values and may reorder them): use List or Object[]");
                }

                final List<Object> newRowList = new ArrayList<>(rowList.size());

                // Dispatch each row, as toList does: casting every row to the first row's Document type failed for later
                // map or bean rows. Other maps are read like documents; a bean row is copied to a bean target.
                for (final Object row : rowList) {
                    if (row == null || row instanceof Document) {
                        newRowList.add(readDatasetRow((Document) row, rowType, selectPropNames, first.get()));
                    } else if (row instanceof Map) {
                        newRowList.add(readDatasetRow(new Document((Map<String, Object>) row), rowType, selectPropNames, first.get()));
                    } else {
                        // Only bean-to-bean rows are copied. Positional rows (Object[], typed arrays, collections)
                        // and scalars are interpreted by Dataset later and must not be forced through copyAs; BSON value
                        // classes (Binary, Code, ...) and @Entity Map subclasses are excluded by isBeanRowType.
                        newRowList.add(rowType.isInstance(row) || !isBeanRowType(rowType) || !isBeanRow(row) ? asDatasetRow(row, selectPropNames, first.get())
                                : Beans.copyAs(row, rowType));
                    }
                }

                return N.isEmpty(selectPropNames) ? newDatasetNamedByRows(newRowList) : N.newDataset(selectPropNames, newRowList);
            } else if (isBeanRowType(rowType)) {
                // Non-Document Map first rows (such as BasicDBObject), and bean first rows, must also convert later Map rows into
                // the bean row type via readDatasetRow, while @Entity Map subclasses fall through to the last branch. (A BSON
                // value class or another single-value row type is read by extractSingleValueData above, whatever its first row.)
                final List<Object> newRowList = new ArrayList<>(rowList.size());

                for (final Object row : rowList) {
                    if (row == null) {
                        newRowList.add(null);
                    } else if (row instanceof Map) {
                        newRowList.add(readDatasetRow(new Document((Map<String, Object>) row), rowType, selectPropNames, first.get()));
                    } else {
                        // As in the Document branch, only bean rows are copied: positional rows (Object[], collections) and
                        // scalars are interpreted by the Dataset against selectPropNames, and copyAs rejects them as non-beans.
                        newRowList
                                .add(rowType.isInstance(row) || !isBeanRow(row) ? asDatasetRow(row, selectPropNames, first.get()) : Beans.copyAs(row, rowType));
                    }
                }

                return N.isEmpty(selectPropNames) ? newDatasetNamedByRows(newRowList) : N.newDataset(selectPropNames, newRowList);
            } else {
                List<?> datasetRows = rowList;

                // As in the branches above, a BSON value row is a scalar, not a bean of its own properties: passed as is, a
                // Binary first row became {type, data} columns, and a Binary after a positional row a null column.
                if (rowList.stream().anyMatch(MongoDBBase::isBsonValueType)) {
                    final List<Object> converted = new ArrayList<>(rowList.size());

                    for (final Object row : rowList) {
                        converted.add(row == null ? null : asDatasetRow(row, selectPropNames, first.get()));
                    }

                    datasetRows = converted;
                }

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
            // No (non-null) row: the selected names are still the columns, named exactly as the branches above name them (the
            // same N.newDataset call, so duplicate or null names fail alike). A column-less Dataset made a query that matched
            // nothing fail on getColumn(...) for a projected field, and its columns depended on whether any document matched.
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
        return Stream.of(cursor).onClose(closeHandler(cursor));
    }

    /**
     * Returns the close handler of a stream over {@code cursor}: it closes the cursor once (as {@link Fn#close(AutoCloseable)}
     * does), through {@link #closeCursor(MongoCursor)}, and drops its reference to the cursor on its first run. A {@code null}
     * cursor is ignored.
     *
     * @param cursor the cursor the stream reads, possibly {@code null}
     * @return the close handler
     */
    private static Runnable closeHandler(final MongoCursor<?> cursor) {
        // Not Fn.close(cursor): a stream closed on an interrupted thread (for example by a task cancelled with cancel(true) while
        // it consumed the stream) closed the cursor with the interrupt status set, which skips killCursors, so the server cursor
        // stayed open until its idle timeout (proven live for the executors' streams). closeCursor clears and restores the status.
        return new CursorCloseHandler(cursor);
    }

    /**
     * Lock-free one-shot close handler that clears its {@link MongoCursor} reference on its first run, then closes the cursor
     * through {@link #closeCursor(MongoCursor)}; later runs do nothing, and a failure of {@code close()} propagates from the
     * first run.
     *
     * <p><b>WHY:</b> {@code Fn.close} of a {@link CursorScope} also closed once, but its handler kept the scope and so the closed
     * cursor (with the batch of documents it decoded) reachable for as long as the closed stream was retained.</p>
     */
    private static final class CursorCloseHandler extends AtomicReference<MongoCursor<?>> implements Runnable {
        private static final long serialVersionUID = 1L;

        CursorCloseHandler(final MongoCursor<?> cursor) {
            super(cursor);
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
            return (Stream<T>) Stream.of(cursor).onClose(closeHandler(cursor));
        }

        return Stream.of(cursor).map(it -> readRow(it, rowType)).onClose(closeHandler(cursor));
    }

    /** Describes {@code setMethod}, the setter of the id property {@code propName} of {@code beanClass}, as an {@link ObjectIdSetter}. */
    private static ObjectIdSetter buildObjectIdSetter(final Class<?> beanClass, final String propName, final Method setMethod) {
        final ParserUtil.BeanInfo beanInfo = ParserUtil.getBeanInfo(beanClass);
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
        final boolean legacyNamedField = !legacyWrittenKey(beanClass, canonicalName, getters.get(canonicalName)).equals(legacyIdLookupName(setMethod));

        return new ObjectIdSetter(canonicalName, setMethod, propInfo == null ? null : propInfo.name, rawParameterType, parameterType, genericOrBridge,
                legacyNamedField);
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
        ObjectIdSetter idSetter = classIdSetterPool.get(rowType);

        if (idSetter == null) {
            final List<String> idFieldNames = ParserUtil.getBeanInfo(rowType).idPropNameList;

            // WHY: the setter of an id declared by a generic superclass (class Base<K> { @Id K id; } with Entity extends
            // Base<String>) takes the erased Object, so testing its parameter type left such an id unmapped: it was written as
            // an ordinary "id" field next to a server-generated ObjectId _id, and the _id was never read back into it.
            for (final String fieldName : idFieldNames) {
                final Method idPropSetMethod = Beans.getPropSetter(rowType, fieldName);

                if (idPropSetMethod != null) {
                    final ObjectIdSetter candidate = buildObjectIdSetter(rowType, fieldName, idPropSetMethod);

                    if (String.class.isAssignableFrom(candidate.parameterType()) || ObjectId.class.isAssignableFrom(candidate.parameterType())) {
                        idSetter = candidate;
                        break;
                    }
                }
            }

            if (idSetter == null) {
                final Method idPropSetMethod = Beans.getPropSetter(rowType, ID);

                if (idPropSetMethod != null) {
                    final ObjectIdSetter candidate = buildObjectIdSetter(rowType, ID, idPropSetMethod);

                    if (String.class.isAssignableFrom(candidate.parameterType()) || ObjectId.class.isAssignableFrom(candidate.parameterType())) {
                        idSetter = candidate;
                    }
                }
            }

            if (idSetter == null) {
                idSetter = NO_OBJECT_ID_SETTER;
            }

            classIdSetterPool.put(rowType, idSetter);
        }

        return idSetter == NO_OBJECT_ID_SETTER ? null : idSetter;
    }

    private static void resetObjectId(final Object obj, final Map<String, Object> doc) {
        String idPropertyName = _ID;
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
                idPropertyName = obj instanceof Map ? legacyIdLookupName(idSetter.setMethod()) : idSetter.propName();
            }
        }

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

        /** Codec cache keyed by the encoded class; populated on first request. */
        private static final Map<Class<?>, Codec<?>> pool = new ConcurrentHashMap<>(128);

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

            return (Codec<T>) pool.computeIfAbsent(clazz, GeneralCodec::new);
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
        private final Codec<Document> documentCodec;

        /** Registry resolving the codec of each element of an array value, the registry {@link #documentCodec} resolves through. */
        private final CodecRegistry registry;

        /**
         * The driver's default codec for a BSON value class ({@link Binary}, {@link Code}, {@code BsonInt64}, ...) that has one,
         * which every value of such a class is encoded and decoded with (for a user subclass of {@link Binary}, {@link Code} or
         * {@link Symbol}, the codec of its nearest superclass that has one, see {@link #superclassCodec}); {@code null} for any
         * other class.
         */
        private final Codec<T> bsonValueClassCodec;

        /**
         * {@code true} when {@link #bsonValueClassCodec} is the driver codec of a superclass of {@link #cls}, whose decoded value
         * is then an instance of that superclass (see {@link #toBsonValueSubclass(Object, Class)}).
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
         * through that codec, other arrays as BSON arrays (each element encoded through {@link MongoDBBase#codecRegistry}), and other values
         * as strings using {@code N.stringOf(Object)}, except a value of another class and an empty value wrapper (see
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

        private GeneralCodec(final Class<T> cls, final CodecRegistry registry, final Codec<Document> documentCodec) {
            this.cls = N.checkArgNotNull(cls, cs.cls);
            // Beans.isBeanClass is also true for value types with getters/setters (GregorianCalendar, ByteBuffer, BSON value
            // classes): encoding those as a document of their bean properties dropped or corrupted the value itself (a Binary
            // could not be read back, its bean document lacking the data).
            // WHY not a TimeZone either: the classes of a java.util.TimeZone (TimeZone itself, sun.util.calendar.ZoneInfo, ...)
            // have a bean Type of the accessor pairs getID/setID and getRawOffset/setRawOffset, so a TimeZone-typed property
            // was written as the document {rawOffset, _id: <its id>} (earlier versions: {rawOffset, ID}), which no reader could
            // turn back into a time zone (TimeZone is abstract). It is a value: written as its id, read back from that text.
            isEntityClass = Beans.isBeanClass(cls) && N.typeOf(cls).isBean() && !isBsonValueClass(cls) && !TimeZone.class.isAssignableFrom(cls);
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
            Codec<T> superclassDriverCodec = null;

            if (ownDriverCodec == null && (Binary.class.isAssignableFrom(cls) || Code.class.isAssignableFrom(cls) || Symbol.class.isAssignableFrom(cls))) {
                // the walk ends at Binary, Code or Symbol at the latest, each of which has a driver codec
                for (Class<?> superclass = cls.getSuperclass(); superclass != null && superclassDriverCodec == null; superclass = superclass.getSuperclass()) {
                    superclassDriverCodec = (Codec<T>) DRIVER_CODECS.get(superclass).orElseNull();
                }
            }

            // WHY CodeWithScope (and a user subclass of it) through this codec's own DocumentCodec: the driver's codec from its
            // default registry encodes and decodes the scope document through that default registry, so a scope value only this
            // codec's registry can encode (a BigInteger, a bean, a TimeZone, ...) failed with CodecConfigurationException, and the
            // UUID representation of the collection's registry (withUuidRepresentation) was ignored, where a plain CodeWithScope
            // value resolved through the registry keeps both.
            final Codec<T> driverValueCodec = ownDriverCodec != null ? ownDriverCodec : superclassDriverCodec;
            final CodeWithScopeCodec scopeCodec = Code.class.isAssignableFrom(cls) ? new CodeWithScopeCodec(documentCodec) : null;

            this.bsonValueClassCodec = driverValueCodec != null && CodeWithScope.class.isAssignableFrom(cls) ? (Codec<T>) (Codec<?>) scopeCodec
                    : driverValueCodec;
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
         * Returns a codec that decodes BSON binary UUID values (inside a bean document, or as the value of a non-bean type such
         * as {@code Object}) with {@code uuidRepresentation}.
         *
         * @param uuidRepresentation the UUID representation to use; must not be {@code null}
         * @return this codec if it already uses {@code uuidRepresentation}, otherwise a new codec for the same type
         * @throws IllegalArgumentException if {@code uuidRepresentation} is {@code null}
         */
        @Override
        public Codec<T> withUuidRepresentation(final UuidRepresentation uuidRepresentation) throws IllegalArgumentException {
            // The driver's DocumentCodec does not reject null itself: it returned a codec holding a null representation.
            N.checkArgNotNull(uuidRepresentation, cs.uuidRepresentation);

            final Codec<Document> codec = ((OverridableUuidRepresentationCodec<Document>) documentCodec).withUuidRepresentation(uuidRepresentation);

            return codec == documentCodec ? this : new GeneralCodec<>(cls, registry, codec);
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
                final Codec<T> ownCodec = value instanceof CodeWithScope && codeWithScopeCodec != null ? (Codec<T>) (Codec<?>) codeWithScopeCodec
                        : value.getClass() == cls ? null : (Codec<T>) DRIVER_CODECS.get(value.getClass()).orElseNull();

                (ownCodec == null ? bsonValueClassCodec : ownCodec).encode(writer, value, encoderContext == null ? DEFAULT_ENCODER_CONTEXT : encoderContext);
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

                for (int i = 0, len = Array.getLength(value); i < len; i++) {
                    final Object element = Array.get(value, i);

                    if (element == null) {
                        writer.writeNull();
                    } else {
                        ((Codec<Object>) registry.get(element.getClass())).encode(writer, element, ELEMENT_CONTEXT);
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
                ((Codec<Object>) registry.get(value.getClass())).encode(writer, value, ELEMENT_CONTEXT);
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

        /**
         * Decodes the next BSON value into an instance of {@link #cls}. Beans are read as a
         * {@link Document} through this codec's {@link DocumentCodec} and then mapped via
         * {@link MongoDBBase#readRow(Document, Class)}. A BSON value class that has a driver codec (and {@link BSONTimestamp})
         * reads a value of its own BSON type with that codec (a BSON int64 as a {@code BsonInt64}, a BSON timestamp as a
         * {@code BSONTimestamp}; a user subclass of {@link Binary}, {@link Code} or {@link Symbol}: with the codec of its nearest
         * superclass that has one, as an instance of the subclass built by its public constructor taking that state, such as
         * {@code MyBinary(byte, byte[])}, or {@code IllegalArgumentException} when it has none), and reads the document of its bean properties that earlier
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
                return (T) BsonNull.VALUE;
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
                    final T decoded = bsonValueClassCodec.decode(valueReader, DEFAULT_DECODER_CONTEXT);

                    if (superclassCodec) {
                        // the codec of cls's superclass returns an instance of that superclass
                        return checkDecoded(toBsonValueSubclass(decoded, cls), bsonType);
                    }

                    // The driver's codec for RawBsonArray is the BsonArrayCodec, which returns a BsonArray.
                    return cls.isInstance(decoded) ? decoded : checkDecoded(convertBsonValue(decoded, cls), bsonType);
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
                    + cls.getSimpleName() + " properties " + (beanInfo == null ? List.of() : beanInfo.propNameList) + ": " + document);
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
         * when one can be built, see {@link #toBsonValueSubclass(Object, Class)}) and {@code BsonBinary}, {@code {code, scope}} for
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
            } else if (Code.class.isAssignableFrom(cls) && cls.isAssignableFrom(CodeWithScope.class) && size == 2 && code != null && code.isString()
                    && document.get("scope") instanceof final BsonDocument scope) {
                // WHY: earlier versions wrote a CodeWithScope held by a Code-typed value (GeneralCodec<Code>) as this document of
                // its bean properties, which converted as the embedded document of a Code was rejected ("scope" is no property of
                // Code): such a stored value could not be read back. It is the CodeWithScope it was written from.
                return new CodeWithScope(code.asString().getValue(), documentCodec.decode(new BsonDocumentReader(scope), DEFAULT_DECODER_CONTEXT));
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
         * {@link BsonArray} or {@link RawBsonArray}: the JSON of the container in which every value is the bean form of a BSON
         * value ({@code {"a": {"value": 1}, "b": [{"value": "x"}]}}), or returns {@code null} for any other text. Only text that
         * {@code N.stringOf} renders again exactly from the parsed container is accepted. The bean forms read are those that text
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

                if (document) {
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
                value = N.valueOf(text, cls);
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
            final ZonedDateTime zoned = ZonedDateTime.ofLocal(local, zone.toZoneId(), null);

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
                    } catch (final java.time.DateTimeException e) {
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

            for (final String segment : new String[] { country, variant }) {
                if (!segment.isEmpty()) {
                    tag.append('-').append(segment);
                }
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
            final String body = text.substring(1, text.length() - 1).trim();

            if (!body.isEmpty()) {
                for (final String index : body.split(",")) {
                    final int bit = Integer.parseInt(index.trim());

                    if (bit < 0) {
                        return null; // never written: BitSet.toString lists set (non-negative) indices only
                    }

                    bitSet.set(bit);
                }
            }

            return bitSet;
        }

        /**
         * The public constructors of a class that {@link #toBsonValueSubclass(Object, Class)} may build an instance with, each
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
        private static Object toBsonValueSubclass(final Object decoded, final Class<?> cls) {
            if (decoded == null || cls.isInstance(decoded) || Modifier.isAbstract(cls.getModifiers())) {
                return decoded;
            }

            // WHY cached: this runs for every decoded value of such a class (each row of an entity with a MyBinary property or
            // List<MyBinary> element), and looking the constructors up searched the public constructors of the class every time.
            final BsonValueSubclassConstructors constructors = bsonValueSubclassConstructorsPool.get(cls);
            final List<Object[]> candidates = new ArrayList<>(2); // {constructor (null when the class has none), arguments}

            if (decoded instanceof final Binary binary) {
                candidates.add(new Object[] { constructors.typeAndData(), new Object[] { binary.getType(), binary.getData() } });

                if (binary.getType() == BsonBinarySubType.BINARY.getValue()) {
                    candidates.add(new Object[] { constructors.data(), new Object[] { binary.getData() } });
                }
            } else if (decoded instanceof final CodeWithScope code) {
                candidates.add(new Object[] { constructors.codeAndScope(), new Object[] { code.getCode(), code.getScope() } });
            } else if (decoded instanceof final Code code) {
                candidates.add(new Object[] { constructors.text(), new Object[] { code.getCode() } });
            } else if (decoded instanceof final Symbol symbol) {
                candidates.add(new Object[] { constructors.text(), new Object[] { symbol.getSymbol() } });
            }

            for (final Object[] candidate : candidates) {
                final Constructor<?> constructor = (Constructor<?>) candidate[0];

                if (constructor == null) {
                    continue;
                }

                final Object instance;

                try {
                    instance = constructor.newInstance((Object[]) candidate[1]);
                } catch (final InvocationTargetException e) {
                    throw e.getCause() instanceof final RuntimeException re ? re : new IllegalArgumentException(e.getCause());
                } catch (final ReflectiveOperationException e) {
                    continue; // not accessible (a public constructor of a non-public class)
                }

                if (holdsSameState(decoded, instance)) {
                    return instance;
                }
            }

            return decoded;
        }

        /** Returns {@code true} when {@code instance} holds the BSON state of {@code decoded} (equals compares the classes too). */
        private static boolean holdsSameState(final Object decoded, final Object instance) {
            if (decoded instanceof final Binary binary) {
                return instance instanceof final Binary other && other.getType() == binary.getType() && Arrays.equals(other.getData(), binary.getData());
            } else if (decoded instanceof final CodeWithScope code) {
                return instance instanceof final CodeWithScope other && Objects.equals(other.getCode(), code.getCode())
                        && Objects.equals(other.getScope(), code.getScope());
            } else if (decoded instanceof final Code code) {
                return instance instanceof final Code other && Objects.equals(other.getCode(), code.getCode());
            } else {
                return decoded instanceof final Symbol symbol && instance instanceof final Symbol other
                        && Objects.equals(other.getSymbol(), symbol.getSymbol());
            }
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
            if (value != null && !(cls.isPrimitive() ? ClassUtil.wrap(cls) : cls).isInstance(value)) {
                throw new IllegalArgumentException("Cannot decode a BSON " + bsonType + " value as " + ClassUtil.getCanonicalClassName(cls) + ": "
                        + ClassUtil.getCanonicalClassName(value.getClass()) + " value " + value);
            }

            return (T) value;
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
