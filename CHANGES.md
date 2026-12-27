## Unreleased

* Cassandra and DynamoDB synchronous executors for both driver generations, the SDK v2 asynchronous DynamoDB executor and HBaseExecutor now support try-with-resources. Closing an executor still closes the client, connection or session it owns.
* **Mapping changes**
  * Cassandra, DynamoDB, BigQuery and HBase keep high-precision JSON decimals in declared `Number` slots, including nested containers and formatted percentages. Values that would round as a `Double` can now be `BigDecimal`.
  * Typed properties resolve the element and key types inherited by collection and map subclasses. This covers fixed types such as `Amounts extends ArrayList<Number>` and reordered arguments such as `Reverse<V, K> extends LinkedHashMap<K, V>`. APIs documented to return raw rows keep their original conventions. When `@Type` and `@JsonXmlField(type = ...)` disagree, the JSON type determines which class-level number or date format applies.
  * Cassandra, DynamoDB, BigQuery and MongoDB support Java 21 `SequencedCollection`, `SequencedSet` and `SequencedMap` row targets, plus Abacus `ImmutableCollection` and `ImmutableBiMap`. Bidirectional maps reject nulls and duplicate values. Copy-on-write rows are populated in bulk.
  * If a BigQuery row or a typed JSON container rejects a value, its diagnostic identifies complex objects by Java type. This preserves the cause even if formatting the rejected object would fail.
  * Distinct keys that collide after conversion raise an exception. This includes sorted maps whose comparator treats different names as equal, such as a case-insensitive DynamoDB binary map containing both `A` and `a`. Repeated occurrences of one JSON name keep their last value. JSON keys, set members and values in bidirectional maps retain significant decimal scale. Bare non-finite numbers stay distinct from quoted strings in untyped positions.
  * Dotted bean writes in Cassandra, DynamoDB, BigQuery and MongoDB populate new children before invoking setters. An ignored path through a null getter-only child leaves missing parents unset. Sibling columns through a list or builder share the populated child. Collections with inherited element types now resolve nested properties, and updated members remain findable in enclosing sets. Updating a priority queue's head restores heap order, including repeated references to the same object. A failed conversion leaves missing children unset. Assignments that would lose a member of a map-backed set are rejected.
  * Dotted writes that change a set member to match another member now fail and restore the original members and map values. Updating an existing child through a read-only list view keeps the bean's backing list writable.
  * Cyclic object wrappers fail with an argument error during conversion. Deep acyclic wrappers can still be written.
  * Bean types with a bounded open position (`Box<List<Long>, ?>`) and inner beans of a generic outer class (`Outer<Long>.In`) keep their declared element types. This also applies to raw inner classes with bounds on their enclosing class and to custom `Type` implementations that supply arguments separately. BigQuery, Cassandra and HBase keep bounds such as `T extends List<Long>` when given a raw entity class.
  * Stored and exact JSON reads reject hexadecimal integer spellings for floating-point, `Timestamp` and `Date` targets, and `-0` for `Timestamp` and `Date` targets, as the ordinary JSON reader does (`-0` still reads as `-0.0` for `float` and `double`), and read a bare `NaN` or `Infinity` nested in an untyped collection as a number.
  * Typed JSON reads use a custom or named codec of `String`, `Date` or `Timestamp` for collection elements, map values and property values. The default rules were applied instead.
  * `Iterable<T>` properties whose element type names a codec (`Iterable<Base64Encoded>`, `Iterable<JSON<List<Long>>>`) are read like the matching `List<T>`. Linked blocking queues are no longer bounded to the number of values read.
  * A bare number in stored JSON whose exponent is beyond the `int` range reads into `double` and `float` as infinity or zero, as the ordinary JSON reader does. Scalar elements of stored JSON are read up to three times faster.
  * Dotted columns for a set or queue property bounded by a raw superclass (`T extends Set<Node>`) now all reach the same element; the second and later columns were dropped.
  * A wildcard wider than the type variable's own bound (`Cell<? extends Number>` of `Cell<T extends BigDecimal>`) now reads values as the variable's bound.
  * Bare `NaN` and `Infinity` in the payload of an `HBaseColumn` whose type has an `Object` position are read back from stored JSON as numbers instead of text, and a `null` payload of an untyped list, set or array is read as null (it was a list holding null).
  * **Behavior change**: text read into a wrapper of a class without a text codec, such as `Optional<Year>`, fails with `IllegalArgumentException` instead of leaving a `String` in the wrapper. So does text read into a `Set<Year>` or a `Map<Long, Year>`. A plain `List<Year>` is still read by the standard JSON codec, which leaves the text in it.
  * Wider wildcards such as `Box<? extends List<? extends Number>>` keep the `Long` elements required by `Box<T extends List<Long>>`. The same rule applies when another parameter supplies the bound.
  * With abacus-common 8.3.7, adapters use inherited container arguments once, including reordered maps and nested collections. For a bean property whose declaration would expand indefinitely during metadata lookup, give the parser a finite descriptor such as `@Type("example.Grows<Object>")`. The adapter resolves further levels as it reads the value.
* **Cassandra** fixes CQL marker detection and naming around comments, quotes, and collection literals. SQL timestamps retain microseconds. Driver 4 accepts flat values for a single vector marker. Batch builders reject more than 65,535 statements before preparing them. UDT codecs reject missing definitions up front. Resuming an interrupted result fetch reuses the outstanding request. When reading TEXT into a bean, binary fields, set members and map keys now have readable buffers even in nested and inherited types. The registered JSON `StringCodec` retains its existing buffer convention.
  * A column read into an object array (`queryForSingleValue(String[].class, ...)`, or an array component of a row) converts each element of a `list` or `set` like an individual column: blobs keep their remaining bytes, and Driver 3 `time` values keep their nanoseconds.
  * **Behavior change**: a blob element that the component type cannot hold, such as a number or a date, raises `IllegalArgumentException`; it used to become null. A codec-supplied array that fits the target's inner array type supplies one element. This includes an empty `byte[]` blob read as `byte[][]`. A `String[]` containing `"1"` and `"2"` read as `String[][]` gives `{{"1", "2"}}`. It used to give `{{"1"}, {"2"}}`, which a `List` of the same strings still does.
  * Generated statements account for CQL's case folding and quoted column names. Generated INSERT, SET and column DELETE lists reject duplicate columns. SET and column DELETE lists also reject primary key columns. A failed SET call leaves earlier assignments intact. When SET uses a different bean from UPDATE, its property mapping applies only to its own assignments. Key checks include every participating bean. Generated SELECTs omit an automatic alias if it would hide another property's column. Explicit aliases still apply. Record components must map to distinct properties and backing fields.
  * Lists, sets and maps can mix driver values, application values with registered codecs and UDT field maps. A matching codec for the whole collection takes precedence. A conversion between a sequence and a map requires a codec that accepts the actual members. When no single codec handles all the members, the executor resolves them individually. A member rejected by a codec needs another valid mapping. Sets collapse equal converted members. Both drivers reject collisions between converted map keys. A codec may write a null field or column. It must produce a non-null encoding for each collection element, map key and map value. Driver 3 pads compatible native tuple prefixes with nulls before comparing keys.
  * The sync and async `get`, `gett`, `exists` and `delete` methods accept a map of named values for scalar or composite primary keys. Supply each key once and omit other fields. Aliases must identify exactly one key, including when a subclass registers a key under another spelling. A single map-valued or UDT key still binds the entire map. When a custom codec accepts a map for a scalar property, use `Filters.eq("id", map)` to pass the map as a literal value.
  * Result columns in both drivers prefer physical `@Column` names over Java property names. Ambiguous mappings fail. UDT field maps use exact string equality even with a case-insensitive comparator or identity keys. Duplicate field names fail. Driver 3's `UDTCodec.create` reports a missing definition with `NoSuchElementException`.
  * Plain text in an `Iterable<String>`, set or map key keeps commas and colons within one text value. Driver 4's `extractData` converts vectors and blobs for typed `Iterable` properties in the same way as `toEntity`.
  * CQL dollar strings remain literal inside subscripts. `ParsedCql` rejects unterminated block comments, unclosed quoted parameter names and mixed marker styles, including adjacent markers and markers after a type hint. `CqlMapper` rejects duplicate attribute names. Retrieving an asynchronous result recursively during its own mapping throws `IllegalStateException`.
  * Driver 4 binds a single driver `Token` parameter as one positional value instead of treating it as a bean.
  * `CqlBuilder` renders `Filters.in` over several columns as a tuple relation, `(c1, c2) IN ((?, ?), ...)`. It used to drop every column but the first. The relation is rejected in an IF clause. Over a list of one column it renders `c1 IN (?, ...)` and binds the row values.
  * `CqlBuilder` rejects a sub-entity property as a condition, ORDER BY, GROUP BY, column DELETE or batch INSERT target. Name a scalar property instead. `select(...)` still expands it. USING and IF clauses are placed correctly around lower-case or multi-line appended fragments.
  * `ParsedCql` recognizes a named marker written directly after `BETWEEN` or `AND`, also when the keyword touches a string literal (`'a'AND:b`). Such a marker used to stay unbound without an error.
  * Driver 3 writes `java.time.LocalDate` to `date` columns, UDT fields and collections. A `date` column also accepts `Date`, `Calendar`, `Instant`, `OffsetDateTime`, `ZonedDateTime`, ISO text and epoch milliseconds. Days outside the CQL range are rejected. A single `LocalTime` bound to a `list<time>` or `set<time>` column becomes its one element. Reading a `time` value into a `LocalDate` now fails, as in driver 4, instead of returning a day computed from the nanoseconds.
  * Driver 4 copies a `Set` into a `list` UDT field and a `List` into a `set` UDT field. Cyclic set members fail with `IllegalArgumentException` before hashing. A `CqlVector` bound to a column or field that is no vector is converted to text or rejected with `CodecNotFoundException`; it failed with a `ClassCastException`.
  * Binding a value that needs conversion no longer builds a driver exception per value, and mapping rows to beans and datasets takes about half the time.
  * `CqlBuilder` keeps string literals that contain `]`, a backslash or `$$` as written in `where` text and in the column text of `set`, `select`, `delete`, `orderBy`, `groupBy` and conditions. Names around them are converted and mapped, also in the same function call or map, except a name directly after the opening bracket of a list. `set("tags = ['a]'], root = 'C:\'")` used to store `'c:\'`. `select` and `delete` also accept `--` or `#` inside a `$$...$$` string.
  * **Behavior change**: in column text, `CqlBuilder` rejects a bare `#` in a list beside such a literal with `IllegalArgumentException`. After such a list it also rejects a blank alias, and an inline alias combined with a map alias; both rendered a syntax error.
  * `CqlBuilder` no longer converts `NaN`, `Infinity` and durations (`P1Y2M`, `1h30m`) in expressions like names; `a = NaN` became `a = na_n`.
  * `CqlBuilder` quotes columns and tables named `default`, `mbean`, `mbeans`, `replace` or `unset`, which the DataStax driver treats as reserved. It maps a property named `array` in `array[0]`, `array [0]`, `{'k':array[0]}` and `{'k': array[0]}`.
  * Cassandra checks wrapped blob values for cycles before conversion. Shared acyclic children remain valid.
  * **Behavior change**: a `Limit` expression that names a zero offset (`"LIMIT 10 OFFSET 0"`, `"0, 10"`) throws `IllegalArgumentException` from `CqlBuilder`. Only the exception type changed: it was `UnsupportedOperationException`, or `IllegalStateException` on an UPDATE. `Filters.limit(10, 0)` still renders `LIMIT 10`.
  * `CqlBuilder.selectFrom(Class, true, excluded)` works when the exclusions remove every nested entity property, or when the only nested entity is of the class itself (`Node parent`). Such a property is left out, as `select` does. **Behavior change**: `select` and `selectFrom` with a class throw `IllegalArgumentException` when no property can be selected; it was an `IllegalStateException` from `from(...)`.
  * **Behavior change**: a blob in a `list`, `set` or `vector` read into a primitive array (`int[]`, `byte[]`, ...) throws `IllegalArgumentException` instead of giving zeros, also when a codec wraps the blob in an `Optional`, `Nullable` or `Holder`.
  * **Behavior change**: a value without a blob form (a number, `boolean` or duration) read as `ByteBuffer` throws `IllegalArgumentException` instead of giving an empty buffer. A blob, or a collection or map of blobs, that a codec wraps in an `Optional`, `Nullable` or `Holder` is read like the bare blob instead of losing its bytes.
  * **Behavior change**: a single value read into an object array row or single-value class is converted like a property of that array type: a `timestamp` for `LocalDateTime[]` (it failed), an `inet` as its address text, a Driver 3 `time` from its nanoseconds. A codec's `byte[]` is one element, except for number, character and boolean arrays, which get one element per byte; text keeps its own rule.
  * Plain text read as a raw `Iterable` is a list of that text for `extractData`, `toList` and single-value queries, as for a bean property.
  * Driver 4 binds a single `UdtValue` or `TupleValue` parameter as one positional value instead of treating it as a bean, so it can be the one element of a `list` or `set` column.
  * Driver 3: when the first member of a UDT's `list`, `set` or `map` field has the wrong type, the `CodecNotFoundException` names the parameter and the field, also when no codec is registered. It was an `InvalidTypeException` without those names.
* **DynamoDB** rejects conflicting attribute names on writes and updates. Exact `@Column` names take precedence when reading stored attributes. Invalid numeric attributes fail even inside nested collections. Query and scan results consume pages incrementally, including empty pages with a continuation key. Batch mappers accept single-pass SDK lists. Cancelling an SDK v2 collection future while reading the next key stops further dispatch.
  * Nested collections and maps keep their SDK attribute and binary values even when a subclass reorders the map's type arguments and an inherited list introduces the same map class again.
  * `query` rejects `AttributeValue` as the row type of a `Dataset`, like other single-value rows, before sending the request. Use `list` for such rows.
  * `Filters.in` and scan projections consume their input once, in iteration order, and accept collections that support only iteration.
  * For array rows whose component is a raw set or list, one string attribute supplies one member even when the text resembles JSON.
  * Mapper key maps (get and delete requests) list the partition key first, then the sort key, in declaration order.
  * SDK values (`AttributeValue`, and `SdkBytes` in SDK v2) held at any depth in a collection, map or array are stored as JSON that reads back. Pairs, tuples, multisets, map keys and bean properties are not covered. They used to fail, lose their content or be stored as debug text.
  * The JSON writer rejects malformed nested SDK values, cyclic map keys and duplicate field names in maps containing SDK values. Ordinary identity maps keep their entries, and `Character[]` keeps its original quoting.
  * Both SDK versions read a single-pass collection once when encoding an attribute. Shared containers reuse their captured values. Cycles and excessive nesting fail before serialization.
  * The SDK v2 asynchronous executor requests cancellation of pending reads and writes when the returned future is cancelled or times out. Write methods now return a separate future with the same response. A write already sent to the service may still take effect.
  * With SDK v1, `scan` and `stream` copy the request's maps and attribute list, so the caller can reuse them before the stream is consumed. `toAttributeValueUpdate(value, null)` leaves the action unset as in v2.
  * With SDK v1, binary values inside a `BS`, `L` or `M` attribute keep their bytes when read as text (`[[1, 2, 3]]`), and are rejected by a primitive array as with SDK v2, instead of becoming `""` or zeros.
  * **Behavior change**: a `B` attribute read into an untyped collection (`List<Object>`, raw `List`, `Set<Object>`), an `Object[]` or a `ByteBuffer[]` with SDK v2, or into a `byte[][]` with either SDK, is its single element instead of one element per byte. A sorted set or priority queue with untyped elements rejects it with SDK v2.
  * **Behavior change**: elements of an array of typed collections, maps or pairs (`List<Long>[]`), and values of a collection class with a fixed element type in a directly mapped bean, are converted to the declared element type or rejected, instead of being stored with another type.
  * A value that is not a number, such as a Boolean, list or map, read into a `Number` property, element or map value of a directly mapped bean fails with `NumberFormatException` instead of `UnsupportedOperationException`. A binary value fails with `IllegalArgumentException`.
  * **Behavior change**: a key value that is a Boolean in a primitive optional, or a non-finite number in a wrapper or primitive optional, is rejected with `IllegalArgumentException`. It was sent as the text `true` or `NaN`.
  * With SDK v1, an empty `M` attribute read as an array of containers (`Object[][]`, `List[]`, `String[][]`) by `toValue` or in an array row is its single element, as a non-empty map and SDK v2 already were, instead of failing with `ParsingException`. An `AttributeValue[][]` property keeps the empty map instead of an attribute without a type.
* **BigQuery** validates keys and aliases before submitting writes, including wrapped null keys. Repeated records retain declared nested types and binary fields inside STRUCT values decode into readable buffers. JSON fields decoded as `ByteBuffer` are readable from position zero, including keys and set members. In a typed JSON field, an unquoted `null` is an absent value. Text and `Object` targets keep the original JSON text. When mapping a supplied JSON object to a bean, use string field names. The mapper respects the property's alias, visibility and format.
  * A scalar `TIMESTAMP` read into a collection or array of date/time values keeps its client units, including in nested and wrapped containers. Each repeated cell keeps its units even alongside Java date/time values. Epochs that overflow signed 64-bit microseconds are rejected.
  * In an encoded `STRUCT`, quoted decimal `TIMESTAMP` text means epoch seconds even with a digit-only date format such as `yyyyMMdd` or `long`. Use a `STRING` field for formatted digits or a bare JSON number for epoch milliseconds. Timestamp maps requiring schema conversion reject unknown field names. An `Iterable<Instant>` requires an array or a repeated field.
  * Blank `TIMESTAMP` text leaves collection and array properties absent, including in encoded `STRUCT`s. A hand-built cell containing the text `null` supplies one null element, which becomes an empty optional in `List<Optional<Instant>>`. A SQL null supplies no collection.
  * Quoted epoch text keeps the cell's seconds or microseconds. Plain and JSON-quoted ISO timestamps work in nested containers. For formatted date text, timestamp collections and arrays use the property's date pattern and time zone for each supported element. The pattern can also come from fastjson2's `@JSONField` or Jackson's `@JsonFormat`, as for a single date.
  * Repeated STRUCTs accept a mix of client records, field maps and positional rows, including wrapped records. A field map may omit entries. A positional row must contain exactly one value per schema field. Nested STRUCTs in an `Object[]` row now produce nested arrays. When a converted map key needs a field decoder, it must identify a unique schema field. One-shot iterables supplied for `Iterable<T>` properties are materialized once. Numeric sequences mapped to `byte[]` reject fractional values and values outside the signed byte range. Conversion leaves input arrays, sets and maps intact. Single-value reads follow empty pages without requesting an extra page after finding a row.
  * When reading a supplied `INT64` as a Java integer, the value must fit both the BigQuery and Java ranges. This includes numbers in encoded records, nested arrays, maps and beans, even when a scalar supplies the only element of a container. Bare `1.0` and `1e0` represent whole numbers. A fraction such as `1.25` raises an exception. Formatted text is checked after applying the property's scale. A supplied property in an encoded bean must resolve to the corresponding schema field. Wrapped client cells keep their timestamp units and property formats.
  * Hand-built scalar cells containing object arrays or iterables now honor declared element types, including wrapped values. The mapper rejects cycles when converting nested values or comparing keys, set members and bidirectional map values.
  * Raw JSON text fields now use the same conversion for mutable beans, records and datasets. Empty wrappers produce null, an empty string stays empty, and enums use their quoted JSON representation. For text targets, supplied buffers encode the remaining bytes as Base64. A supplied byte array uses Base64 in a BYTES field and retains its numeric array form in a JSON field.
  * Scalar and repeated `BigInteger` values must fit the source `INT64` range. Empty scalar text still maps to `null` or an empty optional. Base64 conversion to `ByteBuffer` accepts BYTES, STRING and JSON fields, including when a scalar supplies a buffer in a collection or array. A STRUCT field map requires non-null string names.
  * A JSON cell read as a `List`, `Collection` or object array is decoded like a bean property of that type: an array gives its elements and any other value the only element. It used to give one element holding the JSON text.
  * **Behavior change**: a wrapped parameter (`Optional`, `Nullable`, `Holder`, `OptionalLong` and the other primitive optionals) binds exactly as its content does. `Optional.of(5L)` is an `INT64`, and wrapped dates and times keep their type and precision. It used to bind the content's text as a STRING, which BigQuery cannot write to an `INT64`, `FLOAT64`, `BOOL` or `BYTES` column. A wrapped collection, array, map or bean now binds as `JSON`, as an unwrapped one does, so it no longer fits a STRING column.
  * An empty primitive optional binds a `NULL` of its own type. `insert(entity)` and `update(entity)` give an empty `Optional<T>`, `Nullable<T>` or `Holder<T>` property the `NULL` type of its declared content. This includes `BYTES` for `ByteBuffer` and its subclasses. A property declared with `Number`, or with a type variable bounded by it, gives an `INT64` `NULL`, which fits every numeric column, and `Iterable` gives a `JSON` one. Elsewhere, and for a declaration that names no SQL type such as `Optional<Object>`, an empty wrapper still binds a STRING `NULL`.
  * A STRUCT read into a `Map` with text or number values keeps the field order of the schema. REPEATED columns of text and numbers are read up to ten times faster.
  * **Behavior change**: `DATE` text read into `java.sql.Date` keeps its calendar day if that day exists in the JVM default time zone (1880-05-05 was read as 1880-05-04 in New York). Days without a local midnight are now read too. A day that `java.sql.Date` cannot hold, because the time zone or the Gregorian cutover skipped it (2011-12-30 in Samoa, 1582-10-10), fails with `IllegalArgumentException`. A property with its own date format is not affected.
  * Reading a fractional FLOAT64, NUMERIC, STRING or TIMESTAMP cell into a collection or `Iterable` of integers throws `NumberFormatException`. Whole numbers such as `2.0` and `1e3` work in scalar cells, encoded sequences and REPEATED columns, including nested targets such as `List<Long>[]` and `List<List<Long>>`.
  * **Behavior change**: a row class that binds its element, key or value type (`Amounts extends ArrayList<BigDecimal>`, `Labels extends LinkedHashMap<Long, Object>`) is decoded to those types, also by `toEntity` for an `@Entity` map. Such rows held the raw cell values and column names. A STRUCT or REPEATED cell read into a `String` element is now JSON text, and distinct names that convert to the same key are rejected.
  * **Behavior change**: `toEntity` rejects `GregorianCalendar`, `ByteBuffer` and `Holder` with `IllegalArgumentException`.
  * **Behavior change**: encoded STRUCT text with `DATE` members, read into a typed map such as `Map<String, java.sql.Date>`, rejects names that are not in the schema, as it already did for `TIMESTAMP` members.
  * Collections, arrays and maps of `com.google.cloud.Timestamp` or `com.google.cloud.Date` no longer hold the cell text or a bare number when the shape of the cell matches the target.
* **Cosmos DB** preserves parameter order and quoted text around `IS` expressions and nested queries, including compact `IS?` and `IS NOT?` in parameterized subqueries. Blank queries are rejected before creating a page iterator.
  * Property names that coincide with SQL keywords are mapped in ternary and coalescing expressions. Nested subscripts on dollar-prefixed names are processed in a single pass.
  * A path through object literals preserves the spelling of each literal key and escapes reserved names, even with whitespace around the dots. Once the path reaches an entity property, the naming policy applies again. Under `SNAKE_CASE`, `{"p": profile}.p.firstName` reads `{"p": c.profile}.p.first_name`.
  * Dotted paths now follow generic owners and the element type inherited by collection subclasses. Conditions and projections reject a member access such as `homes.city` on an array of beans, including `Homes extends ArrayList<Address>`. Use an index or an `EXISTS` subquery. Exact paths through nested beans use the stored `@Column` names even when the SQL builder omits those paths from its mapping.
  * Conditions and projections retain the upper bounds of wildcard and raw generic bean properties. Array checks follow renamed bean members within array elements.
  * `readItem`, `get`, `gett`, `replaceItem`, `patchItem` and `deleteItem` reject an empty item id. Such a request used to address the whole item collection. `deleteItem` with an item instead of an id does not check the id inside the item.
  * A selected expression with several spaces or line breaks (`"c.price\n  * 2"`), or with a no-break space at its ends, is accepted and keyed by its text as selected, without the outer whitespace. It failed with `IllegalStateException`, or the key had its spaces collapsed.
  * A property whose Java name starts with `$` is mapped by `@Column` and the naming policy in `Filters.expr` and selected expressions too; a `$` name that is no property is sent as written.
  * The rejection of a sub-entity property names the stored member in its bracket-accessor advice (`c["home_address"]` under `SNAKE_CASE`).
  * Member names after a nested object literal in parentheses (`{"p": ({"firstName": id})}.p.firstName`) keep the spelling of the literal's keys.
  * **Behavior change**: a string literal that the SQL builder would alter (spaces collapsed, comment-like text removed, words converted) after an array literal with a `]` in a string is rejected with `IllegalArgumentException` instead of being sent altered. This includes an array with a comment and a literal glued to a keyword (`LIKE'x  y'`).
  * A property named like a keyword after `??` (`name ?? date`) or after `x:` in a conditional (`flag ? x: date`), and a property named `array` with a subscript (`array[0]`), are mapped like any other property.
  * `x NOT LIKE ...` and `x NOT BETWEEN ...` keep their operators when the entity has a property or column named `like` or `between`. Write a left operand that is itself named like an operator with the bracket accessor (`c["like"] NOT LIKE 'a%'`).
  * `NOT` in `NOT [1, 2] = tags` and `NOT [] = tags`, and `LIKE` before an array literal or a sign (`x LIKE ['a'][0]`), are the operators instead of fields of that name.
* **HBase** preserves reversed prefix boundaries, mutation durability and binary increment amounts. Invalid families, negative timestamps and malformed mutation cells fail earlier. Reads select the newest cell across naming aliases and merge versions by timestamp. Row keys must round-trip to the same bytes after construction, including any transformation made by a setter or builder. Use `String` or `byte[]` for keys such as `"0012"`. Generated puts reject two properties targeting the same cell and repeated timestamps for one column.
  * `AnyPut.create` with a selection distinguishes column names that differ only in case, such as `UPC` and `upc`. An exact property name takes precedence, then an exact `@Column` name.
  * Generic array arguments such as `Box<List<Long>[]>` keep their component type when read. The property used to receive the stored text, which failed with a `ClassCastException` when it was used.
  * A generic row with a bound such as `T extends List<HBaseColumn<Long>>` writes one cell per version. The reader also accepts the earlier single-cell representation for these numeric versions.
  * A property of a class such as `History extends ArrayList<HBaseColumn<Integer>>` still uses one JSON cell. Declare the property as `List<HBaseColumn<Integer>>` to store each version in a separate cell.
  * HBase preserves element codecs in iterables and mixed containers, including those with nullable booleans. Distinct map keys that encode to the same text are rejected before either value can be overwritten.
  * When a timestamp repeats within a legacy collection cell, the last value wins, just as it does across cells. `AnyMutation.has` treats a null or empty wrapper as a zero-length cell value.
  * Family-based asynchronous scans reject null or empty families immediately. Asynchronous increments also reject null row keys before submitting work.
  * `AnyPut.create` with a selection that names a property twice, or under two spellings such as `firstName` and `first_name`, writes the property once instead of failing as a duplicate cell.
  * `mutateRow` returns the `Result` of the increments and appends in the batch. The asynchronous methods return `ContinuableFuture<Result>`. Recompile callers.
  * `AnyRowMutations.of(List<? extends Mutation>)` batches the mutations for their row; such a list used to become a text row key, and an empty list is now rejected. Other collections and arrays of HBase operations are rejected as row keys.
  * `scan` rejects a malformed table name at the call, and `coprocessorService` rejects a null row key. An exhausted scan iterator throws `NoSuchElementException` instead of returning null. `add(Cell)` reports an unsupported cell type with `IllegalArgumentException`.
  * Added `AnyPut.of(Object, long, NavigableMap)`. The family-map factories of all mutation wrappers copy the row key. `AnyGet` and `AnyScan` expose `setQueryMetricsEnabled`, and `AnyScan` exposes `setEnableScanMetricsByRegion`; both need a client that supports them, such as the 2.6.7 this project builds with.
  * Mapping rows to beans is 20 to 30 percent faster.
  * **Behavior change**: a property with its own codec (`@Type(clazz = ...)`, `BooleanInt`, `BooleanChar`, `Clazz<...>`, `XML<...>`, `List<Base64Encoded>`), also inside `Optional`, `HBaseColumn` or a collection, is stored in the text of that codec, which is what the read parses. A codec for the class `Number`, `XML<...>` around another codec, `XML<Object>`, and `BooleanInt` or `BooleanChar` inside a pair, tuple or nested wrapper keep the default text. A codec of map keys or values, or of the contents of a multimap, multiset or map entry, is now used to write too. It was used only to read, so the value 16 of a `Map<String, HexLong>` was stored as `16` and read back as 22. A map inside a bean that is stored as JSON text in a single cell is still written without these codecs. Filters, `has(family, qualifier, value)` and other readers that compare the old text (`true`) no longer match new cells (`1`, `Y`). Old cells read as before; only those of a codec that cannot parse the default text or takes it for another value, which already failed or were misread, need rewriting.
  * An `@Id` property with its own codec can be read back. The key is stored, as before, in the default text of its class, so `AnyGet.of(255L)` finds the row.
  * **Behavior change**: an explicit `@Column` name takes precedence over another property of that Java name, whatever their order, also in flattened nested beans. With `@Column("name") first` next to a property `name`, the cell `name` is read into `first`; earlier it could go to `name`, which lost `first` under `UPPER_CAMEL_CASE` or `SCREAMING_SNAKE_CASE`. Under the default naming policy both properties write that cell, so a row where only `name` was set now reads into `first`, or the read fails if the explicit column's property has another type.
  * **Behavior change**: reading a cell as a class without a text codec, such as `Year`, `HBaseColumn<Year>` or `Optional<Year>`, fails with `IllegalArgumentException` instead of returning a `String` in its place.
  * `mutateRow` with an empty `RowMutations` fails with `IllegalArgumentException` instead of an `ArrayIndexOutOfBoundsException` from the client.
* **MongoDB** shares projection and aggregation handling between synchronous and reactive executors. Sparse rows retain column order and nulls, each subscription has its own result storage, and cleanup preserves the original cursor failure. Typed JSON maps and arrays stored in BSON strings preserve quoted values and high-precision decimals. Ordinary top-level beans skip `_id` during mapping and apply it separately, avoiding a document copy. Abstract nested beans with builders retain their declared generic arguments.
  * Driver document types retain their native BSON contents. Multimap conversion preserves decimal scale in sets and rejects distinct keys that convert to the same key. Inherited date properties retain their declared subtype.
  * Embedded `BsonDocument` and `RawBsonDocument` values are decoded per bean or record property. Native values such as `BsonNull` are retained where the declared type accepts them. A native identifier such as `BsonString` supplies its decoded value. A `BsonString` containing JSON cannot supply a map or bean.
  * A native scalar (`BsonString`, `BsonInt32`, ...) in a document is read as the Java value it represents by a typed property, collection, map or array. It used to be read through its getters, as text like `{"value": "x"}`. Positions that accept the native value, such as `Object` or `Map<String, Object>`, keep it.
  * `toJson` and the driver codecs also share one snapshot of the inputs of nested filters and of `Filters.nin`, `Filters.all`, `Updates.pushEach`, `Updates.addEachToSet` and `Updates.pullAll`. Circular or excessively nested filters raise `ParsingException`.
  * Embedded documents, dotted fields and stored JSON use the enclosing generic type when decoding inner collections and maps. For example, a `Box<Outer<Long>.Rows>` property receives `Long` elements when `Rows extends ArrayList<T>` inside `Outer<T>`. Open type arguments retain their upper bounds. When the bound is `Object`, the decoded values keep their original types. A stored binary value remains one element of a collection of byte arrays, `ByteBuffer`s or `Binary` values.
  * Interface and abstract element types now use the declared conversion inside collections, maps and wrappers. For example, a number in a `List<CharSequence>` becomes text. Incompatible members fail at read time. One-shot inputs are consumed once and empty nested wrappers retain their position.
  * A `String` identifier read from stored JSON retains numeric text such as `1.00` or `1e3`. An unrelated property aliased to `_id` cannot change that conversion. A supplied value wrapper contributes its contents. A selected document or array `_id` can no longer be stringified as a scalar identifier. Use a document or map result for a structured ID. An embedded bean's own ID still wins, even when explicitly null.
  * Numeric tokens read as strings in stored JSON keep their spelling, including trailing zeros and exponents. `Serializable` and `Comparable` properties keep compatible BSON values and reject incompatible ones, including in mutable beans, records, collections and wrappers.
  * Document conversion rejects null, non-string and duplicate field names. Operator updates reject a sibling `_id` even when its value is null.
  * `toBSONObject` and `toDBObject` write a nested bean's `String` or `ObjectId` id as `_id`, as `toDocument` does. For nested records, they use component accessors, ignore extra getters and reject conflicting BSON field names or unsupported driver annotations.
  * `toJson` renders driver filters and BSON values nested in a `Document` or legacy object. It preserves iteration order and shares a single snapshot of ordinary maps and collections between document fields and driver codecs. Builders such as `Filters.in` iterate their inputs directly. Sharing a one-shot input with these builders requires reflective access to the driver's filter fields. Cyclic map keys, recursive compound filters and excessively deep documents raise `ParsingException`.
  * `toList` rejects a BSON value row (such as `Binary` or `BsonString`) requested as a map or bean instead of reading its getters. A single embedded document stored for a `List<Optional<Bean>>` or `List<Holder<Bean>>` property is read with the same rules as an array element.
  * A property named `_id`, or mapped by `@Column("_id")`, receives the document's `_id` whatever its type; it used to keep its default value. An `ObjectId` that the property's type cannot hold (a number, `UUID`, collection, ...) leaves it unset, because the server generates one for a document written without `_id`. A `BsonObjectId` supplied in a `Document` follows the same rules as its decoded `ObjectId`, including hexadecimal text for string IDs. Any other `_id` it cannot hold fails the read. A binary `_id` read into a `String` id gives the text of an ordinary `String` property instead of a hash that different ids could share.
  * A single BSON value (`Binary`, `Code`, `BsonString` and so on) requested as, or stored for, a map or bean is rejected with `IllegalArgumentException` instead of being read through its getters. `convertBsonValue` reports every failed conversion that way.
  * `toList` and `extractData` read `BsonDocument` rows like `Document` rows when the row type converts values. Arrays, collections and maps of BSON values keep compatible native values and convert other fields to the declared type, regardless of row order. A BSON null is read as `null` unless the declared type accepts `BsonNull`. Without selected names, the fields of a `BsonDocument` first row still name the columns of such an array or collection, but a converting one such as `Long[]` now needs selected names.
  * `extractData` puts a primitive array row type such as `int[]` whole into the one selected column. Its elements used to be spread over the columns. A map row type reads bean rows selected by `_id`, column name or alias.
  * Element types with a named codec are honored inside collections and maps. A single date, timestamp or regular expression is accepted for any declared collection or array. `toJson` renders nested `LazyBSONObject` values.
  * Asynchronous stream methods close the opened stream when the backing executor fails after starting the task.
  * **Behavior change**: the bean mapping converts the parts of a `Pair`, `Triple`, `Tuple`, `Range`, `Map.Entry` or `Multiset`, and of a `ListMultimap` or `SetMultimap` stored as a document, by the rules for list elements. A BSON date is read into a `LocalDate` part in UTC instead of the JVM's default time zone, and a part that its declared type cannot hold is rejected.
  * A `Multiset` property, record component or element stored as an array is read back.
  * An unchanged `BsonArray` read as a `List` of a type that is no `BsonValue` is now an `ArrayList`, and an unchanged document read as a `Map` whose keys are not `String` is now a `LinkedHashMap`, so both accept values of the declared types.
  * A single embedded document stored for a collection or array property is read as its one element by the rules of the element type, or rejected with an `IllegalArgumentException`; for a sorted collection or priority queue this replaces a `ClassCastException`.
  * The codec registry decodes `java.sql.Timestamp`, `java.sql.Date` and `java.sql.Time` as the requested class. A property, record component, array, row type or codec of a custom `java.util.Date` subclass now creates that class. Collections, maps and wrappers of one still hold plain `Date`s, a property with its own `@Type` codec is read by that codec, and a subclass without a usable constructor is rejected.
  * **Behavior change**: `convertBsonValue` and the codecs report malformed JSON text for an array such as `Long[]` with an `IllegalArgumentException` instead of a `ParsingException`.
  * `extractData` keeps the columns of null bean properties when rows mix beans and maps.
* **Neo4j** uses the active session's mappings for `count` and `loadAll`. Copies resolve `@Property` names and converters on the filtered type, including an explicit owner. A converter supplied on a filter takes precedence. Use Java property values. Array and collection converters receive a complete property. An `IN` comparison preserves the candidate list even when it contains a single converted value. A custom `FilterFunction` can pass each complete candidate to its transformer. Repeated distance comparisons use separate parameter names. Native point comparisons require a property name. Stored names can include a literal `%`. Mapped filters preserve case-insensitive comparisons. Distance parameter names change only in the expression, leaving quoted node identifiers intact.
  * When the executor has to reorder alternatives, filters that mix a labelled type and an abstract type without a label on the same relationship endpoint are rejected in either order. If the unlabelled type came first, the conflict went unnoticed.
  * Supply each relationship field name and target type. Invalid paths raise `IllegalArgumentException`. Direct and one-step node predicates on the same field now share a group. Use explicit Cypher for `OR` across different node paths, or for distinct deep paths that OGM groups under the same terminal field and label.
  * Relationship filters bind the intended endpoint regardless of order. Direct predicates and one-step paths can be combined with `OR` without splitting a group joined by `AND`. Use explicit Cypher for disjunctions that involve a longer path, mix relationship properties and endpoints, or have two alternatives that each require both endpoints. Combinations that cannot be represented faithfully raise `UnsupportedOperationException` before dispatch. See the executor Javadoc for OGM's label restrictions and the fallback for custom filter classes.
  * Node filters containing `OR` must use one predicate group. When an endpoint expression uses `OR`, supply relationship predicates in explicit Cypher. The executor checks the entire expression before `count` or `loadAll` dispatch.
  * A path of several steps from a relationship entity's endpoint is rejected with `UnsupportedOperationException` when its first step names a narrower type than the endpoint field allows and another mapped type of that field can have the second step's relationship in the same direction and to the same label. OGM drops the narrower label, so such a query also matched the other types. Add a filter on the endpoint itself or use explicit Cypher.
  * A session that held more than 1024 nodes or relationships is not returned to the pool, because OGM keeps its grown tables.
  * `loadAll` by objects finds entities whose topmost superclass has no label, such as an abstract base class without `@NodeEntity` that only holds the ID, and relationship entities whose topmost superclass has another type. The result was empty, or the call failed with a `MetadataException` if that superclass has no ID. **Behavior change**: objects of several classes that share no label, such as a `Person` and a `Company` below that base class, are rejected with a `MappingException` instead of giving an empty result. Reload the objects of each class separately.
  * Neo4j reloads an unannotated subclass of a relationship entity using its node labels. Combining nodes and relationships in one reload raises `MappingException` before the query runs.
  * **Behavior change**: `loadAll` by IDs or objects resolves Java field names in a `SortOrder` to their `@Property` names and quotes them, like the class-based overloads. The sort used to be ignored for such fields. A Java field name, ignoring case, takes precedence over a stored name. Names given with backticks and expressions such as `location.x` are now taken as one property name; use explicit Cypher for expressions.
  * **Behavior change**: an `OR` across both endpoints of a relationship entity is rejected with `UnsupportedOperationException` if a filter names a subclass of the endpoint type, another alternative does not filter that endpoint, and another mapped type of the field lacks the label. Such queries silently left out matches.
  * **Behavior change**: a filter path through an abstract class or interface without a label is rejected with `UnsupportedOperationException`; it silently matched nothing. A filter on such a type throws the same exception instead of a bare `NullPointerException`.
* **Subclass and reflection compatibility**
  * `DynamoDBExecutorBase` no longer exposes its JSON token classes, format caches or low-level parsing helpers. Use `readJsonText` and `readNestedPropValue` for conversions. The SDK v2 executor inherits `getAttrName`, `checkDatasetRowType`, `checkNoKeyAttributeAlias` and `checkReadableEntityClass` from the base class. Code in the v2 package that called the protected methods directly may need to change.
  * Use `MongoDBBase.toDocument(Object)` in place of the protected overload with the unused boolean.
  * The Cassandra base class's `entityKeyNamesMap` holds explicit registrations only. Both async executors now inherit the CQL string overloads of `findFirst`, `stream`, `queryForSingleValue` and `queryForSingleNonNull`. When looking them up by reflection, use `Class.getMethod` to include inherited methods.
  * The expression, name-and-value, collection and map overloads of `CqlBuilder.set` now declare `CqlBuilder` as the return type. Reflection can also report compiler-generated bridge methods.
  * `DynamoDBExecutorBase` no longer exposes its value conversion helpers, such as `convertValue` and `convertNativeContainer`. `CassandraExecutorBase` no longer has `setDottedPathValue`, and `newBuilderIntermediates` is private.

## 2.9.4
* Improvements and bug fixes
  * Upgraded to abacus-common 8.3.6 and abacus-query 4.10.1. What changes for CqlBuilder:
    * **Behavior change** — `set(map, excludedPropNames)` rejects a `null` or non-String map key with `IllegalArgumentException` even when the exclusion set contains it (it was dropped before), as `insert(map, excludedPropNames)` always did.
    * An exclusion set whose `contains` throws `ClassCastException` or `NullPointerException` (a raw-typed `TreeSet<Integer>`, a throwing comparator) still excludes nothing in `set(map, ...)`, `insert(Class|bean, ...)`, `insertInto(Class, ...)`, `update(Class, ...)` and `select(Class, false, ...)`; with 4.10.1 alone these calls failed.
    * **Behavior change** (abacus-query) — a sub-entity property (`"home.street"` of a bean-typed `home`) as a `SET` or `INSERT` target is rejected with `IllegalArgumentException`; it rendered the other table's column (`addr.street`), which Cassandra rejects.
    * **Behavior change** (abacus-query) — `SqlDialect.builder().build()` and a `null` dialect now default to `PARAMETERIZED_SQL` (was `RAW_SQL`), and a `KEBAB_CASE` dialect cannot be built. The predefined `Dsl` constants (`PSC`, `SCCB`, ...) are unchanged.
    * A comment removed from a raw expression no longer leaves its space behind (`a = 1 /* x */ AND b = 1` renders `a = 1 AND b = 1`).
    * **Breaking change** — the deprecated protected `CqlBuilder.from(String, String)` is removed, as in abacus-query. A call with two table names now reaches `from(String...)`, which rejects them, also when they are equal.
    * `batchInsert` reads the supplied collection once, so a single-pass collection works. Some messages about invalid map keys and empty map rows changed.
  * Edge-case fixes:
    * CosmosContainerExecutor: a `@Table` subquery source holding a string literal (`(SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x')`, also with a `)` inside the literal) is kept as written; it was replaced by `FROM c`, silently dropping its filter. A source whose quote does not close is still dropped. Under `SCREAMING_SNAKE_CASE`, with properties `value` and `from`, `SELECT VALUE value FROM ...` in a raw sub-query keeps its `FROM` keyword (it became `c["FROM"]`). A name with whitespace after the alias dot (`c. meta.k`) is sent as written instead of failing with `StringIndexOutOfBoundsException`.
    * CassandraExecutor (driver 4): a `LocalDate` outside the CQL `date` range in a `vector<date, n>` (bound as a `CqlVector`, a `List`, in a collection or as a UDT field) is rejected like one in a `list<date>`; the driver stored it wrapped around. A `list`/`set`/`map` of vectors that holds a `CqlVector` before a `List` or array binds each as a `CqlVector` (it failed to encode).
    * BigQueryExecutor: the elements of a `REPEATED STRUCT` column read into `List<Map<String, List<E>>>` or `Map<String, List<E>>[]` hold the declared element type (`com.google.cloud.Date`, `Long`), as a `Map<String, List<E>>` read from a `STRUCT` does; they held the field text.
    * MongoDB: blank text stored for a `List<ByteBuffer>`/`Set<ByteBuffer>` property is read as `null` (it failed with `NullPointerException`); base64 text for `Optional<List<ByteBuffer>>` or `List<Optional<ByteBuffer>>` is read as buffers ready for reading. A number no `long` holds (`NaN`, `1e300`) stored for a date-time inside nested wrappers (`Optional<Optional<Instant>>`, `Holder<Optional<Instant>>`) is rejected like for one wrapper. The JSON array text of epoch numbers for a `List<LocalDate>` (any collection or array of a UTC date-time class) is read in UTC, as for a subclass of `ArrayList<LocalDate>` and a BSON date; it used the JVM's time zone.
    * **Behavior change** — MongoDB: two keys of a stored map that are read as the same key of the declared key type (`{"1": ..., "01": ...}` into a `Map<Integer, ?>`, or a `Map<Long, ?>`-binding class) are rejected with `IllegalArgumentException` naming both keys and the map type; the later entry replaced the earlier one silently. Documents with such keys no longer read.
  * **Behavior change** — CqlBuilder: `append(String)`, `appendIf` and `appendIfOrElse` now validate their fragment like every other raw CQL text: a top-level `;` (also a trailing one, e.g. `append(";")` after `batchInsert(...)`) and a fragment that ends inside an unclosed `'...'`, `"..."` or `$$...$$` are rejected with `IllegalArgumentException`, and the builder is left unchanged.
  * CqlBuilder: a `$$...$$` string in a raw expression is kept byte for byte wherever it stands (`{k:$$Hello  World$$}` no longer has its text rewritten), and the identifiers after it are converted by the naming policy (`$$it's$$ AND lastName = 'x'` renders `last_name`). Comments after such a string are dropped, as elsewhere.
  * **Behavior change** — AsyncMongoCollectionExecutor: added the typed `groupBy(String|Collection, Class)` and `groupByAndCount(String|Collection, Class)` overloads and `stream()`/`stream(Class)`. `async.stream(null)` is now ambiguous at compile time (it always failed at run time); cast the argument, as with the sync executor.
  * **Behavior change** — CassandraExecutor (driver 4): a number bound to a `date` or `time` column that is not a whole number of milliseconds (`1.5`, `NaN`, a value beyond the `long` range) is rejected with `IllegalArgumentException` instead of being truncated, as for `timestamp`; a value converted to a day outside the CQL `date` range is rejected instead of wrapping.
  * CassandraExecutor (driver 4): an empty collection of the wrong kind for a collection field of a UDT (an empty `Set` for a `list<text>` field, an empty `Map` for a `list` field) fails with `CodecNotFoundException`, as a non-empty one does; a `Set` given for a `list` of UDTs (or a `List` for a `set` of UDTs), empty or not, is copied into the field's kind.
  * **Behavior change** — CosmosContainerExecutor:
    * SQL comments (`-- ...`, `/* ... */`) in raw expression and sub-query text are removed before the query is rewritten, so a `?` or a quote inside a comment no longer affects parameter binding; write `a - -1`, not `a --1`.
    * `IS [NOT] NULL|TRUE|FALSE|?` is also rewritten when it follows `)` directly or is separated by tabs/line breaks, and inside a sub-query projection (`SELECT VALUE t.x IS NULL FROM ...`).
    * A generated `FROM` source that is neither a plain identifier nor a `(SELECT ...)` sub-query (for example a `@Table` name containing a space) is replaced by `FROM c`.
    * With a numeric `@Column` name that the SQL builder alias-qualifies (`@Column("2023")`), a bare `2023` in raw text stays the number instead of becoming `c["2023"]`. The same holds for a column name containing `.` or `+` (`@Column("1.5")`, `"+7"`): a number written in raw text is always the number; reach the column through its property name (`Filters.eq("rate", 1)`, `Filters.expr("rate > 1.5")`) or `c["1.5"]`.
    * A condition on a path through a bean-typed property (`Filters.eq("homeAddress.city", "x")`) addresses the document path (`c.homeAddress.city`, each segment by its `@Column` name or the naming policy) instead of the nested class's name (`c.address.city`), which matched nothing. A path through a collection or array of beans (`homes.city` with `List<Address>` or `Address[] homes`) is rejected with `IllegalArgumentException`, in a condition and in a selection, in any spelling of the property names (`children.Id`, `HOMES.city`) and whatever the path ends in (`homes.country`, `homes.phones`); test the elements with an `EXISTS` sub-query. A nested `@Column` name written with the item alias (`c["first.name"]`, `c.geo.city`) continues the nested path (`c.home["first.name"]`) instead of adding a member named `c`.
    * A selected expression containing `\"` (`CONCAT(name,"\"")`) is projected correctly.
  * **Behavior change** — MongoDB (`MongoDBBase`, sync and reactive executors):
    * `extractData` without `selectPropNames` no longer fails when the first row's only field is `null` for `Object`/`Serializable`/`Iterable`/BSON value row types.
    * `extractData` into a `Map` class that binds its value type (`LongMap extends LinkedHashMap<String, Long>`) converts the selected columns to that type, as `toList`/`readRow`/`stream` do; `readRow` into a sorted collection that binds its element type accepts mixed `int32`/`int64` values.
    * A `Binary`/`Code`/`CodeWithScope`/`Symbol` property whose stored value is another kind of value, or a non-empty embedded document with none of that class's own fields, is rejected with `IllegalArgumentException` instead of a `ParsingException` or a silent `Code{code=null}`. The legacy `{type, data}` Binary document is also readable as a single value, and subtypes above 127 are read correctly.
    * The close handler of `MongoDB.stream(cursor)`/`stream(cursor, rowType)` releases the cursor once it has run.
  * BigQueryExecutor: the mapping plans of nested `STRUCT` and `REPEATED STRUCT` bean values are built once per result instead of once per value (`toList`/`list`/`stream`/`extractData`).
  * HBase: the `ByteBuffer` sliced factories of `AnyPut`/`AnyDelete`/`AnyAppend`/`AnyIncrement` copy only the requested slice; `NullPointerException` for a wrapped mutation with a null family cell map is documented.
  * **Behavior change** — HBase: a value wrapper (`Optional`, `u.Optional`, `u.Nullable`, `Holder`, also nested) of an empty `byte[]`/`ByteBuffer` used as a row key is treated like a bare empty `byte[]` (rejected by every operation that builds a `Get`/`Put`/`Delete`/`Increment`/`Append`/`RowMutations`, unbounded as a scan bound) instead of addressing the row `"[]"`. A wrapped `byte[]` cell whose bytes are empty or are themselves text of the form `"[1, 2]"` is written as the text of its bytes (`"[91, 49, 44, 32, 50, 93]"`), so that every value reads back exactly and no two values share a cell; attributes store the raw bytes.
  * **Behavior change** — CassandraExecutor (driver 4): a `java.time.LocalDate` outside the CQL `date` range bound as is (bare, wrapped, as an element of a list/set/map of dates, or as a UDT field) is rejected with `IllegalArgumentException` instead of being stored as another day.
  * CassandraExecutor (v3/v4): whether a registered codec takes a container value no longer depends on earlier binds, and a codec registered after a failed bind is used (the cache of failed lookups is removed). **Behavior change:** an array or a `Collection` bound to a `list` or `set` column is also offered to every codec registered for that CQL type, not only the first, so a registered `int[]`-to-`list<int>` or `Set`-to-`list` codec is used instead of the value being converted into the column's collection. A value no codec accepts costs one failed registry lookup per bind (about 2 to 13 microseconds). Batch updates by property map no longer do quadratic work per row.
  * DynamoDB mappers (v1, v2, async v2): a put or batch put of a subclass instance writes the key that was validated, and a put, batch put or update of a subclass instance reads each key property once.
  * **Behavior change** — BigQueryExecutor: `extractData`/`query(Class, ...)` type a dotted column (`address.zip`) by the nested bean property, as `toList`/`list`/`stream` do, instead of leaving the raw cell text.
  * **Behavior change** — MongoDB: a container class that binds a type variable inside a type argument of its supertype (`Nested<T> extends ArrayList<List<T>>`, `LongLists extends Nested<Long>`) converts its nested elements to the bound type instead of keeping the decoded `Integer`s; so does a raw, `<?>` or `<Object>` use of a generic container class for the types the class itself fixes (`Fixed<T> extends ArrayList<Long>`), and an inner class of a parameterized outer class (`Outer<Long>.Rows`, as a supertype or a declared property type) for the enclosing class's type arguments. A single value stored where a typed collection is declared (`2` in a `List<List<Long>>`, `5` for a `LongList` property) is wrapped and converted to the element type, or rejected if it cannot be, instead of being kept as decoded; a raw, `<?>` or `<Object>` use of a generic container class reads every document as the class with each unbound type parameter bound to its bound (`Object`, or `Number` for `T extends Number`) does, so the declared shape is always enforced and only the unbound leaf is kept as decoded. A single value or an embedded document stored for a property whose type is or contains such a class (`LongList`, `LongList[]`, `List<LongList>`, `Optional<LongList>`) is wrapped and converted by the declared type, or rejected; ordinary properties (`List<String>`, `List<Long>`, `Object[]`) read as before. A single value for a container class whose element type never ends (`Self extends ArrayList<Self>`) is rejected with `IllegalArgumentException` instead of a `StackOverflowError`. See "Container Classes That Bind Their Types" in the `MongoDBBase` Javadoc. Legacy `BSONTimestamp` text is read by the zone short names of JDK 21 and JDK 25 alike, whichever JDK wrote it (`TRT` text is readable under JDK 25); as under JDK 21, a name that zones of different offsets share under either JDK (`AST`, `MDT` in the summers of 2015 to 2020) is read only in a zone that carries it.
  * **Behavior change** — requires abacus-common 8.3.5 (the DynamoDB executors call `PropInfo.isSkippedOnWrite()`, which 8.3.4 does not have). Effects of the library upgrade that reach this library:
    * A record with a helper getter (`getLabel()` beside its components) and an immutable `@Entity` bean with a computed getter (no backing field) are readable by every executor: they are built through the canonical constructor or a constructor over their field-backed properties, and the computed attribute/column/cell is ignored on read (it is still written). Earlier this failed with `UnsupportedOperationException`.
    * A fractional number read into a `java.time.Duration` is truncated to whole milliseconds by the library's conversion (`1.5` gives `PT0.001S`); earlier it failed with `NumberFormatException`.
  * **Behavior change** — DynamoDB (v1, v2, async v2): the computed attribute of such a record or immutable bean is not decoded on read at all, so a stored value that no longer fits the getter's type cannot fail the item (top level, nested `M`, `L` elements). Raw `Optional`/`Nullable`/`Holder` row classes hold the attribute's native value (`B` as `byte[]` in both SDKs, `BOOL` as `Boolean`, `L`/`SS`/`NS` as a `List`, `M` as a `Map`) instead of its text. A mapper put or batch put of an instance of a plain `Map` subclass of the entity class writes the validated key in place of an entry named like the key attribute.
  * **Behavior change** — CassandraExecutorBase: `registerKeys` stores each key under the property's own name, so a key whose getter is spelled differently from its field (`private String userID` with `getUserId()`, or `Url` with `getURL()`) is named in `WHERE` and in `exists(...)` by the property's column (its `@Column` name, or the naming policy applied to the property), as the `SELECT`/`INSERT` column lists name it, instead of by a column derived from the getter. `getKeyNames` returns `[userID]`/`[Url]` for those two shapes (was `[userId]`/`[url]`); with abacus-common 8.3.5 an acronym field spelled like its getter (`URL`/`getURL()`) gives `[URL]` (was `[url]`). Map rows and updates keyed by either spelling are still matched to the key.
  * **Behavior change** — CqlBuilder: a `SqlDialect` named after a CQL product that also contains a relational product's name (`ScyllaDB-mysql`, `Cassandra on SQL Server`, `mysql-cassandra-bridge`) renders plain CQL, exactly as an unnamed CQL dialect does (no backtick aliases, no `FETCH FIRST`, no `flag = 1`); that builder's `sqlDialect()` returns the dialect without its product info. A fragment given to `append(String)`, `appendIf` or `appendIfOrElse` that ends in an unterminated `//` line comment is followed by a line break at once, as one ending in `--` already was, so nothing written after it (the next fragment, `IF ...`, `ALLOW FILTERING`, a `SET` continuation, a `JOIN`) is commented out (`SET a = ? // c, b = ?` silently dropped `b`); a statement ending in such a fragment now ends with `\n`. A raw expression (`where(String)`, `onlyIf(String)`, `Filters.expr`, an expression value) whose rendered text ends inside a `--` comment that the builder's tokenizer does not see (`fl = [']'] -- c`, where `[...]` reads as a bracket-quoted identifier) is also followed by a line break, so the `LIMIT`, `IF` condition, `AND` operand, next `SET` assignment or `VALUES` item written after it is no longer swallowed by the comment (a conditional `DELETE` could run unconditionally).
  * **Behavior change** — ParsedCql (and the executors' named-parameter CQL): a named marker whose unquoted name is glued to a string literal or quoted identifier (`:x'a'`, `:x"a"`, `{f: :x'a'}`, `IN :x'a'`) is rejected with `IllegalArgumentException` (the literal was taken into the parameter name). A native `:name` that starts an entry of a `{...}` literal (`{:k: 'v'}`, `{'a': 1, :k: 2}`, `tags + {:tag}`, `{:a, :b}`) is a parameter, rewritten to `?` and counted like a map value or list element already was (it was left in the CQL and not bound); a statement that mixes such a marker with `#{...}` is rejected as mixing parameter styles. A name written with a space after its `:` (`: k`) is still rejected, and the message now says to write the name right after the `:`. Note that Cassandra 5.0 rejects bind markers anywhere inside a collection literal.
  * **Behavior change** — HBase: `AnyAppend.addColumn(family, qualifier, Object)` appends the raw bytes of a wrapped `byte[]`/`ByteBuffer` (it applied the whole-cell escaping, so `Optional.of(new byte[0])` appended the two bytes `[]`), and `has(family, qualifier, [timestamp,] Object)` of `AnyAppend`, `AnyIncrement` and `AnyDelete` compares a wrapped `byte[]` exactly as those mutations queue it (`AnyPut` is unchanged). A versioned property of wrapped `byte[]` inside a generic nested bean (`Box<List<HBaseColumn<Optional<byte[]>>>>`, also the single-column and version-map forms) stores each version's raw bytes and still reads the single text cell earlier versions wrote as its versions; a version written there without a value by abacus-common up to 7.8.7 (`"3:null"`) reads as an empty wrapper (it was read as a one-byte array). A version whose array is itself exactly such text is stored in the escaped text form, so every array reads back unchanged.
  * **Behavior change** — BigQueryExecutor: a value wrapper with a declared content type (`Optional<T>`, `Nullable<T>`, `Holder<T>`, `java.util.Optional<T>`; also as a collection or array element, a nested `STRUCT` property, nested wrappers) is read as `T` and then wrapped, so `BYTES`, `TIMESTAMP`, `TIME`, `DATE`, `RANGE` and `STRUCT` cells are decoded for it (they failed, held the cell text, or held an empty buffer). A `RANGE` cell read into a wrapper with an `Object` element holds the `Range` itself.
  * **Behavior change** — BigQueryExecutor, typed containers:
    * A value-wrapper property whose content is a collection, an array or a `FieldValueList` reads a `REPEATED` column exactly as a property of that content type (`Optional<List<List<Long>>>`, `Holder<Long[][]>` and `List<Optional<List<Long>>>` over `REPEATED STRUCT`, `Optional<FieldValueList>` and `Optional<ArrayBlockingQueue<Long>>` threw). An `Object`-content wrapper nested in another wrapper (`Optional<Optional<Object>>`) read from a one-field `STRUCT` holds the inner wrapper, as from a scalar cell.
    * A `STRUCT` cell read into an array whose component type has type arguments (`Optional<Long>[]`, `Holder<Instant>[]`, `List<Long>[]`, `Map<String, Long>[]`, `Box<Long>[]`) reads each field as a property of the component type (typed values, or that property's exception) instead of raw-class values such as the field's text or a `List<String>`; a NULL field is an empty `Optional`/`Nullable` or a `null` `Holder`.
    * An `Iterable` type that is neither a `Collection` nor a bean (`Iterable<Object>`, `Iterable<Instant>`, `Iterable<com.google.cloud.Date>`) holds only `Iterable`s wherever a property declares it: a `REPEATED` column is read into `Iterable<E>` exactly as into a `List<E>`, natively decoded, also as a wrapper's content or an array element (a plain `Iterable<Object>` property threw), and a scalar cell or field is rejected with `IllegalArgumentException` (`Optional<Iterable<..>>`, `List<Iterable<..>>` and `List<Optional<Iterable<..>>>` held its text). Such an `Iterable<E>` read from a `STRUCT` as an array element (`Iterable<Long>[]`) or as the element or value of a collection or map (`List<Iterable<Long>>`, `Map<String, Iterable<Long>>`) holds its elements converted to `E` (it held their text), an element that cannot be built as `E` fails the read (as that conversion fails) instead of being kept, and a `STRUCT` field read into it is rejected with `IllegalArgumentException`. This includes `java.nio.file.Path`, an `Iterable`: `Optional<Path>` and `List<Path>` reject text as a plain `Path` property already did, instead of holding `String`s. An immutable container of such `Iterable`s (`ImmutableList<Iterable<Long>>`, `ImmutableSet<..>`, `ImmutableMap<String, Iterable<Long>>`) holds the converted elements in a new container of its class (the read failed with `UnsupportedOperationException`).
    * A `Map<String, List<E>>` or `Map<String, Set<E>>` read from a `STRUCT` reads each field as a property of the value type reads it, natively decoded: a `Map<String, List<com.google.cloud.Date>>` over `STRUCT<d ARRAY<DATE>>` holds `Date`s (its lists held the DATE text).
    * A one-field `STRUCT` whose field is NULL, read with a wrapper or primitive-optional row or value class (`toList`/`list`/`stream`/`queryForSingleValue`/`queryForSingleNonNull`), is the empty value instead of a `null` row, `Nullable[null]` or a `NullPointerException`.
  * **Behavior change** — CassandraExecutor (v3/v4), binding:
    * A `Map` bound to a UDT column, given for a nested UDT field, or as a UDT element, key or value of a `list`/`set`/`map` column (also inside an `Optional`/`Holder`, a `Set`, an `Object[]`, or beside driver UDT values), is written as that UDT when at least one key is exactly (case-sensitively) a field name of the UDT, so an entity read with a UDT column as a `Map` property can be written back. A `Map` with no such key, an empty one included, is rejected with `CodecNotFoundException` (for a nested UDT, naming the field path such as `o.inn`; the same holds for the value of a `UDTCodec<Map>`), so a misspelt key cannot overwrite the stored UDT with nulls; bind a `Map` with a field mapped to `null` to write a UDT of nulls.
    * A UDT field value of the wrong type fails with a `CodecNotFoundException` naming the parameter and the field. Bind and UDT-field messages name a value of a JDK-internal collection class by its interface (`List`, `Set`, `Map`; it was `List12`). Driver 4: a container bound to a column of another kind fails with `CodecNotFoundException` instead of a bare `ClassCastException`; a `ClassCastException` thrown by a registered codec is rethrown as is.
    * Driver 3: a `UDTCodec` writes an `inet` field, and every UDT field (also a `list`/`set`/`map` field) is written with the codec chosen for its value, as for columns. ISO time text (`01:02:03.5`) bound to a `time` column is accepted.
  * **Behavior change** — CassandraExecutor (v3/v4), reading into text targets (`String`, `CharSequence`, `StringBuilder`, `Optional<String>`, `List<String>`, ...): a `list`/`set`/`map` of UDT or tuple values is its CQL literal (`[{street:'x',zip:9}]`; it failed with `ParsingException`), also for a single-value read and, with driver 4, a bare UDT or tuple column; a collection of blobs, `inet`, `duration`, `date`, `uuid` or `timestamp` values is the collection of each element's text as a `List<String>` target holds it (`["2020-01-02T03:04:05.678Z"]`; some failed with `ParsingException`, timestamps were epoch milliseconds, blobs were garbage), also as a UDT field read into a `Map<String, String>`, and whether or not a registered codec decodes the elements into arrays (`ExtraTypeCodecs.*_LIST_TO_ARRAY`); an `inet` value is the address text for every text-like target (was `/127.0.0.1` except for `String`). Driver 3: a `timestamp` keeps its milliseconds (`2020-01-02T03:04:05.678Z`) and a `time` value is ISO time text (`01:02:03.123456789`) as with driver 4 instead of its nanosecond count; numeric targets are unchanged. Base64 text read into a `ByteBuffer` (also in a list, array, `Optional`, set or map key) is readable from position 0.
  * **Behavior change** — CassandraExecutor (v3/v4), vectors, single values and maps:
    * Driver 4: a `vector` column is read element by element. Into a collection, array, `Optional` or `List<String>` target it holds its elements (into an `Object[]` it held the `CqlVector` itself; into an `int[]` the elements are truncated as for a `list<float>`); into a text target it is the vector's text with each element's text (blob elements as base64, UDT and tuple elements as their CQL literal), also when the vector is nested in a `list`, `set` or `map`. A `List`, `Set` or array binds to a `vector` column, to a `vector` UDT field (also through a `UDTCodec` bean) and as vector elements, keys or values of a collection column, so an entity read by these rules can be written back; an element that cannot be converted to the element type without loss is rejected with `IllegalArgumentException` naming the parameter and path.
    * `queryForSingleValue`/`queryForSingleNonNull` of a UDT column into a `Map` or bean class (or an array of them) returns the field map or bean (driver 4 gave a `{type=...}` map or an empty bean; driver 3 parsed the values from the CQL text, reading a blob as a hex number and timestamps as `Long`s); a tuple read into a map or bean throws `ParsingException`.
    * A `map` column read into a `List<String>`, `Set<String>` or `String[]` property holds one element, the map's text by the text rules (base64 blobs, ISO timestamps with milliseconds, time and address text), and read into a `List<Map<...>>` property one element converted as a `Map` property is (blob values were empty or held the collection's frame bytes).
    * Binding: a failure below a UDT column names the full field path (`inn.zip`, `items.zip`) and the parameter; a `Set` of field maps (driver 3: also of times of day) bound to a `list` keeps every element; map keys that are converted to the same key (UDT keys; driver 3: two times of day in a UDT map field; driver 4: vector keys) are rejected with `IllegalArgumentException` instead of the last entry silently winning. UDT values given as field maps are bound and encoded without a failed codec lookup per value (a `list<frozen<udt>>` of 1000 field maps: from 15 ms to under 1 ms with driver 4, from 24 ms to 2.7 ms with driver 3).
  * **Behavior change** — CosmosContainerExecutor:
    * Property names inside an array literal (`[firstName, id]`) and glued to `:` (`cond ? a:b`, `{a:b}`) are mapped by the naming policy and `@Column` like any other name, in conditions and selections, and a path through a bean collection there is rejected as elsewhere (in a selection such names failed with `IllegalStateException`, in a condition they were sent unmapped). Object-literal keys are sent exactly as written under every naming policy (under `SCREAMING_SNAKE_CASE` a key after `,` was upper-cased). Under `SCREAMING_SNAKE_CASE` an upper-case keyword inside such a literal (`[x IS NOT NULL]`) stays a keyword even when the entity has a property named like it.
    * A raw expression in which the SQL builder would alter a string literal (for example after a `]` held in another string of an array literal), also inside a sub-query written in `Filters.expr`, is rejected with `IllegalArgumentException` instead of being sent with the altered literal.
    * `x = ? AND [...]` and `? OR ...` keep `AND`/`OR` as operators (the keyword after a `?` placeholder was read as a property name).
    * Selecting a path through a collection or array of beans names `c["homes"]` (the bracket accessor) as the way to select the array.
    * A path through a property whose `@Column` name differs from its policy name addresses the column, in a condition, a selection and a selected expression (`firstName.length` with `@Column("fn")` is `c.fn.length`; `"meta.k = 1"` with `@Column("m") Map meta` is `c.m.k = 1`; also a `@Column` bean with nested `@Column` names, and a property whose Java name starts with `$` or a non-ASCII letter); the rest of the path follows the naming policy. A name starting with `c.` is always qualified by the item alias, never a path through a property named `c`.
    * **Breaking change** — in a sub-query written in `Filters.expr` or a selected expression, a property of the item must be qualified with `c`, as in Cosmos DB itself and in abacus-query: write `EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = c.firstName)`. An unqualified name in it is a keyword or an alias of the sub-query. It follows the naming policy but is no longer mapped to a property (`FROM t IN tags` was sent as `FROM t IN c.tags`).
    * With an entity that has a property or column named like a clause keyword (`value`, `order`, `select`, `top`, ...), the keywords of a raw sub-query (`EXISTS(SELECT VALUE t FROM t IN c.tags WHERE ...)`) stay keywords, so such queries are no longer syntax errors; write the property as `c.value`. A raw sub-query with an unterminated literal or a name glued to a quote is rejected instead of being sent.
    * A selection that starts with a dot (`".5 + homeAddress.city"`) gets the same path checks as any other selection; names inside a subscript that the SQL builder copies as written (a subscript holding a comment, nested 8 or more deep, unclosed, or after a combining mark) are mapped; the structured conditions after a nested array literal keep their keywords.
    * `NOT x IS TRUE` (and `IS FALSE`, `IS ?`) is sent as `NOT (c.x = true)`: Cosmos DB binds a unary `NOT` tighter than a comparison, so the unparenthesised `NOT c.x = true` silently dropped the items whose `x` is null, missing or not a Boolean.
  * **Behavior change** — MongoDB (`MongoDBBase`, sync, async and reactive executors and mappers):
    * A Dataset query whose row type is a single-value class that is not a bean (`Holder`, `MutableBoolean`, `AtomicBoolean`, `Triple`, `GregorianCalendar`, `ByteBuffer`, `TimeZone`, BSON value classes) reads the one field of each returned document into a column named after that field (the column was `value` and its cells held the wrapper itself; `GregorianCalendar` and `ByteBuffer` were rejected). A document carrying `_id` beside the field needs a projection or one selected name, otherwise the query fails with `IllegalArgumentException`.
    * A `TimeZone` is stored as its id string instead of a `{rawOffset, _id}` document (documents written earlier are still read; a filter on a time zone now matches the new form only). A target declared as a `TimeZone` subclass the zone of an id is not (`SimpleTimeZone`) is rejected with `IllegalArgumentException`; only the id is kept, so a zone with custom rules reads back as the named zone.
    * A number read into `Calendar`, `GregorianCalendar`, `XMLGregorianCalendar`, `LocalDate`, `LocalDateTime`, `LocalTime`, `ZonedDateTime` or `OffsetDateTime` is the instant of those epoch milliseconds in UTC, as a BSON date already is (it was read in the JVM default zone); a BSON date read into an `XMLGregorianCalendar` is in UTC too. The same holds for the content of a `Holder<T>`, which is now read exactly like an `Optional<T>` in every position (a `List<Holder<Long>>` holds `Long`s, a single value for a `Holder<LongList>` is wrapped and converted). A single value stored where a collection or array of a date-time class is declared (`List<LocalDate>`, `Calendar[]`, `Optional<List<ZonedDateTime>>`, a record component, a generic bean's type argument) is read by one rule in every position: a BSON date or number is the one element in UTC, JSON-array text (`["1971-01-01"]`) is that array, blank text is `null`, and other text is the one element read by its class's text rule (`"1971-01-01T00:00:00Z"` failed with `ParsingException` as a bean property). A value stored as an element of a `Calendar`, `XMLGregorianCalendar` or `Number` container is converted or rejected instead of being kept as decoded. Text is otherwise read by the library's text conversion.
    * A dotted key inside the embedded document of a parameterized bean (`{box: {"value.id": 7}}` for a `Box<Inner>`) is read like the same key in the outer document (it was dropped), and a single value stored for a property of an inner class of a parameterized type (`Outer<Long>.Rows`) is wrapped and converted by the enclosing type's arguments.
    * An acronym id property (`ID` with `getID()`/`setID()`) is mapped to `_id`, like an `id` property (it was written as an ordinary `ID` field next to a generated `_id`); a document written that way earlier (`{ID: "abc", _id: ObjectId}`) is read with its stored `ID`.
    * A raw or wildcard use of a container class that hands a bounded type parameter on (`NumList<T extends Number> extends ArrayList<T>`) reads its elements as that bound (`"1.5"` becomes a `Double`, `"x"` is rejected). A dotted key through a generic superclass or inside the embedded document of a parameterized bean is converted by the bound type arguments. A container class whose element type never ends through an `Optional`/`Nullable` (`Rec extends ArrayList<Optional<Rec>>`) is rejected with `IllegalArgumentException`, like `Self extends ArrayList<Self>`. An embedded document with none of the class's own keys (`{x: 1}`) read as a BSON value class (`BsonInt64`, `BsonString`, `BsonBoolean`) is rejected with `IllegalArgumentException` instead of being read as a value.
    * The single-value Dataset rule above applies to every row: a row holding a field other than the column, or a second field, is rejected with `IllegalArgumentException` instead of being cut down to the first row's field, a missing or `null` field is a `null` cell, and empty or `null` leading rows no longer fail the result. A `TimeZone` (or subclass) row type reads the selected or dotted field as one value in `findFirst`/`list`/`stream`/`get`, `groupBy`/`distinct` and Dataset `query` (it returned the zone of `_id` or failed), and a dotted Dataset column holds `TimeZone`s instead of text. `extractData` with an `Object`, `Serializable`, `Iterable`, `Cloneable`, `RandomAccess` or `Bson` row type uses the single-value rule whenever any row is a `Document`, so the result no longer depends on row order.
    * A value that cannot be converted to `Number`, `TimeZone` or another class stored as text (`ZoneId`, `Year`, `Locale`, `Charset`, ...) is rejected with `IllegalArgumentException`, as a single value and as a property (it was `UnsupportedOperationException` or `ParsingException`, or the value was kept as decoded inside a container). Text that cannot be read as the `java.time` class of a target (`"abc"` for a `LocalDate`, `Instant`, `Optional<LocalDate>` or `List<LocalDate>` property, element or record component) is rejected with `IllegalArgumentException`, with the `DateTimeException` as its cause.
    * A number that cannot be epoch milliseconds (NaN, ±infinity, outside the `long` range) is rejected with `IllegalArgumentException` for `Date`, `Instant`, `Calendar`, `LocalDate`, `ZonedDateTime` and the other date-time targets, also inside `Optional`/`Holder`/`Nullable` (it was clamped to the year ±292278994 or read as the epoch). A `ByteBuffer` target or property rejects a value that is neither binary data nor text (a boolean, number, date, ObjectId, list or document) with `IllegalArgumentException` instead of decoding its text as base64, and a `ByteBuffer` read from base64 text (the form earlier versions wrote) is returned ready for reading (it came back positioned at its end, with nothing remaining), also as the one element of a `List<ByteBuffer>` or `Set<ByteBuffer>` property stored as a single text. A number of a `Number` class other than the JDK and abacus-common ones is checked by its value as well (it was taken for an integral number and saturated).
    * `toBSONObject`/`toDBObject` keep value classes (`Binary`, `Code`, `BsonString`, `TimeZone`, `JsonObject`, ...) as values, as `toDocument` writes them (they were flattened to their accessor maps, so a filter built from them did not match the stored document).
    * An `Iterable<T>` property, element or record component (also inside a collection or `Optional`) is read exactly as the same position declared `List<T>`. A single embedded document stored for an `Inner[]`, `List<Inner>` or `Set<Inner>` property is read as its one bean by the rules of a bean property (dates in UTC). A `Map<String, byte[]>`/`Map<String, ByteBuffer>` property keeps the document's key order. A `CodeWithScope` subclass resolves its scope through the collection's codec registry. JSON-array text for `List<OffsetTime>`/`OffsetTime[]`, and JSON-array or blank text for a collection class that binds a date-time element type (`LocalDates extends ArrayList<LocalDate>`), is read. A partly wildcarded use of a generic container class binds the open position to its bound.
    * A dotted key through a record or another immutable intermediate, also through a collection of records (`recs.t` for a `List<Rec>`), is rejected with `IllegalArgumentException` (a path through a collection of records failed with a `ClassCastException` or "No default constructor").
  * **Behavior change** — AsyncHBaseExecutor: a `null` table name, operation, collection, target type, callable or callback is rejected with `IllegalArgumentException` by the call itself, before any task is submitted, as the synchronous `HBaseExecutor` does (it was reported through the returned future as an `ExecutionException`).
  * **Behavior change** — DynamoDB (v1, v2, async v2): a dotted attribute whose path runs through a read-only (getter-only) property whose getter returns `null` (`info.a`) is ignored on read without being decoded (it failed the whole item with `UnsupportedOperationException`). A mapper over a concrete entity class no item can be read into (getters only with a no-args constructor, as JPA entities are often written, or setters with neither a no-args nor a matching constructor) still writes, updates and deletes, but its first read throws `IllegalArgumentException` naming the class and the remedy before any request is sent (every read threw `UnsupportedOperationException`).
  * **Behavior change** — HBase:
    * A `Map<K, HBaseColumn<T>>` versioned property holds its versions under keys of its declared key type `K`: `Long`, `Object` and `Number` keep the `Long`, `String` gets the decimal text, `Integer`/`Short`/`Byte`/`Double`/`Float`/`BigInteger`/`BigDecimal` the same number, and `Date`/`Timestamp`/`Instant`/`Calendar`/`ZonedDateTime`/`OffsetDateTime`/`LocalDateTime` the instant (in UTC); a sorted map keeps version order also with `String` keys. A version the key type cannot hold exactly, and any other key type, fails the read with `IllegalArgumentException`, and the writer (`AnyPut.create`, the mapper's `put`) rejects such a value before anything is sent. Earlier such a map was filled with `Long` keys whatever key type it declared, so a row stored for another key type may now fail to read; declare the property with `Long` (or `Object`/`Number`) keys to read it (see "Versioned properties" in the `HBaseExecutor` Javadoc). The one-cell legacy text that earlier versions wrote for a version map of wrapped `byte[]` is read under any of these key types.
    * A present wrapper that holds an empty one (`Optional.of(Optional.empty())`, `Optional.of(Holder.of(null))`, `Nullable.of(Optional.empty())`, also as an `HBaseColumn` or nested-bean value) is not written when its empty cell would read back as a different value: like a top-level empty wrapper, the property reads back as `null` and does not overwrite an existing cell. Values whose empty cell reads back exactly (an innermost-empty wrapper of `byte[]`, `Optional<Optional<Integer>>`, `Optional<OptionalInt>`) are still written.
  * **Behavior change** — Neo4jExecutor:
    * A session returned to the pool also has its causal bookmark reset (`withBookmark(null)`). Every nesting level of a Neo4j-OGM transaction that a `run`/`call` callback leaves open (one per `beginTransaction()` call) is unwound and its root level rolled back before the session is pooled again. A session whose leftover transaction stays attached in a terminal state, or that cannot be unwound (a transaction other than Neo4j-OGM's own still attached after 4096 unwinds, or 16,777,216 unwinds in all), is discarded without a further rollback.
    * The operator of a standalone filter and of the leading filter copy is reset to `NONE`, so a filter still carrying `OR` from an earlier `.or(...)` chain is accepted with `AND` semantics; for a relationship-entity class an `AND` on the first start-node and the first end-node filter is reset too, so an ordinary chain such as `[years > 1, AND owner.name = 'bob']` no longer renders invalid Cypher. The caller's filter keeps its operator.
    * Documentation: the load-depth rules (a relationship-entity class needs a positive depth; `0` throws `InvalidDepthException`) and the exceptions of `count`/`loadAll` with filters (`MissingOperatorException`, `UnsupportedOperationException` for `OR` with nested filters, Neo4j-OGM's joining of relationship-entity filter groups).
  * Javadoc corrections across Cassandra, CqlBuilder, MongoDB, HBase and BigQuery.

## 2.9.3
* Improvements and bug fixes

## 2.9.2
* Improvements and bug fixes

## 2.9.1
* Improvements and bug fixes

## 2.9.0
* Improvements and bug fixes

## 2.8.10
* Improvements and bug fixes

## 2.8.9
* Improvements and bug fixes
  * CqlBuilder: `ALLOW FILTERING` is rendered last regardless of call order; `UUID` values are inlined as bare literals by the raw builders; primary-key properties are excluded from the implicit `SET` list of `update(Class)`/`set(entity)`.
  * CassandraExecutor (v3/v4): bean parameters bound to `@Column`-named variables; v3 `UDTCodec` reads UDT fields by position so case-sensitive field names work.
  * CassandraExecutorBase: `registerKeys` reports an unknown key property with a clear `IllegalArgumentException`.
  * MongoDBBase.toList: non-`Document` map rows map to entities; scalar rows of a different Java type are converted per row.
  * MongoCollectionExecutor (sync and reactive): typed `aggregate`/`mapReduce`/`findOneAndXxx` return the raw document for `Object`/`Bson` result types.
  * DynamoDBExecutor (v1): `scan` with an empty `attributesToGet` list retrieves all attributes instead of sending an invalid request.
  * Javadoc corrections across HBase, Cassandra, MongoDB, DynamoDB, BigQuery and Neo4j executors.
  * abacus-query 4.9.4: CqlBuilder renders column deletes (`delete(cols).from(...)`) itself, because the parent `from(...)` now rejects `DELETE`; `delete(cols)` without `from(...)` is rejected instead of rendering `DELETE FROM null`; `from(Class, alias)`/`from(String, Class)`/`onlyIf(String)` are atomic on failure.
  * ParsedCql: bind markers inside list literals and subscripts (`[?, ?]`, `l[?]`, `m[:k]`) are counted/rewritten, a `]` inside a string in a list no longer swallows the rest of the statement, and `?-` no longer hides a marker. `CqlMapper.saveTo` validates XML characters before truncating the target file.
  * CassandraExecutor (v3/v4): a named single map-column marker bound from a `Map` keyed by its name binds the named value; typed-array row targets (`String[]`, `Long[]`) convert column values; async `memoize` also caches `Error`s.
  * DynamoDBExecutor (v1/v2): `String[]`/`Object[]` properties round-trip through their JSON-array `S` attribute.
  * MongoDB: `groupBy`/`distinct` on a dotted field into a single-value type return the values (sync + reactive executors and mappers); `MongoDBBase.toList` converts every scalar row, not only when the first row differs.
  * HBaseExecutor: cells mapped to read-only (getter-only) properties are skipped on read instead of failing the whole entity.
  * BigQueryExecutor: `queryForSingleValue`/`queryForSingleNonNull` decode a STRUCT cell into a `List`/`Collection` target again (abacus-common 8.1.0 `N.convert` no longer applies the registered converter there).

## 2.8.8
* Naming convention improvements
* Improvements and bug fixes

## 2.8.6
* Naming convention improvements
* Improvements and bug fixes

## 2.8.5
* Naming convention improvements
* Improvements and bug fixes

## 2.8.4
* Naming convention improvements
* Improvements and bug fixes

## 2.8.3
* Naming convention improvements
* Improvements and bug fixes

## 2.8.2
* Naming convention improvements
* Improvements and bug fixes

## 2.8.1
* Naming convention improvements
* Improvements and bug fixes

## 2.8.0
* Naming convention improvements
* Improvements and bug fixes

## 2.7.7
* Naming convention improvements
* Improvements and bug fixes

## 2.7.6
* Naming convention improvements
* Improvements and bug fixes

## 2.7.3
* Naming convention improvements
* Improvements and bug fixes

## 2.7.2
* Change <groupId>com.landawn</groupId> to <groupId>com.landawn.abacus</groupId>
* Naming convention improvements
* Improvements and bug fixes

### 2.0
* Improvements and bug fix.

### 1.9.29

* Improvements and bug fix.


### 1.9.28

* Improvements and bug fix.


### 1.9.27

* Improvements and bug fix.


### 1.9.26

* Improvements and bug fix.


### 1.9.25

* Improvements and bug fix.


### 1.9.24

* Refactoring `CqlBuilder`.
* Improvements and bug fix.


### 1.9.23

* Refactoring `CqlBuilder`.
* Improvements and bug fix.


### 1.9.22

* Refactoring `CqlBuilder`.
* Improvements and bug fix.


### 1.9.21

* Improvements and bug fix.


### 1.9.20

* Improvements and bug fix.


### 1.9.19

* Improvements and bug fix.


### 1.9.18

* Improvements and bug fix.


### 1.9.17

* Improvements and bug fix.


### 1.9.16

* Support default `@ColumnFamily` on class.
* Improvements and bug fix.


### 1.9.15

* Improvements and bug fix.


### 1.9.14

* Add `HBaseMapper`.
* Add `DynamoDBExecutor.Mapper`.
* Improvements and bug fix.


### 1.9.13

* Hide the constructors of `AnyGet/AnyPut/AnyDelete/AnyScan/...` because the static creator method `XXX.of(...)` is preferred.
* Add `AnyAppend/AnyIncrement`.
* Rename `NamedCQL` to `ParsedCql`.
* Improvements and bug fix.


### 1.9.11

* Improvements and bug fix.


### 1.9.10

* Rename `NamedSQL` to `ParsedSql`.
* Improvements and bug fix.


### 1.9.9
 
* Move the utility classes to the new project: https://github.com/landawn/abacus-extra
* Improvements and bug fix.


### 1.9.8

* Move functional interfaces from `Try` to `Throwables`.
* Improvements and bug fix.


### 1.9.7

* Improvements and bug fix.


### 1.9.6

* Improvements and bug fix.


### 1.9.5

* Improvements and bug fix.


### 1.9.4

* Improvements and bug fix.


### 1.9.3

* Improvements and bug fix.


### 1.9.2

* Improvements and bug fix.


### 1.9.1

* Introduce new project: https://github.com/landawn/abacus-jdbc


### 1.9.0

* Introduce new project: https://github.com/landawn/abacus-jdbc


### 0.9.6

* Improve Java Docs.


### 0.9.5

* Improve Java Docs.


### 0.9.4

* Improve Java Docs.


### 0.9.3

* Improvements and bug fix.


### 0.9.2

* Improvements and bug fix.


### 0.9.1

* Improvements and bug fix.


### 0.9

* Add `f/Points`.
* re-organize the package.


### 0.8.3

* Update docs.


### 0.8.2

* Add `Matrix/Sheet`.


### 0.8.1

* Add `RemoteExecutor`.


### 0.8

* First release.
