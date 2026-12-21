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

import static com.landawn.abacus.da.mongodb.MongoDBBase.GROUP_COUNT_FIELD;
import static com.landawn.abacus.da.mongodb.MongoDBBase._ID;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;

import com.landawn.abacus.annotation.Internal;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.function.Function;
import com.mongodb.BasicDBObject;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.InsertOneModel;

/**
 * Projection, write and grouping rules shared by the blocking and reactive collection APIs.
 * Public visibility allows both packages to use one implementation. These helpers are internal.
 */
@Internal
public final class MongoCollectionSupport {
    private static final String EMPTY_UPDATE_MESSAGE = "The update payload is empty (no non-null updatable properties besides the immutable _id). "
            + "This executor requires at least one updatable field";

    /**
     * Always-false filter ({@code {_id: {$in: []}}}) that MongoDB compiles to an O(1) {@code EOF} plan
     * without scanning the collection when a caller requests {@code count == 0} documents.
     */
    public static final Bson EMPTY_RESULT_FILTER = Filters.in(_ID, Collections.emptyList());

    private MongoCollectionSupport() {
    }

    /**
     * Parses a nonempty hexadecimal identifier.
     *
     * @param objectId the hexadecimal identifier
     * @return the parsed value
     * @throws IllegalArgumentException if the identifier is null or malformed
     */
    public static ObjectId createObjectId(final String objectId) {
        N.checkArgNotEmpty(objectId, cs.objectId);

        return new ObjectId(objectId);
    }

    /**
     * Retains a supplied Document so the driver can populate its generated identifier.
     *
     * @param value the document, map, bean or field/value array
     * @return the document to write
     */
    public static Document writeDocument(final Object value) {
        return value instanceof final Document doc ? doc : MongoDBBase.toDocument(value);
    }

    /**
     * Validates a batch before invoking any getters. An all-Document list needs no conversion or copy.
     *
     * @param values the nonempty batch
     * @return the documents in encounter order
     * @throws IllegalArgumentException if an element is null or cannot be converted
     */
    @SuppressWarnings("unchecked")
    public static List<Document> insertDocuments(final Collection<?> values) {
        boolean allDocuments = true;
        int index = 0;

        for (final Object value : values) {
            checkElement(value, cs.objList, index++);
            allDocuments &= value instanceof Document;
        }

        if (allDocuments) {
            return values instanceof List ? (List<Document>) values : new ArrayList<>((Collection<Document>) values);
        }

        final List<Document> docs = new ArrayList<>(values.size());

        for (final Object value : values) {
            docs.add(writeDocument(value));
        }

        return docs;
    }

    /**
     * Builds a write model for each batch element without storing an intermediate list of documents.
     *
     * @param entities the nonempty insert batch
     * @return the write models in encounter order
     */
    public static List<InsertOneModel<Document>> insertModels(final Collection<?> entities) {
        checkNoNullElement(entities, cs.entities);
        final List<InsertOneModel<Document>> models = new ArrayList<>(entities.size());

        for (final Object entity : entities) {
            models.add(new InsertOneModel<>(writeDocument(entity)));
        }

        return models;
    }

    /**
     * Validates all elements before invoking a user getter or handing the batch to the driver.
     *
     * @param elements the non-null batch
     * @param argName the public argument name
     * @throws IllegalArgumentException if an element is null
     */
    public static void checkNoNullElement(final Collection<?> elements, final String argName) {
        int index = 0;

        for (final Object element : elements) {
            checkElement(element, argName, index++);
        }
    }

    private static void checkElement(final Object element, final String argName, final int index) {
        if (element == null) {
            throw new IllegalArgumentException("'" + argName + "' element at index " + index + " cannot be null");
        }
    }

    /**
     * Converts a classic update. Operator documents and driver-built updates pass through.
     *
     * @param update the update expression or fields to set
     * @return the normalized update
     * @throws IllegalArgumentException if the update is null, malformed or has no updatable fields
     */
    public static Bson updateDocument(final Object update) {
        N.checkArgNotNull(update, cs.update);

        return normalizeUpdate(update, false);
    }

    /**
     * Converts each stage, treating values in plain maps, beans and name/value arrays as literal data.
     *
     * @param stages the ordered update stages
     * @return the normalized update pipeline
     * @throws IllegalArgumentException if the batch is null or empty or contains an invalid update
     */
    public static List<Bson> updatePipeline(final Collection<?> stages) {
        N.checkArgNotEmpty(stages, cs.objList);
        checkNoNullElement(stages, cs.objList);
        final List<Bson> pipeline = new ArrayList<>(stages.size());

        for (final Object stage : stages) {
            pipeline.add(normalizeUpdate(stage, true));
        }

        return pipeline;
    }

    private static Bson normalizeUpdate(final Object update, final boolean pipelineStage) {
        final Bson bson = update instanceof final Bson expression ? expression : MongoDBBase.toUpdateDocument(update);
        if (!(bson instanceof Document || bson instanceof BasicDBObject || bson instanceof BsonDocument)) {
            // A driver-built expression such as Updates.combine(...) owns its encoding.
            return bson;
        }

        final Map<?, ?> fields = (Map<?, ?>) bson;
        if (isOperatorUpdate(fields.keySet())) {
            return bson;
        }

        final boolean hasId = fields.containsKey(_ID);
        final int remaining = fields.size() - (hasId ? 1 : 0);
        if (remaining == 0) {
            throw new IllegalArgumentException(EMPTY_UPDATE_MESSAGE);
        }

        // Never remove an immutable _id from the caller's document in place. A converted bean or map is already a private copy.
        final Bson payload;
        if (bson instanceof final Document doc) {
            if (doc == update && !hasId) {
                // Caller's Document has no _id and pipeline stages only wrap non-Bson inputs, so no copy or mutation is needed.
                payload = doc;
            } else {
                final Document values = doc == update ? new Document(doc) : doc;
                if (hasId) {
                    values.remove(_ID);
                }

                if (pipelineStage && doc != update) {
                    // A pipeline evaluates "$price" as a field reference, even inside arrays and nested documents.
                    // Only caller-built BSON stages intentionally contain expressions.
                    for (final Map.Entry<String, Object> entry : values.entrySet()) {
                        entry.setValue(new Document("$literal", entry.getValue()));
                    }
                }

                payload = values;
            }
        } else if (bson instanceof final BasicDBObject dbObject) {
            if (!hasId) {
                payload = dbObject;
            } else {
                final BasicDBObject values = new BasicDBObject(dbObject);
                values.remove(_ID);
                payload = values;
            }
        } else if (!hasId) {
            payload = bson;
        } else {
            // RawBsonDocument is immutable. Build one mutable copy, omitting _id from the start.
            final BsonDocument values = new BsonDocument(Math.max(4, (int) (remaining / 0.75f) + 1));

            for (final Map.Entry<String, BsonValue> entry : ((BsonDocument) bson).entrySet()) {
                if (!_ID.equals(entry.getKey())) {
                    values.put(entry.getKey(), entry.getValue());
                }
            }

            payload = values;
        }

        return new Document("$set", payload);
    }

    private static boolean isOperatorUpdate(final Collection<?> keys) {
        boolean operator = false;
        boolean ordinary = false;

        for (final Object key : keys) {
            if (!(key instanceof final String field)) {
                throw new IllegalArgumentException(key == null ? "An update document cannot contain a null field name"
                        : "An update document requires String field names, but found " + key.getClass().getName());
            }

            if (field.startsWith("$")) {
                operator = true;
            } else {
                ordinary = true;
            }

            if (operator && ordinary) {
                throw new IllegalArgumentException("An update document cannot mix operator keys (for example, $set) with ordinary field names: " + keys);
            }
        }

        return operator;
    }

    /**
     * Uses the same scalar classification as {@link MongoDBBase#readRow(Document, Class)}.
     * Some BSON values and time zones expose bean accessors but represent one database value.
     *
     * @param rowType the target row type
     * @return whether a single value can represent this row type
     */
    public static boolean isSingleValueType(final Class<?> rowType) {
        final Type<?> type = N.typeOf(rowType);

        return !(type.isObjectArray() || type.isCollection() || type.isMap() || MongoDBBase.isBeanRowType(rowType, type));
    }

    /**
     * Tests whether {@code rowType} is a single-value row type that cannot directly hold a {@link Document}
     * (excluding {@code Object}, {@link Bson}, {@link Map}, {@link Document}, beans, collections, and object arrays).
     *
     * @param rowType the target row type
     * @return whether each row should be decoded as a single scalar value
     */
    public static boolean isSingleValueRowType(final Class<?> rowType) {
        return !rowType.isAssignableFrom(Document.class) && isSingleValueType(rowType);
    }

    /**
     * Tests whether the projection names only one field. Repeating a name leaves the projection unchanged.
     *
     * @param names the requested projection
     * @return whether exactly one distinct field is named
     */
    public static boolean hasSingleUniquePropName(final Collection<String> names) {
        if (N.isEmpty(names)) {
            return false;
        } else if (names.size() == 1) {
            return true;
        }

        final Iterator<String> it = names.iterator();
        final String first = it.next();

        while (it.hasNext()) {
            if (!Objects.equals(first, it.next())) {
                return false;
            }
        }

        return true;
    }

    /**
     * Creates a mapper for a named scalar projection. A missing field stays null even if an implicit _id is present.
     *
     * @param <T> the cell type
     * @param propName the possibly dotted field name. A null name is rejected on the first non-null document
     * @param rowType the requested cell type
     * @return the reusable mapper
     */
    public static <T> Function<Document, T> scalarMapper(final String propName, final Class<T> rowType) {
        return scalarMapper(propName, rowType, false);
    }

    /**
     * Creates a mapper for a named scalar projection that converts missing or {@code null} fields through
     * {@code MongoDBBase.convertBsonValue(null, rowType)} when {@code convertNull} is {@code true}
     * (producing primitive defaults such as {@code 0} for {@code int.class}, while keeping {@code null} for
     * ordinary reference types).
     *
     * @param <T> the cell type
     * @param propName the possibly dotted field name; a null name is rejected on the first non-null document
     * @param rowType the requested cell type
     * @param convertNull whether a missing or {@code null} field value should be converted to {@code rowType}'s default
     * @return the reusable mapper
     */
    public static <T> Function<Document, T> scalarMapper(final String propName, final Class<T> rowType, final boolean convertNull) {
        if (propName == null) {
            // Keep validation deferred until a real row is read, including when a publisher is never subscribed.
            return doc -> {
                if (doc != null) {
                    N.checkArgNotNull(propName, cs.propName);
                }

                return null;
            };
        }

        final List<String> path = propName.indexOf('.') < 0 ? null : MongoDBBase.splitPath(propName);

        return doc -> {
            if (doc == null) {
                return null;
            }

            final Object value = path == null ? doc.get(propName) : doc.getEmbedded(path, Object.class);
            return value == null && !convertNull ? null : MongoDBBase.convertBsonValue(value, rowType);
        };
    }

    /**
     * Creates a mapper for a single-column Dataset projection. Missing or {@code null} fields remain {@code null}
     * cells, while unconvertible non-null values are rejected with {@link IllegalArgumentException} naming the column.
     *
     * @param <T> the cell type
     * @param propName the possibly dotted field name; a null name is rejected on the first non-null document
     * @param rowType the requested cell type
     * @return the reusable mapper
     */
    @SuppressWarnings("unchecked")
    public static <T> Function<Document, T> singleValueCellMapper(final String propName, final Class<T> rowType) {
        if (propName == null) {
            return doc -> {
                if (doc != null) {
                    N.checkArgNotNull(propName, cs.propName);
                }

                return null;
            };
        }

        final List<String> path = propName.indexOf('.') < 0 ? null : MongoDBBase.splitPath(propName);

        return doc -> {
            if (doc == null) {
                return null;
            }

            final Object value = path == null ? doc.get(propName) : doc.getEmbedded(path, Object.class);
            return value == null ? null : (T) MongoDBBase.toSingleValueCell(value, rowType, propName);
        };
    }

    /**
     * Collects only the selected cells as rows arrive. Each cursor or subscription owns a separate accumulator.
     * A read failure takes precedence over a conversion failure, just as when fetching all rows before conversion.
     *
     * @param <T> the cell type
     */
    public static final class ProjectedColumn<T> implements Consumer<Document> {
        private final Function<Document, T> mapper;
        private List<T> values = new ArrayList<>();
        private RuntimeException failure;

        /**
         * Creates an accumulator for one scalar field.
         *
         * @param mapper the field reader for each row
         */
        public ProjectedColumn(final Function<Document, T> mapper) {
            this.mapper = mapper;
        }

        /**
         * Converts one row, preserving missing fields as null cells.
         *
         * @param row the next document
         */
        @Override
        public void accept(final Document row) {
            if (failure == null) {
                try {
                    values.add(mapper.apply(row));
                } catch (final RuntimeException e) {
                    failure = e;
                    values = null;
                }
            }
        }

        List<T> finish() {
            if (failure != null) {
                throw failure;
            }

            final List<T> result = values;
            values = null;
            return result;
        }

        /**
         * Transfers ownership of this column to the returned Dataset after the last row.
         *
         * @param name the column name
         * @return the one-column result
         */
        public Dataset toDataset(final String name) {
            return MongoDBBase.singleColumnDataset(name, finish());
        }
    }

    /**
     * Builds the columns of a raw Map or Document result without retaining the source documents.
     * Explicit names fix the column order and resolve dotted paths. Otherwise the first occurrence
     * of each field determines the order, including fields first seen partway through the result.
     */
    public static final class DocumentColumns implements Consumer<Document> {
        private final Map<String, List<Object>> columns = new LinkedHashMap<>();
        private final List<List<String>> paths;
        private int rowCount;
        private boolean sawNull;
        private RuntimeException failure;

        /**
         * Creates an accumulator for one cursor or subscription.
         *
         * @param names validated, distinct projected fields, null or empty to infer from the rows
         */
        public DocumentColumns(final Collection<String> names) {
            if (N.isEmpty(names)) {
                paths = null;
            } else {
                paths = new ArrayList<>(names.size());
                for (final String name : names) {
                    columns.put(name, new ArrayList<>());
                    paths.add(name != null && name.indexOf('.') >= 0 ? MongoDBBase.splitPath(name) : null);
                }
            }
        }

        @Override
        public void accept(final Document row) {
            if (failure != null) {
                return;
            }

            try {
                if (paths == null) {
                    if (row == null) {
                        if (rowCount > 0) {
                            // A null row mixed with non-null rows is always invalid when inferring columns; fail fast
                            // and drop buffered data instead of accumulating remaining rows.
                            failure = new IllegalArgumentException("'row' cannot be null");
                            columns.clear();
                            return;
                        }
                        sawNull = true;
                        return;
                    }
                    if (sawNull) {
                        failure = new IllegalArgumentException("'row' cannot be null");
                        columns.clear();
                        return;
                    }

                    for (final Map.Entry<String, Object> field : row.entrySet()) {
                        // Defer filling holes until the next value or the end of the cursor. Sparse
                        // rows need only visit the fields they actually contain.
                        final List<Object> column = columns.computeIfAbsent(field.getKey(), key -> new ArrayList<>());
                        fillMissing(column);
                        column.add(field.getValue());
                    }
                } else {
                    int index = 0;
                    for (final Map.Entry<String, List<Object>> column : columns.entrySet()) {
                        final List<String> path = paths.get(index++);
                        final Object cell = row == null ? null : path == null ? row.get(column.getKey()) : row.getEmbedded(path, Object.class);
                        column.getValue().add(cell);
                    }
                }

                rowCount++;
            } catch (final RuntimeException e) {
                // Defer mapping failures until the read succeeds, as for a scalar projection.
                failure = e;
                columns.clear();
            }
        }

        private void fillMissing(final List<Object> column) {
            while (column.size() < rowCount) {
                column.add(null);
            }
        }

        /**
         * Completes any sparse columns and hands their storage to the result.
         *
         * @return the mutable dataset in field encounter or projection order
         */
        public Dataset toDataset() {
            if (failure != null) {
                throw failure;
            }

            if (paths == null) {
                if (rowCount == 0) {
                    return N.newEmptyDataset();
                }

                // Match extractData's rules for inferred columns. All-null results are empty,
                // and a result with no fields is invalid (a null row mixed with maps failed in accept).
                N.checkArgNotEmpty(columns, "columnNames");
                columns.values().forEach(this::fillMissing);
            }

            final Dataset result = RowDataset.fromOwnedColumns(new ArrayList<>(columns.keySet()), new ArrayList<>(columns.values()));
            columns.clear();
            return result;
        }
    }

    /**
     * Checks the selected columns for embedded document paths.
     *
     * @param names the selected column names
     * @return whether a name traverses a nested document
     */
    public static boolean hasDottedName(final Collection<String> names) {
        for (final String name : names) {
            if (name != null && name.indexOf('.') >= 0) {
                return true;
            }
        }

        return false;
    }

    /**
     * Resolves dotted Dataset columns from embedded documents, keeping ordinary columns converted by the row type.
     *
     * @param names the selected column names
     * @param rows the fetched documents in encounter order
     * @param rowType the requested dataset row type
     * @return the projected dataset
     * @throws ClassCastException if an intermediate path component is a non-null value other than a Document
     */
    public static Dataset extractDottedColumns(final Collection<String> names, final List<Document> rows, final Class<?> rowType) {
        final Dataset dataset = MongoDBBase.extractData(names, rows, rowType);

        if (rows.isEmpty()) {
            return dataset;
        }

        final Type<?> boundValueType;
        final java.lang.reflect.Type boundValueDecl;
        if (Map.class.isAssignableFrom(rowType)) {
            final List<Type<?>> bound = MongoDBBase.boundTypeArguments(rowType);
            if (bound.size() == 2 && bound.get(1).javaType() != Object.class) {
                boundValueType = bound.get(1);
                boundValueDecl = MongoDBBase.boundReflectArgument(rowType, 1);
            } else {
                boundValueType = null;
                boundValueDecl = null;
            }
        } else {
            boundValueType = null;
            boundValueDecl = null;
        }

        // MongoDB projects address.city as {address: {city: ...}}. Patch only these columns in place to avoid
        // copying the entire result, including all the regular columns.
        final List<String> columns = dataset.columnNames();

        for (int index = 0; index < columns.size(); index++) {
            final String name = columns.get(index);
            if (name.indexOf('.') >= 0) {
                final List<String> path = MongoDBBase.splitPath(name);
                int rowIndex = 0;

                for (final Document row : rows) {
                    if (row != null) {
                        final Object raw = row.getEmbedded(path, Object.class);
                        final Object cell = raw != null && boundValueType != null ? MongoDBBase.toDeclaredElement(raw, boundValueType, boundValueDecl) : raw;
                        dataset.set(rowIndex, index, cell);
                    }

                    rowIndex++;
                }
            }
        }

        return dataset;
    }

    /**
     * A null group key would become a primitive default or an empty holder during row conversion.
     *
     * @param rowType the single-value target type
     * @return whether the pipeline must discard the null group
     */
    public static boolean excludesNullGroupKey(final Class<?> rowType) {
        return rowType.isPrimitive() || N.defaultValueOf(rowType) != null;
    }

    private static Document nonNullGroupKeyMatch(final String keyPath) {
        // A query predicate {$ne: null} also excludes arrays containing null. Compare the key as a whole with
        // $expr, folding missing keys into null so real array-valued keys remain in the result.
        final Document key = new Document("$ifNull", Arrays.asList("$" + keyPath, null));

        return new Document("$match", new Document("$expr", new Document("$ne", Arrays.asList(key, null))));
    }

    /**
     * Builds a mapper distinct pipeline. Projecting the field onto a document lets the bean mapper decode it.
     *
     * @param fieldName the path to group by
     * @param filter an optional match filter
     * @param scalar whether to read the group key directly
     * @param excludeNull whether a null group would become a non-null default
     * @return the match, group and mapping stages
     */
    public static List<Bson> distinctPipeline(final String fieldName, final Bson filter, final boolean scalar, final boolean excludeNull) {
        MongoDBBase.checkGroupFieldPath(fieldName);
        final Document group = groupStage("$" + fieldName, false);
        final Document tail = scalar ? (excludeNull ? nonNullGroupKeyMatch(_ID) : null) : projectField(fieldName, false);

        if (filter == null) {
            return tail == null ? List.of(group) : List.of(group, tail);
        }

        final Bson match = Aggregates.match(filter);
        return tail == null ? List.of(match, group) : List.of(match, group, tail);
    }

    private static Document groupStage(final Object key, final boolean count) {
        final Document group = new Document(_ID, key);
        if (count) {
            group.append(GROUP_COUNT_FIELD, new Document("$sum", 1));
        }

        return new Document("$group", group);
    }

    private static Document projectField(final String fieldName, final boolean count) {
        final Document project = new Document(_ID, 0).append(fieldName, "$_id");
        if (count) {
            project.append(GROUP_COUNT_FIELD, 1);
        }

        return new Document("$project", fieldName.startsWith("_id.") ? MongoDBBase.rebuildEmbeddedIdProjection(project) : project);
    }

    /**
     * Groups by one path. A scalar reads the key straight from _id, avoiding a nested document for a dotted field.
     *
     * @param fieldName the field path
     * @param count whether each row includes the group size
     * @param rowType the requested row type
     * @return the aggregation pipeline
     */
    public static List<Document> groupByPipeline(final String fieldName, final boolean count, final Class<?> rowType) {
        MongoDBBase.checkGroupFieldPath(fieldName);
        if (count) {
            MongoDBBase.checkGroupFieldNotCountColumn(fieldName, rowType);
        }

        final Document group = groupStage("$" + fieldName, count);
        if (rowType == Document.class) {
            return List.of(group);
        } else if (!count && isSingleValueRowType(rowType)) {
            return excludesNullGroupKey(rowType) ? List.of(group, nonNullGroupKeyMatch(_ID)) : List.of(group);
        }

        return List.of(group, projectField(fieldName, count));
    }

    /**
     * Groups by a composite key. The output projection can be omitted for raw Document results.
     *
     * @param fieldNames the nonempty collection of field paths
     * @param count whether each row includes the group size
     * @param rowType the requested row type
     * @return the aggregation pipeline
     */
    public static List<Document> groupByPipeline(final Collection<String> fieldNames, final boolean count, final Class<?> rowType) {
        N.checkArgNotEmpty(fieldNames, cs.fieldNames);
        final Document groupFields = new Document();
        final Document project = rowType == Document.class ? null : new Document(_ID, 0);
        String first = null;
        boolean single = true;

        for (final String name : fieldNames) {
            MongoDBBase.appendGroupField(groupFields, name);
            if (count) {
                MongoDBBase.checkGroupFieldNotCountColumn(name, rowType);
            }

            if (project != null) {
                if (first == null) {
                    first = name;
                } else if (!first.equals(name)) {
                    single = false;
                }

                project.append(name, "$_id." + name);
            }
        }

        final Document group = groupStage(groupFields, count);
        if (project == null) {
            return List.of(group);
        }

        final boolean scalar = single && !count && isSingleValueRowType(rowType);
        if (count) {
            project.append(GROUP_COUNT_FIELD, 1);
        } else if (scalar && first.indexOf('.') >= 0) {
            // Leave the sole nested key under _id so readRow receives the leaf instead of its parent document.
            project.remove(first);
            project.put(_ID, "$_id." + first);
        }

        final Document projection = new Document("$project", MongoDBBase.rebuildEmbeddedIdProjection(project));

        if (scalar && excludesNullGroupKey(rowType)) {
            return List.of(group, nonNullGroupKeyMatch("_id." + first), projection);
        }

        return List.of(group, projection);
    }

    /**
     * Detects group rows whose _id would be silently discarded by the scalar conversion rule.
     * A regular document can include an implicit _id, while a grouped _id is part of the key.
     *
     * @param fieldNames the validated group paths
     * @param count whether the rows include a count
     * @param rowType the requested row type
     * @return a description of the incompatible columns, or null for normal row conversion
     */
    public static String singleValueGroupRowError(final Collection<String> fieldNames, final boolean count, final Class<?> rowType) {
        if (!isSingleValueRowType(rowType)) {
            return null;
        }

        boolean id = false;
        boolean other = false;

        for (final String name : fieldNames) {
            if (_ID.equals(name) || name.startsWith("_id.")) {
                id = true;
            } else {
                other = true;
            }

            if (id && (count || other)) {
                return count ? "the group key and the count" : "multiple group key fields";
            }
        }

        return null;
    }
}
