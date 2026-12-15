/*
 * Copyright (c) 2020, Haiyang Li.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.landawn.abacus.da.hbase.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks an entity class or field as belonging to a specific HBase column family. Applied by the
 * abacus-da HBase mapping layer (see {@link com.landawn.abacus.da.hbase.HBaseExecutor}) when
 * translating between Java objects and HBase {@link org.apache.hadoop.hbase.client.Put} /
 * {@link org.apache.hadoop.hbase.client.Get} / {@link org.apache.hadoop.hbase.client.Result}
 * cells.
 *
 * <p><strong>Target:</strong> {@link ElementType#TYPE} and {@link ElementType#FIELD}. Apply to a
 * class to set a default column family for all of its fields; apply to a field to override the
 * class-level setting for that single field.</p>
 *
 * <p><strong>Retention:</strong> {@link RetentionPolicy#RUNTIME} - the abacus-da reflection
 * machinery reads this annotation at runtime during entity-to-HBase mapping.</p>
 *
 * <h2>Usage Patterns</h2>
 *
 * <h3>Default Behavior (No Annotation)</h3>
 * <p>Without this annotation, property names (formatted according to the active
 * {@link com.landawn.abacus.util.NamingPolicy}; unchanged by default under
 * {@link com.landawn.abacus.util.NamingPolicy#CAMEL_CASE}) are mapped to column family names
 * in HBase, with an empty column qualifier (or the field's {@code @Column} value), and a nested
 * entity field without {@code @Column} is flattened into one qualifier per nested property:</p>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * public static class Account {
 *     @Id
 *     private String id;  // Row key — becomes the HBase row key, not stored as a cell
 *     private String guid;  // Maps to HBase: "guid:"
 *     private Name name;  // Maps to HBase: "name:firstName", "name:lastName"
 *     private String emailAddress;  // Maps to HBase: "emailAddress:"
 * }
 *
 * public static class Name {
 *     private String firstName;  // Maps to HBase: "name:firstName"
 *     private String lastName;  // Maps to HBase: "name:lastName"
 * }
 * }</pre>
 * 
 * <h3>Class-Level Usage</h3>
 * <p>When applied to a class, all fields become columns within the specified column family:</p>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * @ColumnFamily("user_info")
 * public static class Account {
 *     @Id
 *     private String id;  // Row key — becomes the HBase row key, not stored as a cell
 *     @Column("user_guid")
 *     private String guid;  // Maps to HBase: "user_info:user_guid"
 *     private String emailAddress;  // Maps to HBase: "user_info:emailAddress"
 * }
 * }</pre>
 * 
 * <h3>Field-Level Usage</h3>
 * <p>When applied to individual fields, you can specify different column families
 * for different fields within the same class:</p>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * @ColumnFamily("basic_info")
 * public static class Account {
 *     @Id
 *     private String id;  // Row key — becomes the HBase row key, not stored as a cell
 *
 *     @Column("user_guid")
 *     private String guid;  // Maps to HBase: "basic_info:user_guid"
 *
 *     @ColumnFamily("personal")
 *     private Name name;  // Maps to HBase: "personal:given_name", "personal:lastName"
 *
 *     @ColumnFamily("contact")
 *     private String emailAddress;  // Maps to HBase: "contact:emailAddress"
 * }
 *
 * public static class Name {
 *     @Column("given_name")
 *     private String firstName;  // Uses parent's column family: "personal:given_name"
 *     private String lastName;  // Uses parent's column family: "personal:lastName"
 * }
 * }</pre>
 *
 * <p>A nested entity that is flattened this way always stores its properties in the family of the
 * parent field: a {@code @ColumnFamily} on the nested class or on one of its fields is ignored there
 * (a {@code @Column} on a nested field still renames its qualifier).</p>
 *
 * <h3>Common Use Cases</h3>
 * <ul>
 *   <li><strong>Data Organization:</strong> Group related fields into logical column families</li>
 *   <li><strong>Performance Optimization:</strong> Place frequently accessed fields together</li>
 *   <li><strong>Schema Evolution:</strong> Separate stable fields from frequently changing ones</li>
 *   <li><strong>Access Control:</strong> Apply different security policies to different column families</li>
 * </ul>
 *
 * @see ElementType#TYPE
 * @see ElementType#FIELD
 * @see com.landawn.abacus.annotation.Column
 * @see com.landawn.abacus.da.hbase.HBaseExecutor
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({ ElementType.FIELD, ElementType.TYPE })
public @interface ColumnFamily {

    /**
     * Specifies the column family name to use in the HBase table.
     * 
     * <p>This value determines the column family portion of the HBase column identifier.
     * The complete column identifier in HBase follows the format "columnFamily:qualifier".</p>
     * 
     * <p><strong>Behavior by target:</strong></p>
     * <ul>
     *   <li><strong>When applied to a class:</strong> All fields in the class will use this
     *       column family name, with field names (formatted by the active
     *       {@link com.landawn.abacus.util.NamingPolicy}, e.g. {@code cf:email_address} under
     *       {@code SNAKE_CASE}; unchanged by default) or {@code @Column} values as qualifiers. A nested
     *       entity field without {@code @Column} is flattened instead: its own properties become
     *       qualifiers in this family.</li>
     *   <li><strong>When applied to a field:</strong> Only that field will use this column
     *       family name, overriding any class-level column family annotation.</li>
     * </ul>
     * 
     * <p><strong>Default behavior (empty string):</strong> An empty annotation is ignored.
     * A field therefore uses a nonempty class-level column family when one is present.
     * Otherwise:</p>
     * <ul>
     *   <li>For scalar (non-entity) fields: the property name (formatted by the active
     *       {@link com.landawn.abacus.util.NamingPolicy}; unchanged by default) becomes the column family, and the
     *       qualifier is empty (or the field's {@code @Column} value)</li>
     *   <li>For entity fields: the property name (also formatted by the active {@code NamingPolicy}, e.g.
     *       {@code homeName} becomes the family {@code home_name} under {@code SNAKE_CASE}) becomes the column
     *       family and nested property names (each formatted
     *       by the active {@code NamingPolicy} unless overridden by {@code @Column}) become qualifiers. An
     *       entity field with {@code @Column} is not flattened (here or in a class- or field-level family): it
     *       is stored as a single cell under that qualifier.</li>
     * </ul>
     * 
     * <p><strong>Naming conventions:</strong></p>
     * <ul>
     *   <li>Use lowercase with underscores: "user_info", "contact_details"</li>
     *   <li>Keep names concise but descriptive</li>
     *   <li>Avoid special characters except underscore</li>
     *   <li>Consider HBase performance implications of column family design</li>
     * </ul>
     * 
     * @return the column family name to use in HBase, or empty string to use default mapping behavior
     */
    String value() default "";
}
