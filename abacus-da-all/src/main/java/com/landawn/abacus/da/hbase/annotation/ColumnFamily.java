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

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Chooses the HBase column family for a mapped class or field. The mapper uses a nonempty field
 * annotation first, then a nonempty class annotation. Without either, the formatted property name
 * becomes the family. A subclass uses the class annotation of its supertypes unless it has its own;
 * an empty one on the subclass hides the inherited family. A row key is stored separately from the
 * cells. Its property needs both a getter and a setter.
 *
 * <h2>Qualifiers</h2>
 * <ul>
 *   <li>For a scalar in an annotated family, the qualifier is the formatted property name.
 *       Without a family annotation the qualifier is empty. A field's {@code @Column} name
 *       overrides the qualifier in both cases.</li>
 *   <li>A nested bean without {@code @Column} is flattened. Each nested property supplies a
 *       qualifier in the parent field's family. A nested {@code @Column} renames its qualifier.
 *       Family annotations inside the nested bean do not change the parent family.</li>
 *   <li>To store the nested bean as one cell, put {@code @Column} on the parent field.</li>
 * </ul>
 * <p><b>Naming convention</b></p>
 * <p>The default naming policy preserves camel case. With
 * {@link com.landawn.abacus.util.NamingPolicy#SNAKE_CASE}, a property named {@code emailAddress}
 * maps to {@code email_address:} without a family annotation and {@code info:email_address} in
 * family {@code info}. Give each field a distinct family and qualifier. Writing an entity whose
 * fields put two values in the same cell throws an {@code IllegalArgumentException}.</p>
 *
 * <h2>Example</h2>
 * <p>This example builds a put in memory. The class-level family applies to the scalar fields.
 * The nested name supplies two qualifiers in the field-level family.</p>
 * <pre>{@code
 * import com.landawn.abacus.annotation.Column;
 * import com.landawn.abacus.annotation.Id;
 * import com.landawn.abacus.da.hbase.AnyPut;
 * import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
 *
 * public class FamilyExample {
 *     @ColumnFamily("info")
 *     public static class Account {
 *         @Id
 *         private String id;
 *         @Column(name = "user_guid")
 *         public String guid;
 *         public String emailAddress;
 *         @ColumnFamily("personal")
 *         public Name name;
 *
 *         public String getId() { return id; }
 *         public void setId(String id) { this.id = id; }
 *     }
 *
 *     public static class Name {
 *         @Column(name = "given_name")
 *         public String firstName;
 *         public String lastName;
 *     }
 *
 *     public static void main(String[] args) {
 *         Account account = new Account();
 *         account.setId("u1");
 *         account.guid = "g1";
 *         account.emailAddress = "ada@example.com";
 *         account.name = new Name();
 *         account.name.firstName = "Ada";
 *         account.name.lastName = "Lovelace";
 *         AnyPut put = AnyPut.create(account);
 *         assert put.has("info", "user_guid");
 *         assert put.has("info", "emailAddress");
 *         assert put.has("personal", "given_name");
 *         assert put.has("personal", "lastName");
 *     }
 * }
 * }</pre>
 *
 * @see com.landawn.abacus.annotation.Column
 * @see com.landawn.abacus.da.hbase.AnyPut#create(Object)
 * @see com.landawn.abacus.da.hbase.HBaseExecutor
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ ElementType.FIELD, ElementType.TYPE })
public @interface ColumnFamily {

    /**
     * The literal family name. The naming policy only formats inferred names.
     * An empty value on a field leaves the class default in effect.
     *
     * <p><b>Naming conventions</b></p>
     * <ul>
     *   <li>Prefer lowercase names with underscores, such as {@code user_info} or {@code contact_details}.</li>
     *   <li>Keep names concise and descriptive.</li>
     *   <li>Avoid special characters other than underscores.</li>
     *   <li>Consider how the choice of column families affects read and write performance.</li>
     * </ul>
     *
     * @return the family name, or an empty string to use the next applicable default
     */
    String value() default "";
}
