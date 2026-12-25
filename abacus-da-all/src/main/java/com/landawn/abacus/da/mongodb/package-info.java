/*
 * Copyright (C) 2026 HaiYang Li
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

/**
 * Provides document queries, entity mapping and writes through the synchronous MongoDB driver.
 *
 * <p>Wrap a driver database in {@link com.landawn.abacus.da.mongodb.MongoDB}. Use
 * {@link com.landawn.abacus.da.mongodb.MongoDB#collectionExecutor(String) collectionExecutor} to choose the result
 * type per operation or {@link com.landawn.abacus.da.mongodb.MongoDB#collectionMapper(String, Class) collectionMapper}
 * to reuse a row type. Both use stored field names for filters, sorts and projections. See
 * {@link com.landawn.abacus.da.mongodb.MongoDBBase#toEntity(org.bson.Document, Class) toEntity} for identifier and
 * embedded-document mapping.</p>
 *
 * <p>{@link com.landawn.abacus.da.mongodb.MongoCollectionExecutor#async() async()} schedules blocking operations
 * on the configured executor. A future returning a stream completes when the stream is ready. Reading that
 * stream can still block. Close it with try-with-resources and keep the owning client open until consumption ends.</p>
 *
 * @see com.landawn.abacus.da.mongodb.reactivestreams.MongoDB
 */
package com.landawn.abacus.da.mongodb;
