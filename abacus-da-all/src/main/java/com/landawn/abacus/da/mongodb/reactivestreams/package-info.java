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
 * Provides document queries, entity mapping and writes through the MongoDB Reactive Streams driver.
 *
 * <p>Wrap a driver database in {@link com.landawn.abacus.da.mongodb.reactivestreams.MongoDB}.
 * Use {@link com.landawn.abacus.da.mongodb.reactivestreams.MongoCollectionExecutor#list(org.bson.conversions.Bson) list}
 * to stream rows as a {@link reactor.core.publisher.Flux} or
 * {@link com.landawn.abacus.da.mongodb.reactivestreams.MongoCollectionExecutor#query(org.bson.conversions.Bson) query}
 * to collect a dataset in a {@link reactor.core.publisher.Mono}. A field lookup completes empty if its selected
 * value converts to {@code null}.</p>
 *
 * <p>Each subscription executes the operation again, including writes. Keep the owning client open while
 * subscriptions are active. Cancel a long-lived {@link com.mongodb.reactivestreams.client.ChangeStreamPublisher}
 * when its events are no longer needed.</p>
 *
 * @see com.landawn.abacus.da.mongodb.MongoDBBase
 * @see com.landawn.abacus.da.mongodb.MongoDB
 */
package com.landawn.abacus.da.mongodb.reactivestreams;
