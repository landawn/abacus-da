/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

class MongoIdentifierAccessorTest {
    public abstract static class Base {
        public abstract String getId();

        public abstract void setId(String id);
    }

    public static final class MethodNamedField extends Base {
        private String setId;

        @Override
        public String getId() {
            return setId;
        }

        @Override
        public void setId(final String id) {
            setId = id;
        }
    }

    public static final class PrefixedMethodNamedField extends Base {
        private String _setId;

        @Override
        public String getId() {
            return _setId;
        }

        @Override
        public void setId(final String id) {
            _setId = id;
        }
    }

    public static final class PrefixedField extends Base {
        private String _id;

        @Override
        public String getId() {
            return _id;
        }

        @Override
        public void setId(final String id) {
            _id = id;
        }
    }

    @Test
    void namesUsedByOlderSetterLookupDoNotLeakIntoNewDocuments() {
        for (final Base bean : new Base[] { new MethodNamedField(), new PrefixedMethodNamedField(), new PrefixedField() }) {
            bean.setId("caller-id");
            final Document result = MongoDBBase.toDocument(bean);
            assertEquals(new Document("_id", "caller-id"), result, bean.getClass().getName());
            assertEquals("caller-id", MongoDBBase.toEntity(result, bean.getClass()).getId());
        }
    }

    public static final class Acronym {
        private String id;

        public String getID() {
            return id;
        }

        public void setID(final String value) {
            id = value;
        }
    }

    public static final class PrefixedAcronym {
        private String _id;

        public String getID() {
            return _id;
        }

        public void setID(final String value) {
            _id = value;
        }
    }

    @Test
    void anAcronymOverAnIdFieldUsesTheStoredObjectId() {
        final ObjectId id = new ObjectId();
        final Document fields = new Document("_id", id);
        assertEquals(id.toHexString(), MongoDBBase.toEntity(fields, Acronym.class).getID());
        assertEquals(id.toHexString(), MongoDBBase.toEntity(fields, PrefixedAcronym.class).getID());
        assertTrue(fields.containsKey("_id"));
    }
}
