/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.util.HBaseColumn;

public class HBaseLegacyTextVersionTest {

    public static class VersionedString<T extends List<HBaseColumn<String>>> {
        private String id;
        private T value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class VersionedObject<T extends List<HBaseColumn<Object>>> {
        private String id;
        private T value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class VersionedLong<T extends List<HBaseColumn<Long>>> {
        private String id;
        private T value;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    private static Cell legacyCell(final String text, final long timestamp) {
        return new KeyValue(Bytes.toBytes("r1"), Bytes.toBytes("value"), new byte[0], timestamp, Bytes.toBytes(text));
    }

    @Test
    void legacyTextCellIsOneVersionForStringAndObjectValues() {
        final String text = "[\"321:v\", \"300:n\"]";
        final Result result = Result.create(List.of(legacyCell(text, 900)));

        final VersionedString<?> strings = HBaseExecutor.toEntity(result, VersionedString.class);
        assertEquals(1, strings.getValue().size());
        assertEquals(900L, strings.getValue().get(0).version());
        assertEquals(text, strings.getValue().get(0).value());

        final VersionedObject<?> objects = HBaseExecutor.toEntity(result, VersionedObject.class);
        assertEquals(1, objects.getValue().size());
        assertEquals(900L, objects.getValue().get(0).version());
        assertEquals(text, objects.getValue().get(0).value());
    }

    @Test
    void legacyTextCellStillExpandsForValuesThatRejectTheText() {
        final Result result = Result.create(List.of(legacyCell("[\"321:12\", \"300:7\"]", 900)));
        final List<HBaseColumn<Long>> expected = new ArrayList<>();
        expected.add(HBaseColumn.valueOf(12L, 321));
        expected.add(HBaseColumn.valueOf(7L, 300));

        final VersionedLong<?> decoded = HBaseExecutor.toEntity(result, VersionedLong.class);
        assertEquals(expected, decoded.getValue());
    }
}
