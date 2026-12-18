package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;

/**
 * Pins how a TEXT column read into a {@code List<String>}, {@code String[]} or {@code List<CharSequence>} treats text that
 * starts with {@code [}: it stays ONE element, verbatim.
 *
 * <p>A change in this round parsed such text as a JSON array for these targets. It was reverted after review: the lenient
 * stored-JSON reader also accepted ordinary text such as {@code [draft]} or {@code [prod,us]} (silently splitting it), and it
 * did not enforce the declared element type ({@code [1,2]} into a {@code List<CharSequence>} produced {@code Integer}
 * elements, {@code [{}]} a {@code HashMap}). Whether these targets should parse JSON array text, as {@code Set}/{@code Iterable}
 * targets do, is an open decision.
 */
class CassandraContainersDeepReview1216bTest {

    public static class TextColumns {
        private List<String> ls;
        private String[] sa;
        private List<CharSequence> lc;

        public List<String> getLs() {
            return ls;
        }

        public void setLs(final List<String> ls) {
            this.ls = ls;
        }

        public String[] getSa() {
            return sa;
        }

        public void setSa(final String[] sa) {
            this.sa = sa;
        }

        public List<CharSequence> getLc() {
            return lc;
        }

        public void setLc(final List<CharSequence> lc) {
            this.lc = lc;
        }
    }

    private static Row textRow(final String... values) {
        final String[] names = { "ls", "sa", "lc" };
        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.size()).thenReturn(values.length);

        for (int i = 0; i < values.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(definitions.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn((DataType) DataTypes.TEXT);
        }

        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);

        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }

        return row;
    }

    @Test
    void bracketedTextInATextColumnStaysOneVerbatimElement() {
        for (final String text : new String[] { "[\"a\",\"b\"]", "[draft]", "[prod,us]", "[draft] notes", "[1, 2", "[1,2]", "[{}]", "[]" }) {
            final TextColumns entity = CassandraExecutor.toEntity(textRow(text, text, text), TextColumns.class);

            assertEquals(List.of(text), entity.getLs(), "List<String> <- " + text);
            assertArrayEquals(new String[] { text }, entity.getSa(), "String[] <- " + text);
            assertEquals(List.of(text), entity.getLc(), "List<CharSequence> <- " + text);

            // Every element really has the declared element type.
            for (final Object element : entity.getLc()) {
                assertEquals(String.class, element.getClass(), "List<CharSequence> element <- " + text);
            }
        }
    }
}
