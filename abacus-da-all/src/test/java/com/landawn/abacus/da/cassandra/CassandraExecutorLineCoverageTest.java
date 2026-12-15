package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.logging.Level;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.query.condition.SqlExpression;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.u.Optional;

import lombok.Data;

/**
 * Driver 4 line coverage for {@link CassandraExecutor}: row-converter registration, blob and map binding,
 * time-of-day reads, container copies, a null prepared-variable name, and the prepare debug line.
 */
class CassandraExecutorLineCoverageTest extends MockitoTestBase {

    private static final LocalTime TIME_OF_DAY = LocalTime.of(1, 2, 3);
    private static final String PARAMETERLESS = "SELECT 1";

    @Test
    void nestedDateParametersAreCheckedBeforeTheDriverCanTruncateThem() {
        final DataType nested = DataTypes.listOf(DataTypes.mapOf(DataTypes.TEXT, DataTypes.setOf(DataTypes.listOf(DataTypes.DATE))));
        try (SessionFixture fixture = new SessionFixture(nested)) {
            final var outside = LocalDate.ofEpochDay((long) Integer.MAX_VALUE + 1);
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.bind(fixture.prepared, List.of(Map.of("a", Set.of(List.of(outside))))));
            assertTrue(error.getMessage().contains(outside.toString()), error::getMessage);
            assertTrue(fixture.binds.isEmpty());

            final var inside = List.of(Map.of("b", Set.of(List.of(LocalDate.ofEpochDay(Integer.MAX_VALUE)))));
            fixture.executor.bind(fixture.prepared, inside);
            assertSame(inside, fixture.binds.getFirst()[0]);
        }
    }

    @Test
    void bindKeepsTheOriginalCastFailureWhenMetadataIsMissingOrDoesNotExplainIt() {
        try (SessionFixture fixture = new SessionFixture(DataTypes.TEXT)) {
            final ClassCastException failure = new ClassCastException("driver");
            doThrow(failure).when(fixture.prepared).bind(any(Object[].class));
            assertSame(failure, assertThrows(ClassCastException.class, () -> fixture.executor.bind(fixture.prepared, "valid")));
            assertSame(failure, assertThrows(ClassCastException.class, () -> fixture.executor.bind(fixture.prepared, new Object())));
            assertSame(failure, assertThrows(ClassCastException.class, () -> fixture.executor.bind(fixture.prepared, (Object) null)));
            when(fixture.prepared.getVariableDefinitions().get(0)).thenReturn(null);
            assertSame(failure, assertThrows(ClassCastException.class, () -> fixture.executor.bind(fixture.prepared, List.of(1))));
            when(fixture.prepared.getVariableDefinitions()).thenReturn(null);
            assertSame(failure, assertThrows(ClassCastException.class, () -> fixture.executor.bind(fixture.prepared, LocalDate.EPOCH)));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void bindDistinguishesCodecFailureFromAnIncompatibleContainer() {
        final CodecRegistry registry = mock(CodecRegistry.class);
        final TypeCodec<Object> codec = mock(TypeCodec.class);
        final DataType type = DataTypes.listOf(DataTypes.INT);
        final Object value = List.of("wrong");
        try (SessionFixture fixture = new SessionFixture(registry, type)) {
            final ClassCastException failure = new ClassCastException("driver");
            doThrow(failure).when(fixture.prepared).bind(any(Object[].class));
            when(registry.codecFor(type, value)).thenReturn(codec);
            when(codec.encode(value, ProtocolVersion.DEFAULT)).thenThrow(new IllegalStateException("encode")).thenThrow(new ClassCastException());
            when(codec.accepts(value)).thenThrow(new IllegalArgumentException("element"));

            assertSame(failure, assertThrows(ClassCastException.class, () -> fixture.executor.bind(fixture.prepared, value)));
            final var error = assertThrows(CodecNotFoundException.class, () -> fixture.executor.bind(fixture.prepared, value));
            assertSame(failure, error.getCause());
            assertEquals(type, error.getCqlType());
        }
    }

    @Test
    void generatedInsertDistinguishesLiteralValuesFromExplicitNulls() {
        try (SessionFixture fixture = new SessionFixture()) {
            fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(Map.of("labels", SqlExpression.of("now()"))), null);
            assertEquals(1, fixture.binds.size());
            assertEquals(0, fixture.binds.getFirst().length);
        }

        try (SessionFixture fixture = new SessionFixture(DataTypes.TEXT)) {
            fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(Collections.singletonMap("labels", null)), null);
            assertEquals(1, fixture.binds.size());
            assertEquals(1, fixture.binds.getFirst().length);
            assertNull(fixture.binds.getFirst()[0]);
        }
    }

    @Test
    void generatedInsertRejectsMismatchedDriverMetadataBeforeBinding() {
        final Map<String, Object> one = Map.of("labels", "a");
        try (SessionFixture fixture = new SessionFixture()) {
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(one), null));
            assertTrue(error.getMessage().startsWith("Too many parameters for parameterless query: expected 0 but got 1"), error::getMessage);
            assertTrue(fixture.binds.isEmpty());
        }
        try (SessionFixture fixture = new SessionFixture(DataTypes.TEXT)) {
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(Map.of("labels", "a", "notes", "b")), null));
            assertTrue(error.getMessage().startsWith("Too many parameters for parameterized query: expected 1 but got 2"), error::getMessage);
            assertTrue(fixture.binds.isEmpty());
        }
        try (SessionFixture fixture = new SessionFixture(DataTypes.TEXT, DataTypes.TEXT)) {
            final var error = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareBatchInsertStatement(ContainerBean.class, List.of(one), null));
            assertTrue(error.getMessage().startsWith("Not enough parameters for parameterized query: expected 2 but got 1"), error::getMessage);
            assertTrue(fixture.binds.isEmpty());
        }
    }

    @Test
    void textColumnDecodesReadableBuffersInNullableAndOptionalLists() {
        final Row source = row(new String[] { "buffers", "wrapped" }, "[\"QQ==\", null, \"Qg==\"]", "[\"QQ==\", \"Qg==\"]");
        final BinaryRow binary = CassandraExecutor.toEntity(source, BinaryRow.class);
        final ByteBuffer a = ByteBuffer.wrap(new byte[] { 65 });
        final ByteBuffer b = ByteBuffer.wrap(new byte[] { 66 });

        assertEquals(Arrays.asList(a, null, b), binary.getBuffers());
        assertEquals(List.of(java.util.Optional.of(a), java.util.Optional.of(b)), binary.getWrapped());
    }

    @Test
    void collectionOfCodecDecodedBytesUsesBase64Text() {
        final Row source = row(new String[] { "text" }, List.of(new byte[] { 65, 66 }, new byte[0]));
        assertEquals("[\"QUI=\", \"\"]", CassandraExecutor.toEntity(source, BinaryRow.class).getText());
    }

    @Test
    void rawRowMapperReturnsTheDriverRowWithoutReadingAnyColumns() throws Exception {
        // toList and stream both have a fast path before this metadata-based mapper.
        final Method factory = CassandraExecutor.class.getDeclaredMethod("createRowMapper", Class.class, ColumnDefinitions.class);
        factory.setAccessible(true);
        final Row row = mock(Row.class);
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);

        for (final Class<?> target : List.of(Row.class, Object.class)) {
            @SuppressWarnings("unchecked")
            final Function<Row, ?> mapper = (Function<Row, ?>) factory.invoke(null, target, columns);
            assertSame(row, mapper.apply(row));
        }
        verifyNoInteractions(row, columns);
    }

    @Test
    void registerRowConverterReturnsWhenTheDriverRowClassIsAbsent() throws Exception {
        final Method register = CassandraExecutor.class.getDeclaredMethod("registerRowConverter", String.class, BiFunction.class);
        register.setAccessible(true);
        final BiFunction<Row, Class<?>, Object> converter = (row, type) -> row;

        assertNull(register.invoke(null, "com.landawn.abacus.da.cassandra.NoSuchDriverRow", converter));
    }

    @Test
    void convertValueTurnsALocalTimeIntoSqlTimeWithItsMilliseconds() {
        final LocalTime localTime = LocalTime.of(1, 2, 3, 456_000_000);
        final java.sql.Time expected = java.sql.Time.valueOf(localTime);
        expected.setTime(expected.getTime() + 456);

        final java.sql.Time actual = CassandraExecutor.convertValue(localTime, java.sql.Time.class);

        assertEquals(expected.getTime(), actual.getTime());
        assertEquals(expected, actual);
    }

    @Test
    void bindKeepsAnIntArrayForABlobColumn() {
        final int[] values = { 1, 2 };

        try (SessionFixture fixture = new SessionFixture(DataTypes.BLOB)) {
            fixture.executor.execute("INSERT INTO line_rows (v) VALUES (?)", (Object) values);

            assertEquals(1, fixture.binds.size());
            assertSame(values, fixture.binds.get(0)[0]);
        }
    }

    @Test
    void bindKeepsTextThatIsNotAJsonObjectForAMapColumnWhenDebugIsOn() {
        final Runnable restore = enableDebug(CassandraExecutor.class);
        try (SessionFixture fixture = new SessionFixture(DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT))) {
            fixture.executor.execute("INSERT INTO line_rows (v) VALUES (?)", "abc");

            assertEquals(1, fixture.binds.size());
            assertSame("abc", fixture.binds.get(0)[0]);
        } finally {
            restore.run();
        }
    }

    @Test
    void queryForSingleNonNullReadsATimeColumnAsLocalTimeOffsetTimeAndOffsetDateTime() {
        final LocalDateTime onEpoch = LocalDate.EPOCH.atTime(TIME_OF_DAY);
        final OffsetTime offsetTime = TIME_OF_DAY.atOffset(ZoneId.systemDefault().getRules().getOffset(onEpoch));
        final OffsetDateTime offsetDateTime = onEpoch.atZone(ZoneId.systemDefault()).toOffsetDateTime();

        try (SessionFixture fixture = new SessionFixture(DataTypes.TIME)) {
            final Row row = mock(Row.class);
            when(row.getObject(0)).thenReturn(TIME_OF_DAY);
            final ResultSet resultSet = mock(ResultSet.class);
            when(resultSet.one()).thenReturn(row);
            when(fixture.session.execute(any(Statement.class))).thenReturn(resultSet);

            final Optional<LocalTime> local = fixture.executor.queryForSingleNonNull(LocalTime.class, "SELECT v FROM line_rows");
            final Optional<OffsetTime> offset = fixture.executor.queryForSingleNonNull(OffsetTime.class, "SELECT v FROM line_rows");
            final Optional<OffsetDateTime> dateTime = fixture.executor.queryForSingleNonNull(OffsetDateTime.class, "SELECT v FROM line_rows");

            assertSame(TIME_OF_DAY, local.get());
            assertEquals(offsetTime, offset.get());
            assertEquals(offsetDateTime, dateTime.get());
        }
    }

    @Test
    void toEntityCopiesEarlierElementsWhenALaterOneConvertsAndReadsANestedRow() {
        final List<Object> labels = List.of("keep", 2);
        final Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("a", "keep");
        attributes.put("b", 2);
        final List<String> payload = List.of("same");
        final List<String> notes = new ArrayList<>();
        notes.add(null);
        final Row inner = row(new String[] { "value" }, "Ada");
        final Row nested = row(new String[] { "child" }, inner);
        final Row source = row(new String[] { "labels", "attributes", "payload", "notes", "nested" }, labels, attributes, payload, notes, nested);

        final ContainerBean entity = CassandraExecutor.toEntity(source, ContainerBean.class);

        assertEquals(List.of("keep", "2"), entity.getLabels());
        assertEquals(Map.of("a", "keep", "b", "2"), entity.getAttributes());
        assertSame(payload, entity.getPayload());
        assertSame(notes, entity.getNotes());
        assertEquals(List.of(List.of("Ada")), entity.getNested());
    }

    @Test
    void readRowOfANullRowReturnsTheTargetDefault() throws Exception {
        final Method readRow = CassandraExecutor.class.getDeclaredMethod("readRow", Class.class, Row.class);
        readRow.setAccessible(true);

        assertNull(readRow.invoke(null, String.class, null));
        assertEquals(0, readRow.invoke(null, int.class, null));
    }

    @Test
    void prepareStatementRejectsANullPreparedVariableNameFromAMapAndABean() {
        final CqlIdentifier missing = mock(CqlIdentifier.class);
        when(missing.asInternal()).thenReturn(null);

        try (SessionFixture fixture = new SessionFixture(new CqlIdentifier[] { missing, CqlIdentifier.fromInternal("right") }, DataTypes.TEXT,
                DataTypes.TEXT)) {
            final String query = "UPDATE line_rows SET left = ?, right = ?";
            final IllegalArgumentException fromMap = assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.execute(query, Map.of("left", "a", "right", "b")));
            final IllegalArgumentException fromBean = assertThrows(IllegalArgumentException.class, () -> fixture.executor.execute(query, new NamedBindBean()));

            assertEquals("Parameter name at index 0 is null", fromMap.getMessage());
            assertEquals("Parameter name at index 0 is null", fromBean.getMessage());
            assertEquals(0, fixture.binds.size());
        }
    }

    @Test
    void prepareLogsTheCqlWhenDebugIsEnabled() {
        final Runnable restore = enableDebug(CassandraExecutor.class);
        try (SessionFixture fixture = new SessionFixture()) {
            fixture.executor.execute(PARAMETERLESS);

            verify(fixture.session).prepare(eq(PARAMETERLESS));
        } finally {
            restore.run();
        }
    }

    @Test
    void caseFoldedColumnFillsTheAnnotatedProperty() {
        final SharpFoldAlias entity = CassandraExecutor.toEntity(row(new String[] { "STRASSE" }, "Ada"), SharpFoldAlias.class);

        assertEquals("Ada", entity.getCode());
        assertNull(entity.getStraße());
    }

    private static Row row(final String[] names, final Object... values) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
        }

        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(columns);

        for (int i = 0; i < values.length; i++) {
            when(row.getObject(i)).thenReturn(values[i]);
        }

        return row;
    }

    /**
     * The executor's logger is chosen once at class initialization. Debug lines run only when that backend says
     * debug is on, so turn the matching backend up and fail if it still is not.
     */
    private static Runnable enableDebug(final Class<?> type) {
        final Logger logger = LoggerFactory.getLogger(type);

        if (logger.isDebugEnabled()) {
            return () -> {
            };
        }

        final java.util.logging.Logger jul = java.util.logging.Logger.getLogger(type.getName());
        final Level previous = jul.getLevel();
        jul.setLevel(Level.ALL);
        final Runnable restoreJul = () -> jul.setLevel(previous);

        if (!logger.isDebugEnabled()) {
            enableLog4jOrLogback(type.getName(), logger);
        }

        assertTrue(logger.isDebugEnabled(), "debug is not enabled for " + type.getName() + "; logger is " + logger.getClass().getName());
        return restoreJul;
    }

    private static void enableLog4jOrLogback(final String name, final Logger logger) {
        try {
            final Class<?> levelClass = Class.forName("org.apache.logging.log4j.Level");
            final Object debug = levelClass.getField("DEBUG").get(null);
            final Class<?> configurator = Class.forName("org.apache.logging.log4j.core.config.Configurator");
            configurator.getMethod("setLevel", String.class, levelClass).invoke(null, name, debug);
        } catch (final ClassNotFoundException ignored) {
            // Log4j 2 is not the backend.
        } catch (final ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }

        if (logger.isDebugEnabled()) {
            return;
        }

        try {
            final Class<?> classic = Class.forName("ch.qos.logback.classic.Logger");
            final Object slf4j = Class.forName("org.slf4j.LoggerFactory").getMethod("getLogger", String.class).invoke(null, name);

            if (classic.isInstance(slf4j)) {
                final Class<?> levelClass = Class.forName("ch.qos.logback.classic.Level");
                classic.getMethod("setLevel", levelClass).invoke(slf4j, levelClass.getField("DEBUG").get(null));
            }
        } catch (final ClassNotFoundException ignored) {
            // Logback is not the backend.
        } catch (final ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static final class SessionFixture implements AutoCloseable {
        final CqlSession session = mock(CqlSession.class);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        SessionFixture(final DataType... variableTypes) {
            this(defaultNames(variableTypes.length), variableTypes);
        }

        SessionFixture(final CqlIdentifier[] names, final DataType... variableTypes) {
            this(CodecRegistry.DEFAULT, names, variableTypes);
        }

        SessionFixture(final CodecRegistry registry, final DataType... variableTypes) {
            this(registry, defaultNames(variableTypes.length), variableTypes);
        }

        SessionFixture(final CodecRegistry registry, final CqlIdentifier[] names, final DataType... variableTypes) {
            final DriverContext context = mock(DriverContext.class);
            when(session.getContext()).thenReturn(context);
            when(context.getCodecRegistry()).thenReturn(registry);
            final ColumnDefinitions variables = mock(ColumnDefinitions.class);
            when(variables.size()).thenReturn(variableTypes.length);

            for (int i = 0; i < variableTypes.length; i++) {
                final ColumnDefinition variable = mock(ColumnDefinition.class);
                when(variables.get(i)).thenReturn(variable);
                when(variable.getName()).thenReturn(names[i]);
                when(variable.getType()).thenReturn(variableTypes[i]);
            }

            when(prepared.getVariableDefinitions()).thenReturn(variables);
            when(prepared.bind(any(Object[].class))).thenAnswer(invocation -> {
                binds.add(((Object[]) invocation.getRawArguments()[0]).clone());
                return mock(BoundStatement.class);
            });
            when(session.prepare(anyString())).thenReturn(prepared);
            when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            executor = new CassandraExecutor(session);
        }

        @Override
        public void close() {
            executor.close();
        }

        private static CqlIdentifier[] defaultNames(final int count) {
            final CqlIdentifier[] names = new CqlIdentifier[count];

            for (int i = 0; i < count; i++) {
                names[i] = CqlIdentifier.fromInternal("v" + i);
            }

            return names;
        }
    }

    @Data
    public static class BinaryRow {
        private List<ByteBuffer> buffers;
        private List<java.util.Optional<ByteBuffer>> wrapped;
        private String text;
    }

    public static class ContainerBean {
        private List<String> labels;
        private Map<String, String> attributes;
        private Object payload;
        private List<String> notes;
        private List<Object> nested;

        public List<String> getLabels() {
            return labels;
        }

        public void setLabels(final List<String> labels) {
            this.labels = labels;
        }

        public Map<String, String> getAttributes() {
            return attributes;
        }

        public void setAttributes(final Map<String, String> attributes) {
            this.attributes = attributes;
        }

        public Object getPayload() {
            return payload;
        }

        public void setPayload(final Object payload) {
            this.payload = payload;
        }

        public List<String> getNotes() {
            return notes;
        }

        public void setNotes(final List<String> notes) {
            this.notes = notes;
        }

        public List<Object> getNested() {
            return nested;
        }

        public void setNested(final List<Object> nested) {
            this.nested = nested;
        }
    }

    public static class NamedBindBean {
        private String left;
        private String right;

        public String getLeft() {
            return left;
        }

        public void setLeft(final String left) {
            this.left = left;
        }

        public String getRight() {
            return right;
        }

        public void setRight(final String right) {
            this.right = right;
        }
    }

    /**
     * {@code straße} occupies the column key, and its JSON tags are a fixed name, so {@code STRASSE} is only in the
     * column-to-property map.
     */
    public static class SharpFoldAlias {
        @JsonXmlField(name = "fixed")
        private String straße;

        @Column("straße")
        private String code;

        public String getStraße() {
            return straße;
        }

        public void setStraße(final String straße) {
            this.straße = straße;
        }

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }
}
