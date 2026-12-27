/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.lang.reflect.Method;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.transform.TransformerException;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.w3c.dom.DOMException;
import org.w3c.dom.Document;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.TestLogging;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.exception.UncheckedException;
import com.landawn.abacus.exception.UncheckedIOException;

public class CqlMapperTest extends TestBase {

    @TempDir
    Path tempDir;

    // ---- Constants & construction ----

    @Test
    public void xmlElementAndAttributeConstants() {
        assertEquals("cqlMapper", CqlMapper.CQL_MAPPER);
        assertEquals("cql", CqlMapper.CQL);
        assertEquals("id", CqlMapper.ID);
    }

    @Test
    public void defaultConstructorCreatesEmptyMapper() {
        final CqlMapper mapper = new CqlMapper();
        assertTrue(mapper.isEmpty());
        assertEquals(0, mapper.size());
        assertTrue(mapper.ids().isEmpty());
    }

    // ---- loadFrom(String), loadFrom(File...), loadFrom(InputStream), requireCqlMapperRoot ----

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   ", " , ; " })
    public void loadFromStringRejectsNullEmptyOrBlankPaths(final String path) {
        assertThrows(IllegalArgumentException.class, () -> CqlMapper.loadFrom(path));
    }

    @Test
    public void loadFromStringThrowsUncheckedIoExceptionForMissingFile() {
        final UncheckedIOException ex = assertThrows(UncheckedIOException.class,
                () -> CqlMapper.loadFrom("/definitely/not/an/existing/path/cql-mapper-load-missing.xml"));
        assertTrue(ex.getCause() instanceof FileNotFoundException);
        assertTrue(ex.getMessage().contains("File not found"));
    }

    @ParameterizedTest
    @ValueSource(strings = { ",", ";" })
    public void loadFromStringLoadsDelimitedFilePaths(final String separator) throws Exception {
        final Path first = tempDir.resolve("first.xml");
        final Path second = tempDir.resolve("second.xml");
        Files.writeString(first, "<cqlMapper><cql id='first'>SELECT * FROM first_table</cql></cqlMapper>");
        Files.writeString(second, "<cqlMapper><cql id='second'>SELECT * FROM second_table</cql></cqlMapper>");

        final CqlMapper result = CqlMapper.loadFrom(first + separator + second);
        assertEquals(Set.of("first", "second"), result.ids());
        assertEquals("SELECT * FROM first_table", result.get("first").originalCql());
        assertEquals("SELECT * FROM second_table", result.get("second").originalCql());
    }

    @Test
    public void loadFromFilesRejectsNullEmptyAndNullElements() {
        assertThrows(IllegalArgumentException.class, () -> CqlMapper.loadFrom((File[]) null));
        assertThrows(IllegalArgumentException.class, () -> CqlMapper.loadFrom(new File[0]));
        assertThrows(IllegalArgumentException.class, () -> CqlMapper.loadFrom((File) null));
    }

    @Test
    public void loadFromFilesThrowsUncheckedIoExceptionForMissingFile() {
        assertThrows(UncheckedIOException.class, () -> CqlMapper.loadFrom(tempDir.resolve("missing.xml").toFile()));
    }

    @Test
    public void loadFromInputStreamRejectsNull() {
        assertThrows(IllegalArgumentException.class, () -> CqlMapper.loadFrom((InputStream) null));
    }

    @Test
    public void loadFromInputStreamPreservesIoCauseAndCallerOwnership() {
        final IOException failure = new IOException("read failed");
        final AtomicBoolean closed = new AtomicBoolean();
        final InputStream input = new InputStream() {
            @Override
            public int read() throws IOException {
                throw failure;
            }

            @Override
            public void close() {
                closed.set(true);
            }
        };

        assertSame(failure, assertThrows(UncheckedIOException.class, () -> CqlMapper.loadFrom(input)).getCause());
        assertFalse(closed.get());
    }

    @Test
    public void loadFromReadsOnlyDirectCqlChildrenAndDropsXmlComments() {
        final CqlMapper mapper = loadXml("<cqlMapper><group><cql id=\"deep\">SELECT 2 FROM t</cql></group><other/>"
                + "<cql id=\"a\">SELECT * <!-- note --> FROM <b>t</b> WHERE a = :a</cql></cqlMapper>");

        assertEquals(List.of("a"), List.copyOf(mapper.ids()));
        assertEquals("SELECT *  FROM t WHERE a = :a", mapper.get("a").originalCql());
        assertEquals("SELECT * FROM t WHERE a = ?", mapper.get("a").parameterizedCql());
    }

    @Test
    public void loadFromRejectsMissingOrEmptyIdAttributeWithDescriptiveMessage() {
        final IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                () -> loadXml("<cqlMapper><cql id=\"\">SELECT 1 FROM t</cql></cqlMapper>"));
        final IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
                () -> loadXml("<cqlMapper><cql>SELECT 1 FROM t</cql></cqlMapper>"));

        assertAll(() -> assertTrue(empty.getMessage().contains("Missing or empty required 'id' attribute"), empty.getMessage()),
                () -> assertTrue(empty.getMessage().endsWith("in: input stream"), empty.getMessage()),
                () -> assertTrue(missing.getMessage().contains("Missing or empty required 'id' attribute"), missing.getMessage()));
    }

    @Test
    public void loadFromRejectsDoctypeDeclaration() {
        final String xml = "<?xml version=\"1.0\"?><!DOCTYPE cqlMapper><cqlMapper><cql id=\"a\">SELECT 1 FROM t</cql></cqlMapper>";
        assertThrows(ParsingException.class, () -> loadXml(xml));
    }

    @Test
    public void loadFromRejectsWrongRootElementAndRespectsLoggingLevels() throws Exception {
        final Path file = tempDir.resolve("mapper-log.xml");
        Files.writeString(file, "<cqlMapper><cql id='find'>SELECT * FROM items</cql></cqlMapper>");

        final java.util.logging.Logger julLogger = java.util.logging.Logger.getLogger(CqlMapper.class.getName());
        final org.apache.log4j.Logger log4jLogger = org.apache.log4j.LogManager.getLogger(CqlMapper.class.getName());
        final java.util.logging.Level julLevel = julLogger.getLevel();
        final org.apache.log4j.Level log4jLevel = log4jLogger.getLevel();
        try {
            julLogger.setLevel(java.util.logging.Level.OFF);
            log4jLogger.setLevel(org.apache.log4j.Level.OFF);
            assertEquals("SELECT * FROM items", CqlMapper.loadFrom(file.toFile()).get("find").originalCql());

            try (AutoCloseable ignored = TestLogging.enableDebug(CqlMapper.class)) {
                assertTrue(CqlMapper.logger.isDebugEnabled());
                final CqlMapper mapper = CqlMapper.loadFrom(file.toFile());
                assertEquals("SELECT * FROM items", mapper.get("find").originalCql());
                assertEquals("SELECT * FROM items", mapper.get("find").parameterizedCql());
                assertEquals(0, mapper.get("find").parameterCount());
            }
        } finally {
            julLogger.setLevel(julLevel);
            log4jLogger.setLevel(log4jLevel);
        }

        assertThrows(ParsingException.class, () -> loadXml("<notCqlMapper/>"));
    }

    @Test
    public void requireCqlMapperRootRejectsNestedCqlMapperElement() throws Exception {
        final String xml = "<wrapper><cqlMapper><cql id=\"findAll\">SELECT * FROM users</cql></cqlMapper></wrapper>";
        final InputStream input = new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
        final Document document = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(input);

        final ParsingException ex = assertThrows(ParsingException.class, () -> CqlMapper.requireCqlMapperRoot(document, "test input"));
        assertTrue(ex.getMessage().contains("Missing required 'cqlMapper' root element"), ex.getMessage());
    }

    @Test
    public void loadFromMissingFileAndRequireRootOnUnexpectedElementThrowTypedExceptions() throws Exception {
        final UncheckedIOException missing = assertThrows(UncheckedIOException.class, () -> CqlMapper.loadFrom("/no/such/cql-mapper-missing.xml"));
        assertInstanceOf(FileNotFoundException.class, missing.getCause());

        final Document doc = DocumentBuilderFactory.newInstance()
                .newDocumentBuilder()
                .parse(new ByteArrayInputStream("<root/>".getBytes(StandardCharsets.UTF_8)));
        assertThrows(ParsingException.class, () -> CqlMapper.requireCqlMapperRoot(doc, "inline"));
    }

    // ---- ids(), get(), containsId() ----

    @Test
    public void idsReturnsReadOnlySnapshotInInsertionOrder() {
        final CqlMapper mapper = new CqlMapper();
        final List<String> expected = new ArrayList<>();

        for (int i = 0; i < 40; i++) {
            final String id = "id" + ((i * 17) % 40) + (i % 2 == 0 ? "z" : "a");
            expected.add(id);
            mapper.add(id, "SELECT " + i + " FROM t");
        }

        final Set<String> snapshotBeforeRemove = mapper.ids();
        assertThrows(UnsupportedOperationException.class, snapshotBeforeRemove::clear);
        assertThrows(UnsupportedOperationException.class, () -> snapshotBeforeRemove.remove(expected.get(0)));

        mapper.remove(expected.get(3));
        assertEquals(40, snapshotBeforeRemove.size());
        assertEquals(39, mapper.ids().size());

        mapper.add(expected.get(3), "SELECT 3 FROM t");
        expected.add(expected.remove(3));

        final ByteArrayOutputStream os = new ByteArrayOutputStream();
        mapper.saveTo(os);
        final String doc = "<cqlMapper><cql id=\"z\">SELECT 1 FROM t</cql><cql id=\"a\">SELECT 2 FROM t</cql>"
                + "<cql id=\"m\">SELECT 3 FROM t</cql></cqlMapper>";

        assertAll(() -> assertEquals(expected, new ArrayList<>(mapper.ids())),
                () -> assertEquals(expected, new ArrayList<>(CqlMapper.loadFrom(new ByteArrayInputStream(os.toByteArray())).ids())),
                () -> assertEquals(List.of("z", "a", "m"), new ArrayList<>(loadXml(doc).ids())));
    }

    @Test
    public void idsSnapshotReflectsRemovals() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("findUserById", "SELECT * FROM users WHERE id = ?", null);
        mapper.add("findAll", "SELECT * FROM users", null);
        assertEquals("[findUserById, findAll]", mapper.ids().toString());

        mapper.remove("findAll");
        assertEquals("[findUserById]", mapper.ids().toString());
    }

    @Test
    public void getMissingOrNullIdReturnsNull() {
        final CqlMapper mapper = new CqlMapper();
        assertNull(mapper.get("nonexistent"));
        assertNull(mapper.get(null));
    }

    @Test
    public void containsIdReflectsPresentMissingAndNullIds() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("findById", "SELECT * FROM mapper_test_contains WHERE id = ?", null);
        assertTrue(mapper.containsId("findById"));
        assertFalse(mapper.containsId("missing"));
        assertFalse(mapper.containsId(null));
    }

    // ---- add(String, ParsedCql[, Map]) & add(String, String[, Map]) ----

    @ParameterizedTest
    @NullAndEmptySource
    public void addRejectsNullOrEmptyId(final String id) {
        final CqlMapper mapper = new CqlMapper();
        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM mapper_test_invalid_id");

        assertThrows(IllegalArgumentException.class, () -> mapper.add(id, parsed));
        assertThrows(IllegalArgumentException.class, () -> mapper.add(id, "SELECT * FROM mapper_test_invalid_id"));
        assertTrue(mapper.isEmpty());
    }

    @Test
    public void addParsedCqlRejectsNullStatement() {
        final CqlMapper mapper = new CqlMapper();
        assertThrows(IllegalArgumentException.class, () -> mapper.add("findById", (ParsedCql) null));
        assertThrows(IllegalArgumentException.class, () -> mapper.add("findById", (ParsedCql) null, new HashMap<>()));
        assertTrue(mapper.isEmpty());
    }

    @Test
    public void addParsedCqlStoresAndRetrievesWithoutAttributes() {
        final CqlMapper mapper = new CqlMapper();
        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM mapper_test_add_parsed WHERE id = ?");
        mapper.add("findById", parsed);
        assertSame(parsed, mapper.get("findById"));
        assertFalse(mapper.isEmpty());
        assertTrue(mapper.getAttributes("findById").isEmpty());
    }

    @Test
    public void addParsedCqlStoresAndRetrievesWithAttributes() {
        final CqlMapper mapper = new CqlMapper();
        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM mapper_test_add_parsed_attrs WHERE id = ?");
        final Map<String, String> attrs = new HashMap<>();
        attrs.put("consistency", "QUORUM");
        mapper.add("findById", parsed, attrs);
        assertSame(parsed, mapper.get("findById"));
        assertEquals("QUORUM", mapper.getAttributes("findById").get("consistency"));
    }

    @Test
    public void addParsedCqlRejectsDuplicateIdAndPreservesOriginal() {
        final CqlMapper mapper = new CqlMapper();
        final ParsedCql p1 = ParsedCql.parse("SELECT * FROM mapper_test_replace_a WHERE id = ?");
        final ParsedCql p2 = ParsedCql.parse("SELECT * FROM mapper_test_replace_b WHERE id = ?");
        mapper.add("dup", p1);

        assertThrows(IllegalArgumentException.class, () -> mapper.add("dup", p2));
        assertEquals(p1, mapper.get("dup"));
    }

    @Test
    public void addCqlStringWithoutAttributesStoresParsedStatement() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("findAll", "SELECT * FROM mapper_test_add_no_attrs");
        assertNotNull(mapper.get("findAll"));
        assertTrue(mapper.getAttributes("findAll").isEmpty());
    }

    @Test
    public void addCqlStringWithAttributesDefensivelyCopiesMap() {
        final CqlMapper mapper = new CqlMapper();
        final Map<String, String> attrs = new HashMap<>();
        attrs.put("timeout", "3000");

        mapper.add("findUsers", "SELECT * FROM mapper_test_add_string WHERE id = ?", attrs);
        attrs.put("timeout", "9999");

        final ParsedCql parsed = mapper.get("findUsers");
        assertNotNull(parsed);
        assertEquals(1, parsed.parameterCount());
        assertEquals("3000", mapper.getAttributes("findUsers").get("timeout"));
    }

    @Test
    public void addCqlStringRejectsDuplicateId() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("k1", "SELECT * FROM mapper_test_dup_id WHERE id = ?", null);
        assertThrows(IllegalArgumentException.class, () -> mapper.add("k1", "SELECT * FROM mapper_test_dup_id_2 WHERE id = ?", null));
    }

    @Test
    public void addDropsReservedIdAttributeInBothOverloads() {
        final Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put("timeout", "5000");
        attrs.put(CqlMapper.ID, "other");
        attrs.put("consistency", "QUORUM");

        final CqlMapper mapper = new CqlMapper();
        mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs);
        mapper.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"), attrs);

        assertEquals(Map.of("timeout", "5000", "consistency", "QUORUM"), mapper.getAttributes("s"));
        assertEquals(Map.of("timeout", "5000", "consistency", "QUORUM"), mapper.getAttributes("p"));
        assertEquals(List.of("timeout", CqlMapper.ID, "consistency"), List.copyOf(attrs.keySet()));
        assertEquals(List.of("timeout", "consistency"), List.copyOf(mapper.getAttributes("s").keySet()));

        final CqlMapper reloaded = roundTrip(mapper);
        assertEquals(mapper, reloaded);
        assertEquals(mapper.hashCode(), reloaded.hashCode());
    }

    @Test
    public void addWithIdOnlyAttributesStoresNoAttributes() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("s", "SELECT * FROM t WHERE a = ?", Map.of(CqlMapper.ID, "other"));
        mapper.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"), new TreeMap<>(Map.of(CqlMapper.ID, "x")));

        assertTrue(mapper.getAttributes("s").isEmpty());
        assertTrue(mapper.getAttributes("p").isEmpty());
        assertEquals(mapper, roundTrip(mapper));

        final CqlMapper plain = new CqlMapper();
        plain.add("s", "SELECT * FROM t WHERE a = ?");
        plain.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"));
        assertEquals(plain, mapper);
    }

    @Test
    public void addIgnoresNullValueOnReservedIdAttribute() {
        final Map<String, String> attrs = new HashMap<>();
        attrs.put(CqlMapper.ID, null);
        attrs.put("timeout", "1");

        final CqlMapper mapper = new CqlMapper();
        mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs);

        assertEquals(Map.of("timeout", "1"), mapper.getAttributes("s"));
        assertEquals(mapper, roundTrip(mapper));
    }

    @Test
    public void addRejectsNullAttributeValueInBothOverloads() {
        final Map<String, String> attrs = new HashMap<>();
        attrs.put("timeout", null);
        attrs.put("consistency", "QUORUM");

        final CqlMapper mapper = new CqlMapper();
        final IllegalArgumentException s = assertThrows(IllegalArgumentException.class, () -> mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs));
        final IllegalArgumentException p = assertThrows(IllegalArgumentException.class,
                () -> mapper.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"), attrs));

        assertTrue(s.getMessage().contains("'timeout'") && s.getMessage().contains("'s'"), s.getMessage());
        assertTrue(p.getMessage().contains("'timeout'") && p.getMessage().contains("'p'"), p.getMessage());
        assertTrue(mapper.isEmpty());
        assertFalse(mapper.containsId("s"));
        assertFalse(mapper.containsId("p"));

        attrs.put("timeout", "");
        mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs);
        assertEquals(mapper, roundTrip(mapper));
    }

    @Test
    public void addRejectsNullAttributeNameInBothOverloads() {
        final Map<String, String> onlyNull = new HashMap<>();
        onlyNull.put(null, "bad");

        final Map<String, String> afterRealAttribute = new LinkedHashMap<>();
        afterRealAttribute.put("timeout", "1");
        afterRealAttribute.put(null, "bad");

        final Map<String, String> nullNameAndValue = new HashMap<>();
        nullNameAndValue.put(null, null);
        nullNameAndValue.put("timeout", "1");

        final CqlMapper mapper = new CqlMapper();

        for (final Map<String, String> attrs : List.of(onlyNull, afterRealAttribute, nullNameAndValue)) {
            final IllegalArgumentException s = assertThrows(IllegalArgumentException.class, () -> mapper.add("s", "SELECT * FROM t WHERE a = ?", attrs));
            final IllegalArgumentException p = assertThrows(IllegalArgumentException.class,
                    () -> mapper.add("p", ParsedCql.parse("SELECT * FROM t WHERE b = ?"), attrs));

            assertTrue(s.getMessage().contains("attribute name") && s.getMessage().contains("'s'"), s.getMessage());
            assertTrue(p.getMessage().contains("attribute name") && p.getMessage().contains("'p'"), p.getMessage());
        }

        assertTrue(mapper.isEmpty());

        afterRealAttribute.remove(null);
        mapper.add("s", "SELECT * FROM t WHERE a = ?", afterRealAttribute);
        assertEquals(Map.of("timeout", "1"), mapper.getAttributes("s"));
        assertEquals(mapper, roundTrip(mapper));
    }

    @Test
    public void addRejectsDuplicateAttributeNamesByValueInIdentityMap() {
        final CqlMapper mapper = new CqlMapper();
        final Map<String, String> attrs = new IdentityHashMap<>();
        attrs.put("timeout", "1000");
        attrs.put(new String("timeout"), "5000");

        assertThrows(IllegalArgumentException.class, () -> mapper.add("find", "SELECT * FROM t", attrs));
        assertTrue(mapper.isEmpty());

        attrs.remove("timeout");
        attrs.put("id", "other");
        mapper.add("find", ParsedCql.parse("SELECT * FROM t"), attrs);
        attrs.clear();
        assertEquals(Map.of("timeout", "5000"), mapper.getAttributes("find"));
    }

    // ---- getAttributes(), remove(), copy() ----

    @Test
    public void getAttributesReturnsNullForAbsentId() {
        final CqlMapper mapper = new CqlMapper();
        assertNull(mapper.getAttributes("noSuchId"));
    }

    @Test
    public void removeDeletesStatementAndAttributes() {
        final CqlMapper mapper = new CqlMapper();
        final Map<String, String> attrs = new HashMap<>();
        attrs.put("timeout", "1000");
        mapper.add("k", "SELECT * FROM mapper_test_remove_attrs WHERE id = ?", attrs);

        mapper.remove("k");
        assertNull(mapper.get("k"));
        assertNull(mapper.getAttributes("k"));
        assertTrue(mapper.isEmpty());
    }

    @Test
    public void removeMissingOrNullIdIsNoOp() {
        final CqlMapper mapper = new CqlMapper();
        mapper.remove("nope");
        mapper.remove(null);
        assertTrue(mapper.isEmpty());
    }

    @Test
    public void copyEmptyMapperReturnsDistinctEmptyInstance() {
        final CqlMapper m1 = new CqlMapper();
        final CqlMapper m2 = m1.copy();
        assertTrue(m2.isEmpty());
        assertNotSame(m1, m2);
    }

    @Test
    public void copyReturnsIndependentInstanceWithAttributes() {
        final CqlMapper original = new CqlMapper();
        final Map<String, String> attrs = new HashMap<>();
        attrs.put("timeout", "2000");
        original.add("a", "SELECT 1 FROM simplex.users WHERE id = ?", attrs);

        final CqlMapper copy = original.copy();
        assertNotSame(original, copy);
        assertEquals(original.get("a"), copy.get("a"));
        assertEquals("2000", copy.getAttributes("a").get("timeout"));

        copy.remove("a");
        assertNull(copy.get("a"));
        assertNull(copy.getAttributes("a"));
        assertNotNull(original.get("a"));
        assertEquals("2000", original.getAttributes("a").get("timeout"));

        original.add("b", "SELECT 2 FROM simplex.users WHERE id = ?", null);
        assertNull(copy.get("b"));
    }

    // ---- saveTo(File) & saveTo(OutputStream) ----

    @Test
    public void saveToRejectsNullTargets() {
        final CqlMapper mapper = new CqlMapper();
        assertThrows(IllegalArgumentException.class, () -> mapper.saveTo((File) null));
        assertThrows(IllegalArgumentException.class, () -> mapper.saveTo((OutputStream) null));
    }

    @Test
    public void saveToFileRoundTripsThroughLoadFrom() throws Exception {
        final File file = tempDir.resolve("round-trip.xml").toFile();

        final Map<String, String> attrs = new HashMap<>();
        attrs.put("timeout", "30");
        final CqlMapper mapper = new CqlMapper();
        mapper.add("findById", "SELECT * FROM users WHERE id = :id", attrs);
        mapper.add("count", "SELECT COUNT(*) FROM users");
        mapper.saveTo(file);

        final CqlMapper loaded = CqlMapper.loadFrom(file);
        assertEquals(mapper.ids(), loaded.ids());
        assertEquals("SELECT * FROM users WHERE id = :id", loaded.get("findById").originalCql());
        assertEquals("30", loaded.getAttributes("findById").get("timeout"));
        assertEquals("SELECT COUNT(*) FROM users", loaded.get("count").originalCql());
    }

    @Test
    public void saveToFileCreatesParentDirsAndReplacesLongerFile() throws Exception {
        final File target = tempDir.resolve("a").resolve("b").resolve("out.xml").toFile();
        final CqlMapper mapper = new CqlMapper();
        mapper.add("q", "SELECT * FROM t WHERE name = 'é中😀' AND id = :id");

        mapper.saveTo(target);
        final ByteArrayOutputStream expected = new ByteArrayOutputStream();
        mapper.saveTo(expected);
        assertArrayEquals(expected.toByteArray(), Files.readAllBytes(target.toPath()));

        Files.write(target.toPath(), new byte[expected.size() * 4]);
        mapper.saveTo(target);
        assertArrayEquals(expected.toByteArray(), Files.readAllBytes(target.toPath()));
        assertEquals(mapper.get("q").originalCql(), CqlMapper.loadFrom(target).get("q").originalCql());

        final Path plain = Files.createTempFile(Path.of("."), "cql-mapper-plain-", ".xml").getFileName();
        try {
            mapper.saveTo(plain.toFile());
            assertEquals(mapper.get("q").originalCql(), CqlMapper.loadFrom(plain.toFile()).get("q").originalCql());
        } finally {
            Files.deleteIfExists(plain);
        }
    }

    @Test
    public void saveToFileFailsWhenParentPathIsBlockedByExistingFile() throws Exception {
        final Path blocked = tempDir.resolve("blocked");
        Files.writeString(blocked, "existing data");
        final CqlMapper mapper = new CqlMapper();
        mapper.add("find", "SELECT * FROM items");

        assertThrows(UncheckedIOException.class, () -> mapper.saveTo(blocked.resolve("nested/out.xml").toFile()));
        assertEquals("existing data", Files.readString(blocked));
    }

    @Test
    public void saveToFilePreservesExistingFileOnInvalidXmlCharacter() throws Exception {
        final File file = tempDir.resolve("invalid-char.xml").toFile();
        final byte[] original = "<cqlMapper><cql id=\"good\">SELECT 1 FROM t</cql></cqlMapper>".getBytes(StandardCharsets.UTF_8);
        Files.write(file.toPath(), original);

        final CqlMapper mapper = new CqlMapper();
        mapper.add("bad", "SELECT * FROM t WHERE a = 'x\u0001y'");

        final IllegalStateException ex = assertThrows(IllegalStateException.class, () -> mapper.saveTo(file));
        assertTrue(ex.getMessage().contains("U+1"), ex.getMessage());
        assertTrue(ex.getMessage().contains("'bad'"), ex.getMessage());
        assertEquals(new String(original, StandardCharsets.UTF_8), Files.readString(file.toPath()));
    }

    @Test
    public void saveToFilePreservesExistingFileOnInvalidAttributeName() throws Exception {
        final File file = tempDir.resolve("invalid-attr.xml").toFile();
        final byte[] original = "<cqlMapper><cql id=\"good\">SELECT 1 FROM t</cql></cqlMapper>".getBytes(StandardCharsets.UTF_8);
        Files.write(file.toPath(), original);

        final Map<String, String> attrs = new HashMap<>();
        attrs.put("bad name", "x");
        final CqlMapper mapper = new CqlMapper();
        mapper.add("q", "SELECT * FROM t", attrs);

        final DOMException ex = assertThrows(DOMException.class, () -> mapper.saveTo(file));
        assertEquals(DOMException.INVALID_CHARACTER_ERR, ex.code);
        assertEquals(new String(original, StandardCharsets.UTF_8), Files.readString(file.toPath()));
    }

    @Test
    public void saveToFilePreservesExistingFileOnSerializerFailure() throws Exception {
        final File file = tempDir.resolve("undeclared-prefix.xml").toFile();
        final String original = "<cqlMapper xmlns:p=\"urn:p\"><cql id=\"q\" p:t=\"1\">SELECT 1 FROM t</cql></cqlMapper>";
        Files.writeString(file.toPath(), original);

        final CqlMapper mapper = CqlMapper.loadFrom(file);
        assertEquals("1", mapper.getAttributes("q").get("p:t"));

        assertThrows(RuntimeException.class, () -> mapper.saveTo(file));
        assertEquals(original, Files.readString(file.toPath()));
    }

    @Test
    public void saveToFileSerializerFailureCreatesNoParentDirOrFile() throws Exception {
        final File source = tempDir.resolve("source.xml").toFile();
        Files.writeString(source.toPath(), "<cqlMapper xmlns:p=\"urn:p\"><cql id=\"q\" p:t=\"1\">SELECT 1 FROM t</cql></cqlMapper>");
        final CqlMapper mapper = CqlMapper.loadFrom(source);

        final File target = tempDir.resolve("missing").resolve("deeper").resolve("out.xml").toFile();
        final RuntimeException ex = assertThrows(RuntimeException.class, () -> mapper.saveTo(target));
        assertFalse(ex instanceof UncheckedIOException, String.valueOf(ex));
        boolean transformerFailure = false;

        for (Throwable t = ex; t != null && !transformerFailure; t = t.getCause()) {
            transformerFailure = t instanceof TransformerException;
        }

        assertTrue(transformerFailure, String.valueOf(ex));
        assertFalse(target.exists());
        assertFalse(target.getParentFile().getParentFile().exists());

        assertThrows(ex.getClass(), () -> mapper.saveTo(new ByteArrayOutputStream()));
    }

    @Test
    public void mapperFilesRoundTripWithoutJakartaXmlBinding() throws Exception {
        final File file = tempDir.resolve("missing-jaxb.xml").toFile();
        final byte[] original = "<cqlMapper><cql id=\"good\">SELECT 1 FROM t</cql></cqlMapper>".getBytes(StandardCharsets.UTF_8);
        Files.write(file.toPath(), original);

        final ClassLoader parent = CqlMapperTest.class.getClassLoader();
        final ClassLoader isolated = new ClassLoader(parent) {
            @Override
            protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
                synchronized (getClassLoadingLock(name)) {
                    if (name.startsWith("jakarta.xml.bind.")) {
                        throw new ClassNotFoundException(name);
                    }

                    Class<?> c = findLoadedClass(name);

                    if (c == null && name.startsWith("com.landawn.abacus.")) {
                        try (InputStream is = parent.getResourceAsStream(name.replace('.', '/') + ".class")) {
                            if (is != null) {
                                final byte[] bytes = is.readAllBytes();
                                c = defineClass(name, bytes, 0, bytes.length);
                            }
                        } catch (final IOException e) {
                            throw new ClassNotFoundException(name, e);
                        }
                    }

                    if (c == null) {
                        c = super.loadClass(name, false);
                    }

                    if (resolve) {
                        resolveClass(c);
                    }

                    return c;
                }
            }
        };

        final Class<?> mapperClass = isolated.loadClass(CqlMapper.class.getName());
        final Object mapper = mapperClass.getConstructor().newInstance();
        mapperClass.getMethod("add", String.class, String.class).invoke(mapper, "q", "SELECT * FROM t");

        // 8.3.7 loads the optional binding API lazily. Exercise both DOM operations in the isolated loader.
        assertThrows(ClassNotFoundException.class, () -> isolated.loadClass("jakarta.xml.bind.JAXBContext"));
        mapperClass.getMethod("saveTo", File.class).invoke(mapper, file);
        final Object loaded = mapperClass.getMethod("loadFrom", File[].class).invoke(null, (Object) new File[] { file });
        final Object query = mapperClass.getMethod("get", String.class).invoke(loaded, "q");
        assertEquals("SELECT * FROM t", query.getClass().getMethod("originalCql").invoke(query));
        assertNull(mapperClass.getMethod("get", String.class).invoke(loaded, "good"));
    }

    @Test
    public void saveToFileReportsLockedWriteFailureAsUncheckedIoException() throws Exception {
        Assumptions.assumeTrue(System.getProperty("os.name", "").startsWith("Windows"), "needs mandatory byte-range locks");

        final File file = tempDir.resolve("locked.xml").toFile();
        final CqlMapper mapper = new CqlMapper();

        for (int i = 0; i < 20; i++) {
            mapper.add("q" + i, "SELECT * FROM t WHERE id = ?");
        }

        try (RandomAccessFile raf = new RandomAccessFile(file, "rw");
             FileLock lock = raf.getChannel().lock(64, 1 << 20, false)) {
            final RuntimeException ex = assertThrows(RuntimeException.class, () -> mapper.saveTo(file));
            assertTrue(ex instanceof UncheckedIOException, String.valueOf(ex));
            assertTrue(ex.getCause() instanceof IOException, String.valueOf(ex.getCause()));
        }

        mapper.saveTo(file);
        assertEquals(mapper.ids(), CqlMapper.loadFrom(file).ids());
    }

    @Test
    public void saveToStreamWritesSingleLineTrimmedBodiesAndSortedAttributes() {
        final Map<String, String> attrs = new HashMap<>();
        attrs.put("timeout", "3000");
        attrs.put("consistency", "QUORUM");
        final CqlMapper mapper = new CqlMapper();
        mapper.add("statement1", "SELECT * FROM table1 WHERE id = ?", attrs);
        mapper.add("statement2", "  INSERT INTO table2 (col1, col2) VALUES (?, ?)  ", null);

        final ByteArrayOutputStream os = new ByteArrayOutputStream();
        mapper.saveTo(os);
        final String xml = os.toString(StandardCharsets.UTF_8);
        final String afterDeclaration = xml.substring(xml.indexOf("?>") + 2);

        assertAll(() -> assertTrue(xml.startsWith("<?xml "), xml),
                () -> assertEquals("<cqlMapper><cql consistency=\"QUORUM\" id=\"statement1\" timeout=\"3000\">SELECT * FROM table1 WHERE id = ?</cql>"
                        + "<cql id=\"statement2\">INSERT INTO table2 (col1, col2) VALUES (?, ?)</cql></cqlMapper>", afterDeclaration),
                () -> assertFalse(xml.contains("\n") || xml.contains("\r"), xml));

        final CqlMapper multiLine = new CqlMapper();
        multiLine.add("q", "SELECT *\nFROM t");
        final ByteArrayOutputStream os2 = new ByteArrayOutputStream();
        multiLine.saveTo(os2);
        final String xml2 = os2.toString(StandardCharsets.UTF_8);
        final int bodyStart = xml2.indexOf("<cql id=\"q\">");
        final int bodyEnd = xml2.indexOf("</cql>");

        assertAll(() -> assertTrue(bodyStart > 0 && bodyEnd > bodyStart, xml2),
                () -> assertFalse(xml2.substring(0, bodyStart).contains("\n") || xml2.substring(bodyEnd).contains("\n"), xml2),
                () -> assertEquals("SELECT *\nFROM t", CqlMapper.loadFrom(new ByteArrayInputStream(os2.toByteArray())).get("q").originalCql()));

        final CqlMapper lineEnds = new CqlMapper();
        lineEnds.add("lf", "SELECT *\nFROM t");
        lineEnds.add("crlf", "SELECT *\r\nFROM t");
        lineEnds.add("cr", "SELECT 'a\rb' FROM t");
        lineEnds.add("tabs", "SELECT\t*  FROM t WHERE a = '<&>\"'");
        final CqlMapper reloaded = roundTrip(lineEnds);

        assertAll(() -> assertEquals("SELECT *\nFROM t", reloaded.get("lf").originalCql()),
                () -> assertEquals("SELECT *\r\nFROM t", reloaded.get("crlf").originalCql()),
                () -> assertEquals("SELECT 'a\rb' FROM t", reloaded.get("cr").originalCql()),
                () -> assertEquals("SELECT\t*  FROM t WHERE a = '<&>\"'", reloaded.get("tabs").originalCql()), () -> assertEquals(lineEnds, reloaded));
    }

    @Test
    public void saveToStreamRoundTripsSupplementaryUnicodeAndValidControlCharacters() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("find", "SELECT * FROM items", Map.of("id", "wrong", "note", "a\tb\nc\rd 😀"));
        final CqlMapper restored = roundTrip(mapper);
        assertEquals(Set.of("find"), restored.ids());
        assertEquals("a\tb\nc\rd 😀", restored.getAttributes("find").get("note"));
    }

    @Test
    public void saveToStreamRoundTripsComplexMarkerForms() {
        final CqlMapper mapper = loadXml("<cqlMapper><cql id=\"a\">UPDATE t SET m = {#{k}:$$v$$} WHERE id = #{id}</cql>"
                + "<cql id=\"b\">UPDATE t SET m = {{street: :s}:1} WHERE k = :k</cql></cqlMapper>");

        final CqlMapper reloaded = roundTrip(mapper);

        assertAll(() -> assertEquals(List.of("a", "b"), List.copyOf(reloaded.ids())),
                () -> assertEquals("UPDATE t SET m = {?:$$v$$} WHERE id = ?", reloaded.get("a").parameterizedCql()),
                () -> assertEquals(List.of("k", "id"), List.of(reloaded.get("a").namedParameters().get(0), reloaded.get("a").namedParameters().get(1))),
                () -> assertEquals("UPDATE t SET m = {{street: ?}:1} WHERE k = ?", reloaded.get("b").parameterizedCql()),
                () -> assertEquals(List.of("s", "k"), List.of(reloaded.get("b").namedParameters().get(0), reloaded.get("b").namedParameters().get(1))),
                () -> assertEquals(mapper, reloaded));
    }

    @Test
    public void saveToStreamRejectsInvalidXmlCharactersInIdOrAttributeBeforeWriting() {
        final ByteArrayOutputStream os = new ByteArrayOutputStream();

        final CqlMapper badId = new CqlMapper();
        badId.add("q\u0003", "SELECT * FROM t");
        assertThrows(IllegalStateException.class, () -> badId.saveTo(os));

        final Map<String, String> attrs = new HashMap<>();
        attrs.put("note", "bad\u0002");
        final CqlMapper badAttr = new CqlMapper();
        badAttr.add("q", "SELECT * FROM t", attrs);
        assertThrows(IllegalStateException.class, () -> badAttr.saveTo(os));

        final CqlMapper unpairedSurrogate = new CqlMapper();
        unpairedSurrogate.add("find", "SELECT '\uD800' FROM items");
        assertThrows(IllegalStateException.class, () -> unpairedSurrogate.saveTo(os));

        assertEquals(0, os.size());
    }

    @Test
    public void saveToStreamReportsWriteAndFlushFailuresWithoutClosingCallerStream() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("q", "SELECT * FROM t WHERE k = ?");

        final IOException flushFailure = new IOException("flush failed");
        final OutputStream flushFails = new ByteArrayOutputStream() {
            @Override
            public void flush() throws IOException {
                throw flushFailure;
            }
        };

        final IOException writeFailure = new IOException("write failed");
        final AtomicBoolean closed = new AtomicBoolean();
        final OutputStream writeFails = new OutputStream() {
            @Override
            public void write(final int b) throws IOException {
                throw writeFailure;
            }

            @Override
            public void write(final byte[] b, final int off, final int len) throws IOException {
                throw writeFailure;
            }

            @Override
            public void close() {
                closed.set(true);
            }
        };

        assertAll(() -> assertSame(flushFailure, assertThrows(UncheckedIOException.class, () -> mapper.saveTo(flushFails)).getCause()),
                () -> assertSame(writeFailure, assertThrows(UncheckedIOException.class, () -> mapper.saveTo(writeFails)).getCause()),
                () -> assertFalse(closed.get()), () -> {
                    final CqlMapper badPrefix = new CqlMapper();
                    final Map<String, String> attrs = new HashMap<>();
                    attrs.put("p:t", "1");
                    badPrefix.add("q", "SELECT 1 FROM t", attrs);
                    final RuntimeException ex = assertThrows(RuntimeException.class, () -> badPrefix.saveTo(new ByteArrayOutputStream()));
                    assertFalse(ex instanceof UncheckedIOException, String.valueOf(ex));
                });
    }

    @Test
    public void saveToStreamReportsPostTransformFlushFailure() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("q", "SELECT 1 FROM t");
        final IOException flushFailure = new IOException("flush failed");
        final OutputStream stream = new ByteArrayOutputStream() {
            @Override
            public void flush() throws IOException {
                if (flushedByCqlMapperWrite()) {
                    throw flushFailure;
                }
            }
        };

        final UncheckedIOException exception = assertThrows(UncheckedIOException.class, () -> mapper.saveTo(stream));

        assertSame(flushFailure, exception.getCause());
        assertEquals("flush failed", exception.getCause().getMessage());
        assertEquals("SELECT 1 FROM t", mapper.get("q").originalCql());
    }

    @Test
    public void saveToStreamUnwrapsUncheckedIoFailuresAndBoundsCyclicCauses() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("q", "SELECT * FROM t WHERE k = ?");

        final UncheckedIOException abacusFailure = new UncheckedIOException(new IOException("abacus"));
        final IOException jdkCause = new IOException("jdk");
        final IllegalStateException cyclic = new IllegalStateException("a");
        final IllegalArgumentException cyclicCause = new IllegalArgumentException("b");
        cyclic.initCause(cyclicCause);
        cyclicCause.initCause(cyclic);

        assertAll(() -> assertSame(abacusFailure, assertThrows(UncheckedIOException.class, () -> mapper.saveTo(failingStream(abacusFailure)))),
                () -> assertSame(jdkCause,
                        assertThrows(UncheckedIOException.class, () -> mapper.saveTo(failingStream(new java.io.UncheckedIOException(jdkCause)))).getCause()),
                () -> {
                    final RuntimeException e = assertThrows(UncheckedException.class, () -> mapper.saveTo(failingStream(cyclic)));
                    assertFalse(e instanceof UncheckedIOException, String.valueOf(e));
                });
    }

    @Test
    public void ioFailureOrSelfReturnsExistingUncheckedIoExceptionUnchanged() throws ReflectiveOperationException {
        final Method ioFailureOrSelf = CqlMapper.class.getDeclaredMethod("ioFailureOrSelf", UncheckedException.class);
        ioFailureOrSelf.setAccessible(true);
        final UncheckedIOException failure = new UncheckedIOException(new IOException("x"));

        assertSame(failure, ioFailureOrSelf.invoke(null, failure));
    }

    @Test
    public void requireCqlMapperRootRejectsDocumentWithNullRootElement() throws Exception {
        final Document emptyDoc = DocumentBuilderFactory.newInstance().newDocumentBuilder().newDocument();
        final ParsingException ex = assertThrows(ParsingException.class, () -> CqlMapper.requireCqlMapperRoot(emptyDoc, "empty-doc"));
        assertTrue(ex.getMessage().contains("empty-doc"), ex.getMessage());
    }

    @Test
    public void saveToFileHandlesNullParentAndConcurrentParentCreation() throws Exception {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("q", "SELECT * FROM t");

        final Path target1 = tempDir.resolve("null-parent.xml");
        final File fileWithNullParent = new File(target1.toString()) {
            private static final long serialVersionUID = 1L;

            @Override
            public File getParentFile() {
                return null;
            }
        };
        mapper.saveTo(fileWithNullParent);
        assertEquals("SELECT * FROM t", CqlMapper.loadFrom(target1.toFile()).get("q").originalCql());

        final Path target2 = tempDir.resolve("raced-parent.xml");
        final AtomicBoolean firstExistsCheck = new AtomicBoolean(true);
        final File racedParent = new File(tempDir.toString()) {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean exists() {
                return !firstExistsCheck.getAndSet(false);
            }

            @Override
            public boolean mkdirs() {
                return false;
            }
        };
        final File fileWithRacedParent = new File(target2.toString()) {
            private static final long serialVersionUID = 1L;

            @Override
            public File getParentFile() {
                return racedParent;
            }
        };
        mapper.saveTo(fileWithRacedParent);
        assertEquals("SELECT * FROM t", CqlMapper.loadFrom(target2.toFile()).get("q").originalCql());
    }

    @Test
    public void saveToValidatesXml10CodePointBoundaries() {
        final CqlMapper valid = new CqlMapper();
        valid.add("ok", "SELECT '\t\n\r \uD7FF\uE000\uFFFD" + new String(Character.toChars(0x10000)) + "' FROM t");
        final ByteArrayOutputStream os = new ByteArrayOutputStream();
        valid.saveTo(os);
        assertTrue(os.size() > 0);

        for (final String badChar : List.of("\u0000", "\u000B", "\u001F", "\uD800", "\uDFFF", "\uFFFE", "\uFFFF")) {
            final CqlMapper invalid = new CqlMapper();
            invalid.add("bad", "SELECT '" + badChar + "' FROM t");
            assertThrows(IllegalStateException.class, () -> invalid.saveTo(new ByteArrayOutputStream()));
        }
    }

    // ---- size(), isEmpty(), hashCode(), equals(), toString() ----

    @Test
    public void sizeAndIsEmptyReflectAddAndRemove() {
        final CqlMapper mapper = new CqlMapper();
        assertTrue(mapper.isEmpty());
        assertEquals(0, mapper.size());

        mapper.add("a", "SELECT * FROM mapper_test_size_a", null);
        mapper.add("b", "SELECT * FROM mapper_test_size_b", null);
        assertFalse(mapper.isEmpty());
        assertEquals(2, mapper.size());

        mapper.remove("a");
        assertEquals(1, mapper.size());
        mapper.remove("b");
        assertTrue(mapper.isEmpty());
    }

    @Test
    public void equalsAndHashCodeCompareStatementsAndAttributes() {
        final CqlMapper m1 = new CqlMapper();
        final CqlMapper m2 = new CqlMapper();
        m1.add("k", "SELECT 1 FROM equals_same_content", null);
        m2.add("k", "SELECT 1 FROM equals_same_content", null);

        assertEquals(m1, m1);
        assertEquals(m1, m2);
        assertEquals(m1.hashCode(), m2.hashCode());
        assertFalse(m1.equals("not a mapper"));
        assertFalse(m1.equals(null));

        final CqlMapper diffContent = new CqlMapper();
        diffContent.add("k", "SELECT 1 FROM equals_diff_content_b", null);
        assertNotEquals(m1, diffContent);

        final CqlMapper a1 = new CqlMapper();
        final CqlMapper a2 = new CqlMapper();
        a1.add("k", "SELECT 1 FROM equals_diff_attrs", Map.of("timeout", "1000"));
        a2.add("k", "SELECT 1 FROM equals_diff_attrs", Map.of("timeout", "2000"));
        assertNotEquals(a1, a2);
    }

    @Test
    public void toStringIncludesRegisteredStatementIds() {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("foo", "SELECT 1 FROM tostring_internal_map", null);
        final String text = mapper.toString();
        assertNotNull(text);
        assertTrue(text.contains("foo"), text);
    }

    // ---- Helpers ----

    private static CqlMapper loadXml(final String xml) {
        return CqlMapper.loadFrom(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    }

    private static CqlMapper roundTrip(final CqlMapper mapper) {
        final ByteArrayOutputStream os = new ByteArrayOutputStream();
        mapper.saveTo(os);
        return CqlMapper.loadFrom(new ByteArrayInputStream(os.toByteArray()));
    }

    private static OutputStream failingStream(final RuntimeException failure) {
        return new OutputStream() {
            @Override
            public void write(final int b) {
                throw failure;
            }

            @Override
            public void write(final byte[] b, final int off, final int len) {
                throw failure;
            }
        };
    }

    /** Returns {@code true} when the immediate caller of this stream's {@code flush} is {@code CqlMapper.write}. */
    private static boolean flushedByCqlMapperWrite() {
        final StackTraceElement[] stack = Thread.currentThread().getStackTrace();

        for (int i = 0; i < stack.length; i++) {
            final StackTraceElement frame = stack[i];

            if ("flush".equals(frame.getMethodName()) && frame.getClassName().startsWith(CqlMapperTest.class.getName())) {
                if (i + 1 >= stack.length) {
                    return false;
                }

                final StackTraceElement caller = stack[i + 1];
                return CqlMapper.class.getName().equals(caller.getClassName()) && "write".equals(caller.getMethodName());
            }
        }

        return false;
    }
}
