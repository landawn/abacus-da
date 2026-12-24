package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

import org.junit.jupiter.api.Test;

class UdtFieldValueExceptionTest {

    @Test
    void theRejectionIsNamedByItsFieldPathAndThenByTheParameter() {
        final NumberFormatException cause = new NumberFormatException("cause");
        final UdtFieldValueException rejection = new UdtFieldValueException("not base64", cause);

        final UdtFieldValueException inner = rejection.ofField("data", "ks.inner_type");
        final UdtFieldValueException outer = inner.ofField("inner", "ks.outer_type");
        final UdtFieldValueException bound = outer.withPrefix("Cannot bind parameter 0: ");

        assertEquals("not base64", rejection.getMessage());
        assertEquals("the value of UDT field 'data' of ks.inner_type is rejected: not base64", inner.getMessage());
        assertEquals("the value of UDT field 'inner.data' of ks.outer_type is rejected: not base64", outer.getMessage());
        assertEquals("Cannot bind parameter 0: the value of UDT field 'inner.data' of ks.outer_type is rejected: not base64", bound.getMessage());
        assertSame(cause, bound.getCause());
    }

    @Test
    void theRejectionNeedsNoCauseAndIsSerializable() throws Exception {
        final UdtFieldValueException rejection = new UdtFieldValueException("two equal keys", null).ofField("map", "ks.t");
        assertNull(rejection.getCause());

        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new ObjectOutputStream(bytes).writeObject(rejection);
        final UdtFieldValueException copy = (UdtFieldValueException) new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray())).readObject();

        assertEquals(rejection.getMessage(), copy.getMessage());
        assertEquals("the value of UDT field 'outer.map' of ks.o is rejected: two equal keys", copy.ofField("outer", "ks.o").getMessage());
    }
}
