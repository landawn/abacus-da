package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.InputStream;

import org.junit.jupiter.api.Test;

/**
 * Both driver generations are optional dependencies: the classes shared by the two executors must load when either is missing.
 */
class CassandraSharedClassesWithoutDriverTest {

    /** Defines this project's classes itself, so that their references to driver classes are resolved here and fail. */
    private static final class DriverlessClassLoader extends ClassLoader {
        DriverlessClassLoader(final ClassLoader parent) {
            super(parent);
        }

        @Override
        protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("com.datastax.")) {
                throw new ClassNotFoundException(name);
            } else if (!name.startsWith("com.landawn.abacus.da.")) {
                return super.loadClass(name, resolve);
            }

            synchronized (getClassLoadingLock(name)) {
                final Class<?> loaded = findLoadedClass(name);
                return loaded == null ? define(name) : loaded;
            }
        }

        private Class<?> define(final String name) throws ClassNotFoundException {
            try (InputStream in = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                if (in == null) {
                    throw new ClassNotFoundException(name);
                }

                final byte[] bytes = in.readAllBytes();
                return defineClass(name, bytes, 0, bytes.length);
            } catch (final IOException e) {
                throw new ClassNotFoundException(name, e);
            }
        }
    }

    @Test
    void sharedClassesInitializeAndExposeTheirMembersWithoutADriver() throws Exception {
        final ClassLoader loader = new DriverlessClassLoader(getClass().getClassLoader());

        for (final Class<?> shared : new Class<?>[] { CassandraExecutorBase.class, AsyncCassandraExecutorBase.class, CassandraContainers.class,
                CassandraValues.class, UdtFieldValueException.class, CqlBuilder.class, CqlMapper.class, ParsedCql.class }) {
            final Class<?> driverless = Class.forName(shared.getName(), true, loader);

            assertNotSame(shared, driverless);
            assertNotNull(driverless.getDeclaredFields());
            assertNotNull(driverless.getDeclaredMethods());
        }

        // The executors themselves need their driver: the loader does hide it.
        assertThrows(NoClassDefFoundError.class, () -> Class.forName(CassandraExecutor.class.getName(), true, loader).getDeclaredMethods());
        assertThrows(NoClassDefFoundError.class,
                () -> Class.forName(com.landawn.abacus.da.cassandra.v3.CassandraExecutor.class.getName(), true, loader).getDeclaredMethods());
    }
}
