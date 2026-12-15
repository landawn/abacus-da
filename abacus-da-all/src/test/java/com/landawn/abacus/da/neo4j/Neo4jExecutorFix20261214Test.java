package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.session.Neo4jSession;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.session.transaction.AbstractTransactionManager;
import org.neo4j.ogm.transaction.AbstractTransaction;
import org.neo4j.ogm.transaction.Transaction;
import org.neo4j.ogm.transaction.TransactionManager;

/**
 * The session return unwinds every nested level of Neo4j-OGM's own transaction, so its root level is rolled back however deep
 * any real nesting is; the 4096 unwind limit only bounds transactions that are not an {@link AbstractTransaction}, or a manager
 * that hands out a different transaction on every call, and an absolute limit of 2^24 unwinds stops a manager that re-extends
 * the transaction it is closing.
 */
public class Neo4jExecutorFix20261214Test {

    /** Mirrors {@code Neo4jExecutor.MAX_TX_UNWIND_DEPTH}. */
    private static final int MAX_TX_UNWIND_DEPTH = 4096;

    /** More nested levels than {@link #MAX_TX_UNWIND_DEPTH}. */
    private static final int NESTED_LEVELS = 5000;

    /** Counts what reaches the (mocked) native driver transaction. */
    private static final class NativeCalls {
        final AtomicInteger opened = new AtomicInteger();
        final AtomicInteger rollbacks = new AtomicInteger();
        final AtomicInteger commits = new AtomicInteger();
    }

    /** A mocked {@link Driver} whose native transactions count {@code rollback0()} and {@code commit0()}. */
    private static Driver countingDriver(final NativeCalls nativeCalls) {
        final Driver driver = mock(Driver.class);
        when(driver.getTypeSystem()).thenCallRealMethod();
        when(driver.getTransactionFactorySupplier()).thenReturn(manager -> (type, bookmarks) -> {
            nativeCalls.opened.incrementAndGet();

            return new AbstractTransaction(manager) {
                @Override
                protected void rollback0() {
                    nativeCalls.rollbacks.incrementAndGet();
                }

                @Override
                protected void commit0() {
                    nativeCalls.commits.incrementAndGet();
                }
            };
        });

        return driver;
    }

    /**
     * A real {@link SessionFactory} whose sessions are real {@link Neo4jSession}s with Neo4j-OGM's real
     * {@code DefaultTransactionManager}, over {@link #countingDriver}. The only addition is a call-count guard on
     * {@code getTransaction()}: without a working clean-up loop it fails with an {@code AssertionError} (not caught by the
     * clean-up) instead of spinning until {@code @Timeout}.
     */
    private static SessionFactory realSessionFactory(final NativeCalls nativeCalls, final AtomicInteger getTransactionCalls, final int guardLimit) {
        final Driver driver = countingDriver(nativeCalls);

        return new SessionFactory(driver, Neo4jExecutorDeepReview2026OgmContractTest.NativeIdNode.class.getName()) {
            @Override
            public Session openSession() {
                return new Neo4jSession(metaData(), false, driver) {
                    @Override
                    public Transaction getTransaction() {
                        if (getTransactionCalls.incrementAndGet() > guardLimit) {
                            throw new AssertionError("closeSession kept unwinding the transaction");
                        }

                        return super.getTransaction();
                    }
                };
            }
        };
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testOgmTransactionNestedDeeperThanTheUnwindLimitIsRolledBackOnceAndTheSessionIsPooledAgain() {
        final NativeCalls nativeCalls = new NativeCalls();
        final AtomicInteger getTransactionCalls = new AtomicInteger();
        final Neo4jExecutor executor = new Neo4jExecutor(realSessionFactory(nativeCalls, getTransactionCalls, 4 * NESTED_LEVELS));
        final Session[] borrowed = new Session[1];
        final Transaction[] lastBegun = new Transaction[1];

        executor.run(s -> {
            borrowed[0] = s;

            for (int i = 0; i < NESTED_LEVELS; i++) {
                lastBegun[0] = s.beginTransaction();
            }
        });

        final Session next = executor.call(s -> s);

        assertAll(() -> assertEquals(1, nativeCalls.opened.get(), "the nested begins extend one native transaction"),
                () -> assertEquals(1, nativeCalls.rollbacks.get(), "the native transaction must be rolled back"),
                () -> assertEquals(0, nativeCalls.commits.get()), () -> assertSame(Transaction.Status.CLOSED, lastBegun[0].status()),
                () -> assertNull(borrowed[0].getTransaction()), () -> assertSame(borrowed[0], next, "the cleaned session must be pooled again"));
    }

    /** The absolute pass limit (2^24) leaves room for any real nesting: a million levels are still unwound and rolled back. */
    @Test
    @Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testOgmTransactionNestedAMillionLevelsDeepIsStillRolledBackOnceAndTheSessionIsPooledAgain() {
        final int levels = 1_000_000;
        final NativeCalls nativeCalls = new NativeCalls();
        final AtomicInteger getTransactionCalls = new AtomicInteger();
        final Neo4jExecutor executor = new Neo4jExecutor(realSessionFactory(nativeCalls, getTransactionCalls, 2 * levels));
        final Session[] borrowed = new Session[1];
        final Transaction[] lastBegun = new Transaction[1];

        executor.run(s -> {
            borrowed[0] = s;

            for (int i = 0; i < levels; i++) {
                lastBegun[0] = s.beginTransaction();
            }
        });

        final Session next = executor.call(s -> s);

        assertAll(() -> assertEquals(1, nativeCalls.opened.get()), () -> assertEquals(1, nativeCalls.rollbacks.get()),
                () -> assertEquals(0, nativeCalls.commits.get()), () -> assertSame(Transaction.Status.CLOSED, lastBegun[0].status()),
                () -> assertNull(borrowed[0].getTransaction()), () -> assertSame(borrowed[0], next));
    }

    /**
     * The realistic way to get there: an inner {@code beginTransaction(); ...; commit();} without {@code close()} inside an outer
     * transaction leaves one more extension each time (a nested commit does not remove it), and the callback then fails.
     */
    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testNestedCommitsWithoutCloseDeeperThanTheUnwindLimitAreRolledBackNeverCommittedWhenTheCallbackFails() {
        final NativeCalls nativeCalls = new NativeCalls();
        final AtomicInteger getTransactionCalls = new AtomicInteger();
        final Neo4jExecutor executor = new Neo4jExecutor(realSessionFactory(nativeCalls, getTransactionCalls, 4 * NESTED_LEVELS));
        final Session[] borrowed = new Session[1];
        final Transaction[] outer = new Transaction[1];
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            borrowed[0] = s;
            outer[0] = s.beginTransaction();

            for (int i = 0; i < NESTED_LEVELS; i++) {
                s.beginTransaction().commit(); // nested: only marks COMMIT_PENDING, the extension stays
            }

            throw actionFailure;
        }));

        final Session next = executor.call(s -> s);

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(0, thrown.getSuppressed().length),
                () -> assertEquals(1, nativeCalls.opened.get()), () -> assertEquals(1, nativeCalls.rollbacks.get()),
                () -> assertEquals(0, nativeCalls.commits.get(), "clean-up must never commit"), () -> assertSame(Transaction.Status.CLOSED, outer[0].status()),
                () -> assertNull(borrowed[0].getTransaction()), () -> assertSame(borrowed[0], next));
    }

    /**
     * The limit is kept for a manager that hands out a different {@code AbstractTransaction} on every call and never detaches
     * them: after {@link #MAX_TX_UNWIND_DEPTH} transactions the session is discarded instead of unwinding forever. (This pins the
     * guard that stays in place; it behaves the same as before the nested levels of one transaction were exempted.)
     */
    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testManagerHandingOutANewOgmTransactionOnEveryCallIsStillBoundedByTheUnwindLimit() {
        final AtomicInteger nativeRollbacks = new AtomicInteger();
        final TransactionManager manager = mock(TransactionManager.class);
        // runs the close callback (the native rollback) but, unlike Neo4j-OGM's manager, never detaches the transaction
        doAnswer(invocation -> {
            final Consumer<TransactionManager.TransactionClosedListener> callback = invocation.getArgument(1);
            callback.accept((status, entities) -> {
            });

            return null;
        }).when(manager).close(any(), any());

        final AtomicInteger getTransactionCalls = new AtomicInteger();
        final Session session = mock(Session.class);
        when(session.getTransaction()).thenAnswer(invocation -> {
            if (getTransactionCalls.incrementAndGet() > 4 * MAX_TX_UNWIND_DEPTH) {
                throw new AssertionError("closeSession kept unwinding transactions that never detach");
            }

            return new AbstractTransaction(manager) {
                @Override
                protected void rollback0() {
                    nativeRollbacks.incrementAndGet();
                }

                @Override
                protected void commit0() {
                    throw new AssertionError("clean-up must never commit");
                }
            };
        });
        final SessionFactory sessionFactory = mock(SessionFactory.class);
        when(sessionFactory.openSession()).thenReturn(session);
        final Neo4jExecutor executor = new Neo4jExecutor(sessionFactory);

        executor.run(s -> {
        });

        assertAll(() -> assertEquals(MAX_TX_UNWIND_DEPTH, nativeRollbacks.get()), () -> assertEquals(MAX_TX_UNWIND_DEPTH + 1, getTransactionCalls.get()),
                // discarded (cleared to release its mapping context), never reset for pooling
                () -> verify(session).clear(), () -> verify(session, never()).withBookmark(any()));

        final Session second = mock(Session.class);
        when(sessionFactory.openSession()).thenReturn(second);

        assertNotSame(session, executor.call(s -> s));
        verify(sessionFactory, times(2)).openSession();
    }

    /**
     * The absolute unwind limit handed to the package-private test constructor. The real limit ({@code 1 << 24}) works the same
     * way but takes tens of seconds of unwinding in a test JVM; this one is still well above {@link #NESTED_LEVELS}, so the real
     * nesting is unwound first.
     */
    private static final int TEST_UNWIND_PASSES = 1 << 16;

    /**
     * A custom manager (pluggable through {@link SessionFactory#setTransactionManagerFactory}) that, asked to close a transaction,
     * neither runs the close action nor detaches it, but extends it again: every unwind of the root level re-creates a nesting
     * level, so without an absolute limit the session return would loop forever.
     */
    private static final class ReExtendingTransactionManager extends AbstractTransactionManager {
        private final ThreadLocal<Transaction> current = new ThreadLocal<>();
        private final AtomicInteger getCurrentTransactionCalls;

        ReExtendingTransactionManager(final Driver driver, final Session session, final AtomicInteger getCurrentTransactionCalls) {
            super(driver, session);
            this.getCurrentTransactionCalls = getCurrentTransactionCalls;
        }

        @Override
        public Transaction getCurrentTransaction() {
            if (getCurrentTransactionCalls.incrementAndGet() > 4 * TEST_UNWIND_PASSES) {
                throw new AssertionError("closeSession kept unwinding past the absolute limit");
            }

            return current.get();
        }

        @Override
        protected Transaction openOrExtend(final Supplier<Transaction> opener, final UnaryOperator<Transaction> extender) {
            final Transaction transaction = current.get();

            if (transaction == null) {
                final Transaction opened = opener.get();
                current.set(opened);

                return opened;
            }

            return extender.apply(transaction);
        }

        @Override
        protected void removeIfCurrent(final Transaction transaction, final Runnable action) {
            openTransaction(); // extends the very transaction being closed; the close action is not run, nothing is detached
        }
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testTransactionManagerThatReExtendsTheTransactionItClosesIsStoppedByTheAbsoluteUnwindLimit() {
        final NativeCalls nativeCalls = new NativeCalls();
        final AtomicInteger getCurrentTransactionCalls = new AtomicInteger();
        final SessionFactory factory = new SessionFactory(countingDriver(nativeCalls), Neo4jExecutorDeepReview2026OgmContractTest.NativeIdNode.class.getName());
        factory.setTransactionManagerFactory((driver, session) -> new ReExtendingTransactionManager(driver, session, getCurrentTransactionCalls));
        final Neo4jExecutor executor = new Neo4jExecutor(factory, TEST_UNWIND_PASSES);
        final Session[] borrowed = new Session[1];
        final Transaction[] lastBegun = new Transaction[1];

        executor.run(s -> {
            borrowed[0] = s;

            for (int i = 0; i < NESTED_LEVELS; i++) {
                lastBegun[0] = s.beginTransaction();
            }
        });

        // TEST_UNWIND_PASSES unwinds, the check that stops the loop, and the detach attempt of the discard
        final int callsDuringCleanup = getCurrentTransactionCalls.get();
        final Session next = executor.call(s -> s);

        assertAll(() -> assertEquals(TEST_UNWIND_PASSES + 2, callsDuringCleanup), () -> assertEquals(1, nativeCalls.opened.get()),
                () -> assertEquals(0, nativeCalls.rollbacks.get(), "the manager never runs the close action"),
                () -> assertEquals(0, nativeCalls.commits.get(), "clean-up must never commit"),
                () -> assertSame(Transaction.Status.ROLLBACK_PENDING, lastBegun[0].status()),
                () -> assertNotSame(borrowed[0], next, "a session whose transaction could not be unwound must be discarded"));
    }
}
