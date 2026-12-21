package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.neo4j.ogm.context.MappingContext;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.exception.core.TransactionManagerException;
import org.neo4j.ogm.session.Neo4jSession;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.session.transaction.DefaultTransactionManager;
import org.neo4j.ogm.transaction.AbstractTransaction;
import org.neo4j.ogm.transaction.Transaction;
import org.neo4j.ogm.transaction.TransactionManager;

public class Neo4jExecutorDeepReview2026TransactionCleanupTest {

    private SessionFactory sessionFactory;
    private Session session;
    private Transaction transaction;
    private Neo4jExecutor executor;

    @BeforeEach
    public void setUp() {
        sessionFactory = mock(SessionFactory.class);
        session = mock(Session.class);
        transaction = mock(Transaction.class);
        when(sessionFactory.openSession()).thenReturn(session);
        when(session.getTransaction()).thenReturn(transaction);
        executor = new Neo4jExecutor(sessionFactory);
    }

    @Test
    public void testRollbackFailureAttemptsCloseAndDiscardsSession() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        doThrow(new RuntimeException("rollback failed")).when(transaction).rollback();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertSame(actionFailure, thrown);
        verify(transaction).close();
        // Discarded, but cleared first so its mapping context is released (see closeSession).
        verify(session).clear();

        executor.run(s -> {
        });
        verify(sessionFactory, times(2)).openSession();
    }

    @Test
    public void testRollbackAndCloseFailuresDoNotMaskActionFailure() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        doThrow(new RuntimeException("rollback failed")).when(transaction).rollback();
        doThrow(new RuntimeException("close failed")).when(transaction).close();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertSame(actionFailure, thrown);
        verify(transaction).close();
        verify(session).clear();
    }

    @Test
    public void testSameRollbackAndCloseFailureDoesNotMaskActionFailure() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException cleanupFailure = new RuntimeException("cleanup failed");
        doThrow(cleanupFailure).when(transaction).rollback();
        doThrow(cleanupFailure).when(transaction).close();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertSame(actionFailure, thrown);
        verify(transaction).close();
        verify(session).clear();
    }

    @Test
    public void testRollbackFailureDoesNotCloseCommitPendingTransaction() {
        when(transaction.status()).thenReturn(Transaction.Status.COMMIT_PENDING);
        doThrow(new RuntimeException("rollback failed")).when(transaction).rollback();

        executor.run(s -> {
        });

        verify(transaction, never()).close();
        verify(session).clear();
    }

    // ---- 2026-10-19 sliceW ----

    @Test
    public void testRollbackFailure_clearFailureDoesNotMaskActionFailureAndSessionIsStillDiscarded() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        doThrow(new RuntimeException("rollback failed")).when(transaction).rollback();
        doThrow(new RuntimeException("clear failed")).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        assertAll(() -> assertSame(actionFailure, thrown), () -> verify(session, times(2)).clear(),
                // the session whose rollback failed was not pooled: the second run opened a new one
                () -> verify(sessionFactory, times(2)).openSession());
    }

    @Test
    public void testRollbackFailure_closeFailureAfterSuccessfulRollbackStillClearsAndDiscards() {
        doThrow(new RuntimeException("close failed")).when(transaction).close();

        executor.run(s -> {
        });

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        assertAll(() -> verify(transaction).rollback(), () -> verify(session, times(2)).clear(), () -> verify(sessionFactory, times(2)).openSession());
    }

    // ---- 2026-10-20 hbnfix ----

    private static final class CleanupError extends Error {
        private static final long serialVersionUID = 1L;

        CleanupError(final String message) {
            super(message);
        }
    }

    @Test
    public void testRollbackFailure_errorFromClearCarriesTheRollbackFailureAsSuppressed() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        doThrow(new CleanupError("clear blew up")).when(session).clear();

        // releaseDiscardedSession lets an Error through on purpose; before the fix it escaped before the warn log ran
        // and carried nothing about the rollback failure that had triggered the clean-up.
        final CleanupError thrown = assertThrows(CleanupError.class, () -> executor.run(s -> {
        }));

        assertAll(() -> assertEquals(List.of(rollbackFailure), Arrays.asList(thrown.getSuppressed())), () -> verify(transaction).close(),
                () -> verify(session).clear());
    }

    @Test
    public void testRollbackFailure_clearFailureIsSuppressedOnTheRollbackFailure() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        final RuntimeException clearFailure = new RuntimeException("clear failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        doThrow(clearFailure).when(session).clear();

        executor.run(s -> {
        });

        // the logged rollback failure carries the secondary failure instead of being replaced by it
        assertEquals(List.of(clearFailure), Arrays.asList(rollbackFailure.getSuppressed()));
    }

    private Neo4jSession neo4jSessionWithTransactionManager(final TransactionManager txManager) {
        final Neo4jSession neo4jSession = mock(Neo4jSession.class);
        when(neo4jSession.getTransactionManager()).thenReturn(txManager);
        when(neo4jSession.getTransaction()).thenReturn(transaction);
        when(sessionFactory.openSession()).thenReturn(neo4jSession);
        return neo4jSession;
    }

    @Test
    public void testRollbackFailure_detachFailureIsSuppressedAndSessionIsStillCleared() {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        when(txManager.getCurrentTransaction()).thenReturn(transaction);
        final TransactionManagerException detachFailure = new TransactionManagerException("Transaction is not current for this thread");
        doThrow(detachFailure).when(txManager).close(eq(transaction), any());
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();

        executor.run(s -> {
        });

        assertAll(() -> assertEquals(List.of(detachFailure), Arrays.asList(rollbackFailure.getSuppressed())),
                () -> verify(txManager).close(eq(transaction), any()), () -> verify(neo4jSession).clear());
    }

    @Test
    public void testRollbackFailure_nonCurrentTransactionIsNotDetachedButSessionIsStillCleared() {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        // another transaction is current (e.g. the close() retry already deregistered ours): close(tx, cb) would throw
        when(txManager.getCurrentTransaction()).thenReturn(mock(Transaction.class));
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();

        executor.run(s -> {
        });

        assertAll(() -> verify(txManager, never()).close(any(), any()), () -> verify(neo4jSession).clear(),
                () -> assertEquals(0, rollbackFailure.getSuppressed().length));
    }

    /** Real OGM transaction whose native rollback can be made to fail. */
    private static final class FailingRollbackTx extends AbstractTransaction {
        private final AtomicInteger rollback0Calls;
        private final AtomicInteger commit0Calls;
        private final Error rollbackError;

        FailingRollbackTx(final TransactionManager manager, final AtomicInteger rollback0Calls, final AtomicInteger commit0Calls, final Error rollbackError) {
            super(manager);
            this.rollback0Calls = rollback0Calls;
            this.commit0Calls = commit0Calls;
            this.rollbackError = rollbackError;
        }

        @Override
        protected void rollback0() {
            rollback0Calls.incrementAndGet();
            if (rollbackError != null) {
                throw rollbackError;
            }
            throw new RuntimeException("native rollback failed");
        }

        @Override
        protected void commit0() {
            commit0Calls.incrementAndGet();
        }
    }

    private static DefaultTransactionManager realTransactionManager(final Neo4jSession neo4jSession, final AtomicInteger rollback0Calls,
            final AtomicInteger commit0Calls) {
        return realTransactionManager(neo4jSession, rollback0Calls, commit0Calls, null);
    }

    private static DefaultTransactionManager realTransactionManager(final Neo4jSession neo4jSession, final AtomicInteger rollback0Calls,
            final AtomicInteger commit0Calls, final Error rollbackError) {
        final Driver driver = mock(Driver.class);
        when(driver.getTransactionFactorySupplier())
                .thenReturn(m -> (type, bookmarks) -> new FailingRollbackTx(m, rollback0Calls, commit0Calls, rollbackError));
        final DefaultTransactionManager txManager = new DefaultTransactionManager(driver, neo4jSession);
        when(neo4jSession.context()).thenReturn(mock(MappingContext.class));
        when(neo4jSession.getTransactionManager()).thenReturn(txManager);
        when(neo4jSession.getTransaction()).thenAnswer(i -> txManager.getCurrentTransaction());
        when(neo4jSession.beginTransaction()).thenAnswer(i -> txManager.openTransaction());
        return txManager;
    }

    @Test
    public void nativeRollbackErrorDetachesWithoutRetryAndPreservesActionFailure() {
        for (final boolean failAction : List.of(false, true)) {
            final Neo4jSession borrowed = mock(Neo4jSession.class);
            final AtomicInteger rollbacks = new AtomicInteger();
            final AtomicInteger commits = new AtomicInteger();
            final CleanupError rollbackError = new CleanupError("native rollback");
            final DefaultTransactionManager manager = realTransactionManager(borrowed, rollbacks, commits, rollbackError);
            final SessionFactory factory = mock(SessionFactory.class);
            when(factory.openSession()).thenReturn(borrowed, mock(Session.class));
            final Neo4jExecutor db = new Neo4jExecutor(factory);
            final RuntimeException actionFailure = new RuntimeException("action");

            try {
                final Throwable thrown = assertThrows(Throwable.class, () -> db.run(s -> {
                    s.beginTransaction();
                    if (failAction) {
                        throw actionFailure;
                    }
                }));
                assertSame(failAction ? actionFailure : rollbackError, thrown);
                if (failAction) {
                    assertEquals(List.of(rollbackError), Arrays.asList(thrown.getSuppressed()));
                }
                assertNull(manager.getCurrentTransaction());
                assertEquals(1, rollbacks.get());
                assertEquals(0, commits.get());
                verify(borrowed).clear();
                db.run(s -> {
                });
                verify(factory, times(2)).openSession();
            } finally {
                // Keep the test worker clean even if a regression leaves OGM's ThreadLocal populated.
                if (manager.getCurrentTransaction() != null) {
                    manager.close(manager.getCurrentTransaction(), listener -> {
                    });
                }
            }
        }
    }

    @Test
    public void initialStatusAndCloseErrorsAlsoDetachAndClear() {
        for (final boolean failStatus : List.of(true, false)) {
            final TransactionManager manager = mock(TransactionManager.class);
            final Neo4jSession borrowed = neo4jSessionWithTransactionManager(manager);
            when(manager.getCurrentTransaction()).thenReturn(transaction);
            final CleanupError error = new CleanupError("transaction operation");
            if (failStatus) {
                doThrow(error).when(transaction).status();
            } else {
                doReturn(Transaction.Status.OPEN).when(transaction).status();
                doThrow(error).when(transaction).close();
            }
            assertSame(error, assertThrows(CleanupError.class, () -> executor.run(s -> {
            })));
            verify(manager).close(eq(transaction), any());
            verify(borrowed).clear();
        }
    }

    @Test
    public void transactionErrorKeepsSecondaryReleaseFailureSuppressed() {
        final CleanupError rollbackError = new CleanupError("native rollback");
        final CleanupError clearError = new CleanupError("clear");
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        doThrow(rollbackError).when(transaction).rollback();
        doThrow(clearError).when(session).clear();
        assertSame(rollbackError, assertThrows(CleanupError.class, () -> executor.run(s -> {
        })));
        assertEquals(List.of(clearError), Arrays.asList(rollbackError.getSuppressed()));
        verify(transaction, never()).close();
    }

    @Test
    public void testRollbackFailure_realOgmTransactionIsDetachedFromThreadLocalAndNothingIsCommitted() {
        // OGM's DefaultTransactionManager only removes the transaction from its ThreadLocal after the
        // native rollback succeeded, so a failed rollback used to leave tx -> manager -> ThreadLocal
        // pinning the discarded session for the thread's lifetime.
        final Neo4jSession neo4jSession = mock(Neo4jSession.class);
        final AtomicInteger rollback0Calls = new AtomicInteger();
        final AtomicInteger commit0Calls = new AtomicInteger();
        final DefaultTransactionManager txManager = realTransactionManager(neo4jSession, rollback0Calls, commit0Calls);
        final SessionFactory factory = mock(SessionFactory.class);
        when(factory.openSession()).thenReturn(neo4jSession);
        final Neo4jExecutor neo4jExecutor = new Neo4jExecutor(factory);

        neo4jExecutor.run(s -> s.beginTransaction());

        assertAll(() -> assertNull(txManager.getCurrentTransaction(), "stale transaction must be detached from the manager's ThreadLocal"),
                // rollback() + the close() retry; the detach itself must not touch the native transaction
                () -> assertEquals(2, rollback0Calls.get()), () -> assertEquals(0, commit0Calls.get()), () -> verify(neo4jSession).clear());

        neo4jExecutor.run(s -> {
        });
        verify(factory, times(2)).openSession();
    }

    @Test
    public void testRollbackFailure_realOgmCommitPendingTransactionIsDetachedWithoutCommit() {
        final Neo4jSession neo4jSession = mock(Neo4jSession.class);
        final AtomicInteger rollback0Calls = new AtomicInteger();
        final AtomicInteger commit0Calls = new AtomicInteger();
        final DefaultTransactionManager txManager = realTransactionManager(neo4jSession, rollback0Calls, commit0Calls);
        final SessionFactory factory = mock(SessionFactory.class);
        when(factory.openSession()).thenReturn(neo4jSession);
        final Neo4jExecutor neo4jExecutor = new Neo4jExecutor(factory);

        neo4jExecutor.run(s -> {
            s.beginTransaction();
            final Transaction inner = s.beginTransaction();
            inner.commit(); // root becomes COMMIT_PENDING
            inner.close();
        });

        assertAll(() -> assertNull(txManager.getCurrentTransaction()), () -> assertEquals(1, rollback0Calls.get()), () -> assertEquals(0, commit0Calls.get()),
                () -> verify(neo4jSession).clear());
    }

    // ---- 2026-10-20 sliceF ----

    /**
     * Pins the other Error path of releaseDiscardedSession: an Error thrown by the detach ({@code TransactionManager.close(tx, cb)})
     * is deliberately not caught, so it leaves the release before {@code clear()} runs and propagates out of the session return
     * with the rollback failure that triggered the clean-up attached as suppressed (the Error-from-clear path is pinned above).
     */
    @Test
    public void testRollbackFailure_errorFromDetachPropagatesWithRollbackFailureSuppressedAndSkipsClear() {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        when(txManager.getCurrentTransaction()).thenReturn(transaction);
        doThrow(new CleanupError("detach blew up")).when(txManager).close(eq(transaction), any());
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();

        final CleanupError thrown = assertThrows(CleanupError.class, () -> executor.run(s -> {
        }));

        assertAll(() -> assertEquals(List.of(rollbackFailure), Arrays.asList(thrown.getSuppressed())), () -> verify(txManager).close(eq(transaction), any()),
                () -> verify(transaction).close(),
                // the Error left the release before step 2: the mapping context is not cleared on this path
                () -> verify(neo4jSession, never()).clear());
    }

    // ---- 2026-10-21 fixN: the action's exception always wins over an Error thrown by the session return ----

    /**
     * Before the fix every borrowing method returned its session from a plain {@code finally} block, so an Error escaping
     * the discard path (see {@link #testRollbackFailure_errorFromClearCarriesTheRollbackFailureAsSuppressed}) replaced the
     * exception the action had thrown; the Error carried the rollback failure, but the action's exception was lost.
     */
    @Test
    public void testActionFailure_run_errorFromClearDuringDiscardIsSuppressedOnTheActionFailure() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final CleanupError clearError = new CleanupError("clear blew up");
        doThrow(clearError).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(clearError), Arrays.asList(thrown.getSuppressed())),
                // the Error still carries the rollback failure that triggered the discard
                () -> assertEquals(List.of(rollbackFailure), Arrays.asList(clearError.getSuppressed())), () -> verify(transaction).close(),
                () -> verify(session).clear());
    }

    @Test
    public void testActionFailure_call_errorFromClearDuringDiscardIsSuppressedOnTheActionFailure() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final CleanupError clearError = new CleanupError("clear blew up");
        doThrow(clearError).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.call(s -> {
            throw actionFailure;
        }));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(clearError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(List.of(rollbackFailure), Arrays.asList(clearError.getSuppressed())), () -> verify(session).clear());
    }

    @Test
    public void testActionFailure_load_errorFromClearDuringDiscardIsSuppressedOnTheActionFailure() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final CleanupError clearError = new CleanupError("clear blew up");
        doThrow(clearError).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException("load failed");
        when(session.load(Object.class, 1L)).thenThrow(actionFailure);

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.load(Object.class, 1L));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(clearError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(List.of(rollbackFailure), Arrays.asList(clearError.getSuppressed())), () -> verify(session).clear());
    }

    @Test
    public void testActionFailure_run_errorFromClearWithoutLeftoverTransactionIsSuppressedOnTheActionFailure() {
        // no transaction to roll back: clear() is reached directly and its Error used to escape the finally block as-is
        when(session.getTransaction()).thenReturn(null);
        final CleanupError clearError = new CleanupError("clear blew up");
        doThrow(clearError).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(clearError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(0, clearError.getSuppressed().length));
    }

    @Test
    public void testActionFailure_run_errorFromDetachIsSuppressedOnTheActionFailure() {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        when(txManager.getCurrentTransaction()).thenReturn(transaction);
        final CleanupError detachError = new CleanupError("detach blew up");
        doThrow(detachError).when(txManager).close(eq(transaction), any());
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(detachError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(List.of(rollbackFailure), Arrays.asList(detachError.getSuppressed())), () -> verify(txManager).close(eq(transaction), any()),
                // unchanged: the Error leaves the release before clear() (see the sliceF test above)
                () -> verify(neo4jSession, never()).clear());
    }

    @Test
    public void testActionFailure_call_errorFromDetachIsSuppressedOnTheActionFailure() {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        when(txManager.getCurrentTransaction()).thenReturn(transaction);
        final CleanupError detachError = new CleanupError("detach blew up");
        doThrow(detachError).when(txManager).close(eq(transaction), any());
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.call(s -> {
            throw actionFailure;
        }));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(detachError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(List.of(rollbackFailure), Arrays.asList(detachError.getSuppressed())), () -> verify(neo4jSession, never()).clear());
    }

    @Test
    public void testActionFailure_realOgmTransactionLeftOpenByFailingAction_errorFromClearIsSuppressedAndTransactionIsDetached() {
        final Neo4jSession neo4jSession = mock(Neo4jSession.class);
        final AtomicInteger rollback0Calls = new AtomicInteger();
        final AtomicInteger commit0Calls = new AtomicInteger();
        final DefaultTransactionManager txManager = realTransactionManager(neo4jSession, rollback0Calls, commit0Calls);
        final CleanupError clearError = new CleanupError("clear blew up");
        doThrow(clearError).when(neo4jSession).clear();
        final SessionFactory factory = mock(SessionFactory.class);
        when(factory.openSession()).thenReturn(neo4jSession);
        final Neo4jExecutor neo4jExecutor = new Neo4jExecutor(factory);
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> neo4jExecutor.run(s -> {
            s.beginTransaction();
            throw actionFailure;
        }));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(clearError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(1, clearError.getSuppressed().length),
                () -> assertEquals("native rollback failed", clearError.getSuppressed()[0].getMessage()),
                () -> assertNull(txManager.getCurrentTransaction(), "stale transaction must still be detached"), () -> assertEquals(2, rollback0Calls.get()),
                () -> assertEquals(0, commit0Calls.get()));
    }

    // (c) unchanged: with a successful action a clean-up Error propagates (run is pinned by the hbnfix/sliceF tests above)

    @Test
    public void testSuccessfulAction_call_errorFromClearDuringDiscardStillPropagates() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        doThrow(new CleanupError("clear blew up")).when(session).clear();

        final CleanupError thrown = assertThrows(CleanupError.class, () -> executor.call(s -> "ok"));

        assertAll(() -> assertEquals(List.of(rollbackFailure), Arrays.asList(thrown.getSuppressed())), () -> verify(session).clear());
    }

    @Test
    public void testSuccessfulAction_load_errorFromClearDuringDiscardStillPropagates() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        doThrow(new CleanupError("clear blew up")).when(session).clear();
        when(session.load(Object.class, 1L)).thenReturn("loaded");

        final CleanupError thrown = assertThrows(CleanupError.class, () -> executor.load(Object.class, 1L));

        assertAll(() -> assertEquals(List.of(rollbackFailure), Arrays.asList(thrown.getSuppressed())), () -> verify(session).clear());
    }

    @Test
    public void testSuccessfulAction_call_returnsTheActionResultWhenTheSessionIsPooled() {
        when(session.getTransaction()).thenReturn(null);

        assertEquals("ok", executor.call(s -> "ok"));

        executor.run(s -> {
        });
        // the first session was cleared and pooled, so the second borrow reused it
        assertAll(() -> verify(sessionFactory, times(1)).openSession(), () -> verify(session, times(2)).clear());
    }

    // (d) unchanged: a RuntimeException from the clean-up is only logged, never attached to or replacing the action failure

    @Test
    public void testActionFailure_call_runtimeExceptionFromClearIsOnlyLogged() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final RuntimeException clearFailure = new RuntimeException("clear failed");
        doThrow(clearFailure).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.call(s -> {
            throw actionFailure;
        }));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(0, thrown.getSuppressed().length),
                // the clear failure is attached to the logged rollback failure, as before
                () -> assertEquals(List.of(clearFailure), Arrays.asList(rollbackFailure.getSuppressed())), () -> verify(session).clear());
    }

    @Test
    public void testActionFailure_load_runtimeExceptionFromClearIsOnlyLogged() {
        when(session.getTransaction()).thenReturn(null);
        doThrow(new RuntimeException("clear failed")).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException("load failed");
        when(session.load(Object.class, 1L)).thenThrow(actionFailure);

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.load(Object.class, 1L));

        executor.run(s -> {
        });

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(0, thrown.getSuppressed().length),
                // the session whose clear failed was discarded: the second borrow opened a new one
                () -> verify(sessionFactory, times(2)).openSession());
    }

    @Test
    public void testPooledSessionClearsBookmarkOnRelease() {
        final Driver driver = mock(Driver.class);
        when(driver.getTypeSystem()).thenCallRealMethod();
        when(driver.getTransactionFactorySupplier()).thenReturn(manager -> (type, bookmarks) -> new org.neo4j.ogm.transaction.AbstractTransaction(manager) {
            @Override
            protected void rollback0() {
            }

            @Override
            protected void commit0() {
            }
        });
        final SessionFactory realFactory = new SessionFactory(driver, Neo4jExecutorDeepReview2026OgmContractTest.NativeIdNode.class.getName());
        final Neo4jExecutor realExecutor = new Neo4jExecutor(realFactory);

        final Session first = realExecutor.call(s -> {
            s.withBookmark("neo4j:bookmark:v1:tx42");
            return s;
        });

        final String bookmarkOnNextBorrow = realExecutor.call(Session::getLastBookmark);
        final Session second = realExecutor.call(s -> s);

        assertAll(() -> assertSame(first, second), () -> assertNull(bookmarkOnNextBorrow));
    }

    // ---- transaction-unwind bound and the status()/withBookmark cleanup paths ----

    /**
     * Mirrors {@code Neo4jExecutor.MAX_TX_UNWIND_DEPTH}; hard-coded so a build without the bound times out instead of failing to link.
     * The bound counts every unwind of a transaction that is not Neo4j-OGM's {@code AbstractTransaction} (a Mockito {@code Transaction}
     * mock is not one), so the tests below exercise it; the nested levels of one {@code AbstractTransaction} are unwound without a
     * bound (see {@code Neo4jExecutorFix20261214Test}).
     */
    private static final int MAX_TX_UNWIND_DEPTH = 4096;

    /**
     * Makes {@code session.getTransaction()} keep returning {@link #transaction} (a transaction that never detaches), but
     * fail with an {@code AssertionError} once the clean-up has asked for it far more often than the unwind bound allows.
     * Without the bound the clean-up loops forever (and the mocks record every call); this turns that into a prompt,
     * readable failure, and {@code @Timeout} is the backstop. An {@code Error} is not caught by the clean-up.
     */
    private void stuckTransactionWithLoopGuard() {
        final AtomicInteger getTransactionCalls = new AtomicInteger();
        when(session.getTransaction()).thenAnswer(invocation -> {
            if (getTransactionCalls.incrementAndGet() > 4 * MAX_TX_UNWIND_DEPTH) {
                throw new AssertionError("closeSession kept unwinding a transaction that never detaches");
            }

            return transaction;
        });
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testTransactionThatStaysOpenAndAttachedIsRolledBackAtMostMaxUnwindDepthTimesThenDiscarded() {
        stuckTransactionWithLoopGuard();
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);

        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, times(MAX_TX_UNWIND_DEPTH)).rollback(), () -> verify(transaction, times(MAX_TX_UNWIND_DEPTH)).close(),
                // discarded (cleared to release its mapping context), never reset for pooling
                () -> verify(session).clear(), () -> verify(session, never()).withBookmark(any()));

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        verify(sessionFactory, times(2)).openSession();
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testStatusFailureDiscardsSessionWithoutRollback() {
        stuckTransactionWithLoopGuard();
        when(transaction.status()).thenThrow(new RuntimeException("status failed"));

        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, never()).rollback(), () -> verify(transaction, never()).close(), () -> verify(session).clear(),
                () -> verify(session, never()).withBookmark(any()));

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        verify(sessionFactory, times(2)).openSession();
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testBookmarkResetFailureDiscardsSessionAndNextRunOpensNewSession() {
        when(session.getTransaction()).thenReturn(null);
        doThrow(new RuntimeException("withBookmark failed")).when(session).withBookmark(null);

        executor.run(s -> {
        });
        executor.run(s -> {
        });

        assertAll(() -> verify(session, times(2)).withBookmark(null),
                // the session whose bookmark reset failed was not pooled: the second run opened a new one
                () -> verify(sessionFactory, times(2)).openSession());
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testTerminalCommittedOrStuckClosedTransactionDiscardsSessionWithoutRollbackOrInfiniteLoop() {
        stuckTransactionWithLoopGuard();
        when(transaction.status()).thenReturn(Transaction.Status.COMMITTED);

        executor.run(s -> {
        });

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, never()).rollback(), () -> verify(session, times(2)).clear(), () -> verify(sessionFactory, times(2)).openSession());
    }

    /**
     * A transaction that stays attached in the terminal {@code ROLLEDBACK} state must not receive another
     * {@code rollback()} (OGM throws on a rolled-back transaction) nor be unwound until the loop cap: the session is
     * discarded at once. Fails on the earlier code, which kept rolling back the stuck transaction (the loop guard trips).
     */
    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testTerminalRolledBackTransactionDiscardsSessionWithoutRollbackOrInfiniteLoop() {
        stuckTransactionWithLoopGuard();
        when(transaction.status()).thenReturn(Transaction.Status.ROLLEDBACK);

        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, never()).rollback(), () -> verify(transaction, never()).close(),
                // discarded (cleared to release its mapping context), never reset for pooling
                () -> verify(session).clear(), () -> verify(session, never()).withBookmark(any()));

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, never()).rollback(), () -> verify(session, times(2)).clear(), () -> verify(sessionFactory, times(2)).openSession());
    }

    /**
     * The discard warning names what actually failed: only a failed {@code rollback()} is logged as a rollback failure;
     * a status that cannot be read, or a transaction stuck in a terminal state, never had a rollback attempted. Fails on
     * pre-fix code, which logged "Failed to roll back..." for every discard.
     */
    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testDiscardWarningStatesTheRealReasonPerCleanupFailure() {
        final java.util.logging.Logger julLogger = java.util.logging.Logger.getLogger(Neo4jExecutor.class.getName());
        final List<java.util.logging.LogRecord> records = new java.util.concurrent.CopyOnWriteArrayList<>();
        final java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(final java.util.logging.LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };

        julLogger.addHandler(handler);

        try {
            // 1) status() throws: no rollback attempted
            stuckTransactionWithLoopGuard();
            when(transaction.status()).thenThrow(new RuntimeException("status failed"));
            executor.run(s -> {
            });
            final String statusWarning = lastWarning(records, "status failed");

            // 2) terminal state stays attached: no rollback attempted
            final Transaction terminal = mock(Transaction.class);
            when(terminal.status()).thenReturn(Transaction.Status.COMMITTED);
            when(session.getTransaction()).thenReturn(terminal);
            executor.run(s -> {
            });
            final String terminalWarning = lastWarning(records, "did not detach");

            // 3) rollback() throws: the only case that is a rollback failure
            final Transaction failingRollback = mock(Transaction.class);
            when(failingRollback.status()).thenReturn(Transaction.Status.OPEN);
            doThrow(new RuntimeException("rollback failed")).when(failingRollback).rollback();
            when(session.getTransaction()).thenReturn(failingRollback);
            executor.run(s -> {
            });
            final String rollbackWarning = lastWarning(records, "rollback failed");

            // 4) rollback() succeeds but close() throws
            final Transaction failingClose = mock(Transaction.class);
            when(failingClose.status()).thenReturn(Transaction.Status.OPEN);
            doThrow(new RuntimeException("close failed")).when(failingClose).close();
            when(session.getTransaction()).thenReturn(failingClose);
            executor.run(s -> {
            });
            final String closeWarning = lastWarning(records, "close failed");

            assertAll(() -> assertTrue(!statusWarning.contains("Failed to roll back") && statusWarning.contains("status"), statusWarning),
                    () -> assertTrue(!terminalWarning.contains("Failed to roll back") && terminalWarning.contains("terminal state"), terminalWarning),
                    () -> assertTrue(rollbackWarning.contains("Failed to roll back"), rollbackWarning),
                    () -> assertTrue(!closeWarning.contains("Failed to roll back") && closeWarning.contains("close"), closeWarning));
        } finally {
            julLogger.removeHandler(handler);
        }
    }

    /**
     * A failed {@code withBookmark(null)} reset is logged as a bookmark-reset failure, and a failed {@code clear()} as a
     * clear failure; neither names the other. Fails without this fix, where both shared one catch and a bookmark-reset failure was
     * logged as "Failed to clear a returned session".
     */
    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testBookmarkResetAndClearFailuresAreLoggedWithTheirOwnReason() {
        final java.util.logging.Logger julLogger = java.util.logging.Logger.getLogger(Neo4jExecutor.class.getName());
        final List<java.util.logging.LogRecord> records = new java.util.concurrent.CopyOnWriteArrayList<>();
        final java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(final java.util.logging.LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };

        julLogger.addHandler(handler);

        try {
            when(session.getTransaction()).thenReturn(null);

            // 1) clear() succeeds, withBookmark(null) throws
            doThrow(new RuntimeException("withBookmark failed")).when(session).withBookmark(null);
            executor.run(s -> {
            });
            final String bookmarkWarning = lastWarning(records, "withBookmark failed");

            // 2) clear() throws: the bookmark reset is never reached
            final Session failingClear = mock(Session.class);
            when(failingClear.getTransaction()).thenReturn(null);
            doThrow(new RuntimeException("clear failed")).when(failingClear).clear();
            when(sessionFactory.openSession()).thenReturn(failingClear);
            executor.run(s -> {
            });
            final String clearWarning = lastWarning(records, "clear failed");

            assertAll(() -> assertTrue(bookmarkWarning.contains("bookmark") && !bookmarkWarning.contains("Failed to clear"), bookmarkWarning),
                    () -> assertTrue(clearWarning.contains("Failed to clear") && !clearWarning.contains("bookmark"), clearWarning),
                    () -> verify(failingClear, never()).withBookmark(any()),
                    // neither session was pooled
                    () -> verify(sessionFactory, times(2)).openSession());
        } finally {
            julLogger.removeHandler(handler);
        }
    }

    private static String lastWarning(final List<java.util.logging.LogRecord> records, final String failureMessage) {
        for (int i = records.size() - 1; i >= 0; i--) {
            final java.util.logging.LogRecord record = records.get(i);

            if (record.getLevel() == java.util.logging.Level.WARNING && record.getThrown() != null && record.getThrown().getMessage() != null
                    && record.getThrown().getMessage().contains(failureMessage)) {
                return String.valueOf(record.getMessage());
            }
        }

        throw new AssertionError("no warning logged for failure '" + failureMessage + "' in " + records.size() + " records");
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testStuckClosedTransactionDiscardsSessionInsteadOfSpinning() {
        stuckTransactionWithLoopGuard();
        when(transaction.status()).thenReturn(Transaction.Status.CLOSED);

        executor.run(s -> {
        });

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, never()).rollback(), () -> verify(session, times(2)).clear(), () -> verify(sessionFactory, times(2)).openSession());
    }

    // ---- 2026-12-20 deep review F7: Error from post-rollback tx.status()/tx.close() ----

    @Test
    public void testRollbackFailure_errorFromPostRollbackClosePreservesRollbackFailureDetachesClearsAndLogs() {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        when(txManager.getCurrentTransaction()).thenReturn(transaction);
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed for closeError");
        doThrow(rollbackFailure).when(transaction).rollback();
        final CleanupError closeError = new CleanupError("post-rollback close blew up");
        doThrow(closeError).when(transaction).close();

        final java.util.logging.Logger julLogger = java.util.logging.Logger.getLogger(Neo4jExecutor.class.getName());
        final List<java.util.logging.LogRecord> records = new java.util.concurrent.CopyOnWriteArrayList<>();
        final java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(final java.util.logging.LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };

        julLogger.addHandler(handler);

        try {
            final CleanupError thrown = assertThrows(CleanupError.class, () -> executor.run(s -> {
            }));
            final String warning = lastWarning(records, "rollback failed for closeError");

            // Session must have been discarded, not pooled: a subsequent call opens a fresh session.
            final Session fresh = mock(Session.class);
            when(sessionFactory.openSession()).thenReturn(fresh);
            executor.run(s -> {
            });

            assertAll(() -> assertSame(closeError, thrown), () -> assertEquals(List.of(rollbackFailure), Arrays.asList(thrown.getSuppressed())),
                    () -> verify(txManager).close(eq(transaction), any()), () -> verify(neo4jSession).clear(),
                    () -> assertTrue(warning.contains("Failed to roll back"), warning), () -> verify(sessionFactory, times(2)).openSession());
        } finally {
            julLogger.removeHandler(handler);
        }
    }

    @Test
    public void testRollbackFailure_errorFromPostRollbackStatusPreservesRollbackFailureAndDiscardsSession() {
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed before statusError");
        final CleanupError statusError = new CleanupError("post-rollback status blew up");
        // First status() call is the loop terminal-state check; second is the COMMIT_PENDING guard after rollback() fails.
        when(transaction.status()).thenReturn(Transaction.Status.OPEN).thenThrow(statusError);
        doThrow(rollbackFailure).when(transaction).rollback();

        final CleanupError thrown = assertThrows(CleanupError.class, () -> executor.run(s -> {
        }));

        assertAll(() -> assertSame(statusError, thrown), () -> assertEquals(List.of(rollbackFailure), Arrays.asList(thrown.getSuppressed())),
                () -> verify(transaction, never()).close(), () -> verify(session).clear());
    }

    @Test
    public void testActionFailure_errorFromPostRollbackCloseIsSuppressedOnActionFailureWithRollbackFailureAttached() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final CleanupError closeError = new CleanupError("post-rollback close blew up");
        doThrow(closeError).when(transaction).close();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(closeError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(List.of(rollbackFailure), Arrays.asList(closeError.getSuppressed())), () -> verify(session).clear());
    }

    @Test
    public void testRollbackFailure_errorFromPostRollbackCloseAndReleaseErrorAttachesBothWithoutDuplicatingRollbackFailure() {
        // Distinct release Error: both rollbackFailure and releaseError are attached to closeError.
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final CleanupError closeError = new CleanupError("post-rollback close blew up");
        doThrow(closeError).when(transaction).close();
        final CleanupError releaseError = new CleanupError("clear blew up");
        doThrow(releaseError).when(session).clear();

        final CleanupError thrownDistinct = assertThrows(CleanupError.class, () -> executor.run(s -> {
        }));

        assertAll(() -> assertSame(closeError, thrownDistinct),
                () -> assertEquals(List.of(rollbackFailure, releaseError), Arrays.asList(thrownDistinct.getSuppressed())));

        // Same Error instance thrown by both close() and clear(): rollbackFailure is attached once and closeError is not self-suppressed.
        final Transaction tx2 = mock(Transaction.class);
        final Session session2 = mock(Session.class);
        when(session2.getTransaction()).thenReturn(tx2);
        when(tx2.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure2 = new RuntimeException("rollback failed 2");
        doThrow(rollbackFailure2).when(tx2).rollback();
        final CleanupError sharedError = new CleanupError("shared error");
        doThrow(sharedError).when(tx2).close();
        doThrow(sharedError).when(session2).clear();
        when(sessionFactory.openSession()).thenReturn(session2);

        final CleanupError thrownShared = assertThrows(CleanupError.class, () -> executor.run(s -> {
        }));

        assertAll(() -> assertSame(sharedError, thrownShared), () -> assertEquals(List.of(rollbackFailure2), Arrays.asList(thrownShared.getSuppressed())));
    }
}
