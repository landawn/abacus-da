package com.landawn.abacus.da.neo4j;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.ogm.context.MappingContext;
import org.neo4j.ogm.driver.Driver;
import org.neo4j.ogm.exception.core.TransactionManagerException;
import org.neo4j.ogm.session.Neo4jSession;
import org.neo4j.ogm.session.Session;
import org.neo4j.ogm.session.SessionFactory;
import org.neo4j.ogm.session.transaction.AbstractTransactionManager;
import org.neo4j.ogm.session.transaction.DefaultTransactionManager;
import org.neo4j.ogm.transaction.AbstractTransaction;
import org.neo4j.ogm.transaction.Transaction;
import org.neo4j.ogm.transaction.TransactionManager;

import com.landawn.abacus.da.neo4j.Neo4jOgmTestFixtures.NativeIdNode;

/**
 * Transaction lifecycle, nested transaction unwinding, thread-local detachment,
 * bookmark/context reset, discard logging, and cleanup {@link Error} suppression
 * contracts for {@link Neo4jExecutor}.
 */
public class Neo4jExecutorTransactionTest {

    /** Mirrors {@code Neo4jExecutor.MAX_TX_UNWIND_DEPTH}. */
    private static final int MAX_TX_UNWIND_DEPTH = 4096;

    /** More nested levels than {@link #MAX_TX_UNWIND_DEPTH}. */
    private static final int NESTED_LEVELS = 5000;

    /** Smaller absolute pass limit passed to the package-private constructor for fast testing. */
    private static final int TEST_UNWIND_PASSES = 1 << 16;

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

    // ---- Normal transaction unwind and bookmark reset on pool return ----

    @Test
    public void leakedTransactionIsRolledBackBeforePooling() {
        when(session.getTransaction()).thenReturn(transaction, (Transaction) null);

        executor.run(Session::beginTransaction);

        verify(transaction).rollback();
        verify(transaction).close();
        verify(session).clear();
    }

    @Test
    public void leakedNestedTransactionIsFullyUnwound() {
        when(session.getTransaction()).thenReturn(transaction, transaction, (Transaction) null);

        executor.run(s -> {
            s.beginTransaction();
            s.beginTransaction();
        });

        verify(transaction, times(2)).rollback();
        verify(transaction, times(2)).close();
        verify(session).clear();
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ogmTransactionNestedDeeperThanUnwindLimitIsRolledBackOnceAndReused() {
        final NativeCalls nativeCalls = new NativeCalls();
        final AtomicInteger getTransactionCalls = new AtomicInteger();
        final Neo4jExecutor realExecutor = new Neo4jExecutor(realSessionFactory(nativeCalls, getTransactionCalls, 4 * NESTED_LEVELS));
        final Session[] borrowed = new Session[1];
        final Transaction[] lastBegun = new Transaction[1];

        realExecutor.run(s -> {
            borrowed[0] = s;
            for (int i = 0; i < NESTED_LEVELS; i++) {
                lastBegun[0] = s.beginTransaction();
            }
        });

        final Session next = realExecutor.call(s -> s);

        assertAll(() -> assertEquals(1, nativeCalls.opened.get(), "the nested begins extend one native transaction"),
                () -> assertEquals(1, nativeCalls.rollbacks.get(), "the native transaction must be rolled back"),
                () -> assertEquals(0, nativeCalls.commits.get()), () -> assertSame(Transaction.Status.CLOSED, lastBegun[0].status()),
                () -> assertNull(borrowed[0].getTransaction()), () -> assertSame(borrowed[0], next, "the cleaned session must be pooled again"));
    }

    @Test
    @Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ogmTransactionNestedAMillionLevelsDeepIsRolledBackOnceAndReused() {
        final int levels = 1_000_000;
        final NativeCalls nativeCalls = new NativeCalls();
        final AtomicInteger getTransactionCalls = new AtomicInteger();
        final Neo4jExecutor realExecutor = new Neo4jExecutor(realSessionFactory(nativeCalls, getTransactionCalls, 2 * levels));
        final Session[] borrowed = new Session[1];
        final Transaction[] lastBegun = new Transaction[1];

        realExecutor.run(s -> {
            borrowed[0] = s;
            for (int i = 0; i < levels; i++) {
                lastBegun[0] = s.beginTransaction();
            }
        });

        final Session next = realExecutor.call(s -> s);

        assertAll(() -> assertEquals(1, nativeCalls.opened.get()), () -> assertEquals(1, nativeCalls.rollbacks.get()),
                () -> assertEquals(0, nativeCalls.commits.get()), () -> assertSame(Transaction.Status.CLOSED, lastBegun[0].status()),
                () -> assertNull(borrowed[0].getTransaction()), () -> assertSame(borrowed[0], next));
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nestedCommitsWithoutCloseDeeperThanUnwindLimitAreRolledBackWhenCallbackFails() {
        final NativeCalls nativeCalls = new NativeCalls();
        final AtomicInteger getTransactionCalls = new AtomicInteger();
        final Neo4jExecutor realExecutor = new Neo4jExecutor(realSessionFactory(nativeCalls, getTransactionCalls, 4 * NESTED_LEVELS));
        final Session[] borrowed = new Session[1];
        final Transaction[] outer = new Transaction[1];
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> realExecutor.run(s -> {
            borrowed[0] = s;
            outer[0] = s.beginTransaction();
            for (int i = 0; i < NESTED_LEVELS; i++) {
                s.beginTransaction().commit();
            }
            throw actionFailure;
        }));

        final Session next = realExecutor.call(s -> s);

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(0, thrown.getSuppressed().length),
                () -> assertEquals(1, nativeCalls.opened.get()), () -> assertEquals(1, nativeCalls.rollbacks.get()),
                () -> assertEquals(0, nativeCalls.commits.get(), "clean-up must never commit"), () -> assertSame(Transaction.Status.CLOSED, outer[0].status()),
                () -> assertNull(borrowed[0].getTransaction()), () -> assertSame(borrowed[0], next));
    }

    @Test
    public void pooledSessionClearsBookmarkOnRelease() {
        final Driver driver = Neo4jOgmTestFixtures.mockDriver();
        final SessionFactory realFactory = new SessionFactory(driver, NativeIdNode.class.getName());
        final Neo4jExecutor realExecutor = new Neo4jExecutor(realFactory);

        final Session first = realExecutor.call(s -> {
            s.withBookmark("neo4j:bookmark:v1:tx42");
            return s;
        });

        final String bookmarkOnNextBorrow = realExecutor.call(Session::getLastBookmark);
        final Session second = realExecutor.call(s -> s);

        assertAll(() -> assertSame(first, second), () -> assertNull(bookmarkOnNextBorrow));
    }

    @Test
    public void successfulCallReturnsActionResultAndReusesPooledSession() {
        when(session.getTransaction()).thenReturn(null);

        assertEquals("ok", executor.call(s -> "ok"));

        executor.run(s -> {
        });
        assertAll(() -> verify(sessionFactory, times(1)).openSession(), () -> verify(session, times(2)).clear());
    }

    @Test
    public void nullSessionReturnedByFactoryIsSkippedDuringClose() {
        when(sessionFactory.openSession()).thenReturn(null);

        assertNull(executor.call(s -> s));
        executor.run(s -> assertNull(s));
        verify(sessionFactory, times(2)).openSession();
    }

    // ---- Unwind bounds and stuck / terminal transaction states ----

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transactionStayingOpenAndAttachedIsRolledBackAtMostMaxUnwindDepthThenDiscarded() {
        stuckTransactionWithLoopGuard();
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);

        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, times(MAX_TX_UNWIND_DEPTH)).rollback(), () -> verify(transaction, times(MAX_TX_UNWIND_DEPTH)).close(),
                () -> verify(session).clear(), () -> verify(session, never()).withBookmark(any()));

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        verify(sessionFactory, times(2)).openSession();
    }

    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void managerReturningNewOgmTransactionOnEveryCallIsBoundedByUnwindLimit() {
        final AtomicInteger nativeRollbacks = new AtomicInteger();
        final TransactionManager manager = mock(TransactionManager.class);
        doAnswer(invocation -> {
            final Consumer<TransactionManager.TransactionClosedListener> callback = invocation.getArgument(1);
            callback.accept((status, entities) -> {
            });
            return null;
        }).when(manager).close(any(), any());

        final AtomicInteger getTransactionCalls = new AtomicInteger();
        final Session stuckSession = mock(Session.class);
        when(stuckSession.getTransaction()).thenAnswer(invocation -> {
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
        final SessionFactory factory = mock(SessionFactory.class);
        when(factory.openSession()).thenReturn(stuckSession);
        final Neo4jExecutor boundedExecutor = new Neo4jExecutor(factory);

        boundedExecutor.run(s -> {
        });

        assertAll(() -> assertEquals(MAX_TX_UNWIND_DEPTH, nativeRollbacks.get()), () -> assertEquals(MAX_TX_UNWIND_DEPTH + 1, getTransactionCalls.get()),
                () -> verify(stuckSession).clear(), () -> verify(stuckSession, never()).withBookmark(any()));

        final Session second = mock(Session.class);
        when(factory.openSession()).thenReturn(second);

        assertNotSame(stuckSession, boundedExecutor.call(s -> s));
        verify(factory, times(2)).openSession();
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transactionManagerReExtendingClosedTransactionIsStoppedByAbsoluteUnwindLimit() {
        final NativeCalls nativeCalls = new NativeCalls();
        final AtomicInteger getCurrentTransactionCalls = new AtomicInteger();
        final SessionFactory factory = new SessionFactory(countingDriver(nativeCalls), NativeIdNode.class.getName());
        factory.setTransactionManagerFactory((driver, s) -> new ReExtendingTransactionManager(driver, s, getCurrentTransactionCalls));
        final Neo4jExecutor boundedExecutor = new Neo4jExecutor(factory, TEST_UNWIND_PASSES);
        final Session[] borrowed = new Session[1];
        final Transaction[] lastBegun = new Transaction[1];

        boundedExecutor.run(s -> {
            borrowed[0] = s;
            for (int i = 0; i < NESTED_LEVELS; i++) {
                lastBegun[0] = s.beginTransaction();
            }
        });

        final int callsDuringCleanup = getCurrentTransactionCalls.get();
        final Session next = boundedExecutor.call(s -> s);

        assertAll(() -> assertEquals(TEST_UNWIND_PASSES + 2, callsDuringCleanup), () -> assertEquals(1, nativeCalls.opened.get()),
                () -> assertEquals(0, nativeCalls.rollbacks.get(), "the manager never runs the close action"),
                () -> assertEquals(0, nativeCalls.commits.get(), "clean-up must never commit"),
                () -> assertSame(Transaction.Status.ROLLBACK_PENDING, lastBegun[0].status()),
                () -> assertNotSame(borrowed[0], next, "a session whose transaction could not be unwound must be discarded"));
    }

    @ParameterizedTest
    @EnumSource(value = Transaction.Status.class, names = { "COMMITTED", "ROLLEDBACK", "CLOSED" })
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void terminalTransactionStatusDiscardsSessionWithoutRollbackOrInfiniteLoop(final Transaction.Status status) {
        stuckTransactionWithLoopGuard();
        when(transaction.status()).thenReturn(status);

        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, never()).rollback(), () -> verify(transaction, never()).close(), () -> verify(session).clear(),
                () -> verify(session, never()).withBookmark(any()));

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        assertAll(() -> verify(transaction, never()).rollback(), () -> verify(session, times(2)).clear(), () -> verify(sessionFactory, times(2)).openSession());
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void statusFailureDiscardsSessionWithoutRollback() {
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
    public void transactionInspectionFailureDoesNotMaskActionFailure() {
        final RuntimeException actionFailure = new RuntimeException("action failed");
        when(session.getTransaction()).thenThrow(new RuntimeException("inspection failed"));

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertSame(actionFailure, thrown);
        verify(session, never()).clear();
    }

    // ---- Rollback, close, detach, clear, and bookmark RuntimeException handling ----

    @Test
    public void rollbackFailureWithNullStatusDiscardsSession() {
        doThrow(new RuntimeException("rollback failed")).when(transaction).rollback();

        executor.run(Session::beginTransaction);

        verify(session).clear();
        executor.run(s -> {
        });
        verify(sessionFactory, times(2)).openSession();
    }

    @Test
    public void rollbackFailureAttemptsCloseAndDiscardsSession() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        doThrow(new RuntimeException("rollback failed")).when(transaction).rollback();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertSame(actionFailure, thrown);
        verify(transaction).close();
        verify(session).clear();

        executor.run(s -> {
        });
        verify(sessionFactory, times(2)).openSession();
    }

    @Test
    public void rollbackAndCloseFailuresDoNotMaskActionFailure() {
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
    public void sameRollbackAndCloseFailureDoesNotMaskActionFailure() {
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
    public void rollbackFailureDoesNotCloseCommitPendingTransaction() {
        when(transaction.status()).thenReturn(Transaction.Status.COMMIT_PENDING);
        doThrow(new RuntimeException("rollback failed")).when(transaction).rollback();

        executor.run(s -> {
        });

        verify(transaction, never()).close();
        verify(session).clear();
    }

    @Test
    public void rollbackAndClearFailuresDoNotMaskActionFailureAndDiscardSession() {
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

        assertAll(() -> assertSame(actionFailure, thrown), () -> verify(session, times(2)).clear(), () -> verify(sessionFactory, times(2)).openSession());
    }

    @Test
    public void closeFailureAfterSuccessfulRollbackStillClearsAndDiscards() {
        doThrow(new RuntimeException("close failed")).when(transaction).close();

        executor.run(s -> {
        });

        when(session.getTransaction()).thenReturn(null);
        executor.run(s -> {
        });

        assertAll(() -> verify(transaction).rollback(), () -> verify(session, times(2)).clear(), () -> verify(sessionFactory, times(2)).openSession());
    }

    @Test
    public void rollbackFailure_clearFailureIsSuppressedOnRollbackFailure() {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        final RuntimeException clearFailure = new RuntimeException("clear failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        doThrow(clearFailure).when(session).clear();

        executor.run(s -> {
        });

        assertEquals(List.of(clearFailure), Arrays.asList(rollbackFailure.getSuppressed()));
    }

    @Test
    public void rollbackFailure_detachFailureIsSuppressedAndSessionIsStillCleared() {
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
    public void rollbackFailure_nonCurrentTransactionIsNotDetachedButSessionIsStillCleared() {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        when(txManager.getCurrentTransaction()).thenReturn(mock(Transaction.class));
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();

        executor.run(s -> {
        });

        assertAll(() -> verify(txManager, never()).close(any(), any()), () -> verify(neo4jSession).clear(),
                () -> assertEquals(0, rollbackFailure.getSuppressed().length));
    }

    @Test
    public void rollbackFailure_nullTransactionManagerStillClearsSession() {
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(null);
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();

        executor.run(s -> {
        });

        assertAll(() -> verify(neo4jSession).clear(), () -> assertEquals(0, rollbackFailure.getSuppressed().length));
    }

    @Test
    public void rollbackFailure_realOgmTransactionIsDetachedFromThreadLocalWithoutCommit() {
        final Neo4jSession neo4jSession = mock(Neo4jSession.class);
        final AtomicInteger rollback0Calls = new AtomicInteger();
        final AtomicInteger commit0Calls = new AtomicInteger();
        final DefaultTransactionManager txManager = realTransactionManager(neo4jSession, rollback0Calls, commit0Calls);
        final SessionFactory factory = mock(SessionFactory.class);
        when(factory.openSession()).thenReturn(neo4jSession);
        final Neo4jExecutor neo4jExecutor = new Neo4jExecutor(factory);

        neo4jExecutor.run(Session::beginTransaction);

        assertAll(() -> assertNull(txManager.getCurrentTransaction(), "stale transaction must be detached from the manager's ThreadLocal"),
                () -> assertEquals(2, rollback0Calls.get()), () -> assertEquals(0, commit0Calls.get()), () -> verify(neo4jSession).clear());

        neo4jExecutor.run(s -> {
        });
        verify(factory, times(2)).openSession();
    }

    @Test
    public void rollbackFailure_realOgmCommitPendingTransactionIsDetachedWithoutCommit() {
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
            inner.commit();
            inner.close();
        });

        assertAll(() -> assertNull(txManager.getCurrentTransaction()), () -> assertEquals(1, rollback0Calls.get()), () -> assertEquals(0, commit0Calls.get()),
                () -> verify(neo4jSession).clear());
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bookmarkResetFailureDiscardsSession() {
        when(session.getTransaction()).thenReturn(null);
        doThrow(new RuntimeException("withBookmark failed")).when(session).withBookmark(null);

        executor.run(s -> {
        });
        executor.run(s -> {
        });

        assertAll(() -> verify(session, times(2)).withBookmark(null), () -> verify(sessionFactory, times(2)).openSession());
    }

    @Test
    public void clearFailureDoesNotMaskActionFailureAndDiscardsSession() {
        when(session.getTransaction()).thenReturn(null);
        final RuntimeException actionFailure = new RuntimeException("action failed");
        doThrow(new RuntimeException("clear failed")).when(session).clear();

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.run(s -> {
            throw actionFailure;
        }));

        assertSame(actionFailure, thrown);

        executor.run(s -> {
        });
        verify(sessionFactory, times(2)).openSession();
    }

    @Test
    public void actionFailure_call_runtimeExceptionFromClearIsOnlyLogged() {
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
                () -> assertEquals(List.of(clearFailure), Arrays.asList(rollbackFailure.getSuppressed())), () -> verify(session).clear());
    }

    @Test
    public void actionFailure_load_runtimeExceptionFromClearIsOnlyLogged() {
        when(session.getTransaction()).thenReturn(null);
        doThrow(new RuntimeException("clear failed")).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException("load failed");
        when(session.load(Object.class, 1L)).thenThrow(actionFailure);

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> executor.load(Object.class, 1L));

        executor.run(s -> {
        });

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(0, thrown.getSuppressed().length),
                () -> verify(sessionFactory, times(2)).openSession());
    }

    // ---- Discard warning log messages ----

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void discardWarningStatesRealReasonPerCleanupFailure() {
        final Logger julLogger = Logger.getLogger(Neo4jExecutor.class.getName());
        final List<LogRecord> records = new CopyOnWriteArrayList<>();
        final Handler handler = capturingHandler(records);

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

            // 3) rollback() throws: only case logged as a rollback failure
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

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bookmarkResetAndClearFailuresAreLoggedWithOwnReason() {
        final Logger julLogger = Logger.getLogger(Neo4jExecutor.class.getName());
        final List<LogRecord> records = new CopyOnWriteArrayList<>();
        final Handler handler = capturingHandler(records);

        julLogger.addHandler(handler);
        try {
            when(session.getTransaction()).thenReturn(null);

            doThrow(new RuntimeException("withBookmark failed")).when(session).withBookmark(null);
            executor.run(s -> {
            });
            final String bookmarkWarning = lastWarning(records, "withBookmark failed");

            final Session failingClear = mock(Session.class);
            when(failingClear.getTransaction()).thenReturn(null);
            doThrow(new RuntimeException("clear failed")).when(failingClear).clear();
            when(sessionFactory.openSession()).thenReturn(failingClear);
            executor.run(s -> {
            });
            final String clearWarning = lastWarning(records, "clear failed");

            assertAll(() -> assertTrue(bookmarkWarning.contains("bookmark") && !bookmarkWarning.contains("Failed to clear"), bookmarkWarning),
                    () -> assertTrue(clearWarning.contains("Failed to clear") && !clearWarning.contains("bookmark"), clearWarning),
                    () -> verify(failingClear, never()).withBookmark(any()), () -> verify(sessionFactory, times(2)).openSession());
        } finally {
            julLogger.removeHandler(handler);
        }
    }

    @Test
    public void cleanupFailuresSkipWarningLogWhenWarnDisabled() {
        final Logger julLogger = Logger.getLogger(Neo4jExecutor.class.getName());
        final Level previous = julLogger.getLevel();
        final List<LogRecord> records = new CopyOnWriteArrayList<>();
        final Handler handler = capturingHandler(records);

        julLogger.addHandler(handler);
        julLogger.setLevel(Level.SEVERE);
        try {
            assertTrue(!com.landawn.abacus.logging.LoggerFactory.getLogger(Neo4jExecutor.class).isWarnEnabled());

            // 1) getTransaction() throws RuntimeException
            when(session.getTransaction()).thenThrow(new RuntimeException("inspect failed"));
            executor.run(s -> {
            });

            // 2) discardSession() via rollback failure
            final Session s2 = mock(Session.class);
            final Transaction tx2 = mock(Transaction.class);
            when(s2.getTransaction()).thenReturn(tx2);
            when(tx2.status()).thenReturn(Transaction.Status.OPEN);
            doThrow(new RuntimeException("rollback failed")).when(tx2).rollback();
            when(sessionFactory.openSession()).thenReturn(s2);
            executor.run(s -> {
            });

            // 3) rollback failure followed by post-rollback close Error
            final Session s3 = mock(Session.class);
            final Transaction tx3 = mock(Transaction.class);
            when(s3.getTransaction()).thenReturn(tx3);
            when(tx3.status()).thenReturn(Transaction.Status.OPEN);
            doThrow(new RuntimeException("rollback failed")).when(tx3).rollback();
            final CleanupError closeError = new CleanupError("post-rollback close error");
            doThrow(closeError).when(tx3).close();
            when(sessionFactory.openSession()).thenReturn(s3);
            assertSame(closeError, assertThrows(CleanupError.class, () -> executor.run(s -> {
            })));

            // 4) clear() throws RuntimeException
            final Session s4 = mock(Session.class);
            when(s4.getTransaction()).thenReturn(null);
            doThrow(new RuntimeException("clear failed")).when(s4).clear();
            when(sessionFactory.openSession()).thenReturn(s4);
            executor.run(s -> {
            });

            // 5) withBookmark(null) throws RuntimeException
            final Session s5 = mock(Session.class);
            when(s5.getTransaction()).thenReturn(null);
            doThrow(new RuntimeException("bookmark failed")).when(s5).withBookmark(null);
            when(sessionFactory.openSession()).thenReturn(s5);
            executor.run(s -> {
            });

            assertTrue(records.stream().noneMatch(r -> r.getLevel() == Level.WARNING), records::toString);
        } finally {
            julLogger.setLevel(previous);
            julLogger.removeHandler(handler);
        }
    }

    // ---- Cleanup Error propagation and suppression ----

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void nativeRollbackErrorDetachesWithoutRetryAndPreservesActionFailure(final boolean failAction) {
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
            if (manager.getCurrentTransaction() != null) {
                manager.close(manager.getCurrentTransaction(), listener -> {
                });
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void initialStatusAndCloseErrorsAlsoDetachAndClear(final boolean failStatus) {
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
    public void rollbackFailure_errorFromPostRollbackClosePreservesRollbackFailureDetachesClearsAndLogs() {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        when(txManager.getCurrentTransaction()).thenReturn(transaction);
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed for closeError");
        doThrow(rollbackFailure).when(transaction).rollback();
        final CleanupError closeError = new CleanupError("post-rollback close blew up");
        doThrow(closeError).when(transaction).close();

        final Logger julLogger = Logger.getLogger(Neo4jExecutor.class.getName());
        final List<LogRecord> records = new CopyOnWriteArrayList<>();
        final Handler handler = capturingHandler(records);

        julLogger.addHandler(handler);
        try {
            final CleanupError thrown = assertThrows(CleanupError.class, () -> executor.run(s -> {
            }));
            final String warning = lastWarning(records, "rollback failed for closeError");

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
    public void rollbackFailure_errorFromPostRollbackStatusPreservesRollbackFailureAndDiscardsSession() {
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed before statusError");
        final CleanupError statusError = new CleanupError("post-rollback status blew up");
        when(transaction.status()).thenReturn(Transaction.Status.OPEN).thenThrow(statusError);
        doThrow(rollbackFailure).when(transaction).rollback();

        final CleanupError thrown = assertThrows(CleanupError.class, () -> executor.run(s -> {
        }));

        assertAll(() -> assertSame(statusError, thrown), () -> assertEquals(List.of(rollbackFailure), Arrays.asList(thrown.getSuppressed())),
                () -> verify(transaction, never()).close(), () -> verify(session).clear());
    }

    @Test
    public void actionFailure_errorFromPostRollbackCloseIsSuppressedOnActionFailureWithRollbackFailureAttached() {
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
    public void rollbackFailure_errorFromPostRollbackCloseAndReleaseErrorAttachesBothWithoutDuplicatingRollbackFailure() {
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

        // Same Error instance thrown by both close() and clear(): rollbackFailure attached once, no self-suppression.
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

    @Test
    public void rollbackFailure_errorFromDetachPropagatesWithRollbackFailureSuppressedAndSkipsClear() {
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
                () -> verify(transaction).close(), () -> verify(neo4jSession, never()).clear());
    }

    @ParameterizedTest
    @ValueSource(strings = { "run", "call", "load" })
    public void successfulAction_errorFromClearDuringDiscardPropagatesWithRollbackFailureSuppressed(final String operation) {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        doThrow(new CleanupError("clear blew up")).when(session).clear();
        when(session.load(Object.class, 1L)).thenReturn("loaded");

        final CleanupError thrown = assertThrows(CleanupError.class, () -> {
            switch (operation) {
                case "run" -> executor.run(s -> {
                });
                case "call" -> executor.call(s -> "ok");
                case "load" -> executor.load(Object.class, 1L);
                default -> throw new AssertionError("unexpected operation: " + operation);
            }
        });

        assertAll(() -> assertEquals(List.of(rollbackFailure), Arrays.asList(thrown.getSuppressed())), () -> verify(transaction).close(),
                () -> verify(session).clear());
    }

    @ParameterizedTest
    @ValueSource(strings = { "run", "call", "load" })
    public void actionFailure_errorFromClearDuringDiscardIsSuppressedOnActionFailure(final String operation) {
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final CleanupError clearError = new CleanupError("clear blew up");
        doThrow(clearError).when(session).clear();
        final RuntimeException actionFailure = new RuntimeException(operation + " failed");
        when(session.load(Object.class, 1L)).thenThrow(actionFailure);

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> {
            switch (operation) {
                case "run" -> executor.run(s -> {
                    throw actionFailure;
                });
                case "call" -> executor.call(s -> {
                    throw actionFailure;
                });
                case "load" -> executor.load(Object.class, 1L);
                default -> throw new AssertionError("unexpected operation: " + operation);
            }
        });

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(clearError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(List.of(rollbackFailure), Arrays.asList(clearError.getSuppressed())), () -> verify(transaction).close(),
                () -> verify(session).clear());
    }

    @Test
    public void actionFailure_errorFromClearWithoutLeftoverTransactionIsSuppressedOnActionFailure() {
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

    @ParameterizedTest
    @ValueSource(strings = { "run", "call" })
    public void actionFailure_errorFromDetachIsSuppressedOnActionFailure(final String operation) {
        final TransactionManager txManager = mock(TransactionManager.class);
        final Neo4jSession neo4jSession = neo4jSessionWithTransactionManager(txManager);
        when(txManager.getCurrentTransaction()).thenReturn(transaction);
        final CleanupError detachError = new CleanupError("detach blew up");
        doThrow(detachError).when(txManager).close(eq(transaction), any());
        when(transaction.status()).thenReturn(Transaction.Status.OPEN);
        final RuntimeException rollbackFailure = new RuntimeException("rollback failed");
        doThrow(rollbackFailure).when(transaction).rollback();
        final RuntimeException actionFailure = new RuntimeException("action failed");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> {
            if ("run".equals(operation)) {
                executor.run(s -> {
                    throw actionFailure;
                });
            } else {
                executor.call(s -> {
                    throw actionFailure;
                });
            }
        });

        assertAll(() -> assertSame(actionFailure, thrown), () -> assertEquals(List.of(detachError), Arrays.asList(thrown.getSuppressed())),
                () -> assertEquals(List.of(rollbackFailure), Arrays.asList(detachError.getSuppressed())), () -> verify(txManager).close(eq(transaction), any()),
                () -> verify(neo4jSession, never()).clear());
    }

    @Test
    public void actionFailure_realOgmTransactionLeftOpenByFailingAction_errorFromClearIsSuppressedAndTransactionIsDetached() {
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

    // ---- Helpers and local fixtures ----

    private Neo4jSession neo4jSessionWithTransactionManager(final TransactionManager txManager) {
        final Neo4jSession neo4jSession = mock(Neo4jSession.class);
        when(neo4jSession.getTransactionManager()).thenReturn(txManager);
        when(neo4jSession.getTransaction()).thenReturn(transaction);
        when(sessionFactory.openSession()).thenReturn(neo4jSession);
        return neo4jSession;
    }

    private void stuckTransactionWithLoopGuard() {
        final AtomicInteger getTransactionCalls = new AtomicInteger();
        when(session.getTransaction()).thenAnswer(invocation -> {
            if (getTransactionCalls.incrementAndGet() > 4 * MAX_TX_UNWIND_DEPTH) {
                throw new AssertionError("closeSession kept unwinding a transaction that never detaches");
            }
            return transaction;
        });
    }

    private static Handler capturingHandler(final List<LogRecord> records) {
        return new Handler() {
            @Override
            public void publish(final LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
    }

    private static String lastWarning(final List<LogRecord> records, final String failureMessage) {
        for (int i = records.size() - 1; i >= 0; i--) {
            final LogRecord record = records.get(i);
            if (record.getLevel() == Level.WARNING && record.getThrown() != null && record.getThrown().getMessage() != null
                    && record.getThrown().getMessage().contains(failureMessage)) {
                return String.valueOf(record.getMessage());
            }
        }
        throw new AssertionError("no warning logged for failure '" + failureMessage + "' in " + records.size() + " records");
    }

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

    private static SessionFactory realSessionFactory(final NativeCalls nativeCalls, final AtomicInteger getTransactionCalls, final int guardLimit) {
        final Driver driver = countingDriver(nativeCalls);
        return new SessionFactory(driver, NativeIdNode.class.getName()) {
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

    private static final class NativeCalls {
        final AtomicInteger opened = new AtomicInteger();
        final AtomicInteger rollbacks = new AtomicInteger();
        final AtomicInteger commits = new AtomicInteger();
    }

    private static final class CleanupError extends Error {
        private static final long serialVersionUID = 1L;

        CleanupError(final String message) {
            super(message);
        }
    }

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

    /**
     * Custom transaction manager whose close path re-extends the transaction instead of detaching it,
     * exercising the absolute unwind pass guard.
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
            final Transaction currentTx = current.get();
            if (currentTx == null) {
                final Transaction opened = opener.get();
                current.set(opened);
                return opened;
            }
            return extender.apply(currentTx);
        }

        @Override
        protected void removeIfCurrent(final Transaction tx, final Runnable action) {
            openTransaction();
        }
    }
}
