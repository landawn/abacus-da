package com.landawn.abacus.da.aws.dynamodb.v2;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/** Lets pagination tests await the client's dependent page chain after the public result is cancelled. */
final class ObservedPageFuture<T> extends CompletableFuture<T> {
    private final List<CompletableFuture<?>> dependents = new CopyOnWriteArrayList<>();

    @Override
    public <U> CompletableFuture<U> newIncompleteFuture() {
        final CompletableFuture<U> dependent = new CompletableFuture<>();
        dependents.add(dependent);
        return dependent;
    }

    void awaitPageChain() throws Exception {
        awaitPageChain(5, TimeUnit.SECONDS);
    }

    void awaitPageChain(final long timeout, final TimeUnit unit) throws Exception {
        if (dependents.isEmpty()) {
            // If the executor actively cancelled this page future before attaching a callback, there is no stage to await.
            if (isCancelled()) {
                return;
            }
            throw new AssertionError("The executor must attach a page-processing stage before the response is released");
        }
        try {
            CompletableFuture.allOf(dependents.toArray(CompletableFuture<?>[]::new)).get(timeout, unit);
        } catch (final ExecutionException e) {
            // Active page cancellation propagates CancellationException to attached dependents; surface any other failure.
            if (isCancelled() && isCancellation(e.getCause())) {
                return;
            }
            throw e;
        }
    }

    private static boolean isCancellation(final Throwable cause) {
        return cause instanceof CancellationException || (cause instanceof CompletionException && cause.getCause() instanceof CancellationException);
    }
}
