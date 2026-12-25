/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

import com.landawn.abacus.logging.LoggerFactory;

/**
 * Shared test helper for temporarily enabling debug logging across supported backends
 * (JDK logging, Log4j 2, and reload4j/Log4j 1) and restoring the previous levels afterwards.
 */
public final class TestLogging {

    private TestLogging() {
    }

    /**
     * Enables debug logging for the given class's logger and returns an {@link AutoCloseable}
     * that restores every modified logger level when closed.
     */
    public static AutoCloseable enableDebug(final Class<?> type) {
        return enableDebug(type.getName());
    }

    /**
     * Enables debug logging for the named logger and returns an {@link AutoCloseable}
     * that restores every modified logger level when closed.
     */
    public static AutoCloseable enableDebug(final String loggerName) {
        final com.landawn.abacus.logging.Logger abacusLogger = LoggerFactory.getLogger(loggerName);
        if (abacusLogger.isDebugEnabled()) {
            return () -> {
            };
        }

        final List<Runnable> restores = new ArrayList<>();

        // JDK logging (walk parent chain if needed until debug is active).
        final Logger jul = Logger.getLogger(loggerName);
        Logger current = jul;
        boolean changedJul = false;
        while (current != null && (!changedJul || !abacusLogger.isDebugEnabled())) {
            final Logger target = current;
            final Level prev = target.getLevel();
            target.setLevel(Level.ALL);
            restores.add(() -> target.setLevel(prev));
            changedJul = true;
            if (abacusLogger.isDebugEnabled()) {
                break;
            }
            current = current.getParent();
        }

        // Log4j 2 (if present on classpath).
        try {
            final Class<?> levelClass = Class.forName("org.apache.logging.log4j.Level");
            final Object debug = levelClass.getField("DEBUG").get(null);
            final Class<?> configurator = Class.forName("org.apache.logging.log4j.core.config.Configurator");
            final Class<?> loggerContextClass = Class.forName("org.apache.logging.log4j.core.LoggerContext");
            final Object context = Class.forName("org.apache.logging.log4j.LogManager").getMethod("getContext", boolean.class).invoke(null, false);
            final Object config = loggerContextClass.getMethod("getConfiguration").invoke(context);
            final Object previousNamed = config.getClass().getMethod("getLoggerConfig", String.class).invoke(config, loggerName);
            final Object previousNamedLevel = previousNamed.getClass().getMethod("getLevel").invoke(previousNamed);
            configurator.getMethod("setLevel", String.class, levelClass).invoke(null, loggerName, debug);
            restores.add(() -> {
                try {
                    configurator.getMethod("setLevel", String.class, levelClass).invoke(null, loggerName, previousNamedLevel);
                } catch (final Throwable ignored) {
                    // Best-effort restore.
                }
            });
            if (!abacusLogger.isDebugEnabled()) {
                final Object root = Class.forName("org.apache.logging.log4j.LogManager").getMethod("getRootLogger").invoke(null);
                final Object previousRootLevel = root.getClass().getMethod("getLevel").invoke(root);
                configurator.getMethod("setRootLevel", levelClass).invoke(null, debug);
                restores.add(() -> {
                    try {
                        configurator.getMethod("setRootLevel", levelClass).invoke(null, previousRootLevel);
                    } catch (final Throwable ignored) {
                        // Best-effort restore.
                    }
                });
            }
        } catch (final Throwable ignored) {
            // Log4j 2 is not the active backend.
        }

        // reload4j / Log4j 1 (if present on classpath).
        try {
            final Class<?> levelClass = Class.forName("org.apache.log4j.Level");
            final Object debug = levelClass.getField("DEBUG").get(null);
            final Class<?> loggerClass = Class.forName("org.apache.log4j.Logger");
            final Object logger = loggerClass.getMethod("getLogger", String.class).invoke(null, loggerName);
            final Object previousLevel = loggerClass.getMethod("getLevel").invoke(logger);
            loggerClass.getMethod("setLevel", levelClass).invoke(logger, debug);
            restores.add(() -> {
                try {
                    loggerClass.getMethod("setLevel", levelClass).invoke(logger, previousLevel);
                } catch (final Throwable ignored) {
                    // Best-effort restore.
                }
            });
        } catch (final Throwable ignored) {
            // reload4j is not the active backend.
        }

        return () -> {
            for (int i = restores.size() - 1; i >= 0; i--) {
                restores.get(i).run();
            }
        };
    }
}
