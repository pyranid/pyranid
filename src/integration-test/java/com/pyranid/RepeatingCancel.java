/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * A watchdog that calls {@link Statement#cancel()} from its own thread every 20 ms until stopped. It cannot see when
 * the statement starts executing, so it keeps cancelling until one call lands while the statement runs.
 */
final class RepeatingCancel implements AutoCloseable {
	private final ExecutorService thread = Executors.newSingleThreadExecutor();
	private final AtomicBoolean stopping = new AtomicBoolean();
	private final Future<Integer> calls;

	RepeatingCancel(Statement statement) {
		this.calls = this.thread.submit(() -> {
			int count = 0;
			while (!this.stopping.get()) {
				statement.cancel();
				count++;
				Thread.sleep(20);
			}
			return count;
		});
	}

	/** Stops cancelling and returns how many calls returned normally, or throws what a call threw. */
	int stop() throws Exception {
		this.stopping.set(true);
		try {
			return this.calls.get(10, TimeUnit.SECONDS);
		} catch (ExecutionException failure) {
			if (failure.getCause() instanceof Exception cause) throw cause;
			throw failure;
		}
	}

	/**
	 * Asserts that another thread may not use a statement a raw callback created, then closes it and asserts that another
	 * thread can no longer cancel it either.
	 */
	static void closeAndAssertOnlyCancelCrossesThreads(Statement statement, String scenario) throws Exception {
		Throwable confined = failureOnAnotherThread(statement::getQueryTimeout);
		assertEquals("Pyranid-managed JDBC handle may only be used on its callback's thread. "
						+ "Another thread may only call Statement.cancel() on a statement the callback created",
				assertInstanceOf(IllegalStateException.class, confined, scenario).getMessage(), scenario);
		statement.close();
		Throwable closed = failureOnAnotherThread(() -> { statement.cancel(); return null; });
		assertEquals("Statement is closed", assertInstanceOf(SQLException.class, closed, scenario).getMessage(), scenario);
	}

	/** Runs {@code call} on a new thread and returns what it threw, or null. */
	static Throwable failureOnAnotherThread(Callable<?> call) throws Exception {
		ExecutorService other = Executors.newSingleThreadExecutor();
		try {
			other.submit(call).get(10, TimeUnit.SECONDS);
			return null;
		} catch (ExecutionException failure) {
			return failure.getCause();
		} finally {
			other.shutdownNow();
		}
	}

	@Override
	public void close() {
		this.stopping.set(true);
		this.thread.shutdownNow();
	}
}
