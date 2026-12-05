/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.jspecify.annotations.Nullable;

import javax.annotation.concurrent.ThreadSafe;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The customizer's cancel handle must finish any pending cancellation before JDBC can recycle its statement. A watchdog
 * can lose the race with completion, so once Pyranid starts closing the statement a cancel throws the
 * {@link SQLException} that JDBC specifies for a closed statement, without reaching the driver.
 */
@ThreadSafe
final class StatementCancellation implements GuardedJdbcValue.Cancellation {
	// Fair, so a watchdog that cancels again as soon as a cancel returns cannot keep cleanup waiting.
	private final ReentrantLock lock = new ReentrantLock(true);
	private @Nullable PreparedStatement statement;

	StatementCancellation(PreparedStatement statement) {
		this.statement = statement;
	}

	@Override
	public void cancel() throws SQLException {
		this.lock.lock();
		try {
			if (this.statement == null) throw new SQLException(STATEMENT_CLOSED);
			this.statement.cancel();
		} finally {
			this.lock.unlock();
		}
	}

	void release() {
		this.lock.lock();
		try {
			this.statement = null;
		} finally {
			this.lock.unlock();
		}
	}
}
