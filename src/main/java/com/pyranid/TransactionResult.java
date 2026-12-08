/*
 * Copyright 2015-2022 Transmogrify LLC, 2022-2026 Revetware LLC.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.pyranid;

/**
 * Indicates the transaction result reported to post-transaction operations and completion observers.
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 2.0.0
 */
public enum TransactionResult {
	/**
	 * Commit completed successfully.
	 */
	COMMITTED,
	/**
	 * Pyranid can prove that no application transaction work committed.
	 * <p>
	 * This includes a successful rollback before commit, a successful follow-up rollback after the physical commit reports a
	 * narrowly proven serialization abort, a successful rollback after pre-commit validation or a savepoint-scope ownership conflict refused the commit
	 * before it was issued, and a failed physical-transaction begin whose candidate connection Pyranid discarded before
	 * application transaction work could execute. It also includes an implicit full SQLite rollback when Xerial's
	 * listener provides evidence that the transaction ended and no application work committed. Pyranid can report
	 * this result without invoking JDBC {@code rollback()}. On SQLite it also includes a {@code ROLLBACK} that the listener
	 * saw apply although Xerial then failed to begin the next transaction. Where the listener could not have missed a
	 * commit, it includes a {@code COMMIT} that SQLite shows applied nothing, followed by acknowledged rollback, and a
	 * transaction that SQLite ended with nothing written.
	 */
	ROLLED_BACK,
	/**
	 * Pyranid cannot prove the final database outcome because an issued JDBC commit failed without narrow affirmative
	 * evidence that it did not apply (a serialization abort, or on SQLite the listener's evidence described under
	 * {@link #ROLLED_BACK}) followed by acknowledged rollback, or because rollback was not acknowledged after
	 * application transaction work could have executed. A failure before JDBC commit dispatch has a known outcome
	 * when the follow-up rollback succeeds on the original transaction. Acknowledged commit or rollback retains its known database result
	 * even if subsequent diagnostics fail. General serialization diagnostics, including a secondary {@code 40001} under
	 * an uncertain primary commit failure, do not by themselves prove rollback. Validation success likewise does not prove
	 * that a later failed commit aborted.
	 * <p>
	 * For example, the database may have committed successfully but the client may not have received the acknowledgement, or
	 * rollback may have failed before the database confirmed that pending work was discarded.
	 * A rollback failure while cleaning up a failed physical-transaction begin is not {@code IN_DOUBT} when application
	 * transaction work could not have executed; Pyranid discards the candidate connection, or on SQLite resets it, and reports
	 * {@link #ROLLED_BACK}.
	 * A savepoint-scope ownership conflict that refuses the commit before it is issued is not {@code IN_DOUBT} when the
	 * follow-up rollback succeeds; the database never received the commit, so Pyranid reports {@link #ROLLED_BACK}. The same
	 * conflict followed by a failed rollback remains {@code IN_DOUBT}. SQLite also reports this result if another
	 * Xerial listener prevented rollback confirmation and the engine has left the transaction, or if Pyranid could
	 * not verify that the original transaction was still active. A successful completion rollback verifies that, provided
	 * the driver's rollback listener is installed, the transaction used no unguarded JDBC handle, and no guarded
	 * {@code Statement.executeUpdate} or {@code executeLargeUpdate} of SQL text failed with anything but a
	 * {@code SQLException}. SQLite also reports this result after the listener saw a commit before Pyranid's own, which made
	 * the work before it durable. It also reports it after a rollback when a commit could have gone unseen: the
	 * transaction's callback received an unguarded JDBC handle without the listener, or such a guarded call failed that
	 * way, as it does when a commit listener throws an unchecked exception and the rest of the text runs without error.
	 * A write sent directly through an unguarded JDBC handle after an implicit rollback can already have committed.
	 *
	 * @since 4.2.0
	 */
	IN_DOUBT
}
