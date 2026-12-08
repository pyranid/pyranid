/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */

package com.pyranid;

import org.jspecify.annotations.NonNull;

import javax.annotation.concurrent.ThreadSafe;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.regex.Pattern;

import static java.util.Objects.requireNonNull;

/**
 * The ISO-8601 text that {@link SqliteDialect} binds for {@code java.time} values, and whether Xerial can write text of
 * that form itself under a configured {@code date_string_format}.
 * <p>
 * Xerial writes timestamps with {@code org.sqlite.date.FastDatePrinter}, a copy of an early Commons Lang printer. The
 * check follows that printer field by field over each field's whole range, so it holds for every instant, time zone and
 * locale. Where it cannot be exact it errs toward "may write": a text field may write anything, a zone field may write
 * any sign followed by digits and colons, and a pattern with two years that can overflow may have any of its text
 * overwritten.
 */
@ThreadSafe
final class SqliteTimestampText {
	// What SqliteDialect.bindTemporalParameter writes.
	@NonNull
	private static final Pattern BOUND_TEXT = Pattern.compile("[+-]?\\d{4,}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{9}Z?");
	// The same form as an automaton. State i expects FORM.charAt(i), where '0' stands for any digit, and the state after
	// four year digits also takes more year digits. BEFORE_SIGN and 0 are the initial states. END, after the fraction,
	// and AFTER_ZONE, after a trailing Z, accept.
	@NonNull
	private static final String FORM = "0000-00-00T00:00:00.000000000";
	private static final int YEAR_DIGITS = 4;
	private static final int END = FORM.length();
	private static final int AFTER_ZONE = END + 1;
	private static final int BEFORE_SIGN = END + 2;
	private static final long INITIAL = (1L << BEFORE_SIGN) | 1L;
	private static final long ACCEPTING = (1L << END) | (1L << AFTER_ZONE);
	// Every character the form can contain. Any other character leaves it.
	@NonNull
	private static final String SYMBOLS = "0+-T:.Z";
	// GregorianCalendar's largest year, 292278994, has nine digits.
	private static final int WIDEST_YEAR = 9;
	private static final int MAX_CACHED_FORMATS = 64;
	@NonNull
	private static final ConcurrentMap<String, Boolean> FORMATS_THAT_MAY_WRITE = new ConcurrentHashMap<>();

	private SqliteTimestampText() {}

	static boolean isBoundText(@NonNull String text) {
		requireNonNull(text);
		return BOUND_TEXT.matcher(text).matches();
	}

	static boolean mayBeWrittenUnder(@NonNull String dateStringFormat) {
		requireNonNull(dateStringFormat);
		Boolean cached = FORMATS_THAT_MAY_WRITE.get(dateStringFormat);
		if (cached != null) return cached;
		List<Field> fields = fields(dateStringFormat);
		boolean mayWrite = (states(fields, fields.size(), false) & ACCEPTING) != 0;
		if (FORMATS_THAT_MAY_WRITE.size() < MAX_CACHED_FORMATS) FORMATS_THAT_MAY_WRITE.putIfAbsent(dateStringFormat, mayWrite);
		return mayWrite;
	}

	// A ZONE field may write Z or a sign followed by digits and colons. A SIGNED_ZONE field writes only the latter.
	private enum Kind {LITERAL, DIGITS, ZONE, SIGNED_ZONE, TEXT}

	private record Field(@NonNull Kind kind, char literal, int minimumDigits, int maximumDigits,
											 boolean overwritesPrecedingText) {
		int minimumLength() {
			return switch (this.kind) {
				case LITERAL, ZONE, SIGNED_ZONE -> 1;
				case DIGITS -> this.minimumDigits;
				case TEXT -> 0;
			};
		}

		int maximumLength() {
			return switch (this.kind) {
				case LITERAL -> 1;
				case DIGITS -> this.maximumDigits;
				case ZONE, SIGNED_ZONE, TEXT -> Integer.MAX_VALUE;
			};
		}
	}

	@NonNull
	private static final Field ZONE = new Field(Kind.ZONE, '\0', 0, 0, false);
	@NonNull
	private static final Field SIGNED_ZONE = new Field(Kind.SIGNED_ZONE, '\0', 0, 0, false);
	@NonNull
	private static final Field TEXT = new Field(Kind.TEXT, '\0', 0, 0, false);

	// FastDatePrinter.parsePattern and parseToken: a letter run is one field, and any other text is literal up to the
	// next unquoted letter. A quote toggles quoting and two quotes write one.
	@NonNull
	private static List<Field> fields(@NonNull String pattern) {
		List<Field> fields = new ArrayList<>();
		int length = pattern.length();
		int i = 0;
		while (i < length) {
			char letter = pattern.charAt(i);
			if (isAsciiLetter(letter)) {
				int start = i;
				while (i < length && pattern.charAt(i) == letter) i++;
				fields.add(field(letter, i - start));
				continue;
			}
			boolean quoted = false;
			for (; i < length; i++) {
				char c = pattern.charAt(i);
				if (c == '\'') {
					if (i + 1 < length && pattern.charAt(i + 1) == '\'') fields.add(literal(pattern.charAt(++i)));
					else quoted = !quoted;
				} else if (!quoted && isAsciiLetter(c)) {
					break;
				} else {
					fields.add(literal(c));
				}
			}
		}
		return fields;
	}

	@NonNull
	private static Field field(char letter, int count) {
		return switch (letter) {
			case 'y' -> {
				// Two letters write the year's last two digits. Otherwise the year is padded to at least four digits. A
				// longer year, of up to nine digits, writes its leading digits over the end of the text before the field.
				int width = Math.max(4, count);
				yield count == 2 ? digits(2, 2) : new Field(Kind.DIGITS, '\0', width, width, width < WIDEST_YEAR);
			}
			case 'M' -> count >= 3 ? TEXT : count == 2 ? digits(2, 2) : digits(1, 2);
			case 'D' -> number(count, 366);
			case 'F' -> number(count, 5);
			case 'H' -> number(count, 23);
			case 'K' -> number(count, 11);
			case 'S' -> number(count, 999);
			case 'W' -> number(count, 6);
			case 'd' -> number(count, 31);
			case 'h' -> number(count, 12);
			case 'k' -> number(count, 24);
			case 'm', 's' -> number(count, 59);
			case 'w' -> number(count, 53);
			// X writes Z at a zero offset. ZZ writes Z in a zone whose ID is UTC, and other Z runs never do.
			case 'X' -> ZONE;
			case 'Z' -> count == 2 ? ZONE : SIGNED_ZONE;
			// Era, month and weekday names, AM/PM and zone names come from the locale. Xerial rejects other letters.
			default -> TEXT;
		};
	}

	// One letter is unpadded, two pad to two digits, and more pad to that many digits.
	@NonNull
	private static Field number(int count, int largest) {
		int widest = Integer.toString(largest).length();
		return count == 1 ? digits(1, widest) : count == 2 ? digits(2, Math.max(2, widest)) : digits(count, count);
	}

	@NonNull
	private static Field digits(int minimum, int maximum) {
		return new Field(Kind.DIGITS, '\0', minimum, maximum, false);
	}

	@NonNull
	private static Field literal(char c) {
		return new Field(Kind.LITERAL, c >= '0' && c <= '9' ? '0' : c, 0, 0, false);
	}

	private static boolean isAsciiLetter(char c) {
		return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
	}

	// The automaton's states after the first count fields. With anyMayBeDigit, each character may also be a digit.
	private static long states(@NonNull List<Field> fields, int count, boolean anyMayBeDigit) {
		long states = INITIAL;
		for (int i = 0; i < count; i++) {
			Field field = fields.get(i);
			if (field.overwritesPrecedingText() && !anyMayBeDigit)
				states |= overwritten(fields, i, WIDEST_YEAR - field.maximumDigits());
			states = advance(states, field, anyMayBeDigit);
		}
		return states;
	}

	// The states after the first count fields when a year that follows them overwrites their last 1 to most characters
	// with its leading digits. The text before those characters is written as usual.
	private static long overwritten(@NonNull List<Field> fields, int count, int most) {
		// An earlier year can overwrite text too. Letting every character be a digit covers both.
		for (int i = 0; i < count; i++)
			if (fields.get(i).overwritesPrecedingText()) return states(fields, count, true);
		long written = INITIAL;
		// overwrittenSoFar[c]: the states when the last c characters so far are to be overwritten, as digits.
		long[] overwrittenSoFar = new long[most + 1];
		for (int i = 0; i < count; i++) {
			Field field = fields.get(i);
			long[] next = new long[most + 1];
			// All of the field's text is overwritten.
			for (int c = 1; c <= most; c++)
				for (int length = field.minimumLength(); c + length <= most && length <= field.maximumLength(); length++)
					next[c + length] |= afterDigits(overwrittenSoFar[c], length);
			// The field's text starts as written, possibly empty, and its last 1 or more characters are overwritten.
			if (field.kind() == Kind.DIGITS) {
				// The overwritten digits are digits either way, so the field writes its whole width.
				for (int width = field.minimumDigits(); width <= field.maximumDigits(); width++)
					for (int c = 1; c <= Math.min(width, most); c++) next[c] |= afterDigits(written, width);
			} else {
				long start = switch (field.kind()) {
					case ZONE, SIGNED_ZONE -> written | closure(step(written, '+') | step(written, '-'), "0:");
					case TEXT -> closure(written, SYMBOLS);
					default -> written;
				};
				for (int c = 1; c <= (field.kind() == Kind.LITERAL ? 1 : most); c++) next[c] |= afterDigits(start, c);
			}
			written = advance(written, field, false);
			overwrittenSoFar = next;
		}
		long states = 0L;
		for (int c = 1; c <= most; c++) states |= overwrittenSoFar[c];
		return states;
	}

	private static long afterDigits(long states, int count) {
		for (int i = 0; i < count && states != 0L; i++) states = step(states, '0');
		return states;
	}

	private static long advance(long states, @NonNull Field field, boolean anyMayBeDigit) {
		return switch (field.kind()) {
			case LITERAL -> step(states, field.literal()) | (anyMayBeDigit ? step(states, '0') : 0L);
			case DIGITS -> {
				long reached = 0L;
				for (int width = 0; width <= field.maximumDigits(); width++) {
					if (width >= field.minimumDigits()) reached |= states;
					states = step(states, '0');
				}
				yield reached;
			}
			case ZONE -> anyMayBeDigit ? closure(states, SYMBOLS)
					: step(states, 'Z') | closure(step(states, '+') | step(states, '-'), "0:");
			case SIGNED_ZONE -> anyMayBeDigit ? closure(states, SYMBOLS)
					: closure(step(states, '+') | step(states, '-'), "0:");
			case TEXT -> closure(states, SYMBOLS);
		};
	}

	private static long step(long states, char symbol) {
		long next = 0L;
		for (long rest = states; rest != 0L; rest &= rest - 1) {
			int state = Long.numberOfTrailingZeros(rest);
			if (state < END) {
				if (FORM.charAt(state) == symbol) next |= 1L << (state + 1);
				if (state == YEAR_DIGITS && symbol == '0') next |= 1L << YEAR_DIGITS;
			} else if (state == END) {
				if (symbol == 'Z') next |= 1L << AFTER_ZONE;
			} else if (state == BEFORE_SIGN) {
				if (symbol == '+' || symbol == '-') next |= 1L;
			}
		}
		return next;
	}

	// Every state reachable through any string of the given symbols, including the empty string.
	private static long closure(long states, @NonNull String symbols) {
		long reached = states;
		for (long added = states; added != 0L; ) {
			long next = 0L;
			for (int i = 0; i < symbols.length(); i++) next |= step(added, symbols.charAt(i));
			added = next & ~reached;
			reached |= next;
		}
		return reached;
	}
}
