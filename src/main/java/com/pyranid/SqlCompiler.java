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

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/** Compiles dialect-sensitive named SQL; cached values contain no JDBC or row state. */
final class SqlCompiler {
	private final DatabaseType databaseType;
	private final @Nullable Map<String, ParsedSql> cache;

	SqlCompiler(DatabaseType databaseType, int capacity) {
		this.databaseType = requireNonNull(databaseType);
		if (capacity < 0)
			throw new IllegalArgumentException("parsedSqlCacheCapacity must be >= 0");
		this.cache = capacity == 0 ? null : new ConcurrentLruMap<>(capacity);
	}

	ParsedSql compile(String sql) {
		requireNonNull(sql);
		return this.cache == null ? parseNamedParameterSql(sql, this.databaseType)
				: this.cache.computeIfAbsent(sql, key -> parseNamedParameterSql(key, this.databaseType));
	}

	static final class ParsedSql {
		final List<String> sqlFragments;
		final List<String> parameterNames;
		final Set<String> distinctParameterNames;

		private ParsedSql(List<String> fragments, List<String> names) {
			this.sqlFragments = List.copyOf(fragments);
			this.parameterNames = List.copyOf(names);
			this.distinctParameterNames = Set.copyOf(names);
		}
	}

	static ParsedSql parseNamedParameterSql(String sql, DatabaseType databaseType) {
		requireNonNull(sql);
		requireNonNull(databaseType);
		boolean mysql = databaseType == DatabaseType.MYSQL || databaseType == DatabaseType.MARIA_DB;
		boolean postgres = databaseType == DatabaseType.POSTGRESQL;
		boolean duckDb = databaseType == DatabaseType.DUCK_DB;
		boolean sqlite = databaseType == DatabaseType.SQLITE;
		boolean oracle = databaseType == DatabaseType.ORACLE;
		OracleJsonScope jsonScope = null;
		boolean nestedComments = postgres || duckDb || databaseType == DatabaseType.SQL_SERVER;
		boolean bracketIdentifiers = sqlite || databaseType == DatabaseType.SQL_SERVER;
		boolean dollarQuotes = postgres || duckDb || databaseType == DatabaseType.GENERIC;
		// PostgreSQL/DuckDB SQL PREPARE can use native parameters in the prepared command.
		// Such a command is safe to pass through when Pyranid itself binds no slots.
		int nativeMarkerIndex = -1;

		List<String> sqlFragments = new ArrayList<>();
		StringBuilder sqlFragment = new StringBuilder(sql.length());
		List<String> parameterNames = new ArrayList<>();

		boolean inSingleQuote = false;
		boolean inSingleQuoteEscapesBackslash = false;
		int singleQuoteStartIndex = -1;
		boolean inDoubleQuote = false;
		int doubleQuoteStartIndex = -1;
		boolean inBacktickQuote = false;
		int backtickQuoteStartIndex = -1;
		boolean inBracketQuote = false;
		int bracketQuoteStartIndex = -1;
		boolean inLineComment = false;
		int blockCommentDepth = 0;
		int blockCommentStartIndex = -1;
		String dollarQuoteDelimiter = null;
		int dollarQuoteStartIndex = -1;
		Character oracleQuoteClosingDelimiter = null;
		int oracleQuoteStartIndex = -1;
		int previousMeaningfulIndex = -1;
		PostgresOperatorPart postgresOperatorPart = null;
		int postgresIdentifierEnd = -1;
		PostgresBracket postgresBracket = null;
		int postgresWordPrefix = -1;

		for (int i = 0; i < sql.length(); ) {
			if (oracleQuoteClosingDelimiter != null) {
				char c = sql.charAt(i);
				sqlFragment.append(c);

				if (c == oracleQuoteClosingDelimiter && i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
					sqlFragment.append('\'');
					i += 2;
					oracleQuoteClosingDelimiter = null;
					oracleQuoteStartIndex = -1;
					previousMeaningfulIndex = i - 1;
				} else {
					++i;
				}

				continue;
			}

			if (dollarQuoteDelimiter != null) {
				if (sql.startsWith(dollarQuoteDelimiter, i)) {
					sqlFragment.append(dollarQuoteDelimiter);
					previousMeaningfulIndex = i + dollarQuoteDelimiter.length() - 1;
					i += dollarQuoteDelimiter.length();
					dollarQuoteDelimiter = null;
					dollarQuoteStartIndex = -1;
				} else {
					sqlFragment.append(sql.charAt(i));
					++i;
				}

				continue;
			}

			char c = sql.charAt(i);

			if (inLineComment) {
				sqlFragment.append(c);
				++i;

				if (c == '\n' || (c == '\r' && !sqlite))
					inLineComment = false;

				continue;
			}

			if (blockCommentDepth > 0) {
				if (c == '/' && i + 1 < sql.length() && sql.charAt(i + 1) == '*'
						&& nestedComments) {
					sqlFragment.append("/*");
					i += 2;
					++blockCommentDepth;
				} else if (c == '*' && i + 1 < sql.length() && sql.charAt(i + 1) == '/') {
					sqlFragment.append("*/");
					i += 2;
					--blockCommentDepth;
					if (blockCommentDepth == 0)
						blockCommentStartIndex = -1;
				} else {
					sqlFragment.append(c);
					++i;
				}

				continue;
			}

			if (inSingleQuote) {
				sqlFragment.append(c);

				if (inSingleQuoteEscapesBackslash && c == '\\' && i + 1 < sql.length()) {
					sqlFragment.append(sql.charAt(i + 1));
					i += 2;
					continue;
				}

				if (c == '\'') {
					// Escaped quote: ''
					if (i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
						sqlFragment.append('\'');
						i += 2;
						continue;
					}

					if (jsonScope != null && jsonScope.object && singleQuoteStartIndex == jsonScope.memberStart
							&& sql.charAt(singleQuoteStartIndex) == '\'')
						jsonScope.literalKeyEnd = i;
					inSingleQuote = false;
					inSingleQuoteEscapesBackslash = false;
					singleQuoteStartIndex = -1;
					previousMeaningfulIndex = i;
				}

				++i;
				continue;
			}

			if (inDoubleQuote) {
				sqlFragment.append(c);

				if (mysql && c == '\\' && i + 1 < sql.length()) {
					sqlFragment.append(sql.charAt(i + 1));
					i += 2;
					continue;
				}

				if (c == '"') {
					// Escaped quote: ""
					if (i + 1 < sql.length() && sql.charAt(i + 1) == '"') {
						sqlFragment.append('"');
						i += 2;
						continue;
					}

					inDoubleQuote = false;
					doubleQuoteStartIndex = -1;
					previousMeaningfulIndex = i;
				}

				++i;
				continue;
			}

			if (inBacktickQuote) {
				sqlFragment.append(c);

				if (c == '`') {
					inBacktickQuote = false;
					backtickQuoteStartIndex = -1;
					previousMeaningfulIndex = i;
				}

				++i;
				continue;
			}

			if (inBracketQuote) {
				sqlFragment.append(c);

				if (c == ']' && i + 1 < sql.length() && sql.charAt(i + 1) == ']') {
					sqlFragment.append(']');
					i += 2;
					continue;
				}

				if (c == ']') {
					inBracketQuote = false;
					bracketQuoteStartIndex = -1;
					previousMeaningfulIndex = i;
				}

				++i;
				continue;
			}

			// Not inside string/comment
			if (mysql && c == '#') {
				sqlFragment.append(c);
				++i;
				inLineComment = true;
				continue;
			}

			if (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-'
					&& (!mysql || i + 2 == sql.length() || sql.charAt(i + 2) <= ' ' || sql.charAt(i + 2) == 0x7f)) {
				sqlFragment.append("--");
				i += 2;
				inLineComment = true;
				continue;
			}

			if (c == '/' && i + 1 < sql.length() && sql.charAt(i + 1) == '*') {
				sqlFragment.append("/*");
				i += 2;
				blockCommentDepth = 1;
				blockCommentStartIndex = i - 2;
				continue;
			}

			// Keep the token before the current word, including across comments on either side of a dot.
			if (postgres && Character.isJavaIdentifierPart(c) && !isIdentifierContinuation(sql, i)) {
				postgresWordPrefix = previousMeaningfulIndex;
				if (postgresBracket != null && postgresBracket.parens == 0 && !qualifiedOrBoundWord(sql, postgresWordPrefix)) {
					if ((c == 'C' || c == 'c') && postgresWordStartsAt(sql, i, "CASE")) ++postgresBracket.caseDepth;
					else if ((c == 'E' || c == 'e') && postgresBracket.caseDepth > 0 && postgresWordStartsAt(sql, i, "END"))
						--postgresBracket.caseDepth;
				}
			}

			// In OPERATOR(schema.symbol), only the operator name may contain a literal question mark.
			boolean qualifiedOperatorOperand = postgresOperatorPart == PostgresOperatorPart.OPERAND;
			if (postgresOperatorPart != null && i > postgresIdentifierEnd && !Character.isWhitespace(c)) {
				switch (postgresOperatorPart) {
					case OPERAND -> {
						if (c == '?') throw positionalParameterException(sql);
						postgresOperatorPart = null;
					}
					case CLOSE -> postgresOperatorPart = c == ')' ? PostgresOperatorPart.OPERAND : null;
					case DOT -> postgresOperatorPart = c == '.' ? PostgresOperatorPart.NAME : null;
					case SCHEMA, NAME -> {
						int end = appendPostgresOperator(sql, i, sqlFragment, postgresOperatorPart == PostgresOperatorPart.NAME,
								postgresBracket != null);
						if (end > i) {
							previousMeaningfulIndex = end - 1;
							i = end;
							postgresOperatorPart = PostgresOperatorPart.CLOSE;
							continue;
						}
						// A function may also be named operator. Its arguments, including E'...' and dollar
						// quotes, still go through the ordinary scanner.
						postgresIdentifierEnd = postgresIdentifierPrefixEnd(sql, i);
						postgresOperatorPart = postgresIdentifierEnd >= i ? PostgresOperatorPart.DOT : null;
					}
				}
			}
			if (postgres && c == '(' && !qualifiedOrBoundWord(sql, postgresWordPrefix)
					&& postgresKeywordEndsAt(sql, previousMeaningfulIndex, "OPERATOR"))
				postgresOperatorPart = PostgresOperatorPart.SCHEMA;

			if ((c == 'U' || c == 'u') && !isIdentifierContinuation(sql, i)
					&& i + 2 < sql.length() && sql.charAt(i + 1) == '&' && sql.charAt(i + 2) == '\'') {
				inSingleQuote = true;
				inSingleQuoteEscapesBackslash = true;
				singleQuoteStartIndex = i;
				sqlFragment.append(c).append("&'");
				i += 3;
				continue;
			}

			if ((c == 'E' || c == 'e') && !isIdentifierContinuation(sql, i)
					&& i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
				inSingleQuote = true;
				inSingleQuoteEscapesBackslash = true;
				singleQuoteStartIndex = i;
				sqlFragment.append(c).append('\'');
				i += 2;
				continue;
			}

			if ((c == 'Q' || c == 'q') && (!isIdentifierContinuation(sql, i)
					|| i > 0 && (sql.charAt(i - 1) == 'N' || sql.charAt(i - 1) == 'n') && !isIdentifierContinuation(sql, i - 1))
					&& i + 2 < sql.length() && sql.charAt(i + 1) == '\''
					&& !Character.isWhitespace(sql.charAt(i + 2)) && sql.charAt(i + 2) != '\'') {
				char openingDelimiter = sql.charAt(i + 2);
				oracleQuoteClosingDelimiter = oracleQuoteClosingDelimiter(openingDelimiter);
				oracleQuoteStartIndex = i;
				sqlFragment.append(c).append('\'').append(openingDelimiter);
				i += 3;
				continue;
			}

			if (c == '\'') {
				inSingleQuote = true;
				inSingleQuoteEscapesBackslash = mysql;
				singleQuoteStartIndex = i;
				sqlFragment.append(c);
				++i;
				continue;
			}

			if (c == '"') {
				inDoubleQuote = true;
				doubleQuoteStartIndex = i;
				sqlFragment.append(c);
				++i;
				continue;
			}

			if (c == '`') {
				inBacktickQuote = true;
				backtickQuoteStartIndex = i;
				sqlFragment.append(c);
				++i;
				continue;
			}

			if (oracle && (jsonScope != null || c == '(' || c == '{' || c == '[')) {
				jsonScope = OracleJsonScope.track(sql, i, previousMeaningfulIndex, jsonScope);
				if (c == ':' && jsonScope != null && jsonScope.endsKey(sql, previousMeaningfulIndex)) {
					jsonScope.inValue = true;
					// ojdbc can read a colon after an expression or a JDBC placeholder as a bind.
					boolean plainLiteral = jsonScope.keepLiteralColon && previousMeaningfulIndex == jsonScope.literalKeyEnd
							&& nextNonWhitespaceIndex(sql, previousMeaningfulIndex + 1) == i;
					sqlFragment.append(plainLiteral ? ":" : " VALUE ");
					previousMeaningfulIndex = i;
					++i;
					continue;
				}
			}

			if (c == '[' && !duckDb && jsonScope == null) {
				if (postgres) {
					boolean qualifiedOrBound = previousMeaningfulIndex >= 0 && Character.isJavaIdentifierPart(sql.charAt(previousMeaningfulIndex))
							&& qualifiedOrBoundWord(sql, postgresWordPrefix);
					boolean constructor = !qualifiedOrBound && postgresKeywordEndsAt(sql, previousMeaningfulIndex, "ARRAY");
					boolean subscript = !constructor && (qualifiedOrBound || isBracketSubscriptAfter(sql, previousMeaningfulIndex));
					// Inside a multidimensional ARRAY, brackets after '[' or ',' start another constructor.
					if (constructor || subscript || postgresBracket != null && postgresBracket.constructor) {
						postgresBracket = new PostgresBracket(postgresBracket, !subscript);
					} else {
						inBracketQuote = true;
					}
				} else {
					inBracketQuote = bracketIdentifiers || !isBracketSubscriptAfter(sql, previousNonWhitespaceIndex(sql, i - 1));
				}
				if (inBracketQuote) {
					bracketQuoteStartIndex = i;
					sqlFragment.append(c);
					++i;
					continue;
				}
			} else if (postgresBracket != null) {
				if (c == ']') postgresBracket = postgresBracket.parent;
				else if (c == '(') ++postgresBracket.parens;
				else if (c == ')') --postgresBracket.parens;
			}

			if (dollarQuotes && c == '$' && !isIdentifierContinuation(sql, i)) {
				String delimiter = parseDollarQuoteDelimiter(sql, i);

				if (delimiter != null) {
					sqlFragment.append(delimiter);
					i += delimiter.length();
					dollarQuoteDelimiter = delimiter;
					dollarQuoteStartIndex = i - delimiter.length();
					continue;
				}
			}

			if ((c == '$' || c == '@' || c == ':' || c == '#') && i + 1 < sql.length()) {
				char next = sql.charAt(i + 1);
				boolean digit = next >= '0' && next <= '9';
				boolean dollarMarker = c == '$' && !isIdentifierContinuation(sql, i);
				if (sqlite && isSqliteNativeMarker(c, next, dollarMarker))
					throw nativeParameterException(sql, i);
				if (oracle && c == ':' && digit)
					throw nativeParameterException(sql, i);
				if (dollarMarker && ((postgres && digit) || (duckDb && (digit || Character.isJavaIdentifierStart(next)))))
					nativeMarkerIndex = i;
			}

			if (c == '?') {
				boolean alreadyEscapedOperator = i + 1 < sql.length() && sql.charAt(i + 1) == '?';
				if (postgres && isAllowedQuestionMarkOperator(sql, alreadyEscapedOperator ? i + 1 : i, previousMeaningfulIndex)) {
					// pgjdbc requires each SQL operator question mark to be escaped exactly once.
					sqlFragment.append("??");
					i += alreadyEscapedOperator ? 2 : 1;
					previousMeaningfulIndex = i - 1;
					continue;
				}

				throw positionalParameterException(sql);
			}

			if (c == ':' && i + 1 < sql.length() && sql.charAt(i + 1) == ':') {
				// Postgres type-cast operator (::), do not treat second ':' as a parameter prefix.
				sqlFragment.append("::");
				i += 2;
				continue;
			}

			if (c == ':' && postgresBracket != null && !qualifiedOperatorOperand
					&& postgresBracket.isSliceSeparator(sql, i, previousMeaningfulIndex, postgresWordPrefix)) {
				postgresBracket.inUpperBound = true;
				sqlFragment.append(c);
				previousMeaningfulIndex = i;
				++i;
				continue;
			}

			if (c == ':' && i + 1 < sql.length() && Character.isJavaIdentifierStart(sql.charAt(i + 1))) {
				int nameStartIndex = i + 1;
				int nameEndIndex = nameStartIndex + 1;

				while (nameEndIndex < sql.length() && Character.isJavaIdentifierPart(sql.charAt(nameEndIndex)))
					++nameEndIndex;

				String parameterName = sql.substring(nameStartIndex, nameEndIndex);
				parameterNames.add(parameterName);
				sqlFragments.add(sqlFragment.toString());
				sqlFragment.setLength(0);
				postgresWordPrefix = i;
				i = nameEndIndex;
				previousMeaningfulIndex = nameEndIndex - 1;
				continue;
			}

			sqlFragment.append(c);
			if (!Character.isWhitespace(c))
				previousMeaningfulIndex = i;
			++i;
		}

		validateParserTerminalState(sql, inSingleQuote, singleQuoteStartIndex, inDoubleQuote, doubleQuoteStartIndex,
				inBacktickQuote, backtickQuoteStartIndex, inBracketQuote, bracketQuoteStartIndex,
				blockCommentDepth, blockCommentStartIndex, dollarQuoteDelimiter, dollarQuoteStartIndex,
				oracleQuoteClosingDelimiter, oracleQuoteStartIndex);

		sqlFragments.add(sqlFragment.toString());

		if (nativeMarkerIndex >= 0 && !parameterNames.isEmpty())
			throw nativeParameterException(sql, nativeMarkerIndex);
		return new ParsedSql(sqlFragments, parameterNames);
	}

	/** A PostgreSQL array constructor contains expressions; a subscript also admits one slice separator. */
	private static final class PostgresBracket {
		private final @Nullable PostgresBracket parent;
		private final boolean constructor;
		private int parens;
		private int caseDepth;
		private boolean inUpperBound;

		private PostgresBracket(@Nullable PostgresBracket parent, boolean constructor) {
			this.parent = parent;
			this.constructor = constructor;
		}

		private boolean isSliceSeparator(String sql, int colon, int previous, int beforeWord) {
			if (this.constructor || this.parens != 0 || this.caseDepth != 0 || this.inUpperBound) return false;
			char last = sql.charAt(previous);
			// [:index] is a named index. PostgreSQL's omitted lower bound can be written [: upper].
			if (last == '[') return colon + 1 == sql.length() || !Character.isJavaIdentifierStart(sql.charAt(colon + 1));
			if (last == ')' || last == ']' || last == '\'' || last == '"') return true;
			String word = keywordBefore(sql, previous);
			if (word == null) return false;
			if (qualifiedOrBoundWord(sql, beforeWord)) return true;
			// A keyword can be an identifier in operand position, e.g. items[zone:hi].
			if ("NOT".equals(word)) return false;
			if (beforeWord >= 0 && "[+-*/%<>=~!@#^&|".indexOf(sql.charAt(beforeWord)) >= 0) return true;
			if ("ZONE".equals(word)) return !postgresKeywordEndsAt(sql, beforeWord, "TIME");
			if ("SYMMETRIC".equals(word) || "ASYMMETRIC".equals(word))
				return !postgresKeywordEndsAt(sql, beforeWord, "BETWEEN");
			return !SLICE_OPERAND_PREFIXES.contains(word);
		}

		private static final Set<String> SLICE_OPERAND_PREFIXES = Set.of("AND", "OR", "IS", "LIKE", "ILIKE", "BETWEEN", "FROM", "TO", "ESCAPE", "OVERLAPS");
	}

	/** Only the top level of an Oracle JSON object member admits a colon as a separator. */
	private static final class OracleJsonScope {
		private final @Nullable OracleJsonScope parent;
		private final char close;
		private final boolean object;
		private final boolean keepLiteralColon;
		private int literalKeyEnd = -1;
		private int memberStart;
		private int keyPrefixEnd = -1;
		private boolean inValue;
		private int caseDepth;

		private OracleJsonScope(@Nullable OracleJsonScope parent, char close, boolean object, boolean keepLiteralColon, int start) {
			this.parent = parent;
			this.close = close;
			this.object = object;
			this.keepLiteralColon = keepLiteralColon;
			this.memberStart = start;
		}

		static @Nullable OracleJsonScope track(String sql, int i, int previous, @Nullable OracleJsonScope scope) {
			char c = sql.charAt(i);
			if (c == '(' || c == '{' || c == '[') {
				boolean objectFunction = c == '(' && wordEndsAt(sql, previous, "JSON_OBJECT");
				boolean jsonPrefix = c != '(' && wordEndsAt(sql, previous, "JSON");
				boolean arrayFunction = c == '(' && wordEndsAt(sql, previous, "JSON_ARRAY");
				if (objectFunction || jsonPrefix || arrayFunction || scope != null) {
					boolean object = objectFunction || c == '{';
					// ojdbc recognizes plain quoted keys in JSON_OBJECT and JSON{...}/JSON[...].
					// A bare object inside an ordinary function such as JSON_ARRAY needs VALUE.
					boolean keepLiteralColon = objectFunction || jsonPrefix
							? nextNonWhitespaceIndex(sql, previous + 1) == i
							: c != '(' && scope != null && scope.keepLiteralColon;
					char close = c == '(' ? ')' : c == '{' ? '}' : ']';
					return new OracleJsonScope(scope, close, object, keepLiteralColon, object ? nextNonWhitespaceIndex(sql, i + 1) : i + 1);
				}
			}
			if (scope == null)
				return null;
			if (c == scope.close)
				return scope.parent;
			if (scope.object) {
				if (c == ',') {
					scope.memberStart = nextNonWhitespaceIndex(sql, i + 1);
					scope.inValue = false;
					scope.caseDepth = 0;
				} else if (!scope.inValue) {
					if ((c == 'k' || c == 'K') && previous < scope.memberStart && wordAt(sql, i, "KEY"))
						scope.keyPrefixEnd = i + 2;
					else if ((c == 'c' || c == 'C') && wordAt(sql, i, "CASE"))
						++scope.caseDepth;
					else if ((c == 'e' || c == 'E') && scope.caseDepth > 0 && wordAt(sql, i, "END"))
						--scope.caseDepth;
					else if ((c == 'v' || c == 'V') && wordAt(sql, i, "VALUE") && scope.endsKey(sql, previous))
						scope.inValue = true;
				}
			}
			return scope;
		}

		private boolean endsKey(String sql, int last) {
			if (!object || inValue || caseDepth != 0 || last < memberStart)
				return false;
			char c = sql.charAt(last);
			return c == '\'' || c == '"' || c == ')' || c == '}' || c == ']'
					|| isWordCharacter(c) && last != keyPrefixEnd;
		}

		private static boolean wordEndsAt(String sql, int last, String word) {
			return wordAt(sql, last + 1 - word.length(), word);
		}

		private static boolean wordAt(String sql, int start, String word) {
			int end = start + word.length();
			return start >= 0 && sql.regionMatches(true, start, word, 0, word.length())
					&& (start == 0 || !isWordCharacter(sql.charAt(start - 1)))
					&& (end == sql.length() || !isWordCharacter(sql.charAt(end)));
		}

		private static boolean isWordCharacter(char c) {
			return Character.isJavaIdentifierPart(c) || c == '#';
		}
	}

	/** SQLite's native variable names can start with a digit or any non-ASCII character. */
	private static boolean isSqliteNativeMarker(char prefix, char next, boolean dollarMarker) {
		boolean nameCharacter = next >= 0x80 || next == '_' || next == '$'
				|| next >= 'a' && next <= 'z' || next >= 'A' && next <= 'Z' || next >= '0' && next <= '9';
		return nameCharacter && (dollarMarker || prefix == '@' || prefix == '#'
				|| prefix == ':' && !Character.isJavaIdentifierStart(next));
	}

	private static IllegalArgumentException nativeParameterException(String sql, int index) {
		return new IllegalArgumentException(format("Native parameter at offset %d cannot be bound by Pyranid. Use :name and Query#bind. SQL: %s", index, sql));
	}

	private static IllegalArgumentException positionalParameterException(@NonNull String sql) {
		requireNonNull(sql);
		return new IllegalArgumentException(format("Positional parameters ('?') are not supported. Use named parameters (e.g. ':id') and %s#bind. SQL: %s",
				Query.class.getSimpleName(), sql));
	}

	private static char oracleQuoteClosingDelimiter(char openingDelimiter) {
		return switch (openingDelimiter) {
			case '[' -> ']';
			case '{' -> '}';
			case '(' -> ')';
			case '<' -> '>';
			default -> openingDelimiter;
		};
	}

	@Nullable
	private static String parseDollarQuoteDelimiter(@NonNull String sql,
																									int startIndex) {
		requireNonNull(sql);

		if (startIndex < 0 || startIndex >= sql.length())
			return null;

		if (sql.charAt(startIndex) != '$')
			return null;

		int i = startIndex + 1;

		if (i >= sql.length())
			return null;

		char firstTagCharacter = sql.charAt(i);

		if (firstTagCharacter == '$')
			return "$$";

		if (!isDollarQuoteTagStart(firstTagCharacter))
			return null;

		++i;

		while (i < sql.length()) {
			char c = sql.charAt(i);

			if (c == '$')
				return sql.substring(startIndex, i + 1);

			if (!isDollarQuoteTagPart(c))
				return null;

			++i;
		}

		return null;
	}

	private static boolean isDollarQuoteTagStart(char character) {
		return Character.isLetter(character) || character == '_';
	}

	private static boolean isDollarQuoteTagPart(char character) {
		return Character.isLetterOrDigit(character) || character == '_';
	}

	private static boolean isIdentifierContinuation(@NonNull String sql,
																								 int startIndex) {
		requireNonNull(sql);

		if (startIndex <= 0)
			return false;

		char previous = sql.charAt(startIndex - 1);
		return previous >= 0x80 || Character.isJavaIdentifierPart(previous);
	}

	private static int previousNonWhitespaceIndex(String sql, int i) {
		while (i >= 0 && Character.isWhitespace(sql.charAt(i))) --i;
		return i;
	}

	private static boolean isBracketSubscriptAfter(String sql, int previousIndex) {
		if (previousIndex < 0)
			return false;

		char previousChar = sql.charAt(previousIndex);
		if (Character.isJavaIdentifierPart(previousChar)) {
			int tokenStartIndex = previousIndex;

			while (tokenStartIndex > 0 && Character.isJavaIdentifierPart(sql.charAt(tokenStartIndex - 1)))
				--tokenStartIndex;

			String previousToken = sql.substring(tokenStartIndex, previousIndex + 1).toUpperCase(Locale.ROOT);
			return !BRACKET_IDENTIFIER_CONTEXT_KEYWORDS.contains(previousToken);
		}

		return previousChar == ')'
				|| previousChar == ']'
				|| previousChar == '"';
	}

	private static void validateParserTerminalState(@NonNull String sql,
																									boolean inSingleQuote,
																									int singleQuoteStartIndex,
																									boolean inDoubleQuote,
																									int doubleQuoteStartIndex,
																									boolean inBacktickQuote,
																									int backtickQuoteStartIndex,
																									boolean inBracketQuote,
																									int bracketQuoteStartIndex,
																									int blockCommentDepth,
																									int blockCommentStartIndex,
																														@Nullable String dollarQuoteDelimiter,
																														int dollarQuoteStartIndex,
																														@Nullable Character oracleQuoteClosingDelimiter,
																														int oracleQuoteStartIndex) {
		requireNonNull(sql);

		if (inSingleQuote)
			throw unterminatedSqlConstructException("single-quoted string", singleQuoteStartIndex, sql);
		if (inDoubleQuote)
			throw unterminatedSqlConstructException("double-quoted identifier", doubleQuoteStartIndex, sql);
		if (inBacktickQuote)
			throw unterminatedSqlConstructException("backtick-quoted identifier", backtickQuoteStartIndex, sql);
		if (inBracketQuote)
			throw unterminatedSqlConstructException("bracket-quoted identifier", bracketQuoteStartIndex, sql);
		if (blockCommentDepth > 0)
			throw unterminatedSqlConstructException("block comment", blockCommentStartIndex, sql);
		if (dollarQuoteDelimiter != null)
			throw unterminatedSqlConstructException(format("dollar-quoted string %s", dollarQuoteDelimiter), dollarQuoteStartIndex, sql);
		if (oracleQuoteClosingDelimiter != null)
			throw unterminatedSqlConstructException("Oracle alternative-quoted string", oracleQuoteStartIndex, sql);
	}

	@NonNull
	private static IllegalArgumentException unterminatedSqlConstructException(@NonNull String construct,
																																			 int startIndex,
																																			 @NonNull String sql) {
		requireNonNull(construct);
		requireNonNull(sql);
		return new IllegalArgumentException(format("Unterminated %s starting at index %s. SQL: %s", construct, startIndex, sql));
	}

	@NonNull
	private static final Set<@NonNull String> QUESTION_MARK_PREFIX_KEYWORDS = Set.of(
			"SELECT", "WHERE", "AND", "OR", "ON", "HAVING", "WHEN", "THEN", "ELSE", "IN",
			"VALUES", "SET", "RETURNING", "USING", "LIKE", "BETWEEN", "IS", "NOT", "NULL",
			"JOIN", "FROM"
	);

	@NonNull
	private static final Set<@NonNull String> BRACKET_IDENTIFIER_CONTEXT_KEYWORDS = Set.of(
			"SELECT", "FROM", "JOIN", "AS", "INTO", "UPDATE", "TABLE", "BY", "ORDER", "GROUP", "SET"
	);

	@NonNull
	private static final Set<@NonNull String> QUESTION_MARK_SUFFIX_KEYWORDS = Set.of(
			"FROM", "WHERE", "AND", "OR", "GROUP", "ORDER", "HAVING", "LIMIT", "OFFSET",
			"UNION", "EXCEPT", "INTERSECT", "RETURNING", "JOIN", "ON"
	);

	private static boolean isAllowedQuestionMarkOperator(@NonNull String sql,
																											 int questionMarkIndex,
																											 int previousMeaningfulIndex) {
		requireNonNull(sql);

		int previousIndex = previousMeaningfulIndex;
		int nextIndex = nextNonWhitespaceIndex(sql, questionMarkIndex + 1);

		if (previousIndex < 0 || nextIndex < 0)
			return false;

		char previousChar = sql.charAt(previousIndex);
		char nextChar = sql.charAt(nextIndex);

		if (isOperatorBeforeQuestionMark(previousChar))
			return false;

		if (isTerminatorAfterQuestionMark(nextChar))
			return false;

		if (questionMarkIndex + 1 < sql.length()) {
			char immediateNextChar = sql.charAt(questionMarkIndex + 1);
			if (immediateNextChar == '|' || immediateNextChar == '&') {
				if (questionMarkIndex + 2 < sql.length() && sql.charAt(questionMarkIndex + 2) == immediateNextChar)
					return false;

				String previousKeyword = keywordBefore(sql, previousIndex);
				if (previousKeyword != null && QUESTION_MARK_PREFIX_KEYWORDS.contains(previousKeyword)
						&& !isNamedParameterKeywordBefore(sql, previousIndex, previousKeyword))
					return false;

				String nextKeyword = keywordAfter(sql, nextIndex);
				if (nextKeyword != null && QUESTION_MARK_SUFFIX_KEYWORDS.contains(nextKeyword))
					return false;

				return true;
			}
		}

		String previousKeyword = keywordBefore(sql, previousIndex);
		if (previousKeyword != null && QUESTION_MARK_PREFIX_KEYWORDS.contains(previousKeyword)
				&& !isNamedParameterKeywordBefore(sql, previousIndex, previousKeyword))
			return false;

		String nextKeyword = keywordAfter(sql, nextIndex);
		if (nextKeyword != null && QUESTION_MARK_SUFFIX_KEYWORDS.contains(nextKeyword))
			return false;

		return true;
	}

	private static boolean isOperatorBeforeQuestionMark(char c) {
		return switch (c) {
			case '=', '<', '>', '!', '+', '-', '*', '/', '%', ',', '(' -> true;
			default -> false;
		};
	}

	private enum PostgresOperatorPart { SCHEMA, DOT, NAME, CLOSE, OPERAND }

	private static boolean qualifiedOrBoundWord(String sql, int prefix) {
		return prefix >= 0 && (sql.charAt(prefix) == '.' || sql.charAt(prefix) == ':');
	}

	private static boolean postgresWordStartsAt(String sql, int start, String word) {
		int end = start + word.length();
		return sql.regionMatches(true, start, word, 0, word.length())
				&& (end == sql.length() || !isIdentifierContinuation(sql, end + 1));
	}

	private static boolean postgresKeywordEndsAt(String sql, int last, String keyword) {
		int start = last + 1 - keyword.length();
		return sql.regionMatches(true, start, keyword, 0, keyword.length()) && !isIdentifierContinuation(sql, start);
	}

	private static int postgresIdentifierPrefixEnd(String sql, int start) {
		char c = sql.charAt(start);
		if (c == '"') return start; // The quoted-identifier scanner consumes the rest.
		if ((c == 'u' || c == 'U') && sql.startsWith("&\"", start + 1)) return start + 2;
		if (c != '_' && c < 0x80 && !Character.isLetter(c)) return -1;
		int end = start;
		while (end + 1 < sql.length() && isIdentifierContinuation(sql, end + 2))
			++end;
		return end;
	}

	private static int appendPostgresOperator(String sql, int start, StringBuilder fragment, boolean qualified, boolean inBracket) {
		int end = start;
		boolean hasQuestionMark = false;
		while (end < sql.length() && "+-*/<>=~!@#%^&|`?".indexOf(sql.charAt(end)) >= 0
				&& !sql.startsWith("/*", end) && !sql.startsWith("--", end)) {
			if (sql.charAt(end++) == '?') hasQuestionMark = true;
		}
		if (end == start || (hasQuestionMark ? !qualified : !inBracket)) return start;
		if (!hasQuestionMark) {
			fragment.append(sql, start, end);
			return end;
		}

		for (int i = start; i < end; ++i) {
			char c = sql.charAt(i);
			if (c == '?') {
				if (i + 1 < end && sql.charAt(i + 1) == '?') ++i;
				fragment.append('?');
			}
			fragment.append(c);
		}
		return end;
	}

	private static boolean isTerminatorAfterQuestionMark(char c) {
		return switch (c) {
			case ')', ',', ';' -> true;
			default -> false;
		};
	}

	private static int nextNonWhitespaceIndex(@NonNull String sql,
																						int startIndex) {
		for (int i = startIndex; i < sql.length(); i++)
			if (!Character.isWhitespace(sql.charAt(i)))
				return i;
		return -1;
	}

	@Nullable
	private static String keywordBefore(@NonNull String sql,
																			int index) {
		char c = sql.charAt(index);
		if (!Character.isJavaIdentifierPart(c))
			return null;

		int endIndex = index + 1;
		int startIndex = index;
		while (startIndex >= 0 && Character.isJavaIdentifierPart(sql.charAt(startIndex)))
			--startIndex;

		return sql.substring(startIndex + 1, endIndex).toUpperCase(Locale.ROOT);
	}

	private static boolean isNamedParameterKeywordBefore(@NonNull String sql,
																											 int keywordEndIndex,
																											 @NonNull String keyword) {
		requireNonNull(sql);
		requireNonNull(keyword);

		int startIndex = keywordEndIndex - keyword.length() + 1;
		return startIndex > 0 && sql.charAt(startIndex - 1) == ':';
	}

	@Nullable
	private static String keywordAfter(@NonNull String sql,
																		 int index) {
		char c = sql.charAt(index);
		if (!Character.isJavaIdentifierPart(c))
			return null;

		int endIndex = index + 1;
		while (endIndex < sql.length() && Character.isJavaIdentifierPart(sql.charAt(endIndex)))
			++endIndex;

		return sql.substring(index, endIndex).toUpperCase(Locale.ROOT);
	}

}
