/*
 * Copyright (C) 2023 Google Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package com.google.cloud.flink.bigquery.table.restrictions;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.Expression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.NestedFieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionDefinition;

import com.google.cloud.flink.bigquery.common.utils.DateTimeFormatterPatterns;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Utility class to transform a Flink {@link ResolvedExpression} in a string restriction that can be
 * send to BigQuery as a row restriction. Heavily based in the Iceberg expression translation
 * implementation.
 */
@Internal
public class BigQueryRestriction {

    private BigQueryRestriction() {}

    private static final Pattern STARTS_WITH_PATTERN = Pattern.compile("([^%]+)%");

    private static final DateTimeFormatter LOCAL_DATE_TIME_FORMATTER =
            DateTimeFormatterPatterns.DATETIME_OUTPUT_FORMATTER;

    private static final DateTimeFormatter LOCAL_TIME_FORMATTER =
            DateTimeFormatterPatterns.TIME_OUTPUT_FORMATTER;

    private static final DateTimeFormatter INSTANT_FORMATTER =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'", Locale.ROOT)
                    .withZone(ZoneOffset.UTC);

    /** Represents the possible BQ expressions supported for the correspondent flink ones. */
    enum Operation {
        EQ,
        NOT_EQ,
        GT,
        GT_EQ,
        LT,
        LT_EQ,
        IS_NULL,
        NOT_NULL,
        AND,
        OR,
        NOT,
        STARTS_WITH
    }

    private static final Map<FunctionDefinition, Operation> FILTERS = initializeOperationMapper();

    private static Map<FunctionDefinition, Operation> initializeOperationMapper() {
        Map<FunctionDefinition, Operation> mapping = new HashMap<>();

        mapping.put(BuiltInFunctionDefinitions.EQUALS, Operation.EQ);
        mapping.put(BuiltInFunctionDefinitions.NOT_EQUALS, Operation.NOT_EQ);
        mapping.put(BuiltInFunctionDefinitions.GREATER_THAN, Operation.GT);
        mapping.put(BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, Operation.GT_EQ);
        mapping.put(BuiltInFunctionDefinitions.LESS_THAN, Operation.LT);
        mapping.put(BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL, Operation.LT_EQ);
        mapping.put(BuiltInFunctionDefinitions.IS_NULL, Operation.IS_NULL);
        mapping.put(BuiltInFunctionDefinitions.IS_NOT_NULL, Operation.NOT_NULL);
        mapping.put(BuiltInFunctionDefinitions.AND, Operation.AND);
        mapping.put(BuiltInFunctionDefinitions.OR, Operation.OR);
        mapping.put(BuiltInFunctionDefinitions.NOT, Operation.NOT);
        mapping.put(BuiltInFunctionDefinitions.LIKE, Operation.STARTS_WITH);
        return mapping;
    }

    /**
     * Convert a flink expression into a BigQuery row restriction.
     *
     * <p>the BETWEEN, NOT_BETWEEN, IN expression will be converted by Flink automatically. the
     * BETWEEN will be converted to (GT_EQ AND LT_EQ), the NOT_BETWEEN will be converted to (LT_EQ
     * OR GT_EQ), the IN will be converted to OR, so we do not add the conversion here
     *
     * <p>Expressions whose top-level {@link FunctionDefinition} is not in the supported {@link
     * #FILTERS} map (e.g. {@code COALESCE}, {@code CASE}, {@code IF}, {@code CAST}) return {@link
     * Optional#empty()}. The caller ({@code BigQueryDynamicTableSource.applyFilters}) treats an
     * empty result as "rejected by BigQuery" and leaves the predicate as a remaining Flink Calc
     * filter, which is also why a sub-expression of {@code NOT} that is unsupported must short-
     * circuit to empty rather than throw: the {@code NOT} case recurses through {@code convert} and
     * any unmapped child function would otherwise crash job planning.
     *
     * @param flinkExpression the Flink expression
     * @return An {@link Optional} potentially containing the resolved row restriction for BigQuery.
     */
    public static Optional<String> convert(Expression flinkExpression) {
        if (!(flinkExpression instanceof CallExpression)) {
            return Optional.empty();
        }

        CallExpression call = (CallExpression) flinkExpression;
        Operation op = FILTERS.get(call.getFunctionDefinition());
        if (op == null) {
            // Need to check first if op is null, otherwise we will get an NPE trying to call
            // ordinal on
            // null. If unknown, we try to apply the filter on the Flink side.
            return Optional.empty();
        }
        switch (op) {
            case IS_NULL:
                return onlyChildColumnPath(call).map(field -> field + " IS NULL");

            case NOT_NULL:
                return onlyChildColumnPath(call).map(field -> "NOT " + field + " IS NULL");

            case LT:
                return convertOperationPartsWithItsSymbol("<", call);

            case LT_EQ:
                return convertOperationPartsWithItsSymbol("<=", call);

            case GT:
                return convertOperationPartsWithItsSymbol(">", call);

            case GT_EQ:
                return convertOperationPartsWithItsSymbol(">=", call);

            case EQ:
                return convertOperationPartsWithItsSymbol("=", call);

            case NOT_EQ:
                return convertOperationPartsWithItsSymbol("<>", call);

            case NOT:
                return onlyChildAs(call, CallExpression.class)
                        .flatMap(BigQueryRestriction::convert)
                        .map(field -> "NOT " + field);

            case AND:
                return convertLogicExpressionWithOperandsSymbol("AND", call);

            case OR:
                return convertLogicExpressionWithOperandsSymbol("OR", call);

            case STARTS_WITH:
                return convertLike(call);

            default:
                // Defensive check if there exists something in FILTERS we don't explicitly handle
                return Optional.empty();
        }
    }

    private static <T extends ResolvedExpression> Optional<T> onlyChildAs(
            CallExpression call, Class<T> expectedChildClass) {
        List<ResolvedExpression> children = call.getResolvedChildren();
        if (children.size() != 1) {
            return Optional.empty();
        }

        ResolvedExpression child = children.get(0);
        if (!expectedChildClass.isInstance(child)) {
            return Optional.empty();
        }

        return Optional.of(expectedChildClass.cast(child));
    }

    private static String quoteColumn(String name) {
        return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`";
    }

    private static Optional<String> convertLike(CallExpression call) {
        List<ResolvedExpression> args = call.getResolvedChildren();
        if (args.size() != 2) {
            return Optional.empty();
        }

        Expression left = args.get(0);
        Expression right = args.get(1);

        Optional<String> leftPath = toColumnPath(left);
        if (leftPath.isPresent() && right instanceof ValueLiteralExpression) {
            String name = leftPath.get();
            return ((ValueLiteralExpression) right)
                    .getValueAs(String.class)
                    .flatMap(
                            pattern -> {
                                Matcher matcher = STARTS_WITH_PATTERN.matcher(pattern);
                                // exclude special char of LIKE
                                // '_' is the wildcard of the SQL LIKE
                                if (!pattern.contains("_") && matcher.matches()) {
                                    // the prefix is a LIKE pattern inside a string literal:
                                    // escape the LIKE escape character, then the literal
                                    String prefix = matcher.group(1).replace("\\", "\\\\");
                                    return Optional.of(
                                            name + " LIKE " + addSingleQuotes(prefix + "%"));
                                }

                                return Optional.empty();
                            });
        }

        return Optional.empty();
    }

    /**
     * Resolves a top-level or nested field reference to a BigQuery column path.
     *
     * <p>Nested field references are returned as quoted dotted paths, e.g. {@code `address`.`city`}
     */
    private static Optional<String> toColumnPath(Expression expr) {
        if (expr instanceof FieldReferenceExpression) {
            return Optional.of(quoteColumn(((FieldReferenceExpression) expr).getName()));
        }
        if (expr instanceof NestedFieldReferenceExpression) {
            return Optional.of(
                    Arrays.stream(((NestedFieldReferenceExpression) expr).getFieldNames())
                            .map(BigQueryRestriction::quoteColumn)
                            .collect(Collectors.joining(".")));
        }
        return Optional.empty();
    }

    /**
     * Ensures that expression only contains singular 'child', then attempt to get appropriate field
     * reference path (nested or top-level).
     */
    private static Optional<String> onlyChildColumnPath(CallExpression call) {
        List<ResolvedExpression> children = call.getResolvedChildren();
        if (children.size() != 1) {
            return Optional.empty();
        }
        return toColumnPath(children.get(0));
    }

    private static Optional<String> convertLogicExpressionWithOperandsSymbol(
            String operandsSymbol, CallExpression call) {
        List<ResolvedExpression> args = call.getResolvedChildren();
        if (args == null || args.size() != 2) {
            return Optional.empty();
        }

        Optional<String> left = convert(args.get(0));
        Optional<String> right = convert(args.get(1));
        if (left.isPresent() && right.isPresent()) {
            return Optional.of(
                    String.format("(%s %s %s)", left.get(), operandsSymbol, right.get()));
        }

        return Optional.empty();
    }

    /** Returns a BigQuery string literal, escaping the characters that would end or change it. */
    private static String addSingleQuotes(String input) {
        StringBuilder literal = new StringBuilder(input.length() + 2).append('\'');
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            switch (c) {
                case '\\':
                    literal.append("\\\\");
                    break;
                case '\'':
                    literal.append("\\'");
                    break;
                case '\n':
                    literal.append("\\n");
                    break;
                case '\r':
                    literal.append("\\r");
                    break;
                default:
                    literal.append(c);
            }
        }
        return literal.append('\'').toString();
    }

    private static Optional<Object> convertLiteral(ValueLiteralExpression expression) {
        Optional<?> value =
                expression.getValueAs(
                        expression.getOutputDataType().getLogicalType().getDefaultConversion());
        return value.map(
                o -> {
                    if (o instanceof LocalDateTime) {
                        return addSingleQuotes(
                                ((LocalDateTime) o).format(LOCAL_DATE_TIME_FORMATTER));
                    } else if (o instanceof Instant) {
                        return addSingleQuotes(INSTANT_FORMATTER.format((Instant) o));
                    } else if (o instanceof LocalTime) {
                        return addSingleQuotes(((LocalTime) o).format(LOCAL_TIME_FORMATTER));
                    } else if (o instanceof LocalDate) {
                        return addSingleQuotes(((LocalDate) o).toString());
                    } else if (o instanceof String) {
                        return addSingleQuotes((String) o);
                    }

                    return o;
                });
    }

    private static Optional<String> convertOperationPartsWithItsSymbol(
            String operationSymbol, CallExpression call) {
        List<ResolvedExpression> args = call.getResolvedChildren();
        if (args.size() != 2) {
            return Optional.empty();
        }

        Expression left = args.get(0);
        Expression right = args.get(1);

        Optional<Object> leftOption = Optional.empty();
        Optional<Object> rightOption = Optional.empty();
        Optional<String> leftPath = toColumnPath(left);
        Optional<String> rightPath = toColumnPath(right);
        if (leftPath.isPresent() && right instanceof ValueLiteralExpression) {
            leftOption = Optional.of(leftPath.get());
            rightOption = convertLiteral((ValueLiteralExpression) right);
        } else if (left instanceof ValueLiteralExpression && rightPath.isPresent()) {
            leftOption = convertLiteral((ValueLiteralExpression) left);
            rightOption = Optional.of(rightPath.get());
        }

        if (leftOption.isPresent() && rightOption.isPresent()) {
            return Optional.of(
                    String.format(
                            "(%s %s %s)", leftOption.get(), operationSymbol, rightOption.get()));
        }

        return Optional.empty();
    }
}
