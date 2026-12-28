/*
 * Copyright 2026 PixelsDB.
 *
 * This file is part of Pixels, licensed under the GNU Affero General Public
 * License, version 3 or later. See LICENSE in the project root.
 */
package io.pixelsdb.pixels.nativequery.api;

import io.pixelsdb.pixels.nativequery.converter.CalciteToPixelsConverter;
import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;
import io.pixelsdb.pixels.nativequery.physical.NativePhysicalPlan;
import io.pixelsdb.pixels.nativequery.physical.NativePhysicalPlanner;

import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryResult;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryExecutor;
import io.pixelsdb.pixels.common.exception.MetadataException;
import io.pixelsdb.pixels.common.exception.TransException;
import io.pixelsdb.pixels.common.transaction.TransContext;
import io.pixelsdb.pixels.common.transaction.TransService;
import io.pixelsdb.pixels.parser.PixelsParser;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.config.Lex;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;

import java.util.Properties;
import java.io.IOException;

import static java.util.Objects.requireNonNull;

/**
 * Native SQL entry for EXPLAIN and batch execution.
 * The caller owns the supplied metadata service's lifecycle.
 */
public final class NativeQueryEntry
{
    private final MetadataService metadataService;

    public NativeQueryEntry(MetadataService metadataService)
    {
        this.metadataService = requireNonNull(metadataService, "metadataService is null");
    }

    /**
     * Parse and validate one read-only query using Pixels metadata.
     * Identifiers are case-insensitive; quoted identifiers use double quotes.
     * Parsing support is not a promise that a later execution backend supports SQL.
     */
    public RelNode planLogical(String schemaName, String sql) throws SqlParseException
    {
        return planRoot(schemaName, sql).rel;
    }

    /** Convert supported queries, rejecting unsupported nodes before execution. */
    public NativeQueryPlan planPixels(String schemaName, String sql) throws SqlParseException
    {
        return new CalciteToPixelsConverter().convert(planRoot(schemaName, sql));
    }

    /** Build operators in a caller-owned transaction; this does not execute them. */
    public NativePhysicalPlan planPhysical(String schemaName, String sql, TransContext transaction)
            throws SqlParseException, IOException, MetadataException
    {
        return new NativePhysicalPlanner(metadataService).plan(planPixels(schemaName, sql), transaction);
    }

    /** Generate EXPLAIN text in a transaction that is ended before returning. */
    public String explainPhysical(String schemaName, String sql, TransService transactions)
            throws SqlParseException, IOException, MetadataException, TransException
    {
        NativeQueryPlan logical = planPixels(schemaName, sql);
        return new NativePhysicalPlanner(metadataService).explain(logical, transactions);
    }

    /** Execute a local batch scan or aggregate, materializing cells before ending its transaction. */
    public NativeQueryResult execute(
            String schemaName, String sql, TransService transactions)
            throws SqlParseException, IOException, MetadataException, TransException
    {
        return execute(schemaName, sql, transactions, FunctionService.local);
    }

    /** Select a platform for this query without changing the process-wide Turbo configuration. */
    public NativeQueryResult execute(String schemaName, String sql, TransService transactions, FunctionService service)
            throws SqlParseException, IOException, MetadataException, TransException
    {
        return execute(schemaName, sql, transactions, service, Integer.MAX_VALUE);
    }

    /** Cap materialized result rows only. All physical stages still run to completion. */
    public NativeQueryResult execute(String schemaName, String sql, TransService transactions,
                                     FunctionService service, int limitRows)
            throws SqlParseException, IOException, MetadataException, TransException
    {
        if (limitRows < 0) throw new IllegalArgumentException("limitRows must be non-negative");
        return new NativeQueryExecutor(metadataService)
                .execute(planPixels(schemaName, sql), transactions, service, limitRows);
    }

    private RelRoot planRoot(String schemaName, String sql) throws SqlParseException
    {
        schemaName = requireText(schemaName, "schemaName");
        String query = requireText(sql, "sql");
        if (query.endsWith(";"))
        {
            query = requireText(query.substring(0, query.length() - 1), "sql");
        }
        Properties properties = new Properties();
        properties.setProperty(CalciteConnectionProperty.CASE_SENSITIVE.camelName(), "false");
        SqlParser.Config config = SqlParser.config().withLex(Lex.MYSQL_ANSI).withCaseSensitive(false);
        // PixelsParser contains mutable validator/planner state: isolate each request.
        PixelsParser parser = new PixelsParser(metadataService, schemaName, config, properties);
        SqlNode parsed = parser.parseQuery(query);
        if (!SqlKind.QUERY.contains(parsed.getKind()))
        {
            throw new UnsupportedOperationException("Only read-only queries are accepted: " + parsed.getKind());
        }
        SqlNode validated = parser.validate(parsed);
        // EnumerableConvention is not a Pixels/Turbo physical execution plan.
        return parser.toRelRoot(validated);
    }

    private static String requireText(String value, String name)
    {
        if (value == null || value.trim().isEmpty())
        {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value.trim();
    }
}
