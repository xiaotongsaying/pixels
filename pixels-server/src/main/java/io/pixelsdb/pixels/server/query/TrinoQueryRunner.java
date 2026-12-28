/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.query;

import io.pixelsdb.pixels.common.error.ErrorCode;
import io.pixelsdb.pixels.common.server.ExecutionHint;
import io.pixelsdb.pixels.common.server.rest.request.SubmitQueryRequest;
import io.pixelsdb.pixels.common.server.rest.response.GetQueryResultResponse;
import io.pixelsdb.pixels.common.utils.ConfigFactory;

import java.sql.*;
import java.util.*;

/** The JDBC settings and cloud-function hint belong exclusively to Trino. */
final class TrinoQueryRunner
{
    private final boolean forwardTrace;

    TrinoQueryRunner(boolean forwardTrace) { this.forwardTrace = forwardTrace; }

    GetQueryResultResponse execute(SubmitQueryRequest request, String token, long received) throws SQLException
    {
        ConfigFactory config = ConfigFactory.Instance();
        Properties properties = new Properties();
        properties.setProperty("user", config.getProperty("presto.user"));
        properties.setProperty("SSL", config.getProperty("presto.ssl"));
        if (forwardTrace) properties.setProperty("traceToken", token);
        properties.setProperty("sessionProperties",
                "pixels.ordered_path_enabled:" + Boolean.parseBoolean(config.getProperty("executor.ordered.layout.enabled")) +
                ";pixels.compact_path_enabled:" + Boolean.parseBoolean(config.getProperty("executor.compact.layout.enabled")) +
                ";pixels.cloud_function_enabled:" + (request.getExecutionHint() == ExecutionHint.IMMEDIATE));
        long start = System.currentTimeMillis();
        try (Connection conn = DriverManager.getConnection(config.getProperty("presto.jdbc.url"), properties))
        {
            if (request.getSchema() != null && !request.getSchema().trim().isEmpty())
                conn.setSchema(request.getSchema().trim());
            try (Statement statement = conn.createStatement();
                 ResultSet result = statement.executeQuery(request.getQuery()))
            {
                ResultSetMetaData metadata = result.getMetaData();
                int columns = metadata.getColumnCount();
                int[] widths = new int[columns];
                String[] names = new String[columns];
                for (int i = 0; i < columns; i++)
                {
                    widths[i] = metadata.getColumnDisplaySize(i + 1);
                    names[i] = metadata.getColumnLabel(i + 1);
                }
                List<String[]> rows = new ArrayList<>();
                while (rows.size() < request.getLimitRows() && result.next())
                {
                    String[] row = new String[columns];
                    for (int i = 0; i < columns; i++) row[i] = result.getString(i + 1);
                    rows.add(row);
                }
                long finish = System.currentTimeMillis();
                return new GetQueryResultResponse(ErrorCode.SUCCESS, "", request.getExecutionHint(),
                        widths, names, rows.toArray(new String[0][]), start - received, finish - start, finish);
            }
        }
    }
}
