/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.query;

import io.pixelsdb.pixels.common.error.ErrorCode;
import io.pixelsdb.pixels.common.server.rest.request.SubmitQueryRequest;
import io.pixelsdb.pixels.common.server.rest.response.GetQueryResultResponse;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import io.pixelsdb.pixels.server.coordinator.NativeQueryCoordinator;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryResult;

/** Translate between REST values and the process-wide coordinator. */
final class NativeQueryRunner
{
    private final FunctionService platform;

    private final NativeQueryCoordinator coordinator;

    NativeQueryRunner(FunctionService platform, NativeQueryCoordinator coordinator)
    {
        this.platform = platform;
        this.coordinator = coordinator;
    }

    GetQueryResultResponse execute(SubmitQueryRequest request, String token, long received) throws Exception
    {
        long start = System.currentTimeMillis();
        NativeQueryResult result = coordinator.execute(token, request.getSchema(),
                request.getQuery(), platform, request.getLimitRows());
        String[] names = result.getColumns().toArray(new String[0]);
        int[] widths = new int[names.length];
        for (int c = 0; c < names.length; c++) widths[c] = names[c].length();
        String[][] rows = new String[result.getRows().size()][];
        for (int r = 0; r < rows.length; r++)
        {
            rows[r] = result.getRows().get(r).toArray(new String[0]);
            for (int c = 0; c < names.length; c++)
                widths[c] = Math.max(widths[c], rows[r][c] == null ? 4 : rows[r][c].length());
        }
        long finish = System.currentTimeMillis();
        return new GetQueryResultResponse(ErrorCode.SUCCESS, "", request.getExecutionHint(),
                widths, names, rows, start - received, finish - start, finish);
    }
}
