/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.query;

import io.grpc.Context;
import io.pixelsdb.pixels.common.server.PriceModel;
import io.pixelsdb.pixels.common.server.rest.response.GetQueryResultResponse;
import io.pixelsdb.pixels.common.transaction.TransService;
import io.pixelsdb.pixels.common.utils.Constants;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Properties;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static io.pixelsdb.pixels.server.constant.ControllerParameters.GET_QUERY_COSTS_DELAY_MS;

/** Missing or late EventListener data must not block retrieval of a completed query. */
final class TrinoQueryCosts
{
    private static final Logger log = LogManager.getLogger(TrinoQueryCosts.class);

    private TrinoQueryCosts() { }

    static void refresh(String token, GetQueryResultResponse result, ScheduledExecutorService timer)
    {
        synchronized (result)
        {
            if (result.hasValidCents()) return;
            try (Context.CancellableContext deadline = Context.current()
                    .withDeadlineAfter(GET_QUERY_COSTS_DELAY_MS, TimeUnit.MILLISECONDS, timer))
            {
                Properties values = deadline.call(() ->
                        TransService.Instance().getTransContext(token).getProperties());
                double vm = Double.parseDouble(values.getProperty(Constants.TRANS_CONTEXT_VM_COST_CENTS_KEY, "-1"));
                double cf = Double.parseDouble(values.getProperty(Constants.TRANS_CONTEXT_CF_COST_CENTS_KEY, "0"));
                double bytes = Double.parseDouble(values.getProperty(Constants.TRANS_CONTEXT_SCAN_BYTES_KEY, "-1"));
                if (vm >= 0 && cf >= 0 && bytes >= 0)
                {
                    result.setBilledCents(PriceModel.billedCents(bytes, result.getExecutionHint()));
                    result.setCostCents(vm + cf);
                }
            }
            catch (Exception e)
            {
                // The next result request can retry. Keep both fields at the existing -1 sentinel.
                log.debug("Trino cost data unavailable for {}", token, e);
            }
        }
    }
}
