/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.converter;

import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;
import io.pixelsdb.pixels.nativequery.support.NativeTestMetadata;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class UnsupportedConversionTest
{
    @Test
    void rejectsUnsupportedOperationsInsteadOfDroppingThem() throws Exception
    {
        NativeQueryEntry entry = NativeTestMetadata.entry();
        String[] queries = {
                "SELECT city FROM orders WHERE amount > 10",
                "SELECT city, AVG(amount) FROM orders GROUP BY city",
                "SELECT COUNT(DISTINCT amount) FROM orders",
                "SELECT o.city FROM orders o JOIN customers c ON o.id = c.id",
                "SELECT amount + 1 FROM orders",
                "SELECT CAST(amount AS VARCHAR(20)) FROM orders",
                "SELECT 1 FROM orders",
                "SELECT 1",
                "SELECT DISTINCT city FROM orders",
                "SELECT city FROM orders ORDER BY amount",
                "SELECT city FROM orders FETCH NEXT 1 ROWS ONLY",
                "SELECT city FROM orders UNION ALL SELECT city FROM customers"
        };
        for (String sql : queries)
        {
            UnsupportedOperationException error = assertThrows(UnsupportedOperationException.class,
                    () -> entry.planPixels("demo", sql), sql);
            assertFalse(error.getMessage().isEmpty(), sql);
        }
    }
}
