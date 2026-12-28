/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;
import io.pixelsdb.pixels.common.physical.*;
import io.pixelsdb.pixels.core.*;
import io.pixelsdb.pixels.core.reader.*;
import io.pixelsdb.pixels.core.vector.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

final class NativeResultReader
{
    void read(Storage storage, String path, NativeQueryPlan logical, List<List<String>> rows,
              long transId, int limitRows) throws IOException
    {
        try (PixelsReader reader = PixelsReaderImpl.newBuilder().setStorage(storage).setPath(path)
                .setPixelsFooterCache(new PixelsFooterCache()).build())
        {
            PixelsReaderOption option = new PixelsReaderOption().includeCols(logical.getPlannerRoot().getColumnNames())
                    .rgRange(0, -1).transId(transId).skipCorruptRecords(false).tolerantSchemaEvolution(false);
            try (PixelsRecordReader records = reader.read(option))
            {
                VectorizedRowBatch batch;
                do
                {
                    batch = records.readBatch(1024);
                    for (int i = 0; i < batch.size; i++)
                    {
                        List<String> row = new ArrayList<>();
                        for (NativeQueryPlan.OutputColumn output : logical.getOutputColumns())
                            row.add(value(batch.cols[output.getSourceIndex()], i));
                        rows.add(row);
                        if (rows.size() >= limitRows) return;
                    }
                } while (!batch.endOfFile);
            }
        }
    }

    private String value(ColumnVector vector, int row)
    {
        int index = vector.isRepeating() ? 0 : row;
        if (!vector.noNulls && vector.isNull[index]) return null;
        if (vector instanceof BinaryColumnVector)
        {
            BinaryColumnVector binary = (BinaryColumnVector) vector;
            return new String(binary.vector[index], binary.start[index], binary.lens[index], StandardCharsets.UTF_8);
        }
        StringBuilder text = new StringBuilder();
        vector.stringifyValue(text, index);
        return text.toString();
    }
}
