/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.common.physical.Storage;
import io.pixelsdb.pixels.common.physical.StorageFactory;
import io.pixelsdb.pixels.core.*;
import io.pixelsdb.pixels.core.encoding.EncodingLevel;
import io.pixelsdb.pixels.core.vector.*;

import java.nio.charset.StandardCharsets;

final class PhysicalTestFiles
{
    static void write(String path) throws Exception
    {
        write(path, 0);
    }

    static void write(String path, int base) throws Exception
    {
        Storage storage = StorageFactory.Instance().getStorage(Storage.Scheme.file);
        TypeDescription schema = TypeDescription.fromString("struct<city:varchar(16),amount:bigint,id:bigint>");
        try (PixelsWriter writer = PixelsWriterImpl.newBuilder().setSchema(schema)
                .setPixelStride(8).setRowGroupSize(1).setStorage(storage).setPath(path)
                .setReplication((short) 1).setBlockPadding(false).setEncodingLevel(EncodingLevel.EL0)
                .setHasHiddenColumn(false).build())
        {
            for (int group = 0; group < 2; group++)
            {
                VectorizedRowBatch batch = schema.createRowBatch(8);
                for (int row = 0; row < 8; row++)
                {
                    if (row == 0) batch.cols[0].isNull[row] = true;
                    else ((BinaryColumnVector) batch.cols[0]).setVal(row, "京\"\\\n".getBytes(StandardCharsets.UTF_8));
                    batch.cols[0].noNulls = false;
                    ((LongColumnVector) batch.cols[1]).add(base + row + group * 8);
                    ((LongColumnVector) batch.cols[2]).add(base + row + group * 8);
                }
                batch.size = 8;
                writer.addRowBatch(batch);
            }
        }
        try (PixelsReader reader = PixelsReaderImpl.newBuilder().setStorage(storage).setPath(path)
                .setPixelsFooterCache(new PixelsFooterCache()).build())
        {
            if (reader.getRowGroupNum() != 2)
                throw new IllegalStateException("Expected two actual row groups: " + path);
        }
    }
}
