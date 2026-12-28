/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.common.physical.*;
import io.pixelsdb.pixels.core.*;
import io.pixelsdb.pixels.core.encoding.EncodingLevel;
import io.pixelsdb.pixels.core.vector.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.*;

final class AggregateTestFiles
{
    static void replace(Path root, boolean allNull, boolean empty) throws Exception
    {
        replace(root, allNull, empty, false);
    }

    static void replace(Path root, boolean allNull, boolean empty, boolean finalOverflow) throws Exception
    {
        List<Path> paths;
        try (Stream<Path> files = Files.walk(root))
        {
            paths = files.filter(path -> path.getFileName().toString().endsWith(".pxl"))
                    .sorted().collect(Collectors.toList());
        }
        int base = 0;
        for (Path path : paths)
        {
            Files.delete(path);
            TypeDescription schema = TypeDescription.fromString("struct<city:varchar(16),amount:bigint,id:bigint>");
            try (PixelsWriter writer = PixelsWriterImpl.newBuilder().setSchema(schema)
                    .setPixelStride(8).setRowGroupSize(1).setPath(path.toString())
                    .setStorage(StorageFactory.Instance().getStorage(Storage.Scheme.file))
                    .setReplication((short) 1).setBlockPadding(false).setEncodingLevel(EncodingLevel.EL0)
                    .setHasHiddenColumn(false).build())
            {
                for (int group = 0; !empty && group < 2; group++)
                {
                    VectorizedRowBatch batch = schema.createRowBatch(8);
                    for (int row = 0; row < 8; row++)
                    {
                        int id = base + group * 8 + row;
                        if (id % 5 == 0) { batch.cols[0].isNull[row] = true; batch.cols[0].noNulls = false; }
                        else ((BinaryColumnVector) batch.cols[0]).setVal(row,
                                new String[]{"A", "B", "C"}[id % 3].getBytes(StandardCharsets.UTF_8));
                        if (finalOverflow) ((LongColumnVector)batch.cols[1]).add(id == 0 ? Long.MAX_VALUE : id == 64 ? 1 : 0);
                        else if (allNull || id % 4 == 0) batch.cols[1].addNull();
                        else ((LongColumnVector) batch.cols[1]).add(id - 40);
                        ((LongColumnVector) batch.cols[2]).add(id);
                    }
                    batch.size = 8;
                    writer.addRowBatch(batch);
                }
            }
            base += 16;
        }
    }
}
