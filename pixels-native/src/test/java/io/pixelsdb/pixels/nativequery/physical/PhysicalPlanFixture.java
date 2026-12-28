/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;
import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;
import io.pixelsdb.pixels.nativequery.support.NativeTestMetadata;

import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.metadata.domain.File;
import io.pixelsdb.pixels.common.metadata.domain.Layout;
import io.pixelsdb.pixels.common.metadata.domain.Path;
import io.pixelsdb.pixels.common.metadata.domain.Table;
import io.pixelsdb.pixels.common.physical.Storage;
import io.pixelsdb.pixels.common.transaction.TransContext;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.mockito.Mockito.*;

final class PhysicalPlanFixture
{
    final MetadataService metadata = NativeTestMetadata.metadata();
    final NativeQueryEntry entry = new NativeQueryEntry(metadata);
    final NativePhysicalPlanner planner = new NativePhysicalPlanner(metadata);
    final TransContext transaction = new TransContext(77, 88, System.currentTimeMillis(), 60000, true);

    PhysicalPlanFixture() throws Exception
    {
        Table table = new Table();
        table.setName("orders");
        table.setStorageScheme(Storage.Scheme.file);
        when(metadata.getTable("demo", "orders")).thenReturn(table);
        List<io.pixelsdb.pixels.common.metadata.domain.Column> columns =
                metadata.getColumns("demo", "orders", false);
        when(metadata.getColumns("demo", "orders", true)).thenReturn(columns);
        // Match MetadataService's protobuf-based construction, including decoded layouts.
        Layout layout = new Layout(io.pixelsdb.pixels.daemon.MetadataProto.Layout.newBuilder()
                .setOrdered("{\"columnOrder\":[\"city\",\"amount\",\"id\"]}")
                .setSplits("{\"numRowGroupInFile\":2,\"splitPatterns\":["
                        + "{\"accessedColumns\":[0,1,2],\"numRowGroupInSplit\":1}]}")
                .setCompact("{}").setProjections("{}").build());
        Path path = new Path();
        path.setId(7);
        path.setType(Path.Type.COMPACT);
        path.setUri("file:///tmp/native-physical-fixture/");
        layout.setCompactPaths(Collections.singletonList(path));
        layout.setOrderedPaths(Collections.emptyList());
        when(metadata.getLayouts("demo", "orders")).thenReturn(Collections.singletonList(layout));
        List<File> files = new ArrayList<>();
        for (int i = 0; i < 5; i++)
        {
            File file = new File();
            file.setName("part-" + i + ".pxl");
            file.setType(File.Type.REGULAR);
            file.setNumRowGroup(2);
            file.setPathId(7);
            files.add(file);
        }
        when(metadata.getRegularFiles(7)).thenReturn(files);
    }

    NativeQueryPlan logical() throws Exception
    {
        return entry.planPixels("demo", "SELECT amount AS total, city FROM orders");
    }
}
