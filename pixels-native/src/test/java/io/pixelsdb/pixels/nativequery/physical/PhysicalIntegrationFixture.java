/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import com.alibaba.fastjson.JSON;
import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.metadata.domain.*;
import io.pixelsdb.pixels.common.physical.Storage;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.net.URI;
import java.util.*;

/** Real metadata and files; JUnit owns and removes the supplied temporary directory. */
final class PhysicalIntegrationFixture implements AutoCloseable
{
    final MetadataService metadata = MetadataService.Instance();
    final String schema = "native_scan_" + UUID.randomUUID().toString().replace("-", "");
    private boolean schemaCreated;
    private boolean tableCreated;

    void create(java.nio.file.Path root) throws Exception
    {
        schemaCreated = metadata.createSchema(schema);
        if (!schemaCreated) throw new IllegalStateException("Cannot create isolated schema");
        List<Column> columns = Arrays.asList(column("city", "varchar(16)"),
                column("amount", "bigint"), column("id", "bigint"));
        tableCreated = metadata.createTable(schema, "orders", Storage.Scheme.file,
                Collections.singletonList(root.toUri().toString()), columns);
        if (!tableCreated) throw new IllegalStateException("Cannot create isolated table");
        Layout layout = metadata.getLatestLayout(schema, "orders");
        Splits splits = new Splits();
        splits.setNumRowGroupInFile(2);
        OriginSplitPattern pattern = new OriginSplitPattern();
        pattern.setAccessedColumns(Arrays.asList(0, 1, 2));
        pattern.setNumRowGroupInSplit(1);
        splits.addSplitPatterns(pattern);
        layout.setSplitsJson(JSON.toJSONString(splits));
        Compact compact = new Compact();
        compact.setNumColumn(3);
        compact.setNumRowGroupInFile(2);
        for (int group = 0; group < 2; group++)
            for (int col = 0; col < 3; col++) compact.addColumnChunkOrder(group, col);
        layout.setCompactJson(JSON.toJSONString(compact));
        if (!metadata.updateLayout(layout)) throw new IllegalStateException("Cannot update isolated layout");
        Path path = layout.getCompactPaths().get(0);
        java.nio.file.Path directory = Paths.get(URI.create(path.getUri()));
        if (!directory.normalize().startsWith(root.normalize()))
            throw new IllegalStateException("Fixture path escaped temporary directory");
        Files.createDirectories(directory);
        List<File> files = new ArrayList<>();
        for (int i = 0; i < 5; i++)
        {
            String name = "part-" + i + ".pxl";
            PhysicalTestFiles.write(directory.resolve(name).toString(), i * 16);
            File file = new File();
            file.setName(name);
            file.setPathId(path.getId());
            file.setNumRowGroup(2);
            file.setType(File.Type.REGULAR);
            file.setMinRowId(i * 16L);
            file.setMaxRowId(i * 16L + 15);
            files.add(file);
        }
        if (!metadata.addFiles(files)) throw new IllegalStateException("Cannot register fixture files");
    }

    private static Column column(String name, String type)
    {
        Column column = new Column();
        column.setName(name);
        column.setType(type);
        return column;
    }

    @Override
    public void close() throws Exception
    {
        try { if (tableCreated) metadata.dropTable(schema, "orders"); }
        finally { if (schemaCreated) metadata.dropSchema(schema); }
    }
}
