/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;
import java.util.*;

/** Materialized result. Cells are textual SQL values; SQL NULL is Java null. */
public final class NativeQueryResult
{
    private final List<String> columns = new ArrayList<>();
    private final List<String> types = new ArrayList<>();
    private final List<List<String>> rows;

    NativeQueryResult(NativeQueryPlan logical, List<List<String>> rows)
    {
        logical.getOutputColumns().forEach(column -> {
            columns.add(column.getName());
            types.add(column.getType().getFullTypeString());
        });
        List<List<String>> copy = new ArrayList<>();
        rows.forEach(row -> copy.add(Collections.unmodifiableList(new ArrayList<>(row))));
        this.rows = Collections.unmodifiableList(copy);
    }

    public List<String> getColumns() { return Collections.unmodifiableList(columns); }
    public List<String> getTypes() { return Collections.unmodifiableList(types); }
    public List<List<String>> getRows() { return rows; }
}
