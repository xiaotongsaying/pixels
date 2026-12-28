/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.support;

import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;

import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.metadata.domain.Column;
import io.pixelsdb.pixels.common.metadata.domain.Table;

import java.util.Arrays;
import java.util.List;

import static org.mockito.Mockito.*;

/** In-memory metadata fixture; never contacts Trino, Lambda, or the metadata server. */
public final class NativeTestMetadata
{
    public static NativeQueryEntry entry() throws Exception
    {
        return new NativeQueryEntry(metadata());
    }

    public static MetadataService metadata() throws Exception
    {
        MetadataService metadata = mock(MetadataService.class);
        Table orders = new Table();
        orders.setName("orders");
        Table customers = new Table();
        customers.setName("customers");
        Column city = column("city", "varchar(16)");
        Column amount = column("amount", "bigint");
        Column id = column("id", "bigint");
        List<Column> columns = Arrays.asList(city, amount, id);
        when(metadata.getTables("demo")).thenReturn(Arrays.asList(orders, customers));
        when(metadata.getColumns("demo", "orders", false)).thenReturn(columns);
        when(metadata.getColumns("demo", "customers", false)).thenReturn(columns);
        when(metadata.getTable("demo", "orders")).thenReturn(orders);
        when(metadata.getTable("demo", "customers")).thenReturn(customers);
        return metadata;
    }

    private static Column column(String name, String type)
    {
        Column column = new Column();
        column.setName(name);
        column.setType(type);
        return column;
    }
}
