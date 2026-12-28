/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.converter;

import io.pixelsdb.pixels.planner.plan.logical.BaseTable;
import io.pixelsdb.pixels.planner.plan.logical.Table;
import io.pixelsdb.pixels.planner.plan.logical.AggregatedTable;
import org.apache.calcite.rel.type.RelDataType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** A Pixels logical root and the SQL output mapping; no physical execution yet. */
public final class NativeQueryPlan
{
    private final BaseTable rootTable;
    private final Table plannerRoot;
    private String[] resultColumnTypes;
    private final List<OutputColumn> outputColumns;

    NativeQueryPlan(BaseTable rootTable, List<OutputColumn> outputColumns)
    {
        this(rootTable, rootTable, outputColumns);
    }

    NativeQueryPlan(Table plannerRoot, BaseTable source, List<OutputColumn> outputColumns)
    {
        this.rootTable = source;
        this.plannerRoot = plannerRoot;
        this.outputColumns = Collections.unmodifiableList(new ArrayList<>(outputColumns));
    }

    /** Underlying source table; retained for scan metadata and existing callers. */
    public BaseTable getRootTable()
    {
        return rootTable;
    }

    public Table getPlannerRoot() { return plannerRoot; }
    void setResultColumnTypes(String[] types) { resultColumnTypes = types.clone(); }
    public String[] getResultColumnTypes() { return resultColumnTypes == null ? null : resultColumnTypes.clone(); }

    /** Ordered SQL output columns; aliases never replace physical read names. */
    public List<OutputColumn> getOutputColumns()
    {
        return outputColumns;
    }

    public String explain()
    {
        StringBuilder text = new StringBuilder("BaseTable ")
                .append(rootTable.getSchemaName()).append('.').append(rootTable.getTableName())
                .append(" readColumns=").append(Arrays.toString(rootTable.getColumnNames())).append('\n');
        if (plannerRoot instanceof AggregatedTable)
        {
            io.pixelsdb.pixels.planner.plan.logical.Aggregation aggregation = ((AggregatedTable) plannerRoot).getAggregation();
            text.append("Aggregate groupKeys=").append(Arrays.toString(aggregation.getGroupKeyColumnIds()))
                    .append(" functions=").append(Arrays.toString(aggregation.getFunctionTypes())).append('\n');
        }
        for (int i = 0; i < outputColumns.size(); i++)
        {
            OutputColumn column = outputColumns.get(i);
            text.append("output[").append(i).append("] ").append(column.getName())
                    .append(" : ").append(column.getType().getFullTypeString())
                    .append(plannerRoot instanceof AggregatedTable ? " <- aggregate[" : " <- scan[")
                    .append(column.getSourceIndex()).append("]\n");
        }
        return text.toString();
    }

    public static final class OutputColumn
    {
        private final String name;
        private final RelDataType type;
        private final int sourceIndex;

        OutputColumn(String name, RelDataType type, int sourceIndex)
        {
            this.name = name;
            this.type = type;
            this.sourceIndex = sourceIndex;
        }

        public String getName()
        {
            return name;
        }

        public RelDataType getType()
        {
            return type;
        }

        /** Position in the physical scan result, not the original table schema. */
        public int getSourceIndex()
        {
            return sourceIndex;
        }
    }
}
