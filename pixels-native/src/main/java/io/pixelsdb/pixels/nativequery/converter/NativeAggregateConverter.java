/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.converter;

import io.pixelsdb.pixels.executor.aggregation.FunctionType;
import io.pixelsdb.pixels.executor.predicate.TableScanFilter;
import io.pixelsdb.pixels.planner.plan.logical.*;
import org.apache.calcite.plan.Convention;
import org.apache.calcite.rel.*;
import org.apache.calcite.rel.logical.*;
import org.apache.calcite.rex.*;
import org.apache.calcite.sql.type.SqlTypeName;
import java.util.*;

/** One aggregate over one scan with direct-column projections. */
final class NativeAggregateConverter
{
    NativeQueryPlan convert(RelRoot root)
    {
        RelNode node = root.rel;
        List<Integer> output = new ArrayList<>();
        for (org.apache.calcite.util.Pair<Integer, String> field : root.fields) output.add(field.left);
        while (node instanceof LogicalProject)
        {
            LogicalProject project = (LogicalProject) node;
            if (!project.getHints().isEmpty() || !project.getVariablesSet().isEmpty()) unsupported();
            List<Integer> mapped = new ArrayList<>();
            for (int id : output)
            {
                RexNode expression = project.getProjects().get(id);
                if (!(expression instanceof RexInputRef)) unsupported();
                mapped.add(((RexInputRef) expression).getIndex());
            }
            output = mapped;
            node = project.getInput();
        }
        LogicalAggregate aggregate = (LogicalAggregate) node;
        if (aggregate.getConvention() != Convention.NONE || !aggregate.getHints().isEmpty()
                || aggregate.getGroupType() != org.apache.calcite.rel.core.Aggregate.Group.SIMPLE
                || aggregate.getAggCallList().isEmpty()) unsupported();
        CalciteToPixelsConverter.Binding input = new CalciteToPixelsConverter().visit(aggregate.getInput());
        List<Integer> groups = aggregate.getGroupSet().asList();
        TreeSet<Integer> needed = new TreeSet<>();
        for (int group : groups) needed.add(input.ordinals.get(group));
        for (org.apache.calcite.rel.core.AggregateCall call : aggregate.getAggCallList())
        {
            if (call.isDistinct() || call.isApproximate() || call.ignoreNulls() || call.hasFilter()
                    || !call.getCollation().getFieldCollations().isEmpty()) unsupported();
            String function = call.getAggregation().getName();
            if (!Arrays.asList("COUNT", "SUM", "MIN", "MAX").contains(function)) unsupported();
            if (call.getArgList().size() > 1 || (call.getArgList().isEmpty() && !function.equals("COUNT"))) unsupported();
            if (function.equals("SUM") && !Arrays.asList(SqlTypeName.TINYINT, SqlTypeName.SMALLINT,
                    SqlTypeName.INTEGER, SqlTypeName.BIGINT).contains(call.getType().getSqlTypeName())) unsupported();
            for (int id : call.getArgList()) needed.add(input.ordinals.get(id));
        }
        if (needed.isEmpty()) needed.add(0); // COUNT(*) still needs a physical column to scan rows.
        List<Integer> reads = new ArrayList<>(needed);
        String[] columns = reads.stream().map(id -> input.scan.getRowType().getFieldNames().get(id)).toArray(String[]::new);
        List<String> name = input.scan.getTable().getQualifiedName();
        if (name.size() != 2) unsupported();
        BaseTable source = new BaseTable(name.get(0), name.get(1), name.get(1), columns,
                TableScanFilter.empty(name.get(0), name.get(1)));
        return finish(root, aggregate, input, groups, reads, source, output);
    }

    private NativeQueryPlan finish(RelRoot root, LogicalAggregate aggregate,
            CalciteToPixelsConverter.Binding input, List<Integer> groups, List<Integer> reads,
            BaseTable source, List<Integer> output)
    {
        int n = aggregate.getAggCallList().size();
        String[] groupNames = new String[groups.size()];
        int[] groupIds = new int[groups.size()];
        boolean[] projection = new boolean[groups.size()];
        Arrays.fill(projection, true);
        for (int i = 0; i < groups.size(); i++)
        {
            groupNames[i] = "_native_g" + i;
            groupIds[i] = reads.indexOf(input.ordinals.get(groups.get(i)));
        }
        String[] aliases = new String[n];
        String[] types = new String[n];
        int[] ids = new int[n];
        FunctionType[] functions = new FunctionType[n];
        for (int i = 0; i < n; i++)
        {
            org.apache.calcite.rel.core.AggregateCall call = aggregate.getAggCallList().get(i);
            aliases[i] = "_native_a" + i;
            types[i] = call.getType().getFullTypeString().replace(" NOT NULL", "").replace("INTEGER", "INT");
            ids[i] = call.getArgList().isEmpty() ? -1 : reads.indexOf(input.ordinals.get(call.getArgList().get(0)));
            functions[i] = ids[i] == -1 ? FunctionType.COUNT_ALL : FunctionType.fromName(call.getAggregation().getName());
        }
        Aggregation info = new Aggregation(groupNames, aliases, types, projection, groupIds, ids, functions, source);
        AggregatedTable table = new AggregatedTable(source.getSchemaName(), source.getTableName(), source.getTableName(), info);
        List<NativeQueryPlan.OutputColumn> outputs = new ArrayList<>();
        for (int i = 0; i < output.size(); i++)
            outputs.add(new NativeQueryPlan.OutputColumn(root.fields.get(i).right,
                    root.validatedRowType.getFieldList().get(i).getType(), output.get(i)));
        NativeQueryPlan plan = new NativeQueryPlan(table, source, outputs);
        String[] physicalTypes = new String[groups.size() + n];
        for (int i = 0; i < groups.size(); i++)
            physicalTypes[i] = input.scan.getRowType().getFieldList().get(input.ordinals.get(groups.get(i)))
                    .getType().getFullTypeString().replace(" NOT NULL", "").replace("INTEGER", "INT");
        System.arraycopy(types, 0, physicalTypes, groups.size(), n);
        plan.setResultColumnTypes(physicalTypes);
        return plan;
    }

    private static void unsupported()
    {
        throw new UnsupportedOperationException("Supported aggregates: ordinary COUNT, integer SUM, MIN/MAX over direct columns; no DISTINCT, FILTER or grouping sets");
    }
}
