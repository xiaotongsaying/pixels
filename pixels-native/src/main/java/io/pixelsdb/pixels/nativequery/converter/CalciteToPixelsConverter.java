/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.converter;

import io.pixelsdb.pixels.executor.predicate.TableScanFilter;
import io.pixelsdb.pixels.parser.PixelsTable;
import io.pixelsdb.pixels.planner.plan.logical.BaseTable;
import org.apache.calcite.plan.Convention;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.util.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import static java.util.Objects.requireNonNull;

/** Converts supported scans, direct-column projects, and single-level aggregates. */
public final class CalciteToPixelsConverter
{
    public NativeQueryPlan convert(RelRoot root)
    {
        requireNonNull(root, "root is null");
        if (!root.collation.getFieldCollations().isEmpty() || !root.hints.isEmpty())
        {
            throw new UnsupportedOperationException("Ordering and query hints are not supported yet");
        }
        RelNode candidate = root.rel;
        while (candidate instanceof LogicalProject) candidate = candidate.getInput(0);
        if (candidate instanceof org.apache.calcite.rel.logical.LogicalAggregate)
            return new NativeAggregateConverter().convert(root);
        Binding binding = visit(root.rel);
        List<String> name = binding.scan.getTable().getQualifiedName();
        if (name.size() != 2)
        {
            throw new UnsupportedOperationException("Expected schema.table, got " + name);
        }
        if (root.fields.size() != root.validatedRowType.getFieldCount() || root.fields.isEmpty())
        {
            throw new UnsupportedOperationException("Invalid or empty SQL output mapping");
        }
        List<Integer> outputOrdinals = new ArrayList<>();
        for (Pair<Integer, String> field : root.fields)
        {
            if (field.left < 0 || field.left >= binding.ordinals.size())
            {
                throw new UnsupportedOperationException("Invalid SQL output ordinal: " + field.left);
            }
            outputOrdinals.add(binding.ordinals.get(field.left));
        }
        List<Integer> readOrdinals = new ArrayList<>(new TreeSet<>(outputOrdinals));
        String[] readColumns = new String[readOrdinals.size()];
        for (int i = 0; i < readColumns.length; i++)
        {
            readColumns[i] = binding.scan.getRowType().getFieldNames().get(readOrdinals.get(i));
        }
        BaseTable table = new BaseTable(name.get(0), name.get(1), name.get(1), readColumns,
                TableScanFilter.empty(name.get(0), name.get(1)));
        List<NativeQueryPlan.OutputColumn> outputs = new ArrayList<>();
        for (int i = 0; i < root.fields.size(); i++)
        {
            outputs.add(new NativeQueryPlan.OutputColumn(root.fields.get(i).right,
                    root.validatedRowType.getFieldList().get(i).getType(),
                    readOrdinals.indexOf(outputOrdinals.get(i))));
        }
        return new NativeQueryPlan(table, outputs);
    }

    Binding visit(RelNode node)
    {
        if (node.getConvention() != Convention.NONE)
        {
            throw new UnsupportedOperationException("Expected a logical plan, got " + node.getConvention());
        }
        if (node instanceof LogicalTableScan)
        {
            LogicalTableScan scan = (LogicalTableScan) node;
            if (scan.getTable().unwrap(PixelsTable.class) == null || !scan.getHints().isEmpty())
            {
                throw new UnsupportedOperationException("Only unhinted Pixels table scans are supported");
            }
            List<Integer> ordinals = new ArrayList<>();
            for (int i = 0; i < scan.getRowType().getFieldCount(); i++)
            {
                ordinals.add(i);
            }
            return new Binding(scan, ordinals);
        }
        if (node instanceof LogicalProject)
        {
            LogicalProject project = (LogicalProject) node;
            if (!project.getHints().isEmpty() || !project.getVariablesSet().isEmpty())
            {
                throw new UnsupportedOperationException("Project hints and correlations are not supported");
            }
            Binding input = visit(project.getInput());
            List<Integer> ordinals = new ArrayList<>();
            for (RexNode expression : project.getProjects())
            {
                if (!(expression instanceof RexInputRef))
                {
                    throw new UnsupportedOperationException("Only direct-column projections are supported: " + expression);
                }
                int index = ((RexInputRef) expression).getIndex();
                if (index < 0 || index >= input.ordinals.size())
                {
                    throw new UnsupportedOperationException("Invalid projection ordinal: " + index);
                }
                ordinals.add(input.ordinals.get(index));
            }
            return new Binding(input.scan, ordinals);
        }
        throw new UnsupportedOperationException("Unsupported relational node: " + node.getRelTypeName());
    }

    static final class Binding
    {
        final LogicalTableScan scan;
        final List<Integer> ordinals;

        private Binding(LogicalTableScan scan, List<Integer> ordinals)
        {
            this.scan = scan;
            this.ordinals = ordinals;
        }
    }
}
