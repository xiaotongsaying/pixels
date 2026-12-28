/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;

import io.pixelsdb.pixels.planner.plan.physical.ScanBatchOperator;
import io.pixelsdb.pixels.planner.plan.physical.Operator;
import io.pixelsdb.pixels.planner.plan.physical.AggregationBatchOperator;
import io.pixelsdb.pixels.planner.plan.physical.domain.InputInfo;
import io.pixelsdb.pixels.planner.plan.physical.domain.InputSplit;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;

import java.util.Arrays;

/** A batch scan or aggregate plan. The caller must retain its transaction before execution. */
public final class NativePhysicalPlan
{
    private final NativeQueryPlan logicalPlan;
    private final Operator rootOperator;
    private final long transId;
    private final long timestamp;

    NativePhysicalPlan(NativeQueryPlan logicalPlan, Operator rootOperator, long transId, long timestamp)
    {
        this.logicalPlan = logicalPlan;
        this.rootOperator = rootOperator;
        this.transId = transId;
        this.timestamp = timestamp;
    }

    public NativeQueryPlan getLogicalPlan() { return logicalPlan; }
    public Operator getRootOperator() { return rootOperator; }
    public java.util.List<ScanInput> getScanInputs()
    {
        return rootOperator instanceof ScanBatchOperator ? ((ScanBatchOperator) rootOperator).getScanInputs()
                : ((AggregationBatchOperator) rootOperator).getScanInputs();
    }
    public long getTransId() { return transId; }
    public long getTimestamp() { return timestamp; }

    public String explain()
    {
        StringBuilder text = new StringBuilder(logicalPlan.explain())
                .append(rootOperator.getClass().getSimpleName()).append(" transId=").append(transId)
                .append(" snapshot=").append(timestamp)
                .append(" tasks=").append(getScanInputs().size()).append('\n');
        if (rootOperator instanceof AggregationBatchOperator)
            text.append("finalTasks=").append(((AggregationBatchOperator) rootOperator).getFinalAggrInputs().size()).append('\n');
        for (int i = 0; i < getScanInputs().size(); i++)
        {
            ScanInput input = getScanInputs().get(i);
            text.append("task[").append(i).append("] readColumns=")
                    .append(Arrays.toString(input.getTableInfo().getColumnsToRead()))
                    .append(" output=").append(input.getOutput().getPath()).append('\n');
            for (InputSplit split : input.getTableInfo().getInputSplits())
            {
                for (InputInfo info : split.getInputInfos())
                {
                    text.append("  input=").append(info.getPath()).append(" rgStart=")
                            .append(info.getRgStart()).append(" rgLength=").append(info.getRgLength()).append('\n');
                }
            }
        }
        return text.toString();
    }
}
