/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.executor.aggregation.function;

import io.pixelsdb.pixels.core.TypeDescription;
import io.pixelsdb.pixels.core.vector.ColumnVector;

/** Owns a copied value: input row batches may be reused after input() returns. */
final class Extremum extends SingleColumnFunction
{
    private final TypeDescription type;
    private final boolean minimum;
    private final ColumnVector value;
    private boolean seen;

    Extremum(TypeDescription type, boolean minimum)
    {
        this.type = type;
        this.minimum = minimum;
        value = type.createRowBatch(1).cols[0];
    }

    @Override public void input(int row, ColumnVector input)
    {
        row = input.isRepeating() ? 0 : row;
        if (!input.noNulls && input.isNull[row]) return;
        if (!seen || (minimum ? input.compareElement(row, 0, value) < 0 : input.compareElement(row, 0, value) > 0))
        {
            value.reset();
            if (input instanceof io.pixelsdb.pixels.core.vector.BinaryColumnVector)
            {
                io.pixelsdb.pixels.core.vector.BinaryColumnVector binary =
                        (io.pixelsdb.pixels.core.vector.BinaryColumnVector) input;
                value.add(java.util.Arrays.copyOfRange(binary.vector[row], binary.start[row], binary.start[row] + binary.lens[row]));
            }
            else value.addElement(row, input);
            seen = true;
        }
    }

    @Override public void output(ColumnVector output)
    {
        if (seen) output.addElement(0, value);
        else output.addNull();
    }
    @Override public Function buildCopy() { return new Extremum(type, minimum); }
}
