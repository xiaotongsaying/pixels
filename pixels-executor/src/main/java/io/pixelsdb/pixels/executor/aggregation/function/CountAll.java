/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.executor.aggregation.function;

import io.pixelsdb.pixels.core.vector.ColumnVector;

/** Counts rows independently of any input column's nullability. */
final class CountAll extends SingleColumnFunction
{
    private long value;
    @Override public void input(int row, ColumnVector unused) { value = Math.addExact(value, 1); }
    @Override public void output(ColumnVector output) { output.add(value); }
    @Override public Function buildCopy() { return new CountAll(); }
}
