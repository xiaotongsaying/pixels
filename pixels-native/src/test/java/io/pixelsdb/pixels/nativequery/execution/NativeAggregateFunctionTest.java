/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.core.TypeDescription;
import io.pixelsdb.pixels.core.vector.*;
import io.pixelsdb.pixels.executor.aggregation.FunctionType;
import io.pixelsdb.pixels.executor.aggregation.function.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NativeAggregateFunctionTest
{
    private Function function(FunctionType type)
    {
        return FunctionFactory.Instance().createFunction(type, TypeDescription.fromString("bigint"),
                TypeDescription.fromString("bigint"));
    }

    @Test void nullIdentitiesAndRowCountAreDifferentFromColumnCount()
    {
        LongColumnVector input = new LongColumnVector(2);
        input.addNull(); input.add(-7);
        for (FunctionType type : new FunctionType[]{FunctionType.SUM, FunctionType.MIN, FunctionType.MAX})
        {
            Function f = function(type);
            LongColumnVector empty = new LongColumnVector(1);
            f.input(0, input); f.output(empty);
            assertTrue(empty.isNull[0]);
            f.input(1, input);
            LongColumnVector output = new LongColumnVector(1); f.output(output);
            assertEquals(-7, output.vector[0]);
        }
        Function count = function(FunctionType.COUNT);
        count.input(0,input); count.input(1,input);
        LongColumnVector output = new LongColumnVector(1); count.output(output);
        assertEquals(1,output.vector[0]);
        Function all = function(FunctionType.COUNT_ALL);
        all.input(0,(ColumnVector)null); all.input(1,(ColumnVector)null);
        output.reset(); all.output(output); assertEquals(2,output.vector[0]);
    }

    @Test void sumOverflowFailsRatherThanWrapping()
    {
        Function sum = function(FunctionType.SUM);
        LongColumnVector input = new LongColumnVector(2); input.add(Long.MAX_VALUE); input.add(1);
        sum.input(0,input);
        assertThrows(ArithmeticException.class, () -> sum.input(1,input));
        TypeDescription integer = TypeDescription.fromString("int");
        Function narrow = FunctionFactory.Instance().createFunction(FunctionType.SUM, integer, integer);
        IntColumnVector numbers = new IntColumnVector(2); numbers.add(Integer.MAX_VALUE); numbers.add(1);
        narrow.input(0,numbers); narrow.input(1,numbers);
        assertThrows(ArithmeticException.class, () -> narrow.output(new IntColumnVector(1)));
    }

    @Test void stringExtremaOwnTheirInputBytes()
    {
        TypeDescription type = TypeDescription.fromString("varchar(16)");
        Function minimum = FunctionFactory.Instance().createFunction(FunctionType.MIN, type, type);
        BinaryColumnVector input = new BinaryColumnVector(2);
        byte[] bytes = new byte[]{'A'};
        input.setRef(0,bytes,0,1); minimum.input(0,input); bytes[0] = 'Z';
        BinaryColumnVector output = new BinaryColumnVector(1); minimum.output(output);
        assertEquals('A',output.vector[0][output.start[0]]);
    }
}
