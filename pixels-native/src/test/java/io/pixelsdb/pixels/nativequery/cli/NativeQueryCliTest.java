/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.cli;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;

import static org.junit.jupiter.api.Assertions.*;

class NativeQueryCliTest
{
    @Test
    void helpDescribesLocalExecutionAndExplain()
    {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int status = NativeQueryCli.run(new String[]{"--help"}, new PrintStream(output), new PrintStream(error));
        assertEquals(0, status);
        assertTrue(output.toString().contains("--execute"));
        assertTrue(output.toString().contains("--explain"));
        assertEquals(0, error.size());
    }

    @Test
    void requiresExplicitMode()
    {
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int status = NativeQueryCli.run(new String[]{"--schema", "demo", "--sql", "SELECT 1"},
                System.out, new PrintStream(error));
        assertEquals(2, status);
        assertTrue(error.toString().contains("Choose exactly one"));
    }

    @Test
    void rejectsMissingSql()
    {
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int status = NativeQueryCli.run(new String[]{"--explain", "--schema", "demo"},
                System.out, new PrintStream(error));
        assertEquals(2, status);
        assertTrue(error.toString().contains("--schema and --sql"));
    }

    @Test
    void rejectsConflictingPlanModes()
    {
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int status = NativeQueryCli.run(new String[]{"--explain", "--physical", "--pixels",
                "--schema", "demo", "--sql", "SELECT city FROM orders"}, System.out, new PrintStream(error));
        assertEquals(2, status);
        assertTrue(error.toString().contains("mutually exclusive"));
    }

    @Test
    void rejectsExecutionWithoutRequiredArguments()
    {
        ByteArrayOutputStream error = new ByteArrayOutputStream();
        int status = NativeQueryCli.run(new String[]{"--execute"}, System.out, new PrintStream(error));
        assertEquals(2, status);
        assertTrue(error.toString().contains("Invalid arguments"));
    }

    @Test
    void rejectsExecuteCombinedWithExplainOrPlanSelection()
    {
        for (String conflict : new String[]{"--explain", "--physical", "--pixels"})
        {
            ByteArrayOutputStream error = new ByteArrayOutputStream();
            assertEquals(2, NativeQueryCli.run(new String[]{"--execute", conflict,
                    "--schema", "demo", "--sql", "SELECT city FROM orders"},
                    System.out, new PrintStream(error)));
        }
    }

    @Test void rejectsUnsupportedOrAmbiguousPlatformBeforeConnecting()
    {
        for (String[] args : new String[][] {
                {"--explain", "--platform", "local"},
                {"--execute", "--platform", "unknown"},
                {"--execute", "--platform", "local", "--platform", "lambda"}})
        {
            ByteArrayOutputStream err = new ByteArrayOutputStream();
            assertEquals(2, NativeQueryCli.run(args, System.out, new PrintStream(err)));
            assertTrue(err.toString().contains("Use --platform"));
        }
    }
}
