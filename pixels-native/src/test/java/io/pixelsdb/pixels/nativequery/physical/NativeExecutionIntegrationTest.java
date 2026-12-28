/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import com.alibaba.fastjson.*;
import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryResult;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryControl;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryExecutor;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import java.util.concurrent.CancellationException;
import io.pixelsdb.pixels.common.transaction.TransService;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@EnabledIfEnvironmentVariable(named = "PIXELS_NATIVE_INTEGRATION", matches = "true")
class NativeExecutionIntegrationTest
{
    @TempDir Path directory;

    private Set<Path> workspaces() throws Exception
    {
        try (java.util.stream.Stream<Path> paths = Files.list(Paths.get(System.getProperty("java.io.tmpdir"))))
        {
            return paths.filter(path -> path.getFileName().toString().startsWith("pixels-native-query-"))
                    .collect(Collectors.toSet());
        }
    }

    private void checkCli(String schema, Set<List<String>> expected) throws Exception
    {
        Path log = directory.resolve("cli.log");
        Process process = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-jar",
                "target/pixels-native-0.2.0-SNAPSHOT-full.jar", "--execute", "--schema", schema,
                "--sql", "SELECT amount AS total, city FROM orders")
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try
        {
            assertTrue(process.waitFor(45, TimeUnit.SECONDS), "CLI timed out");
            List<String> lines = Files.readAllLines(log, StandardCharsets.UTF_8);
            assertEquals(0, process.exitValue(), String.join("\n", lines));
            JSONObject result = lines.stream().filter(line -> line.startsWith("{\"columns\":"))
                    .map(JSON::parseObject).findFirst().orElseThrow(() -> new AssertionError("Missing JSON result"));
            assertEquals(Arrays.asList("total", "city"), result.getJSONArray("columns").toJavaList(String.class));
            Set<List<String>> actual = new HashSet<>();
            for (Object row : result.getJSONArray("rows")) actual.add(((JSONArray) row).toJavaList(String.class));
            assertEquals(80, result.getJSONArray("rows").size());
            assertEquals(expected, actual);
        }
        finally { if (process.isAlive()) process.destroyForcibly(); }
    }

    @Test
    void cancellationAfterBeginRollsBackOnce() throws Exception
    {
        Set<Path> before = workspaces();
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            NativeQueryControl control = new NativeQueryControl();
            NativeQueryEntry entry = new NativeQueryEntry(fixture.metadata);
            TransService transactions = spy(TransService.Instance());
            doAnswer(invocation -> {
                Object tx = invocation.callRealMethod();
                control.cancel();
                return tx;
            }).when(transactions).beginTrans(true);
            NativeQueryExecutor executor = new NativeQueryExecutor(fixture.metadata);
            assertThrows(CancellationException.class, () -> executor.execute(
                    entry.planPixels(fixture.schema, "SELECT city FROM orders"), transactions,
                    FunctionService.local, 5, control));
            assertNotNull(control.transactionId());
            verify(transactions).rollbackTrans(control.transactionId(), true);
            verify(transactions, never()).commitTrans(anyLong(), eq(true));
            assertEquals(NativeQueryControl.Phase.FINISHED, control.phase());
            assertFalse(control.cancel());
        }
        assertEquals(before, workspaces());
    }

    @Test
    void cancellationCannotOvertakeCommit() throws Exception
    {
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            NativeQueryControl control = new NativeQueryControl();
            NativeQueryEntry entry = new NativeQueryEntry(fixture.metadata);
            TransService transactions = spy(TransService.Instance());
            doAnswer(invocation -> {
                assertEquals(NativeQueryControl.Phase.COMMITTING, control.phase());
                assertFalse(control.cancel());
                return invocation.callRealMethod();
            }).when(transactions).commitTrans(anyLong(), eq(true));
            NativeQueryResult result = new NativeQueryExecutor(fixture.metadata).execute(
                    entry.planPixels(fixture.schema, "SELECT city FROM orders"), transactions,
                    FunctionService.local, 5, control);
            assertEquals(5, result.getRows().size());
            verify(transactions).commitTrans(control.transactionId(), true);
            verify(transactions, never()).rollbackTrans(anyLong(), eq(true));
        }
    }

    @Test
    void rollsBackWorkerFailureAndRemovesPartialResults() throws Exception
    {
        Set<Path> before = workspaces();
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            try (java.util.stream.Stream<Path> files = Files.walk(directory))
            {
                Path file = files.filter(path -> path.getFileName().toString().equals("part-1.pxl"))
                        .findFirst().get();
                Files.delete(file);
            }
            TransService transactions = spy(TransService.Instance());
            assertThrows(java.io.IOException.class, () -> new NativeQueryEntry(fixture.metadata)
                    .execute(fixture.schema, "SELECT * FROM orders", transactions));
            verify(transactions).rollbackTrans(anyLong(), eq(true));
            verify(transactions, never()).commitTrans(anyLong(), eq(true));
        }
        assertEquals(before, workspaces());
    }

    @Test
    void commitFailureRollsBackAndDoesNotReturnAResult() throws Exception
    {
        Set<Path> before = workspaces();
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            TransService transactions = spy(TransService.Instance());
            doReturn(false).when(transactions).commitTrans(anyLong(), eq(true));
            assertThrows(io.pixelsdb.pixels.common.exception.TransException.class,
                    () -> new NativeQueryEntry(fixture.metadata)
                            .execute(fixture.schema, "SELECT amount FROM orders", transactions));
            verify(transactions).commitTrans(anyLong(), eq(true));
            verify(transactions).rollbackTrans(anyLong(), eq(true));
        }
        assertEquals(before, workspaces());
    }

    @Test
    void executesRealFilesAndAppliesAllOutputMappings() throws Exception
    {
        Set<Path> before = workspaces();
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            NativeQueryEntry entry = new NativeQueryEntry(fixture.metadata);
            TransService transactions = spy(TransService.Instance());
            NativeQueryResult all = entry.execute(fixture.schema, "SELECT * FROM orders", transactions);
            assertEquals(Arrays.asList("city", "amount", "id"), all.getColumns());
            assertEquals(80, all.getRows().size());
            Set<String> ids = new HashSet<>();
            for (List<String> row : all.getRows())
            {
                int id = Integer.parseInt(row.get(2));
                assertTrue(id >= 0 && id < 80);
                assertTrue(ids.add(row.get(2)), "duplicate row");
                assertEquals(row.get(2), row.get(1));
                assertEquals(id % 8 == 0 ? null : "京\"\\\n", row.get(0));
            }
            NativeQueryResult mapped = entry.execute(fixture.schema,
                    "SELECT amount AS total, city FROM orders", transactions);
            assertEquals(Arrays.asList("total", "city"), mapped.getColumns());
            Set<List<String>> expected = all.getRows().stream()
                    .map(row -> Arrays.asList(row.get(1), row.get(0))).collect(Collectors.toSet());
            assertEquals(80, mapped.getRows().size());
            assertEquals(expected, new HashSet<>(mapped.getRows()));
            NativeQueryResult repeated = entry.execute(fixture.schema,
                    "SELECT city, city AS city_copy FROM orders", transactions);
            assertEquals(Arrays.asList("city", "city_copy"), repeated.getColumns());
            assertEquals(80, repeated.getRows().size());
            repeated.getRows().forEach(row -> assertEquals(row.get(0), row.get(1)));
            assertEquals(10, repeated.getRows().stream().filter(row -> row.get(0) == null).count());
            assertEquals(70, repeated.getRows().stream().filter(row -> "京\"\\\n".equals(row.get(0))).count());
            verify(transactions, times(3)).commitTrans(anyLong(), eq(true));
            verify(transactions, never()).rollbackTrans(anyLong(), eq(true));
            checkCli(fixture.schema, expected);
        }
        assertEquals(before, workspaces());
    }
}
