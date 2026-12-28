/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.common.transaction.TransService;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;
import io.pixelsdb.pixels.nativequery.execution.*;
import io.pixelsdb.pixels.planner.coordinate.*;
import io.pixelsdb.pixels.planner.plan.physical.QueuedBatch;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.*;
import java.util.*;
import java.util.stream.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@EnabledIfEnvironmentVariable(named = "PIXELS_NATIVE_INTEGRATION", matches = "true")
class NativeQueuedIntegrationTest
{
    private final WorkerCoordinateServer server = new WorkerCoordinateServer(new InetSocketAddress("127.0.0.1", 0));
    private final PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture();
    private final TransService transactions = spy(TransService.Instance());
    private static final String GROUPED = "SELECT city, COUNT(*), COUNT(amount), SUM(amount), MIN(amount), MAX(amount) FROM orders GROUP BY city";
    @TempDir Path directory;

    @BeforeEach void setup() throws Exception
    {
        server.start();
        fixture.create(directory);
        AggregateTestFiles.replace(directory, false, false);
    }

    @AfterEach void teardown() throws Exception
    {
        try { fixture.close(); }
        finally { server.shutdown(); }
    }

    private Set<Path> workspaces() throws IOException
    {
        try (Stream<Path> paths = Files.list(Paths.get(System.getProperty("java.io.tmpdir"))))
        {
            return paths.filter(p -> p.getFileName().toString().startsWith("pixels-native-query-"))
                    .collect(Collectors.toSet());
        }
    }

    private List<List<String>> run(String sql, int workers) throws Exception
    {
        NativeQueryControl control = new NativeQueryControl(new QueuedBatch.Settings(
                new InetSocketAddress("127.0.0.1", server.getPort()), workers, 30000));
        NativeQueryEntry entry = new NativeQueryEntry(fixture.metadata);
        Set<Path> before = workspaces();
        try
        {
            return new NativeQueryExecutor(fixture.metadata).execute(entry.planPixels(fixture.schema, sql),
                    transactions, FunctionService.local, 100, control).getRows();
        }
        finally
        {
            assertNotNull(control.transactionId());
            assertNull(PlanCoordinatorFactory.Instance().getPlanCoordinator(control.transactionId()));
            assertEquals(before, workspaces());
        }
    }

    @Test void scansEveryIdOnceAndMergesAcrossTaskBoundaries() throws Exception
    {
        List<List<String>> rows = run("SELECT id, city, id AS copy FROM orders", 1);
        assertEquals(80, rows.size());
        assertEquals(IntStream.range(0, 80).boxed().collect(Collectors.toSet()),
                rows.stream().map(row -> Integer.parseInt(row.get(0))).collect(Collectors.toSet()));
        rows.forEach(row -> assertEquals(row.get(0), row.get(2)));
        List<List<String>> actual = run(GROUPED, 2);
        List<List<String>> direct = new NativeQueryEntry(fixture.metadata)
                .execute(fixture.schema, GROUPED, TransService.Instance()).getRows();
        assertEquals(4, actual.size());
        assertEquals(new HashSet<>(direct), new HashSet<>(actual));
        assertTrue(actual.contains(Arrays.asList(null, "16", "12", "0", "-35", "35")));
        verify(transactions, times(2)).commitTrans(anyLong(), eq(true));
        verify(transactions, never()).rollbackTrans(anyLong(), eq(true));
    }

    @Test void scanFailureRollsBack() throws Exception
    {
        try (Stream<Path> files = Files.walk(directory))
        {
            Files.delete(files.filter(p -> p.endsWith("part-1.pxl")).findFirst().get());
        }
        IOException error = assertThrows(IOException.class, () -> run(GROUPED, 2));
        assertTrue(error.getMessage().contains("Scan worker failed"), error.toString());
        verify(transactions).rollbackTrans(anyLong(), eq(true));
        verify(transactions, never()).commitTrans(anyLong(), eq(true));
    }

    @Test void finalFailureRollsBack() throws Exception
    {
        AggregateTestFiles.replace(directory, false, false, true);
        IOException error = assertThrows(IOException.class, () -> run("SELECT SUM(amount) FROM orders", 2));
        assertTrue(error.getMessage().contains("Final aggregation worker failed"), error.toString());
        verify(transactions).rollbackTrans(anyLong(), eq(true));
        verify(transactions, never()).commitTrans(anyLong(), eq(true));
    }

    @Test void noScanInputsStillRunsFinalAggregate() throws Exception
    {
        List<Long> ids = new ArrayList<>();
        for (io.pixelsdb.pixels.common.metadata.domain.Path path :
                fixture.metadata.getLatestLayout(fixture.schema, "orders").getCompactPaths())
            for (io.pixelsdb.pixels.common.metadata.domain.File file : fixture.metadata.getRegularFiles(path.getId()))
                ids.add(file.getId());
        assertTrue(fixture.metadata.deleteFiles(ids));
        assertEquals(Collections.singletonList(Arrays.asList("0", null)),
                run("SELECT COUNT(*), SUM(amount) FROM orders", 2));
        assertTrue(run(GROUPED, 2).isEmpty());
    }
}
