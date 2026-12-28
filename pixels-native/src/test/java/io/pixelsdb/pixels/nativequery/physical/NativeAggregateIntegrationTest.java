/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import com.alibaba.fastjson.*;
import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryResult;
import io.pixelsdb.pixels.common.transaction.*;
import io.pixelsdb.pixels.planner.plan.physical.AggregationBatchOperator;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@EnabledIfEnvironmentVariable(named = "PIXELS_NATIVE_INTEGRATION", matches = "true")
class NativeAggregateIntegrationTest
{
    @TempDir Path directory;
    private static final String GLOBAL = "SELECT COUNT(*) AS c, COUNT(amount) AS n, SUM(amount) AS s, MIN(amount) AS lo, MAX(amount) AS hi FROM orders";
    private static final String GROUPED = "SELECT city AS k, COUNT(*) AS c, COUNT(amount) AS n, SUM(amount) AS s, MIN(amount) AS lo, MAX(amount) AS hi FROM orders GROUP BY city";

    private List<String> row(String... cells) { return Arrays.asList(cells); }
    private Set<List<String>> set(List<String>... rows) { return new HashSet<>(Arrays.asList(rows)); }

    private void checkCli(String schema, Set<List<String>> expected) throws Exception
    {
        Path log = directory.resolve("aggregate-cli.log");
        Process process = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-jar",
                "target/pixels-native-0.2.0-SNAPSHOT-full.jar", "--execute", "--platform", "local", "--schema", schema, "--sql", GROUPED)
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try
        {
            assertTrue(process.waitFor(45, TimeUnit.SECONDS));
            List<String> lines = Files.readAllLines(log, StandardCharsets.UTF_8);
            assertEquals(0, process.exitValue(), String.join("\n", lines));
            JSONObject result = lines.stream().filter(line -> line.startsWith("{\"columns\":"))
                    .map(JSON::parseObject).findFirst().orElseThrow(() -> new AssertionError("Missing result"));
            Set<List<String>> actual = new HashSet<>();
            for (Object value : result.getJSONArray("rows")) actual.add(((JSONArray) value).toJavaList(String.class));
            assertEquals(4, result.getJSONArray("rows").size());
            assertEquals(expected, actual);
        }
        finally { if (process.isAlive()) process.destroyForcibly(); }
    }

    @Test void handlesAllNullAndEmptyInput() throws Exception
    {
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            AggregateTestFiles.replace(directory, true, false);
            NativeQueryEntry entry = new NativeQueryEntry(fixture.metadata);
            TransService transactions = TransService.Instance();
            assertEquals(Collections.singletonList(row("80","0",null,null,null)),
                    entry.execute(fixture.schema, GLOBAL, transactions).getRows());
            NativeQueryResult groups = entry.execute(fixture.schema, GROUPED, transactions);
            assertEquals(set(row(null,"16","0",null,null,null), row("A","21","0",null,null,null),
                    row("B","22","0",null,null,null), row("C","21","0",null,null,null)), new HashSet<>(groups.getRows()));
        }
    }

    @Test void handlesEmptyFiles() throws Exception
    {
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            AggregateTestFiles.replace(directory, false, true);
            NativeQueryEntry entry = new NativeQueryEntry(fixture.metadata);
            assertEquals(Collections.singletonList(row("0","0",null,null,null)),
                    entry.execute(fixture.schema, GLOBAL, TransService.Instance()).getRows());
            assertEquals(Collections.emptyList(), entry.execute(fixture.schema, GROUPED, TransService.Instance()).getRows());
        }
    }

    @Test void partialFailureRollsBackAndCleansIntermediateFiles() throws Exception
    {
        Set<Path> before = workspaces();
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            try (Stream<Path> paths = Files.walk(directory))
            {
                Files.delete(paths.filter(path -> path.getFileName().toString().equals("part-1.pxl")).findFirst().get());
            }
            TransService transactions = spy(TransService.Instance());
            java.io.IOException failure = assertThrows(java.io.IOException.class, () -> new NativeQueryEntry(fixture.metadata)
                    .execute(fixture.schema, GLOBAL, transactions));
            assertTrue(failure.getMessage().contains("Scan worker failed"));
            verify(transactions).rollbackTrans(anyLong(), eq(true));
            verify(transactions, never()).commitTrans(anyLong(), eq(true));
        }
        assertEquals(before, workspaces());
    }

    @Test void finalMergeFailureRollsBackAndCleansIntermediateFiles() throws Exception
    {
        Set<Path> before = workspaces();
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            AggregateTestFiles.replace(directory, false, false, true);
            TransService transactions = spy(TransService.Instance());
            java.io.IOException failure = assertThrows(java.io.IOException.class, () -> new NativeQueryEntry(fixture.metadata)
                    .execute(fixture.schema, "SELECT SUM(amount) FROM orders", transactions));
            assertTrue(failure.getMessage().contains("Final aggregation worker failed"), failure.toString());
            verify(transactions).rollbackTrans(anyLong(), eq(true));
            verify(transactions, never()).commitTrans(anyLong(), eq(true));
        }
        assertEquals(before, workspaces());
    }

    private Set<Path> workspaces() throws Exception
    {
        try (Stream<Path> files = Files.list(Paths.get(System.getProperty("java.io.tmpdir"))))
        {
            return files.filter(path -> path.getFileName().toString().startsWith("pixels-native-query-"))
                    .collect(Collectors.toSet());
        }
    }

    @Test void handlesNoRegisteredFiles() throws Exception
    {
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            List<Long> ids = new ArrayList<>();
            for (io.pixelsdb.pixels.common.metadata.domain.Path path : fixture.metadata.getLatestLayout(fixture.schema, "orders").getCompactPaths())
                for (io.pixelsdb.pixels.common.metadata.domain.File file : fixture.metadata.getRegularFiles(path.getId())) ids.add(file.getId());
            assertTrue(fixture.metadata.deleteFiles(ids));
            NativeQueryEntry entry = new NativeQueryEntry(fixture.metadata);
            assertEquals(Collections.singletonList(row("0","0",null,null,null)),
                    entry.execute(fixture.schema, GLOBAL, TransService.Instance()).getRows());
            assertEquals(Collections.emptyList(), entry.execute(fixture.schema, GROUPED, TransService.Instance()).getRows());
        }
    }

    @Test void mergesMultipleScanTasksAndChecksPackagedCli() throws Exception
    {
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            AggregateTestFiles.replace(directory, false, false);
            NativeQueryEntry entry = new NativeQueryEntry(fixture.metadata);
            TransService transactions = TransService.Instance();
            TransContext transaction = transactions.beginTrans(true);
            try
            {
                NativePhysicalPlan plan = entry.planPhysical(fixture.schema, GROUPED, transaction);
                assertTrue(plan.getRootOperator() instanceof AggregationBatchOperator);
                assertTrue(plan.getScanInputs().size() >= 2, "must exercise final merging across scan workers");
                plan.getScanInputs().forEach(input -> assertTrue(input.isPartialAggregationPresent()));
                assertEquals(1, ((AggregationBatchOperator) plan.getRootOperator()).getFinalAggrInputs().size());
                System.out.println("AGGREGATE_PLAN\n" + plan.explain());
            }
            finally { transactions.rollbackTrans(transaction.getTransId(), true); }
            NativeQueryResult global = entry.execute(fixture.schema, GLOBAL, transactions);
            assertEquals(Collections.singletonList(row("80", "60", "0", "-39", "39")), global.getRows());
            Set<List<String>> expected = set(row(null,"16","12","0","-35","35"),
                    row("A","21","16","-4","-37","38"), row("B","22","16","0","-39","39"),
                    row("C","21","16","4","-38","37"));
            NativeQueryResult grouped = entry.execute(fixture.schema, GROUPED, transactions);
            assertEquals(4, grouped.getRows().size());
            assertEquals(expected, new HashSet<>(grouped.getRows()));
            assertEquals(Collections.singletonList(row("A","C")), entry.execute(fixture.schema,
                    "SELECT MIN(city), MAX(city) FROM orders", transactions).getRows());
            assertEquals(Collections.singletonList(row("80","80")), entry.execute(fixture.schema,
                    "SELECT COUNT(*) AS a, COUNT(*) AS b FROM orders", transactions).getRows());
            NativeQueryResult reordered = entry.execute(fixture.schema,
                    "SELECT MAX(amount) AS hi, city AS k, SUM(amount) AS total FROM orders GROUP BY city", transactions);
            assertEquals(Arrays.asList("hi","k","total"), reordered.getColumns());
            assertEquals(set(row("35",null,"0"), row("38","A","-4"), row("39","B","0"), row("37","C","4")),
                    new HashSet<>(reordered.getRows()));
            NativeQueryResult hiddenKey = entry.execute(fixture.schema, "SELECT COUNT(*) FROM orders GROUP BY city", transactions);
            List<String> counts = hiddenKey.getRows().stream().map(values -> values.get(0)).sorted().collect(Collectors.toList());
            assertEquals(Arrays.asList("16","21","21","22"), counts);
            NativeQueryResult twoKeys = entry.execute(fixture.schema,
                    "SELECT id, city, COUNT(*), SUM(amount) FROM orders GROUP BY city, id", transactions);
            assertEquals(80, twoKeys.getRows().size());
            for (List<String> values : twoKeys.getRows())
            {
                int id = Integer.parseInt(values.get(0));
                assertEquals(id % 5 == 0 ? null : new String[]{"A","B","C"}[id % 3], values.get(1));
                assertEquals("1", values.get(2));
                assertEquals(id % 4 == 0 ? null : Integer.toString(id - 40), values.get(3));
            }
            checkCli(fixture.schema, expected);
        }
    }
}
