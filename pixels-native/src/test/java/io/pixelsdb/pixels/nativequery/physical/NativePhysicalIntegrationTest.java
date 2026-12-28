/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;

import io.pixelsdb.pixels.common.transaction.TransContext;
import io.pixelsdb.pixels.common.transaction.TransService;
import io.pixelsdb.pixels.common.utils.ConfigFactory;
import io.pixelsdb.pixels.planner.plan.physical.domain.InputInfo;
import io.pixelsdb.pixels.planner.plan.physical.domain.InputSplit;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.net.URI;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** Run after package with PIXELS_NATIVE_INTEGRATION=true and local Pixels services. */
@EnabledIfEnvironmentVariable(named = "PIXELS_NATIVE_INTEGRATION", matches = "true")
class NativePhysicalIntegrationTest
{
    @TempDir
    Path directory;

    @Test
    void plansActualRegisteredPixelsFilesThroughApiAndPackagedCli() throws Exception
    {
        try (PhysicalIntegrationFixture fixture = new PhysicalIntegrationFixture())
        {
            fixture.create(directory);
            TransService transactions = TransService.Instance();
            TransContext transaction = transactions.beginTrans(true);
            boolean completed = false;
            String sql = "SELECT amount AS total, city FROM orders";
            try
            {
                NativePhysicalPlan plan = new NativeQueryEntry(fixture.metadata)
                        .planPhysical(fixture.schema, sql, transaction);
                verifyRanges(plan, transaction);
                System.out.println(plan.explain());
                assertTrue(transactions.commitTrans(transaction.getTransId(), true));
                completed = true;
            }
            finally
            {
                if (!completed) transactions.rollbackTrans(transaction.getTransId(), true);
            }
            Path jar = Paths.get("target", "pixels-native-0.2.0-SNAPSHOT-full.jar").toAbsolutePath();
            assertTrue(Files.isRegularFile(jar), "Run mvn package before this integration test");
            Process process = new ProcessBuilder(System.getProperty("java.home") + "/bin/java",
                    "-jar", jar.toString(), "--explain", "--physical", "--schema", fixture.schema,
                    "--sql", sql).redirectErrorStream(true).start();
            try
            {
                assertTrue(process.waitFor(20, TimeUnit.SECONDS), "CLI physical EXPLAIN timed out");
                String output = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))
                        .lines().collect(Collectors.joining("\n"));
                System.out.println(output);
                assertEquals(0, process.exitValue(), output);
                assertTrue(output.contains("mode=PIXELS_PHYSICAL_EXPLAIN"));
                assertTrue(output.contains("transaction=closed"));
                assertTrue(output.contains("output[0] total : BIGINT <- scan[1]"));
                assertTrue(output.contains("ScanBatchOperator"));
            }
            finally
            {
                if (process.isAlive()) process.destroyForcibly();
            }
        }
    }

    private void verifyRanges(NativePhysicalPlan plan, TransContext transaction) throws Exception
    {
        Set<String> ranges = new HashSet<>();
        Set<String> files = new HashSet<>();
        for (ScanInput input : plan.getScanInputs())
        {
            assertEquals(transaction.getTransId(), input.getTransId());
            assertEquals(transaction.getTimestamp(), input.getTimestamp());
            assertArrayEquals(new String[]{"city", "amount"}, input.getTableInfo().getColumnsToRead());
            assertArrayEquals(new boolean[]{true, true}, input.getScanProjection());
            assertFalse(input.isPartialAggregationPresent());
            assertTrue(input.getOutput().getPath().contains("/" + transaction.getTransId() + "/"));
            for (InputSplit split : input.getTableInfo().getInputSplits())
            {
                for (InputInfo info : split.getInputInfos())
                {
                    Path file = Paths.get(URI.create(info.getPath()));
                    assertTrue(file.normalize().startsWith(directory.normalize()));
                    assertTrue(Files.isRegularFile(file));
                    assertTrue(Files.size(file) > 0);
                    assertTrue(info.getRgStart() == 0 || info.getRgStart() == 1);
                    assertEquals(1, info.getRgLength());
                    assertTrue(ranges.add(info.getPath() + "#" + info.getRgStart()));
                    files.add(info.getPath());
                }
            }
        }
        assertEquals(5, files.size());
        assertEquals(10, ranges.size());
        int parallelism = Integer.parseInt(ConfigFactory.Instance().getProperty("executor.intra.worker.parallelism"));
        assertEquals((10 + parallelism - 1) / parallelism, plan.getScanInputs().size());
        assertEquals(1, plan.getLogicalPlan().getOutputColumns().get(0).getSourceIndex());
        assertEquals(0, plan.getLogicalPlan().getOutputColumns().get(1).getSourceIndex());
    }
}
