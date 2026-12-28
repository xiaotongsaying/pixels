/*
 * Copyright 2026 PixelsDB.
 *
 * This file is part of Pixels, licensed under the GNU Affero General Public
 * License, version 3 or later. See LICENSE in the project root.
 */
package io.pixelsdb.pixels.nativequery.cli;

import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;
import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;

import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.transaction.TransService;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;

import java.io.PrintStream;
import java.io.PrintWriter;

/** Command line EXPLAIN and batch execution. Exit codes: 0=plan/help, 1=planning error, 2=usage. */
public final class NativeQueryCli
{
    private NativeQueryCli() { }

    public static void main(String[] args)
    {
        System.exit(run(args, System.out, System.err));
    }

    private static Options options()
    {
        Options options = new Options();
        options.addOption(Option.builder().longOpt("help").desc("Show usage; no service connection required.").build());
        options.addOption(Option.builder().longOpt("explain").desc("Validate SQL and print a Calcite logical plan only.").build());
        options.addOption(Option.builder().longOpt("pixels").desc("With --explain, convert supported queries to Pixels logical plans.").build());
        options.addOption(Option.builder().longOpt("physical").desc("With --explain, build a physical batch plan without execution.").build());
        options.addOption(Option.builder().longOpt("execute").desc("Execute a scan or aggregate and return JSON textual cells.").build());
        options.addOption(Option.builder().longOpt("platform").hasArg().argName("local|lambda")
                .desc("Execution platform (default local). Lambda requires S3 batch storage.").build());
        options.addOption(Option.builder().longOpt("schema").hasArg().argName("name").desc("Default Pixels schema.").build());
        options.addOption(Option.builder().longOpt("sql").hasArg().argName("query").desc("One read-only SQL query.").build());
        return options;
    }

    private static void printHelp(Options options, PrintStream stream)
    {
        PrintWriter writer = new PrintWriter(stream, true);
        new HelpFormatter().printHelp(writer, 100,
                "pixels-native (--execute | --explain [--pixels | --physical]) --schema <name> --sql <query>",
                "Batch execution or plan explanation.",
                options, 2, 2, "Requires PIXELS_HOME for metadata configuration.", false);
        writer.flush();
    }

    static int run(String[] args, PrintStream out, PrintStream err)
    {
        Options options = options();
        final CommandLine command;
        try
        {
            command = new DefaultParser().parse(options, args);
            if (command.hasOption("help"))
            {
                printHelp(options, out);
                return 0;
            }
            if (command.hasOption("execute") == command.hasOption("explain"))
            {
                throw new ParseException("Choose exactly one of --execute and --explain.");
            }
            if (command.hasOption("platform") && (!command.hasOption("execute")
                    || command.getOptionValues("platform").length != 1
                    || !java.util.Arrays.asList("local", "lambda").contains(command.getOptionValue("platform"))))
                throw new ParseException("Use --platform local or --platform lambda once with --execute.");
            if (command.hasOption("execute") && (command.hasOption("pixels") || command.hasOption("physical")))
                throw new ParseException("--pixels and --physical apply only to --explain.");
            if (!command.hasOption("schema") || !command.hasOption("sql") || !command.getArgList().isEmpty())
            {
                throw new ParseException("Supply --schema and --sql, with no positional arguments.");
            }
            if (command.hasOption("pixels") && command.hasOption("physical"))
            {
                throw new ParseException("--pixels and --physical are mutually exclusive.");
            }
        }
        catch (ParseException failure)
        {
            err.println("Invalid arguments: " + failure.getMessage());
            printHelp(options, err);
            return 2;
        }
        try
        {
            NativeQueryEntry entry = new NativeQueryEntry(MetadataService.Instance());
            String schema = command.getOptionValue("schema");
            String sql = command.getOptionValue("sql");
            if (command.hasOption("execute"))
            {
                out.println(com.alibaba.fastjson.JSON.toJSONString(
                        entry.execute(schema, sql, TransService.Instance(),
                                FunctionService.from(command.getOptionValue("platform", "local")))));
            }
            else if (command.hasOption("physical"))
            {
                String text = entry.explainPhysical(schema, sql, TransService.Instance());
                out.println("mode=PIXELS_PHYSICAL_EXPLAIN; executionSupported=false; transaction=closed");
                out.print(text);
            }
            else if (command.hasOption("pixels"))
            {
                NativeQueryPlan plan = entry.planPixels(schema, sql);
                out.println("mode=PIXELS_LOGICAL_EXPLAIN; executionSupported=false");
                out.print(plan.explain());
            }
            else
            {
                RelNode plan = entry.planLogical(schema, sql);
                out.println("mode=CALCITE_LOGICAL_EXPLAIN; executionSupported=false");
                out.print(RelOptUtil.toString(plan));
            }
            return 0;
        }
        catch (Exception failure)
        {
            String message = failure.getMessage();
            err.println("Native query failed: " + (message == null
                    ? failure.getClass().getSimpleName() : message.split("\\R", 2)[0]));
            return 1;
        }
    }
}
