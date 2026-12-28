/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.common.physical.Storage;
import io.pixelsdb.pixels.common.physical.StorageFactory;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import io.pixelsdb.pixels.planner.PixelsPlanner;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** A query owns one private directory or a fixed list of keys under a fresh S3 prefix. */
final class NativeOutputFiles implements AutoCloseable
{
    private final Path directory;
    private final String prefix;
    private final Set<String> owned = new LinkedHashSet<>();
    final Storage storage;

    NativeOutputFiles(FunctionService service, long transId) throws IOException
    {
        if (service == FunctionService.local)
        {
            storage = StorageFactory.Instance().getStorage(Storage.Scheme.file);
            directory = Files.createTempDirectory("pixels-native-query-").toRealPath();
            prefix = directory + "/";
        }
        else if (service == FunctionService.lambda)
        {
            directory = null;
            String folder = PixelsPlanner.getIntermediateFolderForTrans(transId);
            if (!folder.startsWith("s3://") || folder.startsWith("s3:///"))
                throw new IllegalArgumentException("Lambda requires executor.intermediate.folder=s3://bucket/prefix/");
            prefix = folder + "native-" + UUID.randomUUID() + "/";
            storage = StorageFactory.Instance().getStorage(Storage.Scheme.s3);
        }
        else throw new IllegalArgumentException("Unsupported native platform: " + service);
    }

    String allocate(String name)
    {
        String path = prefix + name;
        owned.add(path);
        return path;
    }

    String scanFolder(int index, int splits) throws IOException
    {
        String name = "scan-" + index;
        if (directory != null) Files.createDirectory(directory.resolve(name));
        String folder = prefix + name + "/";
        owned.addAll(ScanInput.generateOutputPaths(folder, splits));
        return folder;
    }

    void validate(String path) throws IOException
    {
        if (!owned.contains(path)) throw new IOException("Unowned worker output: " + path);
        if (directory != null)
        {
            Path actual = Paths.get(path).toRealPath();
            if (!actual.startsWith(directory) || !Files.isRegularFile(actual))
                throw new IOException("Invalid local worker output: " + path);
        }
    }

    @Override
    public void close() throws IOException
    {
        if (directory != null)
        {
            try (Stream<Path> paths = Files.walk(directory))
            {
                for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList()))
                    Files.delete(path);
            }
            return;
        }
        IOException failure = null;
        for (String path : owned)
        {
            try { storage.delete(path, false); }
            catch (IOException e)
            {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
        }
        if (failure != null) throw failure;
    }
}
