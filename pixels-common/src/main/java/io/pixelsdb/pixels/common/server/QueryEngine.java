/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.common.server;

/** SQL engine, independent of the SLA hint and the Turbo worker platform. */
public enum QueryEngine
{
    TRINO, NATIVE
}
