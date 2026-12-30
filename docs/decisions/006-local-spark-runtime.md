# ADR-006: Local Spark runtime

Status: accepted

## Problem

The project needs a reproducible Spark runtime on a Windows workstation with 16 GB of memory.
PySpark 3.5 supports Python 3.8 to 3.11 and requires a compatible Java version. On Windows, Hadoop's
local file system also needs two native files, `winutils.exe` and `hadoop.dll`, which Apache does
not publish as binaries.

## Alternatives

1. **Native Windows** with Java 17, Python 3.11 and community-built Hadoop binaries.
2. **WSL2** with a Linux distribution, which needs no Hadoop binaries.
3. **PySpark 4.x**, which supports newer Python versions but still needs Java and the Hadoop
   binaries, and is outside the version range chosen for the project.

## Decision

Use native Windows with Python 3.11, Java 17 and PySpark 3.5.10. The application validates the
environment before starting Spark and reports what is missing.

## Reason

A WSL2 virtual machine would compete with other applications for limited memory, and access to
files on the Windows drive from WSL2 is slow. No code depends on Windows, so Linux remains usable
without the Hadoop binaries.

## Tradeoffs and limitations

- The Hadoop binaries come from the community repository `cdarlint/winutils`. The README pins a
  commit and SHA-256 hashes. Hashes detect a changed file but do not prove that the original build
  is trustworthy.
- The binaries are built for Hadoop 3.3.6, while PySpark 3.5 bundles Hadoop 3.3.4 client libraries.
- Local mode runs the driver and all tasks in one JVM. It does not demonstrate multi-machine
  execution or executor fault tolerance.
- On Windows, Spark's launcher names a temporary file with `%RANDOM%`. Sessions started in the same
  second can choose the same name, and one of them may then wait indefinitely. Sessions that start
  in parallel should use separate `TEMP` directories.
