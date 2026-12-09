<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements. See the NOTICE file
distributed with this work for additional information
regarding copyright ownership. The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License. You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied. See the License for the
specific language governing permissions and limitations
under the License.
-->

# Independent Calcite GEOGRAPHY verification

For the later integration of merged Calcite, see
[merged Calcite verification](merged-calcite/README.md). This report preserves
the earlier backport results.

Date: 2026-12-02. Branch: `feature/calcite-geography-independent-validation`.
Base: `0d40b791f41d9c820a79473672443d4be4ff3ec2`.

This fork experiment adapts the existing Calcite 1.41.0 backport to match the
GEOGRAPHY experiment without the generic MAP prerequisite. It changes only
`SqlMapTypeNameSpec` and `SqlTypeUtil` among the copied source overrides:
the MAP constructor/rendering extension is removed, while the GEOGRAPHY
hash-key guard remains. The original copy revision and the two updated file
hashes are recorded in `g11/calcite-copy-inventory.json`.

The corresponding Calcite branch is `feature/calcite-geography-independent`,
based on main `d6c81d757a8fcec3ea4ac4e0b51e437ee6ae1683`. It separates
[PR #5427](https://github.com/apache/calcite/pull/5427) from
[MAP PR #5452](https://github.com/apache/calcite/pull/5452) and
[aggregate Javadoc PR #5453](https://github.com/apache/calcite/pull/5453).
The full Calcite report is `GEOGRAPHY-INDEPENDENCE-EXPERIMENT.md` on that branch.
The existing [Flink PR #25](https://github.com/akvelon/flink/pull/25) and all
three Apache Calcite PR branches are unchanged by the experiment.

Calcite experiment commit: `4e65a2f2e`.
Its full `build javadoc` passes (22,881 executed tests, 753 skips, zero
failures/errors; 55/55 focused cases). The separate Error Prone/NullAway
`classes jmhClasses` compilation also passes. Both aggregate Javadoc tasks
still fail on pristine main with duplicate package annotations, independently
of GEOGRAPHY; the experiment does not incorporate #5453's build fixes.

## Scope decision

The initial Calcite contribution defers generic MAP SQL-text round trips with
entry nullability to CALCITE-7980. MAP typing, nesting and in-memory metadata
conversion remain covered. This is an explicit reduction of the original G06
SQL round-trip scope, not a claim that the original requirement passes.

Flink uses its own extended SQL grammar. The runtime probe successfully runs
typed NULL declarations for `GEOGRAPHY`, `MAP<INT, GEOGRAPHY>` and
`MAP<INT, GEOGRAPHY NOT NULL>`, plus both accessors on typed NULL. It loads the
two adapted classes from the current planner `target/classes` and confirms
only the three-argument MAP constructor. These results do not establish a
generic Calcite SQL-text round trip.

## Tests

The focused Maven reactor passes: **75 tests, zero failures/errors/skips**.

| Class | Tests |
| --- | ---: |
| `FlinkTypeFactoryTest` | 44 |
| `BinaryGeographyDataTest` | 25 |
| `GeographyTypeTest` | 2 |
| Selected `ParquetRowDataWriterTest` methods | 4 |

The four Parquet methods are `testGeographyType`,
`testGeographyFilesystemSqlRoundTrip`, `testGeographyAccessors` and
`testNestedGeographyType`. The accessor workflow verifies **19 fixture rows**
through Parquet source → Flink SQL → Parquet sink → readback, including NULL,
empty/non-empty values, all seven shapes, collections containing only empty
members, both structural accessors and unchanged WKB bytes. The other SQL
round trip checks two real rows with CASE/typed NULL and ARRAY derivation.
The nested test covers ARRAY elements including NULL.

Java 21, Maven wrapper, existing local dependency cache:

```powershell
$env:JAVA_HOME='C:\Program Files\Java\jdk-21.0.10'
.\mvnw.cmd --offline -pl flink-table/flink-table-planner -Djdk21 -Pjava21-target spotless:apply
.\mvnw.cmd --offline -pl flink-table/flink-table-planner,flink-formats/flink-parquet -am '-Djdk21' '-Pjava21-target,intellij' '-Drat.skip=true' '-Dtest=FlinkTypeFactoryTest,BinaryGeographyDataTest,GeographyTypeTest,ParquetRowDataWriterTest#testGeography*+testNestedGeographyType' '-Dsurefire.failIfNoSpecifiedTests=false' test
```

Formatting passes; the focused reactor's configured Spotless and Checkstyle
checks pass. RAT is explicitly skipped. The test run finishes in 2m45s.

Evidence: `target/independent-geography-20261202-format.log`,
`target/independent-geography-20261202-tests.log`,
`target/independent-geography-20261202-runtime.json` and the four module JUnit
XML reports. The runtime diagnostic runs four additional queries; those are
not counted as Maven test methods.

## Limits

This tests bounded copied overrides against Calcite 1.41.0, not a newly built
Calcite main JAR. No full Flink `clean verify`, Iceberg/BigQuery, SQL Gateway,
compiled-plan restoration, checkpoint/recovery or network compatibility run
is claimed. Earlier G11 cloud evidence remains separate. No new geography
equality/hash guarantee, geodetic computation or serialization format is added.
