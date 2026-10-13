/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.spark;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * The Spark plugin does not depend on polaris-core, so it carries a copy of {@code
 * org.apache.polaris.core.catalog.BranchPublish}. The server publishes fan-out transactions with
 * the original and this plugin publishes single-session transactions with the copy; both must
 * publish alike. This test fails as soon as the two copies (or their tests) drift apart.
 */
class BranchPublishCopyTest {
  private static final String CORE_DIR =
      "polaris-core/src/%s/java/org/apache/polaris/core/catalog/";
  private static final String COPY_DIR =
      "plugins/spark/v3.5/spark/src/%s/java/org/apache/polaris/spark/";
  private static final String CORE_PACKAGE = "package org.apache.polaris.core.catalog;";
  private static final String COPY_PACKAGE = "package org.apache.polaris.spark;";
  private static final String COPY_NOTE =
      " *\n"
          + " * <p>This is a copy of {@code org.apache.polaris.core.catalog.BranchPublish} in {@code\n"
          + " * polaris-core}, which the Spark plugin deliberately does not depend on. Keep both copies"
          + " in sync.\n";

  @Test
  void copyMatchesPolarisCore() throws IOException {
    String copy = read(COPY_DIR, "main", "BranchPublish.java");
    assertThat(copy).as("the copy must keep its note pointing at the original").contains(COPY_NOTE);
    assertSameApartFromPackage(
        read(CORE_DIR, "main", "BranchPublish.java"), copy.replace(COPY_NOTE, ""), "BranchPublish");
  }

  @Test
  void copiedTestMatchesPolarisCore() throws IOException {
    assertSameApartFromPackage(
        read(CORE_DIR, "test", "BranchPublishTest.java"),
        read(COPY_DIR, "test", "BranchPublishTest.java"),
        "BranchPublishTest");
  }

  private static void assertSameApartFromPackage(String original, String copy, String name) {
    assertThat(copy.replace(COPY_PACKAGE, CORE_PACKAGE))
        .as(
            "%s in the Spark plugin differs from polaris-core: apply the same change to both copies",
            name)
        .isEqualTo(original);
  }

  private static String read(String dir, String sourceSet, String file) throws IOException {
    return Files.readString(repoRoot().resolve(String.format(dir, sourceSet)).resolve(file));
  }

  /** Tests run from the module directory; walk up to the repository root. */
  private static Path repoRoot() {
    for (Path dir = Path.of("").toAbsolutePath(); dir != null; dir = dir.getParent()) {
      if (Files.isDirectory(dir.resolve("polaris-core"))
          && Files.isDirectory(dir.resolve("plugins/spark"))) {
        return dir;
      }
    }
    throw new IllegalStateException(
        "Cannot find the repository root from " + Path.of("").toAbsolutePath());
  }
}
