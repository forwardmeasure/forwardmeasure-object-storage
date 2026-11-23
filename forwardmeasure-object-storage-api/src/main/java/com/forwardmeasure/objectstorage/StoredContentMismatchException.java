/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.forwardmeasure.objectstorage;

import java.io.IOException;

/**
 * The bytes read back from storage are not the bytes {@link StorageClient#stage} wrote: their size
 * or SHA-256 differs from the {@link StagedObject} reference. Permanent: reading again reads the
 * same stored version.
 */
public final class StoredContentMismatchException extends IOException {
  private final StagedObject expected;
  private final long actualSize;
  private final String actualSha256;

  public StoredContentMismatchException(
      StagedObject expected, long actualSize, String actualSha256) {
    super(
        "Stored content of "
            + expected.uri()
            + " (version "
            + expected.versionId()
            + ") does not match its reference: expected "
            + expected.size()
            + " bytes with SHA-256 "
            + expected.sha256()
            + ", read "
            + actualSize
            + (actualSha256 == null ? " bytes so far" : " bytes with SHA-256 " + actualSha256));
    this.expected = expected;
    this.actualSize = actualSize;
    this.actualSha256 = actualSha256;
  }

  public StagedObject expected() {
    return expected;
  }

  public long actualSize() {
    return actualSize;
  }

  /** Null when the size already differed before the end was reached. */
  public String actualSha256() {
    return actualSha256;
  }
}
