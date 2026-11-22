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

import java.net.URI;

/**
 * A stored object written by {@link StorageClient#stage}: where it is, the exact version written,
 * and the size and SHA-256 (lower-case hex) of its bytes, taken while they were uploaded.
 */
public record StagedObject(
    URI uri,
    String bucketName,
    String key,
    String versionId,
    String etag,
    long size,
    String sha256) {
  public StagedObject {
    if (uri == null) throw new IllegalArgumentException("uri is required");
    if (bucketName == null || bucketName.isBlank())
      throw new IllegalArgumentException("bucketName is required");
    if (key == null || key.isBlank()) throw new IllegalArgumentException("key is required");
    if (versionId != null && versionId.isBlank())
      throw new IllegalArgumentException("versionId must not be blank");
    if (size < 0) throw new IllegalArgumentException("size must be >= 0");
    if (sha256 == null || !sha256.matches("[0-9a-f]{64}"))
      throw new IllegalArgumentException("sha256 must be 64 lower-case hex digits");
  }
}
