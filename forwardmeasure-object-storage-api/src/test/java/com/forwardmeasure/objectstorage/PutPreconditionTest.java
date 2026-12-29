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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link StorageClient.PutPrecondition} and conditional {@link
 * StorageClient.PutObjectRequest}.
 */
class PutPreconditionTest {
  @Test
  void defaultPutObjectRequestUsesNonePreconditionAndWithPreconditionPreservesFields() {
    byte[] payload = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
    var base =
        StorageClient.PutObjectRequest.fromBytes(
            "bucket", "runs/r1.json", payload, "application/json", Map.of("k", "v"));
    assertEquals(StorageClient.PutPrecondition.Kind.NONE, base.precondition().kind());

    var absent = base.withPrecondition(StorageClient.PutPrecondition.ifAbsent());
    assertEquals(StorageClient.PutPrecondition.Kind.IF_ABSENT, absent.precondition().kind());
    assertEquals("bucket", absent.bucketName());
    assertEquals("runs/r1.json", absent.key());
    assertEquals(Map.of("k", "v"), absent.userMetadata());

    var match = base.withPrecondition(StorageClient.PutPrecondition.ifMatch("42", "\"etag-1\""));
    assertEquals(StorageClient.PutPrecondition.Kind.IF_MATCH, match.precondition().kind());
    assertEquals("42", match.precondition().versionId());
    assertEquals("\"etag-1\"", match.precondition().etag());
  }

  @Test
  void ifMatchRequiresVersionIdOrEtag() {
    assertThrows(
        IllegalArgumentException.class, () -> StorageClient.PutPrecondition.ifMatch(null, null));
    assertThrows(
        IllegalArgumentException.class, () -> StorageClient.PutPrecondition.ifMatch("  ", ""));
  }
}
