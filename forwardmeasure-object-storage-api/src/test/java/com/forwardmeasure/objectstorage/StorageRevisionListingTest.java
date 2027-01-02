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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class StorageRevisionListingTest {
  @Test
  void olderAdaptersFailClosedRatherThanPretendDeleteMarkersWereEnumerated() {
    StorageClient old =
        (StorageClient)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {StorageClient.class},
                (proxy, method, args) -> {
                  if (method.isDefault())
                    return InvocationHandler.invokeDefault(proxy, method, args);
                  throw new AssertionError(
                      "The old content listing must not be silently substituted");
                });
    var failed =
        assertThrows(
            StorageException.class,
            () -> old.listObjectRevisions(StorageClient.ListObjectsRequest.of("bucket")));
    assertEquals(StorageErrorCode.INVALID_REQUEST, failed.code());
  }

  @Test
  void explicitMarkerFreeMappingPreservesExactCoordinatesAndOpaqueCursor() {
    var input = new ArrayList<ObjectInfo>();
    input.add(
        new ObjectInfo(
            "bucket", "owned/one", 7, Instant.EPOCH, null, "v-1", null, Map.of(), Map.of()));
    input.add(
        new ObjectInfo(
            "bucket", "owned/two", 0, Instant.EPOCH, null, null, null, Map.of(), Map.of()));
    var original = new StorageClient.ListObjectsResponse(input, "opaque-provider-cursor", true);
    var mapped = StorageClient.ListObjectRevisionsResponse.contentVersions(original);
    input.clear();
    assertEquals(
        List.of(
            new StorageClient.ObjectRevision("bucket", "owned/one", "v-1", false),
            new StorageClient.ObjectRevision("bucket", "owned/two", null, false)),
        mapped.revisions());
    assertEquals("opaque-provider-cursor", mapped.nextContinuationToken());
    assertTrue(mapped.isTruncated());
    assertThrows(UnsupportedOperationException.class, () -> mapped.revisions().clear());
  }

  @Test
  void tombstonesNeedExactVersionsAndTruncatedPagesNeedCursors() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new StorageClient.ObjectRevision("bucket", "key", null, true));
    assertThrows(
        IllegalArgumentException.class,
        () -> new StorageClient.ObjectRevision("bucket", "key", " ", true));
    assertEquals(
        "null", new StorageClient.ObjectRevision("bucket", "key", "null", true).versionId());
    assertThrows(
        IllegalArgumentException.class,
        () -> new StorageClient.ListObjectRevisionsResponse(List.of(), null, true));
    assertFalse(
        new StorageClient.ListObjectRevisionsResponse(List.of(), null, false).isTruncated());
  }
}
