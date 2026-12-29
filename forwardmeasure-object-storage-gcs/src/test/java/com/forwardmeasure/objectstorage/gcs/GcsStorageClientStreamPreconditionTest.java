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
package com.forwardmeasure.objectstorage.gcs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.objectstorage.StorageClient.PutObjectRequest;
import com.forwardmeasure.objectstorage.StorageClient.PutObjectResult;
import com.forwardmeasure.objectstorage.StorageClient.PutPrecondition;
import com.google.api.core.ApiFutures;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobWriteSession;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobWriteOption;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Proxy;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Verifies Codex N12: streamed conditional PUT in {@link GcsStorageClient} returns the committed
 * generation and ETag from {@link BlobWriteSession#getResult()} without issuing an unqualified
 * trailing {@code storage.get(...)} that could observe a concurrent writer's generation.
 */
final class GcsStorageClientStreamPreconditionTest {

  @Test
  void streamedConditionalPutReturnsCommittedSessionMetadataWithoutTrailingGet() throws Exception {
    ByteArrayOutputStream capturedBytes = new ByteArrayOutputStream();
    AtomicBoolean trailingGetCalled = new AtomicBoolean(false);
    AtomicReference<BlobWriteOption[]> capturedOptions = new AtomicReference<>();

    BlobInfo committed =
        BlobInfo.newBuilder(BlobId.of("tenant-bucket", "runs/run-1.json", 42L)).build();

    BlobWriteSession fakeSession =
        (BlobWriteSession)
            Proxy.newProxyInstance(
                BlobWriteSession.class.getClassLoader(),
                new Class<?>[] {BlobWriteSession.class},
                (proxy, method, args) ->
                    switch (method.getName()) {
                      case "open" -> Channels.newChannel(capturedBytes);
                      case "getResult" -> ApiFutures.immediateFuture(committed);
                      default -> throw new AssertionError("Unexpected session method: " + method);
                    });

    Storage fakeStorage =
        (Storage)
            Proxy.newProxyInstance(
                Storage.class.getClassLoader(),
                new Class<?>[] {Storage.class},
                (proxy, method, args) -> {
                  if ("blobWriteSession".equals(method.getName())) {
                    capturedOptions.set((BlobWriteOption[]) args[1]);
                    return fakeSession;
                  }
                  if ("get".equals(method.getName())) {
                    trailingGetCalled.set(true);
                    throw new AssertionError("Trailing storage.get() must not be called");
                  }
                  throw new AssertionError("Unexpected Storage method: " + method);
                });

    GcsStorageClient client = new GcsStorageClient(null, fakeStorage, null);

    byte[] payload = "{\"state\":\"RUNNING\"}".getBytes(StandardCharsets.UTF_8);
    PutObjectResult result =
        client.putObject(
            PutObjectRequest.fromStream(
                    "tenant-bucket",
                    "runs/run-1.json",
                    new ByteArrayInputStream(payload),
                    payload.length,
                    "application/json",
                    Map.of())
                .withPrecondition(PutPrecondition.ifMatch("41", "etag-gen-41")));

    assertFalse(trailingGetCalled.get(), "Streamed PUT must not perform trailing storage.get()");
    assertEquals("42", result.versionId());
    assertEquals(
        new String(payload, StandardCharsets.UTF_8),
        capturedBytes.toString(StandardCharsets.UTF_8));
    assertNotNull(capturedOptions.get());
    assertTrue(
        Arrays.asList(capturedOptions.get()).contains(BlobWriteOption.generationMatch(41L)),
        "Expected generationMatch(41) precondition on BlobWriteSession");
  }
}
