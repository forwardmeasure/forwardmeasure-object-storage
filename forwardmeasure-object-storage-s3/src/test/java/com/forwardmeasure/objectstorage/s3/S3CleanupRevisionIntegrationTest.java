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
package com.forwardmeasure.objectstorage.s3;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.objectstorage.StorageClient;
import com.forwardmeasure.objectstorage.core.NamedStorageClientConfig;
import com.forwardmeasure.testcontainers.minio.MinioTestContainer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(180)
class S3CleanupRevisionIntegrationTest {
  @Test
  void markerOnlyFirstPageCannotHideLaterVersionsAndExactCleanupPreservesNeighbors()
      throws Exception {
    if (System.getenv("ITINERIS_BENCH_RUN_ID") != null)
      Class.forName("com.forwardmeasure.itineris.benchmark.BenchmarkDockerClientProviderStrategy")
          .getMethod("requireSelected")
          .invoke(null);
    try (var minio = new MinioTestContainer().start();
        var storage = new S3StorageClient(configuration(minio))) {
      String bucket = "cleanup-revisions-" + UUID.randomUUID().toString().substring(0, 8);
      storage.createBucket(new StorageClient.CreateBucketRequest(bucket, Map.of(), Map.of()));
      var nativeS3 = (software.amazon.awssdk.services.s3.S3Client) storage.unwrap();
      nativeS3.putBucketVersioning(
          b ->
              b.bucket(bucket)
                  .versioningConfiguration(
                      v ->
                          v.status(
                              software.amazon.awssdk.services.s3.model.BucketVersioningStatus
                                  .ENABLED)));
      String prefix = "owned/";
      var removed =
          storage.putObject(
              StorageClient.PutObjectRequest.fromBytes(
                  bucket, prefix + "a-marker", new byte[] {1}, null, Map.of()));
      var marker = nativeS3.deleteObject(b -> b.bucket(bucket).key(prefix + "a-marker"));
      storage.deleteObject(
          new StorageClient.DeleteObjectRequest(bucket, prefix + "a-marker", removed.versionId()));
      var first =
          storage.putObject(
              StorageClient.PutObjectRequest.fromBytes(
                  bucket, prefix + "z-data", new byte[] {2}, null, Map.of()));
      var second =
          storage.putObject(
              StorageClient.PutObjectRequest.fromBytes(
                  bucket, prefix + "z-data", new byte[] {3}, null, Map.of()));
      String neighbor = "neighbor/kept";
      storage.putObject(
          StorageClient.PutObjectRequest.fromBytes(
              bucket, neighbor, new byte[] {7}, null, Map.of()));
      // The legacy content-only API keeps its contract, including an empty but truncated page.
      var contentOnly =
          storage.listObjectVersions(
              new StorageClient.ListObjectsRequest(bucket, prefix, null, 1, null));
      assertTrue(contentOnly.objects().isEmpty());
      assertTrue(contentOnly.isTruncated());
      assertTrue(
          contentOnly.nextContinuationToken() != null
              && !contentOnly.nextContinuationToken().isBlank());
      var found = new ArrayList<StorageClient.ObjectRevision>();
      var tokens = new HashSet<String>();
      String token = null;
      do {
        var page =
            storage.listObjectRevisions(
                new StorageClient.ListObjectsRequest(bucket, prefix, null, 1, token));
        assertEquals(
            1, page.revisions().size(), "Native maxKeys bounds content and markers together");
        found.addAll(page.revisions());
        if (!page.isTruncated()) break;
        token = page.nextContinuationToken();
        assertTrue(tokens.add(token), "The native cursor advances");
        assertTrue(tokens.size() <= 3, "Exactly the owned revisions are enumerated");
      } while (true);
      assertEquals(3, found.size());
      assertEquals(
          new StorageClient.ObjectRevision(bucket, prefix + "a-marker", marker.versionId(), true),
          found.getFirst());
      assertEquals(
          java.util.Set.of(marker.versionId(), first.versionId(), second.versionId()),
          found.stream()
              .map(StorageClient.ObjectRevision::versionId)
              .collect(java.util.stream.Collectors.toSet()));
      assertEquals(1, found.stream().filter(StorageClient.ObjectRevision::deleteMarker).count());
      assertTrue(
          found.stream()
              .allMatch(
                  revision ->
                      bucket.equals(revision.bucketName()) && revision.key().startsWith(prefix)));
      // A caller may repeat the bounded first page after deletion, without a persistent cursor.
      int passes = 0;
      while (true) {
        var page =
            storage.listObjectRevisions(
                new StorageClient.ListObjectsRequest(bucket, prefix, null, 1, null));
        if (page.revisions().isEmpty()) {
          assertFalse(page.isTruncated());
          break;
        }
        assertEquals(1, page.revisions().size());
        assertTrue(++passes <= 3);
        for (var revision : page.revisions())
          storage.deleteObject(
              new StorageClient.DeleteObjectRequest(bucket, revision.key(), revision.versionId()));
      }
      assertEquals(3, passes);
      var remaining = nativeS3.listObjectVersions(b -> b.bucket(bucket).prefix(prefix));
      assertTrue(remaining.versions().isEmpty());
      assertTrue(remaining.deleteMarkers().isEmpty());
      assertArrayEquals(
          new byte[] {7},
          nativeS3.getObjectAsBytes(b -> b.bucket(bucket).key(neighbor)).asByteArray());
    }
  }

  private static NamedStorageClientConfig configuration(MinioTestContainer minio) {
    return new NamedStorageClientConfig() {
      @Override
      public String backend() {
        return "s3";
      }

      @Override
      public Optional<String> bucket() {
        return Optional.empty();
      }

      @Override
      public Optional<String> endpoint() {
        return Optional.of(minio.hostEndpoint().toString());
      }

      @Override
      public Optional<String> publicEndpoint() {
        return Optional.of(minio.hostEndpoint().toString());
      }

      @Override
      public Optional<String> region() {
        return Optional.of("us-east-1");
      }

      @Override
      public Optional<String> accessKey() {
        return Optional.of(minio.accessKey());
      }

      @Override
      public Optional<String> secretKey() {
        return Optional.of(minio.secretKey());
      }

      @Override
      public Optional<Boolean> pathStyleAccess() {
        return Optional.of(true);
      }

      @Override
      public Map<String, String> properties() {
        return Map.of();
      }
    };
  }
}
