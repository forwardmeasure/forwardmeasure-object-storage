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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.objectstorage.StorageClient;
import com.forwardmeasure.objectstorage.StorageErrorCode;
import com.forwardmeasure.objectstorage.StorageException;
import com.forwardmeasure.objectstorage.core.NamedStorageClientConfig;
import com.google.cloud.NoCredentials;
import com.google.cloud.storage.StorageOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@link GcsStorageClient#stage} through the real Google SDK against an in-process fake of the JSON
 * API's resumable upload (no container): chunks are sent as they are written, the object is
 * finalised only at the end, and a failure finalises nothing.
 */
class GcsStagingContractTest {
  private static final int MIB = 1024 * 1024;

  private final FakeGcs fake = new FakeGcs();
  private HttpServer server;

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", fake::handle);
    server.start();
    fake.base = "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  @Test
  void contentLongerThanOnePartIsSentInChunksAndFinalisedOnce() throws Exception {
    byte[] content = random(17 * MIB + 5);
    try (var storage = client()) {
      var staged =
          storage.stage(
              new StorageClient.StageRequest(
                  "bucket", "evidence/a.bin", "application/pdf", Map.of("owner-id", "o-1")),
              trickle(content));
      assertTrue(fake.chunks.size() >= 2, "chunks: " + fake.chunks);
      assertEquals(List.of("evidence/a.bin"), fake.finalised);
      assertArrayEquals(content, fake.objects.get("evidence/a.bin"));
      assertTrue(fake.startBodies.get(0).contains("\"owner-id\":\"o-1\""), fake.startBodies.get(0));
      assertTrue(fake.startBodies.get(0).contains("application/pdf"), fake.startBodies.get(0));
      assertEquals(content.length, staged.size());
      assertEquals(sha256(content), staged.sha256());
      assertEquals("1700000000000001", staged.versionId());
      assertEquals("gs://bucket/evidence/a.bin", staged.uri().toString());
    }
  }

  @Test
  void contentShorterThanOnePartIsOneOrdinaryWrite() throws Exception {
    byte[] content = random(1_000);
    try (var storage = client()) {
      var staged =
          storage.stage(
              new StorageClient.StageRequest("bucket", "small.bin", null, Map.of()),
              trickle(content));
      assertTrue(fake.chunks.isEmpty());
      assertTrue(fake.startBodies.isEmpty());
      assertTrue(
          new String(fake.objects.get("small.bin"), StandardCharsets.ISO_8859_1)
              .contains(new String(content, StandardCharsets.ISO_8859_1)));
      assertEquals("1700000000000001", staged.versionId());
      assertEquals(sha256(content), staged.sha256());
      // The multipart fixture keeps the full MIME envelope. Supply the object's bytes on download.
      fake.downloads.put("small.bin", content);
      try (var read = storage.open(staged)) {
        assertEquals(staged.versionId(), read.metadata().versionId().orElseThrow());
        assertArrayEquals(content, read.content().readAllBytes());
      }
    }
  }

  @Test
  void aFailingIncomingStreamFinalisesNothingAndReachesTheCaller() throws Exception {
    byte[] content = random(17 * MIB);
    InputStream failsLate =
        new InputStream() {
          private int at;

          @Override
          public int read() throws IOException {
            if (at >= content.length) throw new IOException("client went away");
            return content[at++] & 0xff;
          }
        };
    try (var storage = client()) {
      var failure =
          assertThrows(
              IOException.class,
              () ->
                  storage.stage(
                      new StorageClient.StageRequest("bucket", "cut.bin", null, Map.of()),
                      failsLate));
      assertEquals("client went away", failure.getMessage());
      assertTrue(fake.finalised.isEmpty());
      assertTrue(fake.objects.isEmpty());
    }
  }

  @Test
  void aStorageFailureKeepsItsTypeAndFinalisesNothing() throws Exception {
    fake.failChunks = true;
    try (var storage = client()) {
      var failure =
          assertThrows(
              StorageException.class,
              () ->
                  storage.stage(
                      new StorageClient.StageRequest("bucket", "busy.bin", null, Map.of()),
                      trickle(random(17 * MIB))));
      assertEquals(StorageErrorCode.RETRYABLE, failure.code());
      assertTrue(fake.finalised.isEmpty());
    }
  }

  @Test
  void aVersionLinkReadsExactlyThatGeneration() throws Exception {
    var keys = java.security.KeyPairGenerator.getInstance("RSA");
    keys.initialize(2048);
    var signer =
        com.google.auth.oauth2.ServiceAccountCredentials.newBuilder()
            .setClientEmail("signer@test-project.iam.gserviceaccount.com")
            .setClientId("signer")
            .setPrivateKey(keys.generateKeyPair().getPrivate())
            .setPrivateKeyId("key-1")
            .setProjectId("test-project")
            .build();
    try (var storage = client(signer)) {
      var generation =
          storage.presignGet(
              new StorageClient.PresignGetRequest(
                  "bucket", "a.bin", java.time.Duration.ofHours(1), "1700000000000007"));
      var live =
          storage.presignGet(
              new StorageClient.PresignGetRequest(
                  "bucket", "a.bin", java.time.Duration.ofHours(1)));
      assertTrue(
          generation.uri().getRawQuery().contains("generation=1700000000000007"),
          generation.uri().toString());
      assertTrue(generation.uri().getRawQuery().contains("X-Goog-Signature="));
      assertFalse(live.uri().getRawQuery().contains("generation"), live.uri().toString());
    }
  }

  private GcsStorageClient client() {
    return client(NoCredentials.getInstance());
  }

  private GcsStorageClient client(com.google.auth.Credentials credentials) {
    String endpoint = fake.base;
    var sdk =
        StorageOptions.newBuilder()
            .setHost(endpoint)
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .setRetrySettings(
                StorageOptions.getDefaultRetrySettings().toBuilder().setMaxAttempts(1).build())
            .build()
            .getService();
    NamedStorageClientConfig config =
        (NamedStorageClientConfig)
            Proxy.newProxyInstance(
                NamedStorageClientConfig.class.getClassLoader(),
                new Class<?>[] {NamedStorageClientConfig.class},
                (proxy, method, args) ->
                    switch (method.getName()) {
                      case "backend" -> "gcs";
                      case "endpoint" -> Optional.of(endpoint);
                      case "properties" -> Map.of("gcp.projectId", "test-project");
                      default -> Optional.empty();
                    });
    return new GcsStorageClient(config, sdk, credentials);
  }

  /** The JSON API's resumable and multipart uploads, enough for the SDK's calls. */
  static final class FakeGcs {
    volatile String base;
    final Map<String, byte[]> objects = new ConcurrentHashMap<>();
    final Map<String, byte[]> downloads = new ConcurrentHashMap<>();
    final Map<String, ByteArrayOutputStream> sessions = new ConcurrentHashMap<>();
    final List<String> startBodies = new CopyOnWriteArrayList<>();
    final List<String> chunks = new CopyOnWriteArrayList<>();
    final List<String> finalised = new CopyOnWriteArrayList<>();
    volatile boolean failChunks;

    void handle(HttpExchange exchange) throws IOException {
      try {
        serve(exchange);
      } catch (RuntimeException | IOException e) {
        // The test's assertion names the failure; the SDK sees a typed server error.
        System.getLogger(GcsStagingContractTest.class.getName())
            .log(
                System.Logger.Level.WARNING,
                "fake GCS could not serve " + exchange.getRequestURI() + ": " + e);
        json(exchange, 500, "{\"error\":{\"code\":500,\"message\":\"fake\"}}");
      }
    }

    private void serve(HttpExchange exchange) throws IOException {
      String method = exchange.getRequestMethod();
      String query = Optional.ofNullable(exchange.getRequestURI().getRawQuery()).orElse("");
      byte[] body = exchange.getRequestBody().readAllBytes();
      if (Optional.ofNullable(exchange.getRequestHeaders().getFirst("Content-Encoding"))
          .orElse("")
          .contains("gzip"))
        body =
            new java.util.zip.GZIPInputStream(new java.io.ByteArrayInputStream(body))
                .readAllBytes();
      if (method.equals("GET")
          && List.of(query.split("&")).contains("generation=1700000000000001")) {
        String path = exchange.getRequestURI().getPath();
        String name = path.substring(path.lastIndexOf('/') + 1);
        byte[] pinned = downloads.get(name);
        if (query.contains("alt=media")) {
          exchange
              .getResponseHeaders()
              .set("Content-Range", "bytes 0-" + (pinned.length - 1) + "/" + pinned.length);
          exchange.sendResponseHeaders(206, pinned.length);
          exchange.getResponseBody().write(pinned);
          exchange.close();
        } else {
          json(exchange, 200, object(name, pinned.length));
        }
      } else if (method.equals("POST") && query.contains("uploadType=resumable")) {
        String metadata = new String(body, StandardCharsets.UTF_8);
        startBodies.add(metadata);
        String name = field(metadata, "name");
        sessions.put(name, new ByteArrayOutputStream());
        exchange
            .getResponseHeaders()
            .set(
                "Location",
                base + "/upload/storage/v1/b/bucket/o?uploadType=resumable&upload_id=" + name);
        exchange.sendResponseHeaders(200, -1);
        exchange.close();
      } else if (method.equals("PUT") && query.contains("upload_id=")) {
        String name =
            java.net.URLDecoder.decode(
                query.replaceAll(".*upload_id=", ""), StandardCharsets.UTF_8);
        String range =
            Optional.ofNullable(exchange.getRequestHeaders().getFirst("Content-Range")).orElse("");
        chunks.add(range);
        if (failChunks) {
          json(exchange, 503, "{\"error\":{\"code\":503,\"message\":\"busy\"}}");
          return;
        }
        var session = sessions.get(name);
        session.write(body);
        if (range.endsWith("/*")) {
          exchange.getResponseHeaders().set("Range", "bytes=0-" + (session.size() - 1));
          exchange.sendResponseHeaders(308, -1);
          exchange.close();
          return;
        }
        objects.put(name, session.toByteArray());
        finalised.add(name);
        json(exchange, 200, object(name, session.size()));
      } else if (method.equals("POST") && query.contains("uploadType=multipart")) {
        String text = new String(body, StandardCharsets.ISO_8859_1);
        String name = field(text, "name");
        objects.put(name, body);
        finalised.add(name);
        json(exchange, 200, object(name, body.length));
      } else {
        json(exchange, 400, "{\"error\":{\"code\":400,\"message\":\"unexpected " + method + "\"}}");
      }
    }

    private static String field(String json, String name) {
      var matcher = Pattern.compile("\"" + name + "\"\\s*:\\s*\"([^\"]+)\"").matcher(json);
      if (!matcher.find()) throw new IllegalArgumentException(name + " missing from " + json);
      return matcher.group(1);
    }

    private static String object(String name, long size) {
      return "{\"kind\":\"storage#object\",\"bucket\":\"bucket\",\"name\":\""
          + name
          + "\",\"generation\":\"1700000000000001\",\"metageneration\":\"1\",\"size\":\""
          + size
          + "\",\"etag\":\"etag-1\"}";
    }

    private static void json(HttpExchange exchange, int status, String body) throws IOException {
      byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(status, bytes.length);
      exchange.getResponseBody().write(bytes);
      exchange.close();
    }
  }

  static byte[] random(int length) {
    byte[] bytes = new byte[length];
    new Random(length).nextBytes(bytes);
    return bytes;
  }

  static String sha256(byte[] bytes) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
  }

  static InputStream trickle(byte[] content) {
    return new java.io.FilterInputStream(new java.io.ByteArrayInputStream(content)) {
      @Override
      public int read(byte[] b, int off, int len) throws IOException {
        return super.read(b, off, Math.min(len, 64 * 1024));
      }
    };
  }
}
