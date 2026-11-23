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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.objectstorage.StorageClient;
import com.forwardmeasure.objectstorage.StorageErrorCode;
import com.forwardmeasure.objectstorage.StorageException;
import com.forwardmeasure.objectstorage.core.NamedStorageClientConfig;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@link S3StorageClient#stage} through the real AWS SDK against an in-process fake of S3's
 * multipart-upload protocol (no container): parts are uploaded as they are read, the reference
 * carries size and SHA-256, and a failure aborts the upload.
 */
class S3StagingContractTest {
  private static final int MIB = 1024 * 1024;

  private final FakeS3 fake = new FakeS3();
  private HttpServer server;

  /** One attempt, set through the platform's dependency-retry variables. */
  static final com.forwardmeasure.platform.retry.DependencyRetry ONE_ATTEMPT =
      com.forwardmeasure.platform.retry.DependencyRetry.fromEnvironment(
          Map.of(com.forwardmeasure.platform.retry.DependencyRetry.ATTEMPTS, "1"));

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", fake::handle);
    server.start();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  @Test
  void contentLongerThanOnePartIsUploadedPartByPartAndCompletedWithItsChecksum() throws Exception {
    byte[] content = random(2 * 8 * MIB + 5);
    try (var storage = client()) {
      var staged =
          storage.stage(
              new StorageClient.StageRequest(
                  "bucket", "evidence/a.bin", "application/pdf", Map.of("owner-id", "o-1")),
              trickle(content));

      assertEquals(List.of(8 * MIB, 8 * MIB, 5), fake.partLengths);
      assertArrayEquals(content, fake.objects.get("/bucket/evidence/a.bin"));
      assertEquals("application/pdf", fake.initiateHeaders.get("content-type"));
      assertEquals("o-1", fake.initiateHeaders.get("x-amz-meta-owner-id"));
      assertEquals("FULL_OBJECT", fake.completeHeaders.get("x-amz-checksum-type"));
      assertEquals(crc32c(content), fake.completeHeaders.get("x-amz-checksum-crc32c"));
      assertEquals(content.length, staged.size());
      assertEquals(sha256(content), staged.sha256());
      assertEquals("v-complete", staged.versionId());
      assertEquals("s3://bucket/evidence/a.bin", staged.uri().toString());
      assertTrue(fake.aborted.isEmpty());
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
      assertTrue(fake.partLengths.isEmpty());
      assertArrayEquals(content, fake.objects.get("/bucket/small.bin"));
      assertEquals("v-put", staged.versionId());
      assertEquals(sha256(content), staged.sha256());
      try (var read = storage.open(staged)) {
        assertEquals(staged.versionId(), read.metadata().versionId().orElseThrow());
        assertArrayEquals(content, read.content().readAllBytes());
      }
    }
  }

  @Test
  void aFailingIncomingStreamAbortsTheUploadAndReachesTheCaller() throws Exception {
    byte[] content = random(8 * MIB + 100);
    InputStream failsAfterFirstPart =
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
                      failsAfterFirstPart));
      assertEquals("client went away", failure.getMessage());
      assertEquals(List.of("upload-1"), fake.aborted);
      assertFalse(fake.objects.containsKey("/bucket/cut.bin"));
    }
  }

  @Test
  void aStorageFailureAbortsTheUploadAndKeepsItsType() throws Exception {
    fake.failPart = 2;
    try (var storage = client()) {
      var failure =
          assertThrows(
              StorageException.class,
              () ->
                  storage.stage(
                      new StorageClient.StageRequest("bucket", "busy.bin", null, Map.of()),
                      trickle(random(2 * 8 * MIB))));
      assertEquals(StorageErrorCode.RETRYABLE, failure.code());
      assertEquals(List.of("upload-1"), fake.aborted);
      assertFalse(fake.objects.containsKey("/bucket/busy.bin"));
    }
  }

  @Test
  void aVersionLinkReadsExactlyThatVersion() {
    try (var storage = client()) {
      var version =
          storage.presignGet(
              new StorageClient.PresignGetRequest(
                  "bucket", "a.bin", java.time.Duration.ofHours(1), "v-7"));
      var live =
          storage.presignGet(
              new StorageClient.PresignGetRequest(
                  "bucket", "a.bin", java.time.Duration.ofHours(1)));
      assertTrue(version.uri().getRawQuery().contains("versionId=v-7"), version.uri().toString());
      assertFalse(live.uri().getRawQuery().contains("versionId"), live.uri().toString());
    }
  }

  private S3StorageClient client() {
    String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
    return new S3StorageClient(
        (NamedStorageClientConfig)
            Proxy.newProxyInstance(
                NamedStorageClientConfig.class.getClassLoader(),
                new Class<?>[] {NamedStorageClientConfig.class},
                (proxy, method, args) ->
                    switch (method.getName()) {
                      case "backend" -> "s3";
                      case "endpoint" -> Optional.of(endpoint);
                      case "region" -> Optional.of("eu-west-1");
                      case "accessKey" -> Optional.of("test-key");
                      case "secretKey" -> Optional.of("test-secret");
                      case "pathStyleAccess" -> Optional.of(true);
                      case "properties" -> Map.of();
                      default -> Optional.empty();
                    }),
        ONE_ATTEMPT);
  }

  /** S3's multipart-upload wire protocol, path-style, enough for the SDK's calls. */
  static final class FakeS3 {
    final Map<String, byte[]> objects = new ConcurrentHashMap<>();
    final Map<Integer, byte[]> parts = new TreeMap<>();
    final List<Integer> partLengths = new CopyOnWriteArrayList<>();
    final List<String> aborted = new CopyOnWriteArrayList<>();
    final Map<String, String> initiateHeaders = new ConcurrentHashMap<>();
    final Map<String, String> completeHeaders = new ConcurrentHashMap<>();
    volatile int failPart;

    void handle(HttpExchange exchange) throws IOException {
      String method = exchange.getRequestMethod();
      String path = exchange.getRequestURI().getPath();
      String query = Optional.ofNullable(exchange.getRequestURI().getRawQuery()).orElse("");
      byte[] body = decode(exchange);
      if (method.equals("GET") && List.of(query.split("&")).contains("versionId=v-put")) {
        byte[] pinned = objects.get(path);
        exchange.getResponseHeaders().set("x-amz-version-id", "v-put");
        exchange.sendResponseHeaders(200, pinned.length);
        exchange.getResponseBody().write(pinned);
        exchange.close();
      } else if (method.equals("POST") && query.startsWith("uploads")) {
        exchange
            .getRequestHeaders()
            .forEach((k, v) -> initiateHeaders.put(k.toLowerCase(), v.get(0)));
        xml(
            exchange,
            "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>k</Key>"
                + "<UploadId>upload-1</UploadId></InitiateMultipartUploadResult>",
            Map.of());
      } else if (method.equals("PUT") && query.contains("partNumber=")) {
        int number = Integer.parseInt(param(query, "partNumber"));
        if (number == failPart) {
          xml(exchange, 503, "<Error><Code>SlowDown</Code><Message>busy</Message></Error>");
          return;
        }
        parts.put(number, body);
        partLengths.add(body.length);
        exchange.getResponseHeaders().set("ETag", "\"etag-" + number + "\"");
        exchange.getResponseHeaders().set("x-amz-checksum-crc32c", crc32c(body));
        exchange.sendResponseHeaders(200, -1);
        exchange.close();
      } else if (method.equals("POST") && query.contains("uploadId=")) {
        exchange
            .getRequestHeaders()
            .forEach((k, v) -> completeHeaders.put(k.toLowerCase(), v.get(0)));
        var listed =
            Pattern.compile("<PartNumber>(\\d+)</PartNumber>")
                .matcher(new String(body, StandardCharsets.UTF_8));
        var whole = new ByteArrayOutputStream();
        while (listed.find()) whole.write(parts.get(Integer.parseInt(listed.group(1))));
        objects.put(path, whole.toByteArray());
        xml(
            exchange,
            "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>k</Key>"
                + "<ETag>\"etag-complete\"</ETag></CompleteMultipartUploadResult>",
            Map.of("x-amz-version-id", "v-complete"));
      } else if (method.equals("DELETE") && query.contains("uploadId=")) {
        aborted.add(param(query, "uploadId"));
        exchange.sendResponseHeaders(204, -1);
        exchange.close();
      } else if (method.equals("PUT")) {
        objects.put(path, body);
        exchange.getResponseHeaders().set("ETag", "\"etag-put\"");
        exchange.getResponseHeaders().set("x-amz-version-id", "v-put");
        exchange.sendResponseHeaders(200, -1);
        exchange.close();
      } else {
        xml(
            exchange,
            400,
            "<Error><Code>Unexpected</Code><Message>" + method + "</Message></Error>");
      }
    }

    private static String param(String query, String name) {
      for (String pair : query.split("&"))
        if (pair.startsWith(name + "=")) return pair.substring(name.length() + 1);
      throw new IllegalArgumentException(name + " missing from " + query);
    }

    /** The body, with the SDK's aws-chunked framing (chunk sizes, trailing checksum) removed. */
    private static byte[] decode(HttpExchange exchange) throws IOException {
      byte[] raw = exchange.getRequestBody().readAllBytes();
      String encoding =
          Optional.ofNullable(exchange.getRequestHeaders().getFirst("Content-Encoding")).orElse("");
      String sha =
          Optional.ofNullable(exchange.getRequestHeaders().getFirst("x-amz-content-sha256"))
              .orElse("");
      if (!encoding.contains("aws-chunked") && !sha.startsWith("STREAMING")) return raw;
      var out = new ByteArrayOutputStream();
      int at = 0;
      while (true) {
        int lineEnd = indexOf(raw, at);
        String header = new String(raw, at, lineEnd - at, StandardCharsets.US_ASCII);
        int size = Integer.parseInt(header.split(";")[0].trim(), 16);
        at = lineEnd + 2;
        if (size == 0) return out.toByteArray();
        out.write(raw, at, size);
        at += size + 2;
      }
    }

    private static int indexOf(byte[] raw, int from) {
      for (int i = from; i < raw.length - 1; i++)
        if (raw[i] == '\r' && raw[i + 1] == '\n') return i;
      throw new IllegalArgumentException("unterminated chunk header");
    }

    private static void xml(HttpExchange exchange, String body, Map<String, String> headers)
        throws IOException {
      headers.forEach(exchange.getResponseHeaders()::set);
      xml(exchange, 200, body);
    }

    private static void xml(HttpExchange exchange, int status, String body) throws IOException {
      byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/xml");
      exchange.sendResponseHeaders(status, bytes.length);
      exchange.getResponseBody().write(bytes);
      exchange.close();
    }
  }

  static String crc32c(byte[] bytes) {
    var crc = new CRC32C();
    crc.update(bytes);
    return Base64.getEncoder()
        .encodeToString(ByteBuffer.allocate(4).putInt((int) crc.getValue()).array());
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
