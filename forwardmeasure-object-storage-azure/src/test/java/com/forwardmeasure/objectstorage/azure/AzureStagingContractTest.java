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
package com.forwardmeasure.objectstorage.azure;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.common.StorageSharedKeyCredential;
import com.azure.storage.common.policy.RequestRetryOptions;
import com.azure.storage.common.policy.RetryPolicyType;
import com.forwardmeasure.objectstorage.StorageClient;
import com.forwardmeasure.objectstorage.StorageErrorCode;
import com.forwardmeasure.objectstorage.StorageException;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.netty.channel.nio.NioEventLoopGroup;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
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
 * {@link AzureStorageClient#stage} through the real Azure SDK against an in-process fake of the
 * Blob service's block protocol (no container): blocks are staged as they are read, committed once
 * with the whole-object MD5 and metadata, and a failure commits nothing.
 */
class AzureStagingContractTest {
  private static final int MIB = 1024 * 1024;
  private static final String ACCOUNT = "contractaccount";
  private static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);

  private final FakeBlobService fake = new FakeBlobService();
  private HttpServer server;
  private NioEventLoopGroup loops;

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", fake::handle);
    server.start();
    loops = new NioEventLoopGroup(2);
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  @Test
  void contentLongerThanOnePartIsStagedBlockByBlockAndCommittedOnce() throws Exception {
    byte[] content = random(2 * 8 * MIB + 5);
    try (var storage = client()) {
      var staged =
          storage.stage(
              new StorageClient.StageRequest(
                  "bucket", "evidence/a.bin", "application/pdf", Map.of("owner", "o-1")),
              trickle(content));
      assertEquals(List.of(8 * MIB, 8 * MIB, 5), fake.blockLengths);
      assertEquals(1, fake.commits.size());
      assertArrayEquals(content, fake.objects.get("/" + ACCOUNT + "/bucket/evidence/a.bin"));
      assertEquals("application/pdf", fake.commitHeaders.get("x-ms-blob-content-type"));
      assertEquals("o-1", fake.commitHeaders.get("x-ms-meta-owner"));
      assertEquals(
          Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(content)),
          fake.commitHeaders.get("x-ms-blob-content-md5"));
      assertEquals(content.length, staged.size());
      assertEquals(sha256(content), staged.sha256());
      assertEquals("version-commit", staged.versionId());
      assertEquals("az://bucket/evidence/a.bin", staged.uri().toString());
    }
  }

  @Test
  void aStagedBlobIsReadAtItsRecordedVersion() throws Exception {
    byte[] content = random(1_000);
    try (var storage = client()) {
      var staged =
          storage.stage(
              new StorageClient.StageRequest("bucket", "small.bin", null, Map.of()),
              trickle(content));
      assertEquals("version-put", staged.versionId());
      try (var read = storage.open(staged)) {
        assertEquals(staged.versionId(), read.metadata().versionId().orElseThrow());
        assertArrayEquals(content, read.content().readAllBytes());
      }
    }
  }

  @Test
  void aFailingIncomingStreamCommitsNothingAndReachesTheCaller() throws Exception {
    byte[] content = random(8 * MIB + 100);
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
      assertTrue(fake.commits.isEmpty());
      assertTrue(fake.objects.isEmpty());
    }
  }

  @Test
  void aStorageFailureKeepsItsTypeAndCommitsNothing() throws Exception {
    fake.failBlock = 2;
    try (var storage = client()) {
      var failure =
          assertThrows(
              StorageException.class,
              () ->
                  storage.stage(
                      new StorageClient.StageRequest("bucket", "busy.bin", null, Map.of()),
                      trickle(random(2 * 8 * MIB))));
      assertEquals(StorageErrorCode.RETRYABLE, failure.code());
      assertTrue(fake.commits.isEmpty());
    }
  }

  @Test
  void aVersionLinkReadsExactlyThatVersion() {
    try (var storage = client()) {
      String version = "2026-11-22T06:00:00.0000000Z";
      var link =
          storage.presignGet(
              new StorageClient.PresignGetRequest(
                  "container", "a.bin", java.time.Duration.ofHours(1), version));
      var live =
          storage.presignGet(
              new StorageClient.PresignGetRequest(
                  "container", "a.bin", java.time.Duration.ofHours(1)));
      String query = link.uri().getRawQuery();
      assertTrue(query.contains("versionid="), link.uri().toString());
      // A version is signed as its own resource ("bv"), not the blob ("b").
      assertTrue(query.contains("sr=bv"), link.uri().toString());
      assertTrue(query.contains("sig="), link.uri().toString());
      assertTrue(
          live.uri().getRawQuery().contains("sr=b&") || live.uri().getRawQuery().endsWith("sr=b"));
      assertTrue(!live.uri().getRawQuery().contains("versionid"), live.uri().toString());
    }
  }

  private AzureStorageClient client() {
    var sdk =
        new BlobServiceClientBuilder()
            .endpoint("http://127.0.0.1:" + server.getAddress().getPort() + "/" + ACCOUNT)
            .credential(new StorageSharedKeyCredential(ACCOUNT, KEY))
            .httpClient(new NettyAsyncHttpClientBuilder().eventLoopGroup(loops).build())
            .retryOptions(
                new RequestRetryOptions(
                    RetryPolicyType.FIXED,
                    1,
                    Duration.ofSeconds(30),
                    Duration.ofMillis(1),
                    Duration.ofMillis(1),
                    null))
            .buildClient();
    return new AzureStorageClient(sdk, loops);
  }

  /** The Blob service's container check, Put Block, Put Block List and Put Blob. */
  static final class FakeBlobService {
    final Map<String, byte[]> objects = new ConcurrentHashMap<>();
    final Map<String, byte[]> blocks = new ConcurrentHashMap<>();
    final List<Integer> blockLengths = new CopyOnWriteArrayList<>();
    final List<String> commits = new CopyOnWriteArrayList<>();
    final Map<String, String> commitHeaders = new ConcurrentHashMap<>();
    volatile int failBlock;

    void handle(HttpExchange exchange) throws IOException {
      try {
        serve(exchange);
      } catch (RuntimeException | IOException e) {
        System.getLogger(AzureStagingContractTest.class.getName())
            .log(
                System.Logger.Level.WARNING,
                "fake Blob service could not serve " + exchange.getRequestURI() + ": " + e);
        reply(exchange, 500, "InternalError");
      }
    }

    private void serve(HttpExchange exchange) throws IOException {
      String method = exchange.getRequestMethod();
      String path = exchange.getRequestURI().getPath();
      String query = Optional.ofNullable(exchange.getRequestURI().getRawQuery()).orElse("");
      byte[] body = exchange.getRequestBody().readAllBytes();
      if ((method.equals("GET") || method.equals("HEAD")) && objects.containsKey(path)) {
        if (!List.of(query.split("&")).contains("versionid=version-put")) {
          reply(exchange, 404, "BlobNotFound");
          return;
        }
        byte[] pinned = objects.get(path);
        var headers = exchange.getResponseHeaders();
        headers.set("x-ms-version-id", "version-put");
        headers.set("x-ms-blob-type", "BlockBlob");
        headers.set("Content-Length", Integer.toString(pinned.length));
        if (method.equals("HEAD")) {
          reply(exchange, 200, null);
        } else {
          headers.set("ETag", "\"etag-1\"");
          headers.set("Content-Range", "bytes 0-" + (pinned.length - 1) + "/" + pinned.length);
          exchange.sendResponseHeaders(206, pinned.length);
          exchange.getResponseBody().write(pinned);
          exchange.close();
        }
      } else if (method.equals("GET") || method.equals("HEAD")) {
        // Container properties: it exists.
        reply(exchange, 200, null);
      } else if (method.equals("PUT")
          && (query.contains("comp=block&") || query.endsWith("comp=block"))) {
        String id = URLDecoder.decode(param(query, "blockid"), StandardCharsets.UTF_8);
        if (blockLengths.size() + 1 == failBlock) {
          reply(exchange, 503, "ServerBusy");
          return;
        }
        blocks.put(id, body);
        blockLengths.add(body.length);
        reply(exchange, 201, null);
      } else if (method.equals("PUT") && query.contains("comp=blocklist")) {
        exchange
            .getRequestHeaders()
            .forEach((k, v) -> commitHeaders.put(k.toLowerCase(), v.get(0)));
        var listed =
            Pattern.compile("<Latest>([^<]+)</Latest>")
                .matcher(new String(body, StandardCharsets.UTF_8));
        var whole = new ByteArrayOutputStream();
        while (listed.find()) whole.write(blocks.get(listed.group(1)));
        objects.put(path, whole.toByteArray());
        commits.add(path);
        exchange.getResponseHeaders().set("x-ms-version-id", "version-commit");
        reply(exchange, 201, null);
      } else if (method.equals("PUT")) {
        objects.put(path, body);
        exchange.getResponseHeaders().set("x-ms-version-id", "version-put");
        reply(exchange, 201, null);
      } else {
        reply(exchange, 400, "Unexpected");
      }
    }

    private static String param(String query, String name) {
      for (String pair : query.split("&"))
        if (pair.startsWith(name + "=")) return pair.substring(name.length() + 1);
      throw new IllegalArgumentException(name + " missing from " + query);
    }

    private static void reply(HttpExchange exchange, int status, String errorCode)
        throws IOException {
      var headers = exchange.getResponseHeaders();
      headers.set("ETag", "\"etag-1\"");
      headers.set(
          "Last-Modified",
          DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now(ZoneOffset.UTC)));
      headers.set("x-ms-request-id", "request-1");
      headers.set("x-ms-version", "2025-07-05");
      if (errorCode == null) {
        exchange.sendResponseHeaders(status, -1);
      } else {
        byte[] bytes =
            ("<Error><Code>" + errorCode + "</Code><Message>fake</Message></Error>")
                .getBytes(StandardCharsets.UTF_8);
        headers.set("x-ms-error-code", errorCode);
        headers.set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
      }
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
