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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.forwardmeasure.objectstorage.StorageErrorCode;
import com.forwardmeasure.objectstorage.StorageException;
import com.forwardmeasure.objectstorage.core.StorageClientSettings;
import com.forwardmeasure.platform.retry.DependencyRetry;
import com.google.cloud.http.HttpTransportOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The GCS client retries a failing storage service with the platform's dependency-retry setting
 * (attempts and waits set through its variables), reports it {@link StorageErrorCode#RETRYABLE}
 * after the last attempt, and serves the next call once the service answers again. Against an
 * in-process HTTP server speaking the JSON API (no container).
 */
class GcsDependencyRetryTest {
  private final AtomicInteger requests = new AtomicInteger();
  private final AtomicInteger failuresLeft = new AtomicInteger();
  private volatile Duration answerDelay = Duration.ZERO;
  private ExecutorService executor;
  private HttpServer server;

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    executor = Executors.newCachedThreadPool();
    server.setExecutor(executor);
    server.createContext("/", this::answer);
    server.start();
  }

  @AfterEach
  void stop() {
    server.stop(0);
    executor.shutdownNow();
  }

  @Test
  void aServiceThatKeepsFailingIsTriedTheSettingsAttemptsThenReportedRetryable() {
    for (int attempts : new int[] {1, 5}) {
      requests.set(0);
      failuresLeft.set(Integer.MAX_VALUE);
      try (var storage = client(attempts)) {
        var failure = assertThrows(StorageException.class, () -> storage.bucketExists("bucket"));
        assertEquals(StorageErrorCode.RETRYABLE, failure.code());
        assertEquals("gcs", failure.provider());
      }
      assertEquals(attempts, requests.get(), "requests with " + attempts + " attempts");
    }
  }

  @Test
  void aServiceThatRecoversWithinTheAttemptsAnswersTheCall() {
    failuresLeft.set(2);
    try (var storage = client(3)) {
      assertTrue(storage.bucketExists("bucket"));
    }
    assertEquals(3, requests.get());
  }

  @Test
  void theNextCallSucceedsOnceTheServiceAnswersAgain() {
    failuresLeft.set(4);
    try (var storage = client(4)) {
      assertEquals(
          StorageErrorCode.RETRYABLE,
          assertThrows(StorageException.class, () -> storage.bucketExists("bucket")).code());
      assertTrue(storage.bucketExists("bucket"));
    }
    assertEquals(5, requests.get());
  }

  @Test
  void aServiceThatRefusesTheConnectionIsReportedRetryable() throws IOException {
    int closed;
    try (var socket = new ServerSocket(0)) {
      closed = socket.getLocalPort();
    }
    try (var storage = new GcsStorageClient(config("http://127.0.0.1:" + closed), retry(2))) {
      var failure = assertThrows(StorageException.class, () -> storage.bucketExists("bucket"));
      assertEquals(StorageErrorCode.RETRYABLE, failure.code());
    }
  }

  @Test
  void anAnswerSlowerThanTheLibrarysDefaultReadTimeoutIsWaitedFor() {
    // Google's HTTP client cuts a read off after 20 seconds by default.
    answerDelay = Duration.ofSeconds(22);
    try (var storage = client(1)) {
      assertTrue(storage.bucketExists("bucket"));
    }
    assertEquals(1, requests.get());
  }

  @Test
  void theClientTakesEveryValueOfTheSetting() {
    var retry =
        DependencyRetry.fromEnvironment(
            Map.of(
                DependencyRetry.ATTEMPTS, "7",
                DependencyRetry.INITIAL_BACKOFF, "PT2S",
                DependencyRetry.MAXIMUM_BACKOFF, "PT3M",
                DependencyRetry.MULTIPLIER, "3",
                DependencyRetry.JITTER, "0",
                DependencyRetry.CONNECT_TIMEOUT, "PT45S"));
    try (var storage = new GcsStorageClient(config("http://127.0.0.1:1"), retry)) {
      var options = ((com.google.cloud.storage.Storage) storage.unwrap()).getOptions();
      var settings = options.getRetrySettings();
      assertEquals(7, settings.getMaxAttempts());
      assertEquals(Duration.ofSeconds(2), settings.getInitialRetryDelayDuration());
      assertEquals(Duration.ofMinutes(3), settings.getMaxRetryDelayDuration());
      assertEquals(3, settings.getRetryDelayMultiplier());
      assertFalse(settings.isJittered());
      assertEquals(Duration.ZERO, settings.getTotalTimeoutDuration());
      var transport = (HttpTransportOptions) options.getTransportOptions();
      assertEquals(45_000, transport.getConnectTimeout());
      assertEquals(0, transport.getReadTimeout());
    }
  }

  private void answer(HttpExchange exchange) throws IOException {
    try (exchange) {
      exchange.getRequestBody().readAllBytes();
      requests.incrementAndGet();
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      if (failuresLeft.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
        send(exchange, 503, "{\"error\":{\"code\":503,\"message\":\"unavailable\"}}");
        return;
      }
      try {
        Thread.sleep(answerDelay.toMillis());
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        return;
      }
      send(exchange, 200, "{\"kind\":\"storage#bucket\",\"name\":\"bucket\"}");
    }
  }

  private static void send(HttpExchange exchange, int status, String json) throws IOException {
    byte[] body = json.getBytes(StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(status, body.length);
    exchange.getResponseBody().write(body);
  }

  private GcsStorageClient client(int attempts) {
    return new GcsStorageClient(
        config("http://127.0.0.1:" + server.getAddress().getPort()), retry(attempts));
  }

  private static DependencyRetry retry(int attempts) {
    return DependencyRetry.fromEnvironment(
        Map.of(
            DependencyRetry.ATTEMPTS,
            Integer.toString(attempts),
            DependencyRetry.INITIAL_BACKOFF,
            "PT0S",
            DependencyRetry.MAXIMUM_BACKOFF,
            "PT0S"));
  }

  private static StorageClientSettings config(String endpoint) {
    return new StorageClientSettings(
        "gcs",
        Optional.empty(),
        Optional.of(endpoint),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Map.of("gcp.projectId", "test-project"));
  }
}
