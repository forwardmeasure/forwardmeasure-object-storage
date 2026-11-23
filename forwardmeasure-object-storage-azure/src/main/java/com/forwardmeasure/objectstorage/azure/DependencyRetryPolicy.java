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

import com.azure.core.http.HttpPipelineCallContext;
import com.azure.core.http.HttpPipelineNextPolicy;
import com.azure.core.http.HttpPipelineNextSyncPolicy;
import com.azure.core.http.HttpPipelinePosition;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.policy.HttpPipelinePolicy;
import com.azure.core.http.policy.RetryPolicy;
import com.azure.core.http.policy.RetryStrategy;
import com.forwardmeasure.objectstorage.core.StorageTransportFailures;
import com.forwardmeasure.platform.retry.Backoff;
import com.forwardmeasure.platform.retry.DependencyRetry;
import com.forwardmeasure.platform.retry.TemporaryFailures;
import java.time.Duration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.PrematureCloseException;

/**
 * The Blob Storage client's retry, with the platform's dependency-retry setting: up to {@code
 * attempts} attempts in all, each wait the platform {@link Backoff} after that many failures (its
 * initial wait, maximum, multiplier and jitter; a wait the service names in a {@code Retry-After}
 * header is honoured instead). A request is tried again after a 408, 429 or a 5xx other than 501
 * and 505 ({@link TemporaryFailures#temporaryHttpStatus}), a connection failure ({@link
 * StorageTransportFailures#temporary}), or a connection closed before the answer ({@link
 * PrematureCloseException}); the answer or failure of the last attempt is the call's.
 *
 * <p>It runs once per call, before the storage client's own retry policy (given one try), so every
 * attempt passes again through the policies after it: each is dated and signed anew. The storage
 * policy cannot take the setting: its exponential waits are {@code (2^(n-1) - 1)} times one delay,
 * with no multiplier and no jitter.
 */
final class DependencyRetryPolicy implements HttpPipelinePolicy {
  private final RetryPolicy retries;

  DependencyRetryPolicy(DependencyRetry retry) {
    this.retries = new RetryPolicy(new Strategy(retry));
  }

  @Override
  public Mono<HttpResponse> process(HttpPipelineCallContext context, HttpPipelineNextPolicy next) {
    return retries.process(context, next);
  }

  @Override
  public HttpResponse processSync(
      HttpPipelineCallContext context, HttpPipelineNextSyncPolicy next) {
    return retries.processSync(context, next);
  }

  @Override
  public HttpPipelinePosition getPipelinePosition() {
    return HttpPipelinePosition.PER_CALL;
  }

  /** The platform setting as the client library's retry strategy. */
  static final class Strategy implements RetryStrategy {
    private final int attempts;
    private final Backoff backoff;

    Strategy(DependencyRetry retry) {
      Objects.requireNonNull(retry, "retry");
      this.attempts = retry.attempts();
      this.backoff = retry.backoff();
    }

    /** The retries after the first attempt. */
    @Override
    public int getMaxRetries() {
      return attempts - 1;
    }

    /** The wait after the failed try {@code retryAttempts} (0 for the first attempt). */
    @Override
    public Duration calculateRetryDelay(int retryAttempts) {
      return backoff.jittered(retryAttempts + 1, ThreadLocalRandom.current().nextDouble());
    }

    @Override
    public boolean shouldRetry(HttpResponse response) {
      return TemporaryFailures.temporaryHttpStatus(response.getStatusCode());
    }

    @Override
    public boolean shouldRetryException(Throwable throwable) {
      if (StorageTransportFailures.temporary(throwable)) return true;
      Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
      for (Throwable cause = throwable; cause != null && seen.add(cause); cause = cause.getCause())
        if (cause instanceof PrematureCloseException) return true;
      return false;
    }
  }
}
