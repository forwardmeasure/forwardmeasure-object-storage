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
package com.forwardmeasure.objectstorage.core;

import com.forwardmeasure.platform.retry.TemporaryFailures;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/**
 * Whether a failure of a call to a storage service came from reaching it, so the same call may
 * succeed on a later attempt: the provider clients report such a failure, after the last attempt of
 * the platform's dependency-retry setting, as {@link
 * com.forwardmeasure.objectstorage.StorageErrorCode#RETRYABLE}. Decided by type, never by message.
 */
public final class StorageTransportFailures {
  private StorageTransportFailures() {}

  /**
   * True when {@code failure}, or a cause of it, is a connection failure ({@link
   * TemporaryFailures#connectionFailure}: refused, reset, unreachable, unresolved, one attempt's
   * own socket timeout) or a transport's {@link TimeoutException}. An interruption is never
   * temporary: the work is stopping. Any other failure (an error answer, a local file or stream
   * that cannot be read, content that differs from what was stored) is not decided here.
   */
  public static boolean temporary(Throwable failure) {
    if (failure == null) return false;
    if (TemporaryFailures.connectionFailure(failure)) return true;
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (cause instanceof InterruptedException) return false;
      if (cause instanceof InterruptedIOException && !(cause instanceof SocketTimeoutException))
        return false;
      if (cause instanceof TimeoutException) return true;
    }
    return false;
  }
}
