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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.file.NoSuchFileException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

class StorageTransportFailuresTest {
  @Test
  void failuresToReachTheServiceAreTemporaryWhereverTheyAreInTheChain() {
    assertTrue(StorageTransportFailures.temporary(new ConnectException("refused")));
    assertTrue(StorageTransportFailures.temporary(new UnknownHostException("storage")));
    assertTrue(StorageTransportFailures.temporary(new SocketTimeoutException("connect")));
    assertTrue(StorageTransportFailures.temporary(new TimeoutException("pool")));
    assertTrue(
        StorageTransportFailures.temporary(
            new RuntimeException(new UncheckedIOException(new ConnectException("refused")))));
  }

  @Test
  void otherFailuresAndInterruptionsAreNot() {
    assertFalse(StorageTransportFailures.temporary(null));
    assertFalse(StorageTransportFailures.temporary(new IOException("an error answer")));
    assertFalse(StorageTransportFailures.temporary(new NoSuchFileException("/missing")));
    assertFalse(StorageTransportFailures.temporary(new IllegalArgumentException("invalid")));
    assertFalse(
        StorageTransportFailures.temporary(
            new RuntimeException(new InterruptedIOException("stopping"))));
    assertFalse(
        StorageTransportFailures.temporary(new RuntimeException(new InterruptedException())));
  }
}
