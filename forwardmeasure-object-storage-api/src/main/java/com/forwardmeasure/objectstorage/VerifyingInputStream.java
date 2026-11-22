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

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Reads a staged object's bytes and checks them against its reference: past the expected size at
 * once, and size and SHA-256 when the stream ends ({@link StoredContentMismatchException}).
 */
public final class VerifyingInputStream extends FilterInputStream {
  private final StagedObject expected;
  private final MessageDigest digest;
  private long read;
  private boolean verified;

  public VerifyingInputStream(InputStream in, StagedObject expected) {
    super(in);
    this.expected = expected;
    try {
      this.digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("Every Java platform provides SHA-256", impossible);
    }
  }

  @Override
  public int read() throws IOException {
    int value = super.read();
    if (value < 0) verifyAtEnd();
    else {
      digest.update((byte) value);
      counted(1);
    }
    return value;
  }

  @Override
  public int read(byte[] buffer, int offset, int length) throws IOException {
    int count = super.read(buffer, offset, length);
    if (count < 0) verifyAtEnd();
    else if (count > 0) {
      digest.update(buffer, offset, count);
      counted(count);
    }
    return count;
  }

  @Override
  public long skip(long n) throws IOException {
    // Every byte must pass the digest: skipping reads.
    long skipped = 0;
    byte[] buffer = new byte[8192];
    while (skipped < n) {
      int count = read(buffer, 0, (int) Math.min(buffer.length, n - skipped));
      if (count < 0) break;
      skipped += count;
    }
    return skipped;
  }

  @Override
  public boolean markSupported() {
    return false;
  }

  @Override
  public synchronized void mark(int readlimit) {}

  @Override
  public synchronized void reset() throws IOException {
    throw new IOException("A verifying stream cannot be reset");
  }

  private void counted(int count) throws StoredContentMismatchException {
    read += count;
    if (read > expected.size()) throw new StoredContentMismatchException(expected, read, null);
  }

  private void verifyAtEnd() throws StoredContentMismatchException {
    if (verified) return;
    verified = true;
    String actual = HexFormat.of().formatHex(digest.digest());
    if (read != expected.size() || !actual.equals(expected.sha256()))
      throw new StoredContentMismatchException(expected, read, actual);
  }
}
