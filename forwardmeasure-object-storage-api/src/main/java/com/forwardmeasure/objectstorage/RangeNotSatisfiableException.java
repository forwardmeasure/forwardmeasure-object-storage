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

/**
 * A {@code Range} header that selects no byte of the object (RFC 9110 §15.5.17): the service
 * answers 416 with {@code Content-Range: bytes *}{@code /<completeLength>}.
 */
public class RangeNotSatisfiableException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  private final long completeLength;

  public RangeNotSatisfiableException(String range, long completeLength) {
    super("Range " + range + " selects no byte of a " + completeLength + "-byte object");
    this.completeLength = completeLength;
  }

  /** The object's complete length in bytes. */
  public long completeLength() {
    return completeLength;
  }
}
