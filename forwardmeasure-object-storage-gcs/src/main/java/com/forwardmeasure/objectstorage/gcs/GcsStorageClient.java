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

import com.forwardmeasure.core.retry.DependencyRetry;
import com.forwardmeasure.objectstorage.Bucket;
import com.forwardmeasure.objectstorage.DefaultObjectMetadata;
import com.forwardmeasure.objectstorage.ObjectChecksums;
import com.forwardmeasure.objectstorage.ObjectInfo;
import com.forwardmeasure.objectstorage.StagedObject;
import com.forwardmeasure.objectstorage.StagingParts;
import com.forwardmeasure.objectstorage.StorageClient;
import com.forwardmeasure.objectstorage.StorageException;
import com.forwardmeasure.objectstorage.StorageObject;
import com.forwardmeasure.objectstorage.core.NamedStorageClientConfig;
import com.forwardmeasure.objectstorage.core.StorageTransportFailures;
import com.google.api.gax.paging.Page;
import com.google.api.gax.retrying.RetrySettings;
import com.google.auth.Credentials;
import com.google.auth.ServiceAccountSigner;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.HttpMethod;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.Storage.BucketListOption;
import com.google.cloud.storage.Storage.SignUrlOption;
import com.google.cloud.storage.StorageOptions;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URL;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

public final class GcsStorageClient implements StorageClient {
  private static final String PROVIDER_ID = "gcs";

  private final NamedStorageClientConfig config;
  private final Storage storage;
  private final Credentials creds;

  /**
   * A client of the Google Cloud Storage service {@code config} names, retrying a failed call with
   * the platform's dependency-retry setting this process's environment gives ({@link
   * DependencyRetry#configured()}).
   *
   * @throws com.forwardmeasure.core.retry.RetrySettingRefused naming the variable, when a value of
   *     the setting cannot be used
   */
  public GcsStorageClient(NamedStorageClientConfig config) {
    this(config, DependencyRetry.configured());
  }

  /**
   * A client of the Google Cloud Storage service {@code config} names. A call the library may
   * repeat (its default retry strategy: idempotent calls only, on a 408, 429, 5xx or a connection
   * failure) is made up to {@code retry.attempts()} times, waiting {@code retry.backoff()}'s
   * initial, maximum and multiplier between attempts, with no total clock; after the last, the call
   * fails with {@link StorageException} {@link
   * com.forwardmeasure.objectstorage.StorageErrorCode#RETRYABLE}. The library draws its jitter
   * itself, from none up to the whole wait, when the setting's jitter is above zero. Opening a
   * connection takes at most {@code retry.connectTimeout()}; an answer is waited for however long
   * it takes (no read timeout).
   */
  public GcsStorageClient(NamedStorageClientConfig config, DependencyRetry retry) {
    this(config, buildStorage(config, retry));
  }

  private GcsStorageClient(NamedStorageClientConfig config, StorageAndCreds sc) {
    this(config, sc.storage(), sc.creds());
  }

  GcsStorageClient(NamedStorageClientConfig config, Storage storage, Credentials creds) {
    this.config = config;
    this.storage = storage;
    this.creds = creds;
  }

  @Override
  public List<Bucket> listBuckets() {
    try {
      Page<com.google.cloud.storage.Bucket> page = storage.list(BucketListOption.pageSize(1000));
      List<Bucket> out = new ArrayList<>();
      for (com.google.cloud.storage.Bucket b : page.iterateAll()) {
        out.add(
            new Bucket(
                b.getName(),
                b.getCreateTimeOffsetDateTime().toInstant(),
                b.getLocation(),
                Map.of(),
                Map.of()));
      }
      return out;
    } catch (Exception e) {
      throw mapException("Failed to list buckets", e);
    }
  }

  @Override
  public Bucket createBucket(CreateBucketRequest request) {
    final String bucket = request.bucketName();
    try {
      BucketInfo.Builder builder = BucketInfo.newBuilder(bucket);

      String location = request.attributes() == null ? null : request.attributes().get("location");
      if (location != null && !location.isBlank()) {
        builder.setLocation(location);
      }

      com.google.cloud.storage.Bucket created = storage.create(builder.build());

      return new Bucket(
          created.getName(),
          millisToInstant(created.getCreateTime()),
          created.getLocation(),
          request.tags(),
          request.attributes());

    } catch (com.google.cloud.storage.StorageException e) {
      if (e.getCode() == 409) {
        throw StorageException.conflict(PROVIDER_ID, "Bucket already exists: " + bucket, e);
      }
      throw mapException("Failed to create bucket: " + bucket, e);
    } catch (Exception e) {
      throw mapException("Failed to create bucket: " + bucket, e);
    }
  }

  @Override
  public void deleteBucket(DeleteBucketRequest request) {
    final String bucket = request.bucketName();
    try {
      if (request.forceDeleteContents()) {
        deleteAllObjects(bucket);
      }
      storage.delete(bucket);
    } catch (com.google.cloud.storage.StorageException e) {
      if (e.getCode() == 404) {
        return;
      }
      throw mapException("Failed to delete bucket: " + bucket, e);
    } catch (Exception e) {
      throw mapException("Failed to delete bucket: " + bucket, e);
    }
  }

  /**
   * Whether the bucket exists, asked as a listing of at most one object: that needs only {@code
   * storage.objects.list}, which every role that reads or writes the bucket's objects grants
   * ({@code roles/storage.objectUser}, {@code objectViewer}, {@code objectAdmin}). A get of the
   * bucket's metadata would need {@code storage.buckets.get}, which those roles do not grant, so a
   * workload that may use the bucket could not ask whether it exists. A bucket that does not exist
   * answers 404.
   */
  @Override
  public boolean bucketExists(String bucketName) {
    try {
      storage.list(
          bucketName, BlobListOption.pageSize(1), BlobListOption.fields(Storage.BlobField.NAME));
      return true;
    } catch (com.google.cloud.storage.StorageException e) {
      if (e.getCode() == 404) return false;
      throw mapException("Failed to check bucket existence: " + bucketName, e);
    } catch (Exception e) {
      throw mapException("Failed to check bucket existence: " + bucketName, e);
    }
  }

  @Override
  public Optional<Bucket> getBucket(String bucketName) {
    try {
      com.google.cloud.storage.Bucket bucket = storage.get(bucketName);
      if (bucket == null) {
        return Optional.empty();
      }

      return Optional.of(
          new Bucket(
              bucket.getName(),
              millisToInstant(bucket.getCreateTime()),
              bucket.getLocation(),
              Map.of(),
              Map.of()));
    } catch (Exception e) {
      throw mapException("Failed to get bucket: " + bucketName, e);
    }
  }

  @Override
  public ListObjectsResponse listObjects(ListObjectsRequest request) {
    return listObjects(request, false);
  }

  @Override
  public ListObjectRevisionsResponse listObjectRevisions(ListObjectsRequest request) {
    return ListObjectRevisionsResponse.contentVersions(listObjectVersions(request));
  }

  @Override
  public ListObjectsResponse listObjectVersions(ListObjectsRequest request) {
    if (request.delimiter() != null && !request.delimiter().isBlank())
      throw new IllegalArgumentException("Version listings do not support delimiter grouping");
    return listObjects(request, true);
  }

  private ListObjectsResponse listObjects(ListObjectsRequest request, boolean versions) {
    try {
      List<BlobListOption> options = new ArrayList<>();
      if (versions) options.add(BlobListOption.versions(true));

      if (request.prefix() != null && !request.prefix().isBlank()) {
        options.add(BlobListOption.prefix(request.prefix()));
      }
      if (request.delimiter() != null && !request.delimiter().isBlank()) {
        options.add(BlobListOption.delimiter(request.delimiter()));
      }
      if (request.maxKeys() > 0) {
        options.add(BlobListOption.pageSize(request.maxKeys()));
      }
      if (request.continuationToken() != null && !request.continuationToken().isBlank()) {
        options.add(BlobListOption.pageToken(request.continuationToken()));
      }

      Page<Blob> page = storage.list(request.bucketName(), options.toArray(BlobListOption[]::new));

      List<ObjectInfo> out = new ArrayList<>();
      for (Blob blob : page.getValues()) {
        out.add(
            new ObjectInfo(
                request.bucketName(),
                blob.getName(),
                blob.getSize() == null ? 0L : blob.getSize(),
                millisToInstant(blob.getUpdateTime()),
                blob.getEtag(),
                blob.getGeneration() == null ? null : String.valueOf(blob.getGeneration()),
                blob.getStorageClass() == null ? null : blob.getStorageClass().name(),
                blob.getMetadata() == null ? Map.of() : blob.getMetadata(),
                Map.of()));
      }

      String next = page.getNextPageToken();
      boolean truncated = next != null && !next.isBlank();

      return new ListObjectsResponse(out, next, truncated);

    } catch (Exception e) {
      throw mapException("Failed to list objects: " + request.bucketName(), e);
    }
  }

  @Override
  public ObjectInfo headObject(HeadObjectRequest request) {
    try {
      Blob blob = storage.get(blobId(request.bucketName(), request.key(), request.versionId()));
      if (blob == null) {
        throw StorageException.notFound(
            PROVIDER_ID,
            "Object not found: "
                + describe(request.bucketName(), request.key(), request.versionId()),
            null);
      }

      return new ObjectInfo(
          request.bucketName(),
          request.key(),
          blob.getSize() == null ? 0L : blob.getSize(),
          millisToInstant(blob.getUpdateTime()),
          blob.getEtag(),
          blob.getGeneration() == null ? null : String.valueOf(blob.getGeneration()),
          blob.getStorageClass() == null ? null : blob.getStorageClass().name(),
          blob.getMetadata() == null ? Map.of() : blob.getMetadata(),
          Map.of(),
          checksums(blob));

    } catch (StorageException e) {
      throw e;
    } catch (Exception e) {
      throw mapException("Failed to head object: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  @Override
  public StorageObject getObject(GetObjectRequest request) {
    try {
      Blob blob = storage.get(blobId(request.bucketName(), request.key(), request.versionId()));
      if (blob == null) {
        throw StorageException.notFound(
            PROVIDER_ID,
            "Object not found: "
                + describe(request.bucketName(), request.key(), request.versionId()),
            null);
      }
      // Read exactly the generation the metadata describes: an unpinned reader could return a
      // newer generation written between the two calls.
      BlobId id = BlobId.of(request.bucketName(), request.key(), blob.getGeneration());

      DefaultObjectMetadata metadata =
          new DefaultObjectMetadata(
              blob.getContentType(),
              blob.getSize() == null ? 0L : blob.getSize(),
              blob.getEtag(),
              blob.getGeneration() == null ? null : String.valueOf(blob.getGeneration()),
              millisToInstant(blob.getUpdateTime()),
              blob.getMetadata() == null ? Map.of() : blob.getMetadata(),
              Map.of(),
              Map.of(),
              blob.getContentEncoding(),
              blob.getCacheControl(),
              blob.getContentDisposition(),
              blob.getContentLanguage(),
              checksums(blob));

      ReadChannel channel = storage.reader(id);
      try {
        Long start = request.rangeStartInclusive();
        Long end = request.rangeEndInclusive();
        if (start != null && start > 0) {
          channel.seek(start);
        }

        InputStream base = Channels.newInputStream(channel);
        InputStream content =
            (end == null) ? base : new BoundedInputStream(base, rangeLimit(start, end));

        return new GcsStorageObject(
            request.bucketName(), request.key(), metadata, channel, content);
      } catch (Exception failure) {
        try {
          channel.close();
        } catch (Exception cleanup) {
          failure.addSuppressed(cleanup);
        }
        throw failure;
      }

    } catch (StorageException e) {
      throw e;
    } catch (Exception e) {
      throw mapException("Failed to get object: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  @Override
  public PutObjectResult putObject(PutObjectRequest request) {
    try {
      BlobId id = BlobId.of(request.bucketName(), request.key());
      BlobInfo.Builder info = BlobInfo.newBuilder(id);

      if (request.contentType() != null && !request.contentType().isBlank()) {
        info.setContentType(request.contentType());
      }
      if (request.userMetadata() != null && !request.userMetadata().isEmpty()) {
        info.setMetadata(request.userMetadata());
      }

      BlobInfo blob;
      PutPrecondition precondition = request.precondition();
      if (request.filePath() != null) {
        blob = storage.createFrom(info.build(), request.filePath(), gcsWriteOptions(precondition));
      } else if (request.bytes() != null) {
        blob = storage.create(info.build(), request.bytes(), gcsTargetOptions(precondition));
      } else if (request.stream() != null) {
        blob = writeStream(info.build(), request.stream(), precondition);
      } else {
        throw new IllegalArgumentException(
            "Exactly one of filePath, bytes, or stream must be provided");
      }

      return new PutObjectResult(
          request.bucketName(),
          request.key(),
          blob.getEtag(),
          blob.getGeneration() == null ? null : String.valueOf(blob.getGeneration()));

    } catch (Exception e) {
      throw mapException("Failed to put object: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  /**
   * Always empty, and that is complete, not a gap: {@link #stage} writes a multi-part payload
   * through a resumable upload session ({@code blobWriteSession}), and a single-part one with one
   * create. A resumable session that is never finalised creates no object; GCS offers no listing of
   * sessions, and discards a session and its data one week after it began. This client never starts
   * an XML multipart upload, the only GCS upload whose parts are kept and listable until aborted.
   * So nothing an interrupted upload leaves behind here can be listed or aborted.
   */
  @Override
  public ListIncompleteUploadsResponse listIncompleteUploads(ListIncompleteUploadsRequest request) {
    java.util.Objects.requireNonNull(request, "request");
    return new ListIncompleteUploadsResponse(List.of(), null, false);
  }

  /**
   * Refused: this provider never lists an incomplete upload ({@link #listIncompleteUploads}), so
   * there is none to abort.
   */
  @Override
  public void abortIncompleteUpload(IncompleteUpload upload) {
    throw StorageException.invalidRequest(
        PROVIDER_ID,
        "GCS lists no incomplete uploads; "
            + upload.bucketName()
            + "/"
            + upload.key()
            + " cannot be one",
        null);
  }

  @Override
  public StagedObject stage(StageRequest request, InputStream content) throws IOException {
    // GCS has no part count: every part is the initial length, and the resumable upload sends it
    // in its own chunks as it is written.
    var parts = new StagingParts(PROVIDER_ID, content, StagingParts.INITIAL_PART_BYTES, 0);
    StagingParts.Part first = parts.next();
    BlobInfo.Builder builder = BlobInfo.newBuilder(BlobId.of(request.bucketName(), request.key()));
    if (request.contentType() != null && !request.contentType().isBlank())
      builder.setContentType(request.contentType());
    if (!request.userMetadata().isEmpty()) builder.setMetadata(request.userMetadata());
    BlobInfo info = builder.build();
    String described = request.bucketName() + "/" + request.key();
    if (first.last()) {
      try {
        Blob blob = storage.create(info, first.bytes());
        return staged(request, parts, blob.getGeneration(), blob.getEtag());
      } catch (Exception e) {
        throw mapException("Failed to put object: " + described, e);
      }
    }
    com.google.cloud.storage.BlobWriteSession session;
    java.nio.channels.WritableByteChannel channel;
    try {
      session = storage.blobWriteSession(info);
      channel = session.open();
    } catch (Exception e) {
      throw storageFailure("Failed to start the upload of " + described, e);
    }
    // A failure leaves the channel open: closing it would finalise the bytes written so far as the
    // object. A resumable session that is never finalised creates no object.
    for (StagingParts.Part part = first; part != null; part = parts.next()) {
      try {
        for (byte[] chunk : part.chunks()) {
          var buffer = java.nio.ByteBuffer.wrap(chunk);
          while (buffer.hasRemaining()) channel.write(buffer);
        }
      } catch (Exception e) {
        throw storageFailure("Failed to upload " + described, e);
      }
    }
    try {
      channel.close();
      BlobInfo written = session.getResult().get();
      return staged(request, parts, written.getGeneration(), written.getEtag());
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw StorageException.internal(
          PROVIDER_ID, "Interrupted while finishing the upload of " + described, interrupted);
    } catch (Exception e) {
      throw storageFailure("Failed to finish the upload of " + described, e);
    }
  }

  /** The Google storage failure inside a channel's or future's wrapping, by its code. */
  private StorageException storageFailure(String message, Exception e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      if (cause instanceof com.google.cloud.storage.StorageException g)
        return withCause(mapException(message, g), e);
      if (cause instanceof StorageException ours) return ours;
    }
    return StorageException.internal(PROVIDER_ID, message, e);
  }

  /** Keeps the outer wrapping too, so no exception information is lost. */
  private static StorageException withCause(StorageException mapped, Exception outer) {
    if (mapped.getCause() != outer) mapped.addSuppressed(outer);
    return mapped;
  }

  private StagedObject staged(
      StageRequest request, StagingParts parts, Long generation, String etag) {
    return new StagedObject(
        URI.create(
            StorageClient.buildPlatformUri(config.backend(), request.bucketName(), request.key())),
        request.bucketName(),
        request.key(),
        generation == null ? null : String.valueOf(generation),
        etag,
        parts.size(),
        parts.sha256());
  }

  @Override
  public void deleteObject(DeleteObjectRequest request) {
    try {
      storage.delete(blobId(request.bucketName(), request.key(), request.versionId()));
    } catch (Exception e) {
      if (e instanceof com.google.cloud.storage.StorageException g && g.getCode() == 404) {
        return;
      }
      throw mapException(
          "Failed to delete object: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  @Override
  public PresignedRequest presignGet(PresignGetRequest request) {
    return signUrl(
        request.bucketName(),
        request.key(),
        request.expires(),
        HttpMethod.GET,
        null,
        request.versionId());
  }

  @Override
  public PresignedRequest presignPut(PresignPutRequest request) {
    return signUrl(
        request.bucketName(),
        request.key(),
        request.expires(),
        HttpMethod.PUT,
        request.contentType(),
        null);
  }

  @Override
  public Object unwrap() {
    return storage;
  }

  @Override
  public void close() {
    // google-cloud-storage Storage has no close()
  }

  private void deleteAllObjects(String bucket) {
    String pageToken = null;
    while (true) {
      Page<Blob> page =
          (pageToken == null)
              ? storage.list(bucket)
              : storage.list(bucket, BlobListOption.pageToken(pageToken));

      for (Blob blob : page.getValues()) {
        storage.delete(blob.getBlobId());
      }

      pageToken = page.getNextPageToken();
      if (pageToken == null || pageToken.isBlank()) {
        break;
      }
    }
  }

  private static Storage.BlobTargetOption[] gcsTargetOptions(PutPrecondition precondition) {
    if (precondition == null || precondition.kind() == PutPrecondition.Kind.NONE) {
      return new Storage.BlobTargetOption[0];
    }
    return switch (precondition.kind()) {
      case NONE -> new Storage.BlobTargetOption[0];
      case IF_ABSENT -> new Storage.BlobTargetOption[] {Storage.BlobTargetOption.doesNotExist()};
      case IF_MATCH ->
          new Storage.BlobTargetOption[] {
            Storage.BlobTargetOption.generationMatch(parseGcsGeneration(precondition))
          };
    };
  }

  private static Storage.BlobWriteOption[] gcsWriteOptions(PutPrecondition precondition) {
    if (precondition == null || precondition.kind() == PutPrecondition.Kind.NONE) {
      return new Storage.BlobWriteOption[0];
    }
    return switch (precondition.kind()) {
      case NONE -> new Storage.BlobWriteOption[0];
      case IF_ABSENT -> new Storage.BlobWriteOption[] {Storage.BlobWriteOption.doesNotExist()};
      case IF_MATCH ->
          new Storage.BlobWriteOption[] {
            Storage.BlobWriteOption.generationMatch(parseGcsGeneration(precondition))
          };
    };
  }

  private static long parseGcsGeneration(PutPrecondition precondition) {
    String version = precondition.versionId();
    if (version == null || version.isBlank()) {
      throw new IllegalArgumentException("GCS IF_MATCH precondition requires numeric versionId");
    }
    try {
      return Long.parseLong(version.trim());
    } catch (NumberFormatException invalid) {
      throw new IllegalArgumentException(
          "GCS IF_MATCH precondition versionId must be a numeric generation: " + version, invalid);
    }
  }

  private BlobInfo writeStream(BlobInfo info, InputStream in, PutPrecondition precondition)
      throws IOException {
    com.google.cloud.storage.BlobWriteSession session =
        storage.blobWriteSession(info, gcsWriteOptions(precondition));
    try (var channel = session.open()) {
      in.transferTo(Channels.newOutputStream(channel));
    }
    try {
      BlobInfo committed = session.getResult().get();
      if (committed == null) {
        throw StorageException.internal(
            PROVIDER_ID,
            "GCS upload session returned no committed metadata for " + info.getBlobId(),
            null);
      }
      return committed;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw StorageException.internal(
          PROVIDER_ID,
          "Interrupted while awaiting committed metadata for " + info.getBlobId(),
          interrupted);
    } catch (Exception e) {
      throw storageFailure("Failed to finish stream upload of " + info.getBlobId(), e);
    }
  }

  /**
   * {@code generation} (a version id), when given, is signed into the link as the {@code
   * generation} query parameter, so the link reads exactly that generation.
   */
  private PresignedRequest signUrl(
      String bucket,
      String key,
      Duration expires,
      HttpMethod method,
      String contentType,
      String generation) {
    try {
      BlobInfo info = BlobInfo.newBuilder(BlobId.of(bucket, key)).build();

      List<SignUrlOption> options = new ArrayList<>();
      options.add(SignUrlOption.httpMethod(method));
      options.add(SignUrlOption.withV4Signature());
      config
          .publicEndpoint()
          .ifPresent(
              endpoint -> options.add(SignUrlOption.withHostName(signingEndpoint(endpoint))));

      if (creds instanceof ServiceAccountSigner signer) {
        options.add(SignUrlOption.signWith(signer));
      }
      if (generation != null) {
        options.add(SignUrlOption.withQueryParams(Map.of("generation", generation)));
      }

      if (contentType != null && !contentType.isBlank()) {
        options.add(SignUrlOption.withContentType());
        BlobId id = BlobId.of(bucket, key);
        BlobInfo.Builder builder = BlobInfo.newBuilder(id);
        builder.setContentType(contentType);
        info = builder.build();
      }

      URL url =
          storage.signUrl(
              info, expires.toSeconds(), TimeUnit.SECONDS, options.toArray(SignUrlOption[]::new));

      URI capability = URI.create(url.toString());
      Map<String, String> headers =
          contentType == null || contentType.isBlank()
              ? Map.of()
              : Map.of("content-type", contentType);
      return new PresignedRequest(capability, headers);

    } catch (IllegalStateException e) {
      throw StorageException.invalidRequest(
          PROVIDER_ID,
          "Cannot sign URL with current credentials (need ServiceAccountSigner-capable creds)",
          e);
    } catch (Exception e) {
      throw mapException("Failed to presign " + method + ": " + bucket + "/" + key, e);
    }
  }

  /** Signing must include the public authority; never rewrite a signed path or query afterward. */
  private static String signingEndpoint(String endpoint) {
    URI uri = URI.create(endpoint);
    String path = uri.getRawPath();
    if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
        || uri.getHost() == null
        || uri.getRawUserInfo() != null
        || uri.getRawQuery() != null
        || uri.getRawFragment() != null
        || (path != null && !path.isEmpty() && !path.equals("/"))) {
      throw StorageException.invalidRequest(
          PROVIDER_ID,
          "Public GCS endpoint must be an HTTP(S) origin without a path, query or fragment",
          null);
    }
    return uri.getScheme() + "://" + uri.getRawAuthority();
  }

  private StorageException mapException(String message, Exception e) {
    if (e instanceof StorageException se) {
      return se;
    }
    if (e instanceof com.google.cloud.storage.StorageException g) {
      int code = g.getCode();
      if (code == 404) {
        return StorageException.notFound(PROVIDER_ID, message, g);
      }
      if (code == 403) {
        return StorageException.accessDenied(PROVIDER_ID, message, g);
      }
      if (code == 409 || code == 412) {
        return StorageException.conflict(PROVIDER_ID, message, g);
      }
      // A timeout (408), a throttle (429) or a server failure is temporary, and so is anything
      // the provider itself marks retryable (a token refresh that timed out, say).
      if (code == 408
          || code == 429
          || code == 500
          || code == 502
          || code == 503
          || code == 504
          || g.isRetryable()) {
        return StorageException.retryable(PROVIDER_ID, message, g);
      }
    }
    if (StorageTransportFailures.temporary(e)) {
      return StorageException.retryable(PROVIDER_ID, message, e);
    }
    return StorageException.internal(PROVIDER_ID, message, e);
  }

  private static BlobId blobId(String bucket, String key, String versionId) {
    if (versionId == null) return BlobId.of(bucket, key);
    try {
      return BlobId.of(bucket, key, Long.parseLong(versionId));
    } catch (NumberFormatException invalid) {
      throw new IllegalArgumentException("A GCS version is a numeric generation: " + versionId);
    }
  }

  private static String describe(String bucket, String key, String versionId) {
    return com.forwardmeasure.objectstorage.core.StorageKeys.describe(bucket, key, versionId);
  }

  private static ObjectChecksums checksums(Blob blob) {
    return new ObjectChecksums(blob.getCrc32c(), blob.getMd5());
  }

  private static Instant millisToInstant(Long millis) {
    return millis == null ? null : Instant.ofEpochMilli(millis);
  }

  private static long rangeLimit(Long start, Long end) {
    long s = start == null ? 0L : start;
    long e = end;
    if (e < s) {
      return 0L;
    }
    long difference = e - s;
    return difference == Long.MAX_VALUE ? Long.MAX_VALUE : difference + 1;
  }

  /** The library's retry settings with the platform setting's attempts and waits, no total. */
  static RetrySettings retrySettings(DependencyRetry retry) {
    var backoff = retry.backoff();
    return StorageOptions.getDefaultRetrySettings().toBuilder()
        .setMaxAttempts(retry.attempts())
        .setInitialRetryDelayDuration(backoff.initial())
        .setMaxRetryDelayDuration(backoff.maximum())
        .setRetryDelayMultiplier(backoff.multiplier())
        .setJittered(backoff.jitter() > 0 && !backoff.initial().isZero())
        .setTotalTimeoutDuration(Duration.ZERO)
        .build();
  }

  /**
   * The library's HTTP transport, opening a connection within the platform's connect timeout and
   * with no read timeout (0: none; the library's default cuts off an answer after 20 seconds).
   */
  static HttpTransportOptions transportOptions(DependencyRetry retry) {
    long connect = retry.connectTimeout().toMillis();
    return StorageOptions.getDefaultHttpTransportOptions().toBuilder()
        .setConnectTimeout(connect > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) connect)
        .setReadTimeout(0)
        .build();
  }

  private static StorageAndCreds buildStorage(NamedStorageClientConfig cfg, DependencyRetry retry) {
    try {
      String projectId = cfg.properties().get("gcp.projectId");
      String credsPath = cfg.properties().get("gcp.credentialsPath");

      StorageOptions.Builder builder =
          StorageOptions.newBuilder()
              .setRetrySettings(retrySettings(retry))
              .setTransportOptions(transportOptions(retry));

      Credentials creds;
      if (credsPath != null && !credsPath.isBlank()) {
        try (InputStream in = Files.newInputStream(Path.of(credsPath))) {
          creds = GoogleCredentials.fromStream(in);
        }
        // Emulators do not expose an OAuth token endpoint. Keep the
        // service-account credential as the URL signer while using
        // anonymous transport credentials for an explicitly configured
        // endpoint. Native GCS continues to authenticate with the same
        // service-account credential.
        builder.setCredentials(cfg.endpoint().isPresent() ? NoCredentials.getInstance() : creds);
      } else if (cfg.endpoint().isPresent()) {
        creds = NoCredentials.getInstance();
        builder.setCredentials(creds);
      } else {
        creds = GoogleCredentials.getApplicationDefault();
        builder.setCredentials(creds);
      }

      if (projectId != null && !projectId.isBlank()) {
        builder.setProjectId(projectId);
      }

      cfg.endpoint().ifPresent(builder::setHost);

      return new StorageAndCreds(builder.build().getService(), creds);

    } catch (Exception e) {
      throw StorageException.invalidRequest(PROVIDER_ID, "Failed to initialize GCS client", e);
    }
  }

  private static final class BoundedInputStream extends InputStream {
    private final InputStream delegate;
    private long remaining;

    private BoundedInputStream(InputStream delegate, long maxBytes) {
      this.delegate = delegate;
      this.remaining = maxBytes;
    }

    @Override
    public int read() throws IOException {
      if (remaining <= 0) {
        return -1;
      }
      int b = delegate.read();
      if (b >= 0) {
        remaining--;
      }
      return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      Objects.checkFromIndexSize(off, len, b.length);
      if (len == 0) {
        return 0;
      }
      if (remaining <= 0) {
        return -1;
      }
      int toRead = (int) Math.min(len, remaining);
      int n = delegate.read(b, off, toRead);
      if (n > 0) {
        remaining -= n;
      }
      return n;
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }

  private static final class GcsStorageObject implements StorageObject {
    private final String bucket;
    private final String key;
    private final DefaultObjectMetadata metadata;
    private final ReadChannel channel;
    private final InputStream stream;

    private GcsStorageObject(
        String bucket,
        String key,
        DefaultObjectMetadata metadata,
        ReadChannel channel,
        InputStream stream) {
      this.bucket = bucket;
      this.key = key;
      this.metadata = metadata;
      this.channel = channel;
      this.stream = stream;
    }

    @Override
    public String bucketName() {
      return bucket;
    }

    @Override
    public String key() {
      return key;
    }

    @Override
    public DefaultObjectMetadata metadata() {
      return metadata;
    }

    @Override
    public InputStream content() {
      return stream;
    }

    @Override
    public void close() {
      com.forwardmeasure.objectstorage.core.StorageCleanup.closeQuietly(
          GcsStorageClient.class, channel);
      com.forwardmeasure.objectstorage.core.StorageCleanup.closeQuietly(
          GcsStorageClient.class, stream);
    }
  }

  private record StorageAndCreds(Storage storage, Credentials creds) {}
}
