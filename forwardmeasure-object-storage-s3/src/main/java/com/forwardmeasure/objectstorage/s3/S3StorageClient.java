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

import com.forwardmeasure.core.retry.Backoff;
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
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.zip.CRC32C;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.StandardRetryStrategy;
import software.amazon.awssdk.retries.api.BackoffStrategy;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.BucketAlreadyExistsException;
import software.amazon.awssdk.services.s3.model.BucketAlreadyOwnedByYouException;
import software.amazon.awssdk.services.s3.model.BucketLocationConstraint;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateBucketConfiguration;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListBucketsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedPutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;

public final class S3StorageClient implements StorageClient {

  private static final String PROVIDER = "s3";
  private static final Logger LOG = LoggerFactory.getLogger(S3StorageClient.class);

  private final NamedStorageClientConfig config;
  private final S3Client s3;
  private final S3Presigner presigner;

  /**
   * A client of the S3-compatible service {@code config} names, retrying a failed call with the
   * platform's dependency-retry setting this process's environment gives ({@link
   * DependencyRetry#configured()}).
   *
   * @throws com.forwardmeasure.core.retry.RetrySettingRefused naming the variable, when a value of
   *     the setting cannot be used
   */
  public S3StorageClient(NamedStorageClientConfig config) {
    this(config, DependencyRetry.configured());
  }

  /**
   * A client of the S3-compatible service {@code config} names. A call the SDK may repeat (its
   * standard retry conditions: a 5xx, throttling, a connection or I/O failure) is made up to {@code
   * retry.attempts()} times, waiting {@code retry.backoff()} between attempts (the SDK's retry
   * quota off, so the setting alone bounds it); after the last, the call fails with {@link
   * StorageException} {@link com.forwardmeasure.objectstorage.StorageErrorCode#RETRYABLE}. Opening
   * a connection, or waiting for a pooled one, takes at most {@code retry.connectTimeout()}; an
   * answer is waited for however long it takes (no socket timeout).
   */
  public S3StorageClient(NamedStorageClientConfig config, DependencyRetry retry) {
    this.config = config;
    this.s3 = buildS3Client(config, retry);
    this.presigner = buildPresigner(config);
  }

  // =========================
  // Buckets
  // =========================

  @Override
  public List<Bucket> listBuckets() {
    try {
      ListBucketsResponse resp = s3.listBuckets();
      List<Bucket> out = new ArrayList<>(resp.buckets().size());
      resp.buckets()
          .forEach(b -> out.add(new Bucket(b.name(), b.creationDate(), null, Map.of(), Map.of())));
      return out;
    } catch (Exception e) {
      throw mapException("Failed to list buckets", e);
    }
  }

  @Override
  public Bucket createBucket(CreateBucketRequest request) {
    final String bucket = request.bucketName();
    try {
      software.amazon.awssdk.services.s3.model.CreateBucketRequest.Builder b =
          software.amazon.awssdk.services.s3.model.CreateBucketRequest.builder().bucket(bucket);

      String region = config.region().orElse("us-east-1");
      if (!"us-east-1".equalsIgnoreCase(region)) {
        try {
          b.createBucketConfiguration(
              CreateBucketConfiguration.builder()
                  .locationConstraint(BucketLocationConstraint.fromValue(region))
                  .build());
        } catch (IllegalArgumentException ignored) {
          // S3-compatible services or unknown region strings may not map cleanly.
        }
      }

      s3.createBucket(b.build());

      return new Bucket(bucket, null, null, request.tags(), request.attributes());

    } catch (BucketAlreadyOwnedByYouException | BucketAlreadyExistsException e) {
      throw StorageException.conflict(PROVIDER, "Bucket already exists: " + bucket, e);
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

      s3.deleteBucket(
          software.amazon.awssdk.services.s3.model.DeleteBucketRequest.builder()
              .bucket(bucket)
              .build());

    } catch (NoSuchBucketException e) {
      // idempotent no-op
    } catch (Exception e) {
      throw mapException("Failed to delete bucket: " + bucket, e);
    }
  }

  @Override
  public boolean bucketExists(String bucketName) {
    try {
      s3.headBucket(HeadBucketRequest.builder().bucket(bucketName).build());
      return true;
    } catch (NoSuchBucketException e) {
      return false;
    } catch (Exception e) {
      throw mapException("Failed to check bucket existence: " + bucketName, e);
    }
  }

  @Override
  public Optional<Bucket> getBucket(String bucketName) {
    try {
      s3.headBucket(HeadBucketRequest.builder().bucket(bucketName).build());
      return Optional.of(new Bucket(bucketName, null, null, Map.of(), Map.of()));
    } catch (NoSuchBucketException e) {
      return Optional.empty();
    } catch (Exception e) {
      throw mapException("Failed to get bucket: " + bucketName, e);
    }
  }

  // =========================
  // Objects
  // =========================

  @Override
  public ListObjectsResponse listObjects(ListObjectsRequest request) {
    try {
      ListObjectsV2Request.Builder b =
          ListObjectsV2Request.builder()
              .bucket(request.bucketName())
              .prefix(request.prefix())
              .delimiter(request.delimiter());

      if (request.maxKeys() > 0) {
        b.maxKeys(request.maxKeys());
      }
      if (request.continuationToken() != null && !request.continuationToken().isBlank()) {
        b.continuationToken(request.continuationToken());
      }

      ListObjectsV2Response resp = s3.listObjectsV2(b.build());

      List<ObjectInfo> objects = new ArrayList<>(resp.contents().size());
      resp.contents()
          .forEach(
              o ->
                  objects.add(
                      new ObjectInfo(
                          request.bucketName(),
                          o.key(),
                          o.size() == null ? 0L : o.size(),
                          o.lastModified(),
                          o.eTag(),
                          null,
                          o.storageClassAsString(),
                          Map.of(),
                          Map.of())));

      return new ListObjectsResponse(
          objects, resp.nextContinuationToken(), Boolean.TRUE.equals(resp.isTruncated()));

    } catch (Exception e) {
      throw mapException("Failed to list objects: " + request.bucketName(), e);
    }
  }

  private software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse versionPage(
      ListObjectsRequest request) {
    var builder =
        software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest.builder()
            .bucket(request.bucketName())
            .prefix(request.prefix());
    if (request.maxKeys() > 0) builder.maxKeys(request.maxKeys());
    if (request.continuationToken() != null && !request.continuationToken().isBlank()) {
      String[] markers = request.continuationToken().split("\\.", -1);
      if (markers.length != 2) throw new IllegalArgumentException("Invalid version listing token");
      var decoder = java.util.Base64.getUrlDecoder();
      builder.keyMarker(
          new String(decoder.decode(markers[0]), java.nio.charset.StandardCharsets.UTF_8));
      String versionMarker =
          new String(decoder.decode(markers[1]), java.nio.charset.StandardCharsets.UTF_8);
      if (!versionMarker.isEmpty()) builder.versionIdMarker(versionMarker);
    }
    return s3.listObjectVersions(builder.build());
  }

  private static String versionCursor(
      software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse page) {
    if (!Boolean.TRUE.equals(page.isTruncated())) return null;
    if (page.nextKeyMarker() == null)
      throw new IllegalStateException("Truncated version listing has no next key marker");
    var encoder = java.util.Base64.getUrlEncoder().withoutPadding();
    return encoder.encodeToString(
            page.nextKeyMarker().getBytes(java.nio.charset.StandardCharsets.UTF_8))
        + "."
        + encoder.encodeToString(
            java.util.Objects.toString(page.nextVersionIdMarker(), "")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  @Override
  public ListObjectsResponse listObjectVersions(ListObjectsRequest request) {
    if (request.delimiter() != null && !request.delimiter().isBlank())
      throw new IllegalArgumentException("Version listings do not support delimiter grouping");
    try {
      var page = versionPage(request);
      List<ObjectInfo> objects = new ArrayList<>();
      for (var version : page.versions()) {
        objects.add(
            new ObjectInfo(
                request.bucketName(),
                version.key(),
                version.size() == null ? 0L : version.size(),
                version.lastModified(),
                version.eTag(),
                version.versionId(),
                version.storageClassAsString(),
                Map.of(),
                Map.of()));
      }
      String next = versionCursor(page);
      return new ListObjectsResponse(objects, next, next != null);
    } catch (Exception e) {
      throw mapException("Failed to list object versions: " + request.bucketName(), e);
    }
  }

  @Override
  public ListObjectRevisionsResponse listObjectRevisions(ListObjectsRequest request) {
    if (request.delimiter() != null && !request.delimiter().isBlank())
      throw new IllegalArgumentException("Version listings do not support delimiter grouping");
    try {
      var page = versionPage(request);
      List<ObjectRevision> revisions = new ArrayList<>();
      for (var version : page.versions()) {
        revisions.add(
            new ObjectRevision(request.bucketName(), version.key(), version.versionId(), false));
      }
      for (var marker : page.deleteMarkers()) {
        revisions.add(
            new ObjectRevision(request.bucketName(), marker.key(), marker.versionId(), true));
      }
      String next = versionCursor(page);
      return new ListObjectRevisionsResponse(revisions, next, next != null);
    } catch (Exception e) {
      throw mapException("Failed to list cleanup revisions: " + request.bucketName(), e);
    }
  }

  @Override
  public ObjectInfo headObject(HeadObjectRequest request) {
    try {
      HeadObjectResponse r =
          s3.headObject(
              software.amazon.awssdk.services.s3.model.HeadObjectRequest.builder()
                  .bucket(request.bucketName())
                  .key(request.key())
                  .versionId(request.versionId())
                  .checksumMode(ChecksumMode.ENABLED)
                  .build());

      return new ObjectInfo(
          request.bucketName(),
          request.key(),
          r.contentLength() == null ? 0L : r.contentLength(),
          r.lastModified(),
          r.eTag(),
          r.versionId(),
          r.storageClassAsString(),
          r.metadata() == null ? Map.of() : r.metadata(),
          Map.of(),
          new ObjectChecksums(fullObjectCrc32c(r.checksumCRC32C()), null));

    } catch (NoSuchKeyException e) {
      throw StorageException.notFound(
          PROVIDER, "Object not found: " + request.bucketName() + "/" + request.key(), e);
    } catch (NoSuchBucketException e) {
      throw StorageException.notFound(PROVIDER, "Bucket not found: " + request.bucketName(), e);
    } catch (Exception e) {
      throw mapException("Failed to head object: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  @Override
  public StorageObject getObject(GetObjectRequest request) {
    try {
      software.amazon.awssdk.services.s3.model.GetObjectRequest.Builder b =
          software.amazon.awssdk.services.s3.model.GetObjectRequest.builder()
              .bucket(request.bucketName())
              .key(request.key())
              .versionId(request.versionId())
              // The SDK then also verifies the stored checksum as the body is read.
              .checksumMode(ChecksumMode.ENABLED);

      if (request.rangeStartInclusive() != null || request.rangeEndInclusive() != null) {
        long start = request.rangeStartInclusive() == null ? 0L : request.rangeStartInclusive();
        Long end = request.rangeEndInclusive();
        String range = (end == null) ? ("bytes=" + start + "-") : ("bytes=" + start + "-" + end);
        b.range(range);
      }

      ResponseInputStream<GetObjectResponse> body = s3.getObject(b.build());
      GetObjectResponse r = body.response();

      DefaultObjectMetadata md =
          new DefaultObjectMetadata(
              r.contentType(),
              r.contentLength() == null ? 0L : r.contentLength(),
              r.eTag(),
              r.versionId(),
              r.lastModified(),
              r.metadata() == null ? Map.of() : r.metadata(),
              Map.of(),
              Map.of(),
              r.contentEncoding(),
              r.cacheControl(),
              r.contentDisposition(),
              r.contentLanguage(),
              new ObjectChecksums(fullObjectCrc32c(r.checksumCRC32C()), null));

      return new S3StorageObject(request.bucketName(), request.key(), md, body);

    } catch (NoSuchKeyException e) {
      throw StorageException.notFound(
          PROVIDER, "Object not found: " + request.bucketName() + "/" + request.key(), e);
    } catch (NoSuchBucketException e) {
      throw StorageException.notFound(PROVIDER, "Bucket not found: " + request.bucketName(), e);
    } catch (Exception e) {
      throw mapException("Failed to get object: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  @Override
  public PutObjectResult putObject(PutObjectRequest request) {
    try {
      software.amazon.awssdk.services.s3.model.PutObjectRequest.Builder b =
          software.amazon.awssdk.services.s3.model.PutObjectRequest.builder()
              .bucket(request.bucketName())
              .key(request.key())
              .contentType(request.contentType())
              .metadata(request.userMetadata())
              // A full-object CRC32C, the checksum GCS keeps too, so readers can pin and verify
              // what they read on either provider.
              .checksumAlgorithm(ChecksumAlgorithm.CRC32_C);
      applyPrecondition(b, request.precondition());

      PutObjectResponse resp;

      if (request.filePath() != null) {
        resp = s3.putObject(b.build(), request.filePath());
      } else if (request.bytes() != null) {
        resp = s3.putObject(b.build(), RequestBody.fromBytes(request.bytes()));
      } else if (request.stream() != null) {
        resp =
            s3.putObject(
                b.build(), RequestBody.fromInputStream(request.stream(), request.contentLength()));
      } else {
        throw new IllegalArgumentException(
            "Exactly one of filePath, bytes, or stream must be provided");
      }

      return new PutObjectResult(
          request.bucketName(), request.key(), resp.eTag(), resp.versionId());

    } catch (NoSuchBucketException e) {
      throw StorageException.notFound(PROVIDER, "Bucket not found: " + request.bucketName(), e);
    } catch (Exception e) {
      throw mapException("Failed to put object: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  /** S3's part count for one multipart upload. */
  static final int MAXIMUM_PARTS = 10_000;

  /** S3's largest part. */
  static final long LARGEST_PART_BYTES = 5L * 1024 * 1024 * 1024;

  @Override
  public StagedObject stage(StageRequest request, InputStream content) throws IOException {
    var parts = new StagingParts(PROVIDER, content, LARGEST_PART_BYTES, MAXIMUM_PARTS);
    StagingParts.Part first = parts.next();
    if (first.last()) {
      PutObjectResult put =
          putObject(
              PutObjectRequest.fromBytes(
                  request.bucketName(),
                  request.key(),
                  first.bytes(),
                  request.contentType(),
                  request.userMetadata()));
      return staged(request, parts, put.versionId(), put.etag());
    }
    String uploadId;
    try {
      uploadId =
          s3.createMultipartUpload(
                  CreateMultipartUploadRequest.builder()
                      .bucket(request.bucketName())
                      .key(request.key())
                      .contentType(request.contentType())
                      .metadata(request.userMetadata())
                      // The same full-object CRC32C a single PUT records, so readers pin and
                      // verify a streamed object as they do any other.
                      .checksumAlgorithm(ChecksumAlgorithm.CRC32_C)
                      .checksumType(ChecksumType.FULL_OBJECT)
                      .build())
              .uploadId();
    } catch (Exception e) {
      throw mapException(
          "Failed to start the upload of " + request.bucketName() + "/" + request.key(), e);
    }
    try {
      var crc32c = new CRC32C();
      List<CompletedPart> completed = new ArrayList<>();
      for (StagingParts.Part part = first; part != null; part = parts.next()) {
        part.feed(crc32c);
        StagingParts.Part sent = part;
        UploadPartResponse uploaded =
            s3.uploadPart(
                UploadPartRequest.builder()
                    .bucket(request.bucketName())
                    .key(request.key())
                    .uploadId(uploadId)
                    .partNumber(part.number())
                    .contentLength(part.length())
                    .checksumAlgorithm(ChecksumAlgorithm.CRC32_C)
                    .build(),
                RequestBody.fromContentProvider(
                    sent::stream, sent.length(), "application/octet-stream"));
        completed.add(
            CompletedPart.builder()
                .partNumber(part.number())
                .eTag(uploaded.eTag())
                .checksumCRC32C(uploaded.checksumCRC32C())
                .build());
      }
      CompleteMultipartUploadResponse done =
          s3.completeMultipartUpload(
              CompleteMultipartUploadRequest.builder()
                  .bucket(request.bucketName())
                  .key(request.key())
                  .uploadId(uploadId)
                  .multipartUpload(CompletedMultipartUpload.builder().parts(completed).build())
                  .checksumType(ChecksumType.FULL_OBJECT)
                  .checksumCRC32C(
                      Base64.getEncoder()
                          .encodeToString(
                              ByteBuffer.allocate(4).putInt((int) crc32c.getValue()).array()))
                  .build());
      return staged(request, parts, done.versionId(), done.eTag());
    } catch (IOException | RuntimeException e) {
      abort(request, uploadId, e);
      if (e instanceof IOException io) throw io;
      if (e instanceof StorageException storage) throw storage;
      throw mapException("Failed to upload " + request.bucketName() + "/" + request.key(), e);
    }
  }

  /**
   * The bucket's incomplete multipart uploads under the prefix ({@code ListMultipartUploads}), one
   * page at a time. The continuation carries S3's key and upload-ID markers.
   */
  @Override
  public ListIncompleteUploadsResponse listIncompleteUploads(ListIncompleteUploadsRequest request) {
    try {
      var b =
          software.amazon.awssdk.services.s3.model.ListMultipartUploadsRequest.builder()
              .bucket(request.bucketName());
      if (request.prefix() != null && !request.prefix().isBlank()) b.prefix(request.prefix());
      if (request.maxUploads() > 0) b.maxUploads(request.maxUploads());
      String token = request.continuationToken();
      if (token != null && !token.isBlank()) {
        int dot = token.indexOf('.');
        if (dot < 0) {
          throw StorageException.invalidRequest(
              PROVIDER, "Not an incomplete-upload continuation: " + token, null);
        }
        b.keyMarker(unmark(token.substring(0, dot)));
        String uploadMarker = unmark(token.substring(dot + 1));
        if (!uploadMarker.isEmpty()) b.uploadIdMarker(uploadMarker);
      }
      var resp = s3.listMultipartUploads(b.build());
      List<IncompleteUpload> uploads = new ArrayList<>(resp.uploads().size());
      for (var upload : resp.uploads()) {
        uploads.add(
            new IncompleteUpload(
                request.bucketName(), upload.key(), upload.uploadId(), upload.initiated()));
      }
      boolean truncated = Boolean.TRUE.equals(resp.isTruncated());
      String next =
          truncated ? mark(resp.nextKeyMarker()) + "." + mark(resp.nextUploadIdMarker()) : null;
      return new ListIncompleteUploadsResponse(uploads, next, truncated);
    } catch (StorageException e) {
      throw e;
    } catch (Exception e) {
      throw mapException("Failed to list incomplete uploads: " + request.bucketName(), e);
    }
  }

  /** Aborts one incomplete multipart upload; one already ended is logged and left. */
  @Override
  public void abortIncompleteUpload(IncompleteUpload upload) {
    try {
      s3.abortMultipartUpload(
          AbortMultipartUploadRequest.builder()
              .bucket(upload.bucketName())
              .key(upload.key())
              .uploadId(upload.uploadId())
              .build());
      LOG.info(
          "Aborted the incomplete upload {} of {}/{}: its parts are discarded",
          upload.uploadId(),
          upload.bucketName(),
          upload.key());
    } catch (S3Exception e) {
      if (e.statusCode() == 404) {
        // NoSuchUpload: it was completed, aborted or expired since it was listed.
        LOG.info(
            "The incomplete upload {} of {}/{} has already ended",
            upload.uploadId(),
            upload.bucketName(),
            upload.key(),
            e);
        return;
      }
      throw mapException(
          "Failed to abort upload "
              + upload.uploadId()
              + " of "
              + upload.bucketName()
              + "/"
              + upload.key(),
          e);
    } catch (Exception e) {
      throw mapException(
          "Failed to abort upload "
              + upload.uploadId()
              + " of "
              + upload.bucketName()
              + "/"
              + upload.key(),
          e);
    }
  }

  private static String mark(String marker) {
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(
            (marker == null ? "" : marker).getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  private static String unmark(String encoded) {
    try {
      return new String(
          Base64.getUrlDecoder().decode(encoded), java.nio.charset.StandardCharsets.UTF_8);
    } catch (IllegalArgumentException malformed) {
      throw StorageException.invalidRequest(
          PROVIDER, "Not an incomplete-upload continuation: " + encoded, malformed);
    }
  }

  /** Nothing of a failed upload stays: its uploaded parts go with it. */
  private void abort(StageRequest request, String uploadId, Exception failure) {
    try {
      s3.abortMultipartUpload(
          AbortMultipartUploadRequest.builder()
              .bucket(request.bucketName())
              .key(request.key())
              .uploadId(uploadId)
              .build());
    } catch (Exception abortFailure) {
      failure.addSuppressed(abortFailure);
      LOG.warn(
          "Could not abort the failed upload {} of {}/{}: its uploaded parts stay (no object is"
              + " created) until the upload is aborted",
          uploadId,
          request.bucketName(),
          request.key(),
          abortFailure);
    }
  }

  private StagedObject staged(
      StageRequest request, StagingParts parts, String versionId, String etag) {
    return new StagedObject(
        URI.create(
            StorageClient.buildPlatformUri(config.backend(), request.bucketName(), request.key())),
        request.bucketName(),
        request.key(),
        versionId == null || versionId.isBlank() ? null : versionId,
        etag,
        parts.size(),
        parts.sha256());
  }

  @Override
  public void deleteObject(DeleteObjectRequest request) {
    try {
      s3.deleteObject(
          software.amazon.awssdk.services.s3.model.DeleteObjectRequest.builder()
              .bucket(request.bucketName())
              .key(request.key())
              .versionId(request.versionId())
              .build());
    } catch (NoSuchBucketException | NoSuchKeyException e) {
      // idempotent
    } catch (Exception e) {
      throw mapException(
          "Failed to delete object: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  // =========================
  // Presign
  // =========================

  @Override
  public PresignedRequest presignGet(PresignGetRequest request) {
    try {
      software.amazon.awssdk.services.s3.model.GetObjectRequest get =
          software.amazon.awssdk.services.s3.model.GetObjectRequest.builder()
              .bucket(request.bucketName())
              .key(request.key())
              .versionId(request.versionId())
              .build();

      GetObjectPresignRequest pr =
          GetObjectPresignRequest.builder()
              .signatureDuration(request.expires())
              .getObjectRequest(get)
              .build();

      PresignedGetObjectRequest out = presigner.presignGetObject(pr);
      return new PresignedRequest(out.url().toURI(), requiredHeaders(out.signedHeaders()));

    } catch (Exception e) {
      throw mapException("Failed to presign GET: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  @Override
  public PresignedRequest presignPut(PresignPutRequest request) {
    try {
      software.amazon.awssdk.services.s3.model.PutObjectRequest.Builder put =
          software.amazon.awssdk.services.s3.model.PutObjectRequest.builder()
              .bucket(request.bucketName())
              .key(request.key());

      if (request.contentType() != null && !request.contentType().isBlank()) {
        put.contentType(request.contentType());
      }

      PutObjectPresignRequest pr =
          PutObjectPresignRequest.builder()
              .signatureDuration(request.expires())
              .putObjectRequest(put.build())
              .build();

      PresignedPutObjectRequest out = presigner.presignPutObject(pr);
      return new PresignedRequest(out.url().toURI(), requiredHeaders(out.signedHeaders()));

    } catch (Exception e) {
      throw mapException("Failed to presign PUT: " + request.bucketName() + "/" + request.key(), e);
    }
  }

  @Override
  public Object unwrap() {
    return s3;
  }

  @Override
  public void close() {
    com.forwardmeasure.objectstorage.core.StorageCleanup.closeQuietly(
        S3StorageClient.class, presigner);
    com.forwardmeasure.objectstorage.core.StorageCleanup.closeQuietly(S3StorageClient.class, s3);
  }

  // =========================
  // Internals
  // =========================

  private void deleteAllObjects(String bucket) {
    String token = null;

    while (true) {
      ListObjectsV2Response list =
          s3.listObjectsV2(
              ListObjectsV2Request.builder().bucket(bucket).continuationToken(token).build());

      if (!list.contents().isEmpty()) {
        List<ObjectIdentifier> ids =
            list.contents().stream()
                .map(o -> ObjectIdentifier.builder().key(o.key()).build())
                .toList();

        for (int i = 0; i < ids.size(); i += 1000) {
          int end = Math.min(i + 1000, ids.size());
          List<ObjectIdentifier> chunk = ids.subList(i, end);

          s3.deleteObjects(
              DeleteObjectsRequest.builder()
                  .bucket(bucket)
                  .delete(Delete.builder().objects(chunk).build())
                  .build());
        }
      }

      if (!Boolean.TRUE.equals(list.isTruncated())) {
        break;
      }
      token = list.nextContinuationToken();
    }
  }

  private S3Client buildS3Client(NamedStorageClientConfig cfg, DependencyRetry retry) {
    S3ClientBuilder b = S3Client.builder();
    b.overrideConfiguration(
        ClientOverrideConfiguration.builder().retryStrategy(retryStrategy(retry)).build());
    b.httpClientBuilder(httpClient(retry));

    if (cfg.accessKey().isPresent() && cfg.secretKey().isPresent()) {
      AwsBasicCredentials creds =
          AwsBasicCredentials.create(cfg.accessKey().get(), cfg.secretKey().get());
      b.credentialsProvider(StaticCredentialsProvider.create(creds));
    } else {
      b.credentialsProvider(DefaultCredentialsProvider.builder().build());
    }

    b.region(Region.of(cfg.region().orElse("us-east-1")));
    cfg.endpoint().ifPresent(ep -> b.endpointOverride(URI.create(ep)));

    b.serviceConfiguration(
        S3Configuration.builder()
            .pathStyleAccessEnabled(cfg.pathStyleAccess().orElse(false))
            .build());

    return b.build();
  }

  /**
   * The SDK's standard retry conditions with the platform setting's attempts and waits. The
   * standard strategy's retry quota (a token bucket that stops retrying after many failures) is
   * off: it would end a call's attempts before the setting does, and keep a recovered service
   * unretried.
   */
  static StandardRetryStrategy retryStrategy(DependencyRetry retry) {
    BackoffStrategy waits = new PlatformBackoff(retry.backoff());
    return AwsRetryStrategy.standardRetryStrategy().toBuilder()
        .maxAttempts(retry.attempts())
        .backoffStrategy(waits)
        .throttlingBackoffStrategy(waits)
        .circuitBreakerEnabled(false)
        .build();
  }

  /**
   * Only opening a connection (and waiting for a pooled one) is bounded, by the platform's connect
   * timeout; no socket timeout (0: none) cuts off an answer still arriving.
   */
  static Apache5HttpClient.Builder httpClient(DependencyRetry retry) {
    return Apache5HttpClient.builder()
        .connectionTimeout(retry.connectTimeout())
        .connectionAcquisitionTimeout(retry.connectTimeout())
        .socketTimeout(Duration.ZERO);
  }

  /** The SDK's wait before attempt {@code attempt + 1}: the platform back-off after that many. */
  private record PlatformBackoff(Backoff backoff) implements BackoffStrategy {
    @Override
    public Duration computeDelay(int attempt) {
      return backoff.jittered(Math.max(1, attempt), ThreadLocalRandom.current().nextDouble());
    }
  }

  private static Map<String, String> requiredHeaders(Map<String, List<String>> signedHeaders) {
    Map<String, String> required = new java.util.LinkedHashMap<>();
    signedHeaders.forEach(
        (name, values) -> {
          if (!name.equalsIgnoreCase("host")
              && !name.equalsIgnoreCase("content-length")
              && !values.isEmpty()) {
            required.put(name, String.join(",", values));
          }
        });
    return required;
  }

  private S3Presigner buildPresigner(NamedStorageClientConfig cfg) {
    S3Presigner.Builder b = S3Presigner.builder();

    if (cfg.accessKey().isPresent() && cfg.secretKey().isPresent()) {
      AwsBasicCredentials creds =
          AwsBasicCredentials.create(cfg.accessKey().get(), cfg.secretKey().get());
      b.credentialsProvider(StaticCredentialsProvider.create(creds));
    } else {
      b.credentialsProvider(DefaultCredentialsProvider.builder().build());
    }

    b.region(Region.of(cfg.region().orElse("us-east-1")));
    cfg.publicEndpoint().or(cfg::endpoint).ifPresent(ep -> b.endpointOverride(URI.create(ep)));
    b.serviceConfiguration(
        S3Configuration.builder()
            .pathStyleAccessEnabled(cfg.pathStyleAccess().orElse(false))
            .build());

    return b.build();
  }

  /**
   * S3 reports a multipart object's composite checksum as "value-partCount", which is not a
   * checksum of the object's bytes; only a full-object value is reported.
   */
  private static String fullObjectCrc32c(String value) {
    return value == null || value.contains("-") ? null : value;
  }

  private static void applyPrecondition(
      software.amazon.awssdk.services.s3.model.PutObjectRequest.Builder builder,
      PutPrecondition precondition) {
    if (precondition == null || precondition.kind() == PutPrecondition.Kind.NONE) {
      return;
    }
    switch (precondition.kind()) {
      case NONE -> {}
      case IF_ABSENT -> builder.ifNoneMatch("*");
      case IF_MATCH -> {
        String etag = precondition.etag();
        if (etag == null || etag.isBlank()) {
          throw new IllegalArgumentException("S3 IF_MATCH precondition requires non-blank etag");
        }
        builder.ifMatch(etag);
      }
    }
  }

  private StorageException mapException(String msg, Exception e) {
    if (e instanceof NoSuchBucketException || e instanceof NoSuchKeyException) {
      return StorageException.notFound(PROVIDER, msg, e);
    }
    if (e instanceof S3Exception s3e) {
      int code = s3e.statusCode();
      if (code == 404) {
        return StorageException.notFound(PROVIDER, msg, s3e);
      }
      if (code == 403) {
        return StorageException.accessDenied(PROVIDER, msg, s3e);
      }
      if (code == 409 || code == 412) {
        return StorageException.conflict(PROVIDER, msg, s3e);
      }
      // A timeout (408), a throttle (429) or a server failure is temporary, and so is anything
      // the SDK itself marks retryable.
      if (code == 408
          || code == 429
          || code == 500
          || code == 502
          || code == 503
          || code == 504
          || s3e.retryable()) {
        return StorageException.retryable(PROVIDER, msg, s3e);
      }
    }
    if (e instanceof SdkClientException && StorageTransportFailures.temporary(e)) {
      return StorageException.retryable(PROVIDER, msg, e);
    }
    return StorageException.internal(PROVIDER, msg, e);
  }

  private static final class S3StorageObject implements StorageObject {
    private final String bucket;
    private final String key;
    private final DefaultObjectMetadata metadata;
    private final ResponseInputStream<GetObjectResponse> body;

    private S3StorageObject(
        String bucket,
        String key,
        DefaultObjectMetadata metadata,
        ResponseInputStream<GetObjectResponse> body) {
      this.bucket = bucket;
      this.key = key;
      this.metadata = metadata;
      this.body = body;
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
      return body;
    }

    @Override
    public void close() {
      com.forwardmeasure.objectstorage.core.StorageCleanup.closeQuietly(
          S3StorageClient.class, body);
    }
  }
}
