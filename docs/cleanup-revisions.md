# Complete namespace cleanup

`listObjectVersions` retains its existing content-only contract. S3 delete markers consume native
page positions but are omitted from that method, so its returned content list may be empty while
`isTruncated` remains true. Such a page is not proof that a namespace has no stored revisions.

`listObjectRevisions` supplies exact cleanup coordinates for both payload versions and delete
markers. It uses the same bounded native page and opaque cursor. Each `ObjectRevision` contains
its bucket, key, version ID and `deleteMarker` flag; it does not promise readable content. The
new interface default rejects unsupported adapters rather than silently dropping tombstones.
The S3 adapter exposes native marker and payload entries. GCS/Azure explicitly convert their
complete version listings, where no separate S3-style marker is returned.

Only start cleanup after the application's durable irreversible visibility/owner fence. Check
returned bucket and exact namespace before deletion. Delete each listed exact version; a null
version is allowed for unversioned payload cleanup and the literal S3 `null` version identifier
is distinct from an absent identifier. A marker requires a version identifier. After removing
one bounded page, a later sweep may restart at the namespace root; it then reaches later entries
without retaining an expanding manifest. Repeat independent orphan sweeps for late uploads.
Do not treat current-only deletion as complete cleanup on a versioned bucket.

Four new focused checks passed: three API contracts and one actual native S3 integration.
The integration creates a marker-only first page and later payload versions, checks native
single-entry pagination, removes exact revisions in bounded sweeps, and verifies neighboring
bytes survive. It also asserts unchanged content-only listing semantics. [Qualification evidence](evidence/cleanup-revisions-20270102/qualification.json)
records source/fork origins, pins, commands and raw local logs. No native GCS/Azure test is claimed
by these checks.

The complete API/core/S3/GCS/Azure family also compiled and installed into a new isolated
`cleanup-m2` repository in `storage-cleanup-source-install-01` (zero tests; this is a build check).
All five prior `stream-m2` artifact hashes remained unchanged. [Dependency evidence](evidence/cleanup-revisions-20270102/cleanup-storage-dependency.json)
records the command, new artifact hashes and prior-cache preservation.

The consuming Itineris cleanup regression first failed against the old listing, then all three
selected native cases passed with the new family: delete-marker progress, the existing
1,001-version/101-upload bounded sweep, and late unversioned objects. Exact bucket/prefix checks
and neighbor-preservation assertions remain. [Consumer evidence](evidence/cleanup-revisions-20270102/cleanup-revisions.json)
retains both commands, source heads, logs and clean guards. These are separate consumer checks,
not additional SDK methods or native GCS/Azure qualification.

These are source-qualified artifacts under the repository's current coordinates. Publish a new
coherent family version and qualify consumer pins before treating an older published artifact as
equivalent. This PR does not publish, deploy or merge anything.
