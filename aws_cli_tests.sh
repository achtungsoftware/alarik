#!/bin/bash

# This script tests Alarik using AWS CLI.

export AWS_ACCESS_KEY_ID="AKIAIOSFODNN7EXAMPLE"
export AWS_SECRET_ACCESS_KEY="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
export AWS_DEFAULT_REGION="us-east-1"

ENDPOINT="http://localhost:8080"

PASS_COUNT=0
FAIL_COUNT=0

pass() {
    echo "PASS: $1"
    ((PASS_COUNT++))
}

fail() {
    echo "FAIL: $1"
    ((FAIL_COUNT++))
}

aws_s3() {
    aws --endpoint-url "$ENDPOINT" --region us-east-1 "$@"
}

# Create buckets without versioning (default is disabled)
echo "Creating buckets without versioning..."
aws_s3 s3 mb s3://bucket-no-ver-1
aws_s3 s3 mb s3://bucket-no-ver-2

# Create buckets with versioning
echo "Creating buckets with versioning..."
aws_s3 s3 mb s3://bucket-ver-1
aws_s3 s3 mb s3://bucket-ver-2
aws_s3 s3api put-bucket-versioning --bucket bucket-ver-1 --versioning-configuration Status=Enabled
aws_s3 s3api put-bucket-versioning --bucket bucket-ver-2 --versioning-configuration Status=Enabled

# Upload test data to buckets without versioning
echo "Uploading test data to non-versioned buckets..."
echo "Initial content v1" | aws_s3 s3 cp - s3://bucket-no-ver-1/test.txt
echo "Initial content v1" | aws_s3 s3 cp - s3://bucket-no-ver-2/test.txt

# Overwrite with new content
echo "Updated content v2" | aws_s3 s3 cp - s3://bucket-no-ver-1/test.txt
echo "Updated content v2" | aws_s3 s3 cp - s3://bucket-no-ver-2/test.txt

# Verify non-versioned buckets: should only have v2, no versions
echo "Verifying non-versioned buckets..."
for bucket in bucket-no-ver-1 bucket-no-ver-2; do
    content=$(aws_s3 s3 cp s3://$bucket/test.txt -)
    if [ "$content" == "Updated content v2" ]; then
        pass "$bucket has expected content 'v2' (overwritten)."
    else
        fail "$bucket has unexpected content: $content"
    fi

    # Check list-object-versions (should show only one version or none explicitly)
    versions=$(aws_s3 s3api list-object-versions --bucket $bucket --prefix test.txt | jq '.Versions | length')
    if [ "$versions" -le 1 ]; then  # Non-versioned may show current as one "version"
        pass "$bucket has no versioning (1 or fewer versions)."
    else
        fail "$bucket unexpectedly has multiple versions: $versions"
    fi
done

# Upload test data to versioned buckets, with metadata
echo "Uploading test data to versioned buckets..."
echo "Initial content v1" | aws_s3 s3 cp - s3://bucket-ver-1/test.txt --metadata "key1=value1"
echo "Initial content v1" | aws_s3 s3 cp - s3://bucket-ver-2/test.txt --metadata "key1=value1"

# Overwrite with new content and different metadata
echo "Updated content v2" | aws_s3 s3 cp - s3://bucket-ver-1/test.txt --metadata "key2=value2"
echo "Updated content v2" | aws_s3 s3 cp - s3://bucket-ver-2/test.txt --metadata "key2=value2"

# Verify versioned buckets: should have v2 current, two versions, check metadata
echo "Verifying versioned buckets..."
for bucket in bucket-ver-1 bucket-ver-2; do
    # Check current content
    content=$(aws_s3 s3 cp s3://$bucket/test.txt -)
    if [ "$content" == "Updated content v2" ]; then
        pass "$bucket current content is 'v2'."
    else
        fail "$bucket current content: $content"
    fi

    # Check metadata of current object
    metadata=$(aws_s3 s3api head-object --bucket $bucket --key test.txt | jq '.Metadata.key2')
    if [ "$metadata" == '"value2"' ]; then
        pass "$bucket current metadata is correct."
    else
        fail "$bucket current metadata: $metadata"
    fi

    # List versions and get the previous version ID
    versions_output=$(aws_s3 s3api list-object-versions --bucket $bucket --prefix test.txt)
    version_count=$(echo "$versions_output" | jq '.Versions | length')
    if [ "$version_count" -eq 2 ]; then
        pass "$bucket has 2 versions as expected."
    else
        fail "$bucket has $version_count versions."
    fi

    # Get the older version ID (assuming the first in list is latest, second is older)
    older_version_id=$(echo "$versions_output" | jq -r '.Versions[1].VersionId')

    # Download older version and check content
    older_content=$(aws_s3 s3api get-object --bucket $bucket --key test.txt --version-id "$older_version_id" /dev/stdout 2>/dev/null | head -n 1)
    if [ "$older_content" == "Initial content v1" ]; then
        pass "$bucket older version content is 'v1'."
    else
        fail "$bucket older version content: $older_content"
    fi

    # Check metadata of older version
    older_metadata=$(aws_s3 s3api head-object --bucket $bucket --key test.txt --version-id "$older_version_id" | jq '.Metadata.key1')
    if [ "$older_metadata" == '"value1"' ]; then
        pass "$bucket older metadata is correct."
    else
        fail "$bucket older metadata: $older_metadata"
    fi
done

echo ""
echo "=== Multipart Upload Tests ==="

# Create a bucket for multipart tests
echo "Creating bucket for multipart tests..."
aws_s3 s3 mb s3://multipart-test-bucket

# Create a test file larger than 5MB to trigger multipart upload
# AWS CLI uses multipart for files > 8MB by default, but we can force it with smaller threshold
echo "Creating test file for multipart upload..."
TEST_FILE=$(mktemp)
dd if=/dev/urandom of="$TEST_FILE" bs=1M count=10 2>/dev/null
ORIGINAL_MD5=$(md5 -q "$TEST_FILE" 2>/dev/null || md5sum "$TEST_FILE" | cut -d' ' -f1)

# Upload using multipart (AWS CLI will automatically use multipart for large files)
echo "Uploading file using multipart upload..."
aws_s3 s3 cp "$TEST_FILE" s3://multipart-test-bucket/large-file.bin --expected-size 10485760

# Verify the upload
echo "Verifying multipart upload..."
DOWNLOADED_FILE=$(mktemp)
aws_s3 s3 cp s3://multipart-test-bucket/large-file.bin "$DOWNLOADED_FILE"
DOWNLOADED_MD5=$(md5 -q "$DOWNLOADED_FILE" 2>/dev/null || md5sum "$DOWNLOADED_FILE" | cut -d' ' -f1)

if [ "$ORIGINAL_MD5" == "$DOWNLOADED_MD5" ]; then
    pass "Multipart upload - file integrity verified (MD5 match)."
else
    fail "Multipart upload - file integrity check failed."
    echo "  Original MD5:   $ORIGINAL_MD5"
    echo "  Downloaded MD5: $DOWNLOADED_MD5"
fi

# Test multipart upload with s3api (manual control)
echo ""
echo "Testing manual multipart upload with s3api..."

# Create multipart upload
echo "Creating multipart upload..."
CREATE_RESPONSE=$(aws_s3 s3api create-multipart-upload --bucket multipart-test-bucket --key manual-multipart.txt --content-type "text/plain")
UPLOAD_ID=$(echo "$CREATE_RESPONSE" | jq -r '.UploadId')

if [ -n "$UPLOAD_ID" ] && [ "$UPLOAD_ID" != "null" ]; then
    pass "CreateMultipartUpload returned UploadId: $UPLOAD_ID"
else
    fail "CreateMultipartUpload did not return UploadId"
    echo "  Response: $CREATE_RESPONSE"
fi

# Create part files
PART1_FILE=$(mktemp)
PART2_FILE=$(mktemp)
# Every part but the last must be at least 5 MiB (S3 rejects smaller ones with EntityTooSmall)
head -c $((5 * 1024 * 1024)) /dev/urandom > "$PART1_FILE"
echo "This is part 2 of the multipart upload." > "$PART2_FILE"

# Upload parts
echo "Uploading parts..."
PART1_RESPONSE=$(aws_s3 s3api upload-part --bucket multipart-test-bucket --key manual-multipart.txt --part-number 1 --upload-id "$UPLOAD_ID" --body "$PART1_FILE")
ETAG1=$(echo "$PART1_RESPONSE" | jq -r '.ETag')

PART2_RESPONSE=$(aws_s3 s3api upload-part --bucket multipart-test-bucket --key manual-multipart.txt --part-number 2 --upload-id "$UPLOAD_ID" --body "$PART2_FILE")
ETAG2=$(echo "$PART2_RESPONSE" | jq -r '.ETag')

if [ -n "$ETAG1" ] && [ "$ETAG1" != "null" ]; then
    pass "UploadPart 1 returned ETag: $ETAG1"
else
    fail "UploadPart 1 did not return ETag"
fi

if [ -n "$ETAG2" ] && [ "$ETAG2" != "null" ]; then
    pass "UploadPart 2 returned ETag: $ETAG2"
else
    fail "UploadPart 2 did not return ETag"
fi

# List parts
echo "Listing parts..."
LIST_PARTS_RESPONSE=$(aws_s3 s3api list-parts --bucket multipart-test-bucket --key manual-multipart.txt --upload-id "$UPLOAD_ID")
PARTS_COUNT=$(echo "$LIST_PARTS_RESPONSE" | jq '.Parts | length')

if [ "$PARTS_COUNT" -eq 2 ]; then
    pass "ListParts shows 2 parts."
else
    fail "ListParts shows $PARTS_COUNT parts (expected 2)."
fi

# Complete multipart upload
echo "Completing multipart upload..."
COMPLETE_RESPONSE=$(aws_s3 s3api complete-multipart-upload \
    --bucket multipart-test-bucket \
    --key manual-multipart.txt \
    --upload-id "$UPLOAD_ID" \
    --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$ETAG1},{\"PartNumber\":2,\"ETag\":$ETAG2}]}")

FINAL_ETAG=$(echo "$COMPLETE_RESPONSE" | jq -r '.ETag')

if [ -n "$FINAL_ETAG" ] && [ "$FINAL_ETAG" != "null" ]; then
    pass "CompleteMultipartUpload returned ETag: $FINAL_ETAG"
else
    fail "CompleteMultipartUpload did not return ETag"
    echo "  Response: $COMPLETE_RESPONSE"
fi

# Verify the completed object
echo "Verifying completed multipart object..."
DOWNLOADED_FILE=$(mktemp)
EXPECTED_FILE=$(mktemp)
aws_s3 s3 cp s3://multipart-test-bucket/manual-multipart.txt "$DOWNLOADED_FILE" >/dev/null
cat "$PART1_FILE" "$PART2_FILE" > "$EXPECTED_FILE"

if cmp -s "$DOWNLOADED_FILE" "$EXPECTED_FILE"; then
    pass "Completed multipart object has correct content."
else
    fail "Completed multipart object has unexpected content."
    echo "  Content length: $(wc -c < "$DOWNLOADED_FILE")"
    echo "  Expected length: $(wc -c < "$EXPECTED_FILE")"
fi

# Test ListMultipartUploads
echo ""
echo "Testing ListMultipartUploads..."

# Create a new upload but don't complete it
CREATE_RESPONSE2=$(aws_s3 s3api create-multipart-upload --bucket multipart-test-bucket --key incomplete-upload.txt)
UPLOAD_ID2=$(echo "$CREATE_RESPONSE2" | jq -r '.UploadId')

# List in-progress uploads
LIST_UPLOADS_RESPONSE=$(aws_s3 s3api list-multipart-uploads --bucket multipart-test-bucket)
UPLOADS_COUNT=$(echo "$LIST_UPLOADS_RESPONSE" | jq '.Uploads | length')

if [ "$UPLOADS_COUNT" -ge 1 ]; then
    pass "ListMultipartUploads shows $UPLOADS_COUNT in-progress upload(s)."
else
    fail "ListMultipartUploads shows no uploads."
fi

# Test AbortMultipartUpload
echo "Testing AbortMultipartUpload..."
aws_s3 s3api abort-multipart-upload --bucket multipart-test-bucket --key incomplete-upload.txt --upload-id "$UPLOAD_ID2"

# Verify upload was aborted
LIST_UPLOADS_AFTER=$(aws_s3 s3api list-multipart-uploads --bucket multipart-test-bucket)
UPLOADS_AFTER=$(echo "$LIST_UPLOADS_AFTER" | jq '.Uploads | length // 0')

if [ "$UPLOADS_AFTER" -eq 0 ]; then
    pass "AbortMultipartUpload - upload was aborted."
else
    fail "AbortMultipartUpload - upload still exists."
fi

# Cleanup temp files
rm -f "$TEST_FILE" "$DOWNLOADED_FILE" "$PART1_FILE" "$PART2_FILE"

echo ""
echo "=== Multipart Upload Tests Complete ==="
echo ""

echo "=== Multi-Object Delete Tests ==="

# Create a bucket for multi-object delete tests
echo "Creating bucket for multi-object delete tests..."
aws_s3 s3 mb s3://delete-objects-test-bucket

# Upload a few objects to delete in bulk
echo "Uploading objects to delete..."
echo "content a" | aws_s3 s3 cp - s3://delete-objects-test-bucket/a.txt
echo "content b" | aws_s3 s3 cp - s3://delete-objects-test-bucket/b.txt
echo "content c" | aws_s3 s3 cp - s3://delete-objects-test-bucket/c.txt

# Basic multi-object delete (verbose mode - returns Deleted entries)
echo "Testing basic Multi-Object Delete..."
DELETE_RESPONSE=$(aws_s3 s3api delete-objects --bucket delete-objects-test-bucket \
    --delete '{"Objects":[{"Key":"a.txt"},{"Key":"b.txt"}]}')
DELETED_COUNT=$(echo "$DELETE_RESPONSE" | jq '.Deleted | length')

if [ "$DELETED_COUNT" -eq 2 ]; then
    pass "DeleteObjects reported 2 deleted keys."
else
    fail "DeleteObjects reported $DELETED_COUNT deleted keys (expected 2)."
    echo "  Response: $DELETE_RESPONSE"
fi

# Verify both objects are actually gone
A_EXISTS=$(aws_s3 s3api head-object --bucket delete-objects-test-bucket --key a.txt 2>&1)
B_EXISTS=$(aws_s3 s3api head-object --bucket delete-objects-test-bucket --key b.txt 2>&1)
if echo "$A_EXISTS" | grep -qi "not found\|404" && echo "$B_EXISTS" | grep -qi "not found\|404"; then
    pass "Both deleted objects are gone (HeadObject 404)."
else
    fail "A deleted object still exists."
    echo "  a.txt HeadObject: $A_EXISTS"
    echo "  b.txt HeadObject: $B_EXISTS"
fi

# c.txt should be untouched
C_CONTENT=$(aws_s3 s3 cp s3://delete-objects-test-bucket/c.txt -)
if [ "$C_CONTENT" == "content c" ]; then
    pass "Untouched object c.txt still has its original content."
else
    fail "c.txt content changed unexpectedly: $C_CONTENT"
fi

# Deleting an already-deleted / non-existent key should still succeed (idempotent)
echo "Testing Multi-Object Delete with a non-existent key..."
NONEXISTENT_RESPONSE=$(aws_s3 s3api delete-objects --bucket delete-objects-test-bucket \
    --delete '{"Objects":[{"Key":"does-not-exist.txt"}]}')
NONEXISTENT_DELETED=$(echo "$NONEXISTENT_RESPONSE" | jq '.Deleted | length')
NONEXISTENT_ERRORS=$(echo "$NONEXISTENT_RESPONSE" | jq '.Errors | length // 0')

if [ "$NONEXISTENT_DELETED" -eq 1 ] && [ "$NONEXISTENT_ERRORS" -eq 0 ]; then
    pass "Deleting a non-existent key is treated as a successful delete."
else
    fail "Deleting a non-existent key did not behave idempotently."
    echo "  Response: $NONEXISTENT_RESPONSE"
fi

# Quiet mode - should suppress Deleted entries
echo "Testing Multi-Object Delete in Quiet mode..."
echo "content d" | aws_s3 s3 cp - s3://delete-objects-test-bucket/d.txt
QUIET_RESPONSE=$(aws_s3 s3api delete-objects --bucket delete-objects-test-bucket \
    --delete '{"Objects":[{"Key":"d.txt"}],"Quiet":true}')
# AWS CLI prints nothing at all when the result has no fields (no Deleted, no Errors),
# which is the expected response for a Quiet-mode delete with no errors.
if [ -z "$QUIET_RESPONSE" ]; then
    QUIET_DELETED=0
else
    QUIET_DELETED=$(echo "$QUIET_RESPONSE" | jq '.Deleted | length // 0')
fi

if [ "$QUIET_DELETED" -eq 0 ]; then
    pass "Quiet mode suppressed Deleted entries in the response."
else
    fail "Quiet mode still returned Deleted entries."
    echo "  Response: $QUIET_RESPONSE"
fi

D_EXISTS=$(aws_s3 s3api head-object --bucket delete-objects-test-bucket --key d.txt 2>&1)
if echo "$D_EXISTS" | grep -qi "not found\|404"; then
    pass "d.txt was actually deleted despite Quiet mode."
else
    fail "d.txt still exists after a Quiet-mode delete."
fi

# Multi-Object Delete against a versioned bucket - should create delete markers
echo "Testing Multi-Object Delete with versioning enabled..."
aws_s3 s3 mb s3://delete-objects-versioned-bucket
aws_s3 s3api put-bucket-versioning --bucket delete-objects-versioned-bucket --versioning-configuration Status=Enabled
echo "versioned content" | aws_s3 s3 cp - s3://delete-objects-versioned-bucket/v.txt

VERSIONED_DELETE_RESPONSE=$(aws_s3 s3api delete-objects --bucket delete-objects-versioned-bucket \
    --delete '{"Objects":[{"Key":"v.txt"}]}')
DELETE_MARKER=$(echo "$VERSIONED_DELETE_RESPONSE" | jq -r '.Deleted[0].DeleteMarker // false')

if [ "$DELETE_MARKER" == "true" ]; then
    pass "DeleteObjects created a delete marker in a versioned bucket."
else
    fail "DeleteObjects did not create a delete marker."
    echo "  Response: $VERSIONED_DELETE_RESPONSE"
fi

# Object should appear gone via normal GET, but still listed via list-object-versions
V_EXISTS=$(aws_s3 s3api head-object --bucket delete-objects-versioned-bucket --key v.txt 2>&1)
if echo "$V_EXISTS" | grep -qi "not found\|404"; then
    pass "Object behind a delete marker is no longer visible via HeadObject."
else
    fail "Object is still visible after a delete-marker delete."
fi

V_VERSIONS=$(aws_s3 s3api list-object-versions --bucket delete-objects-versioned-bucket --prefix v.txt | jq '.DeleteMarkers | length // 0')
if [ "$V_VERSIONS" -ge 1 ]; then
    pass "list-object-versions shows the delete marker."
else
    fail "list-object-versions does not show a delete marker."
fi

echo ""
echo "=== Multi-Object Delete Tests Complete ==="
echo ""

echo "=== UploadPartCopy Tests ==="

# Create buckets for UploadPartCopy tests
echo "Creating buckets for UploadPartCopy tests..."
aws_s3 s3 mb s3://upload-part-copy-source-bucket
aws_s3 s3 mb s3://upload-part-copy-dest-bucket

# The source must be at least 5 MiB: copied parts obey the same minimum as uploaded ones
# (every part but the last), so the whole-object copy below is part 1 and the small range copy
# is the final part.
echo "Uploading source object..."
UPC_SRC=$(mktemp)
head -c $((5 * 1024 * 1024 + 20)) /dev/urandom > "$UPC_SRC"
aws_s3 s3 cp "$UPC_SRC" s3://upload-part-copy-source-bucket/source.txt

# Create a multipart upload on the destination
echo "Creating multipart upload on destination..."
CREATE_RESPONSE=$(aws_s3 s3api create-multipart-upload --bucket upload-part-copy-dest-bucket --key dest.txt)
UPLOAD_ID=$(echo "$CREATE_RESPONSE" | jq -r '.UploadId')

if [ -n "$UPLOAD_ID" ] && [ "$UPLOAD_ID" != "null" ]; then
    pass "CreateMultipartUpload returned UploadId: $UPLOAD_ID"
else
    fail "CreateMultipartUpload did not return UploadId"
fi

# UploadPartCopy - copy the whole source object as part 1
echo "Testing UploadPartCopy (whole object)..."
COPY_PART1_RESPONSE=$(aws_s3 s3api upload-part-copy \
    --bucket upload-part-copy-dest-bucket --key dest.txt \
    --part-number 1 --upload-id "$UPLOAD_ID" \
    --copy-source upload-part-copy-source-bucket/source.txt)
ETAG1=$(echo "$COPY_PART1_RESPONSE" | jq -r '.CopyPartResult.ETag // empty')

if [ -n "$ETAG1" ]; then
    pass "UploadPartCopy returned ETag for part 1: $ETAG1"
else
    fail "UploadPartCopy did not return an ETag for part 1."
    echo "  Response: $COPY_PART1_RESPONSE"
fi

# UploadPartCopy with a byte range - copy only the first 10 bytes as part 2
echo "Testing UploadPartCopy with x-amz-copy-source-range..."
COPY_PART2_RESPONSE=$(aws_s3 s3api upload-part-copy \
    --bucket upload-part-copy-dest-bucket --key dest.txt \
    --part-number 2 --upload-id "$UPLOAD_ID" \
    --copy-source upload-part-copy-source-bucket/source.txt \
    --copy-source-range "bytes=0-9")
ETAG2=$(echo "$COPY_PART2_RESPONSE" | jq -r '.CopyPartResult.ETag // empty')

if [ -n "$ETAG2" ]; then
    pass "UploadPartCopy with a byte range returned ETag for part 2: $ETAG2"
else
    fail "UploadPartCopy with a byte range did not return an ETag."
    echo "  Response: $COPY_PART2_RESPONSE"
fi

# Complete the multipart upload using both copied parts
echo "Completing multipart upload assembled from copied parts..."
COMPLETE_RESPONSE=$(aws_s3 s3api complete-multipart-upload \
    --bucket upload-part-copy-dest-bucket --key dest.txt --upload-id "$UPLOAD_ID" \
    --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$ETAG1},{\"PartNumber\":2,\"ETag\":$ETAG2}]}")
FINAL_ETAG=$(echo "$COMPLETE_RESPONSE" | jq -r '.ETag // empty')

if [ -n "$FINAL_ETAG" ]; then
    pass "CompleteMultipartUpload (from copied parts) returned ETag: $FINAL_ETAG"
else
    fail "CompleteMultipartUpload (from copied parts) did not return an ETag."
    echo "  Response: $COMPLETE_RESPONSE"
fi

# Verify final content: the full source followed by its first 10 bytes again
UPC_EXPECTED=$(mktemp); UPC_DEST=$(mktemp)
cat "$UPC_SRC" > "$UPC_EXPECTED"
head -c 10 "$UPC_SRC" >> "$UPC_EXPECTED"
aws_s3 s3 cp s3://upload-part-copy-dest-bucket/dest.txt "$UPC_DEST" > /dev/null
UPC_EXPECTED_MD5=$(md5 -q "$UPC_EXPECTED" 2>/dev/null || md5sum "$UPC_EXPECTED" | cut -d' ' -f1)
UPC_DEST_MD5=$(md5 -q "$UPC_DEST" 2>/dev/null || md5sum "$UPC_DEST" | cut -d' ' -f1)
if [ "$UPC_DEST_MD5" == "$UPC_EXPECTED_MD5" ]; then
    pass "Assembled object has the expected content from both copied parts."
else
    fail "Assembled object content mismatch."
    echo "  Expected md5: $UPC_EXPECTED_MD5 ($(wc -c < "$UPC_EXPECTED") bytes)"
    echo "  Got md5:      $UPC_DEST_MD5 ($(wc -c < "$UPC_DEST") bytes)"
fi
rm -f "$UPC_SRC" "$UPC_EXPECTED" "$UPC_DEST"

# UploadPartCopy from a non-existent source key should fail
echo "Testing UploadPartCopy with a non-existent source key..."
CREATE_RESPONSE2=$(aws_s3 s3api create-multipart-upload --bucket upload-part-copy-dest-bucket --key dest2.txt)
UPLOAD_ID2=$(echo "$CREATE_RESPONSE2" | jq -r '.UploadId')
BAD_COPY_OUTPUT=$(aws_s3 s3api upload-part-copy \
    --bucket upload-part-copy-dest-bucket --key dest2.txt \
    --part-number 1 --upload-id "$UPLOAD_ID2" \
    --copy-source upload-part-copy-source-bucket/does-not-exist.txt 2>&1)

if echo "$BAD_COPY_OUTPUT" | grep -qi "NoSuchKey\|not found\|404"; then
    pass "UploadPartCopy from a non-existent source key failed as expected."
else
    fail "UploadPartCopy from a non-existent source key did not fail as expected."
    echo "  Output: $BAD_COPY_OUTPUT"
fi
aws_s3 s3api abort-multipart-upload --bucket upload-part-copy-dest-bucket --key dest2.txt --upload-id "$UPLOAD_ID2" >/dev/null 2>&1

# UploadPartCopy from a specific source version in a versioned bucket
echo "Testing UploadPartCopy from a specific source version..."
aws_s3 s3api put-bucket-versioning --bucket upload-part-copy-source-bucket --versioning-configuration Status=Enabled
echo -n "version one content" | aws_s3 s3 cp - s3://upload-part-copy-source-bucket/versioned.txt
V1_RESPONSE=$(aws_s3 s3api list-object-versions --bucket upload-part-copy-source-bucket --prefix versioned.txt)
VERSION_ID_1=$(echo "$V1_RESPONSE" | jq -r '.Versions[0].VersionId')
echo -n "version two content" | aws_s3 s3 cp - s3://upload-part-copy-source-bucket/versioned.txt

CREATE_RESPONSE3=$(aws_s3 s3api create-multipart-upload --bucket upload-part-copy-dest-bucket --key dest3.txt)
UPLOAD_ID3=$(echo "$CREATE_RESPONSE3" | jq -r '.UploadId')
COPY_VERSIONED_RESPONSE=$(aws_s3 s3api upload-part-copy \
    --bucket upload-part-copy-dest-bucket --key dest3.txt \
    --part-number 1 --upload-id "$UPLOAD_ID3" \
    --copy-source "upload-part-copy-source-bucket/versioned.txt?versionId=$VERSION_ID_1")
ETAG3=$(echo "$COPY_VERSIONED_RESPONSE" | jq -r '.CopyPartResult.ETag // empty')
SOURCE_VERSION_ID=$(echo "$COPY_VERSIONED_RESPONSE" | jq -r '.CopySourceVersionId // empty')

if [ "$SOURCE_VERSION_ID" == "$VERSION_ID_1" ]; then
    pass "UploadPartCopy reported the correct source version ID."
else
    fail "UploadPartCopy did not report the expected source version ID."
    echo "  Expected: $VERSION_ID_1"
    echo "  Got:      $SOURCE_VERSION_ID"
fi

aws_s3 s3api complete-multipart-upload \
    --bucket upload-part-copy-dest-bucket --key dest3.txt --upload-id "$UPLOAD_ID3" \
    --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$ETAG3}]}" >/dev/null

DEST3_CONTENT=$(aws_s3 s3 cp s3://upload-part-copy-dest-bucket/dest3.txt -)
if [ "$DEST3_CONTENT" == "version one content" ]; then
    pass "UploadPartCopy correctly copied the older source version's content."
else
    fail "UploadPartCopy did not copy the requested source version's content."
    echo "  Got: $DEST3_CONTENT"
fi

echo ""
echo "=== UploadPartCopy Tests Complete ==="
echo ""

echo "=== Bucket Policy Tests ==="

# Create a bucket with a public object (under public/) and a private object
echo "Creating bucket for bucket policy tests..."
aws_s3 s3 mb s3://policy-test-bucket
echo -n "public content" | aws_s3 s3 cp - s3://policy-test-bucket/public/file.txt
echo -n "private content" | aws_s3 s3 cp - s3://policy-test-bucket/private/file.txt

# Before any policy, anonymous (no credentials at all) access must fail
echo "Testing anonymous access before any policy is set..."
BEFORE_POLICY_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$ENDPOINT/policy-test-bucket/public/file.txt")
if [ "$BEFORE_POLICY_CODE" == "403" ]; then
    pass "Anonymous GetObject is denied (403) before any bucket policy is set."
else
    fail "Expected 403 before any policy, got $BEFORE_POLICY_CODE."
fi

# Put a bucket policy granting anonymous GetObject only under the public/ prefix
echo "Setting a public-read bucket policy scoped to public/*..."
POLICY=$(cat <<EOF
{
    "Version": "2012-10-17",
    "Statement": [{
        "Sid": "PublicReadPublicPrefix",
        "Effect": "Allow",
        "Principal": "*",
        "Action": "s3:GetObject",
        "Resource": "arn:aws:s3:::policy-test-bucket/public/*"
    }]
}
EOF
)
aws_s3 s3api put-bucket-policy --bucket policy-test-bucket --policy "$POLICY"

# GetBucketPolicy should echo back what was set
GET_POLICY_RESPONSE=$(aws_s3 s3api get-bucket-policy --bucket policy-test-bucket | jq -r '.Policy')
if echo "$GET_POLICY_RESPONSE" | jq -e '.Statement[0].Sid == "PublicReadPublicPrefix"' >/dev/null 2>&1; then
    pass "GetBucketPolicy returned the policy that was set."
else
    fail "GetBucketPolicy did not return the expected policy."
    echo "  Response: $GET_POLICY_RESPONSE"
fi

# Anonymous GET on the public-prefixed object must now succeed, with no credentials at all
echo "Testing genuine anonymous access (plain curl, zero credentials) to the public object..."
ANON_CONTENT=$(curl -s "$ENDPOINT/policy-test-bucket/public/file.txt")
ANON_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$ENDPOINT/policy-test-bucket/public/file.txt")
if [ "$ANON_CODE" == "200" ] && [ "$ANON_CONTENT" == "public content" ]; then
    pass "Anonymous curl GetObject succeeded with the expected content."
else
    fail "Anonymous curl GetObject did not succeed as expected."
    echo "  Status: $ANON_CODE, Content: $ANON_CONTENT"
fi

# Anonymous GET on the private (non-prefixed) object must still fail
PRIVATE_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$ENDPOINT/policy-test-bucket/private/file.txt")
if [ "$PRIVATE_CODE" == "403" ]; then
    pass "Anonymous GetObject on a key outside the granted prefix is still denied."
else
    fail "Expected 403 for the private key, got $PRIVATE_CODE."
fi

# Anonymous PUT must always be rejected, regardless of the policy in place
PUT_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X PUT --data "malicious" "$ENDPOINT/policy-test-bucket/public/file.txt")
if [ "$PUT_CODE" == "403" ] || [ "$PUT_CODE" == "400" ]; then
    pass "Anonymous PutObject is rejected even though GetObject is publicly granted."
else
    fail "Anonymous PutObject was not rejected (status $PUT_CODE)."
fi
# Confirm the object content was not actually overwritten by the rejected anonymous PUT
UNCHANGED_CONTENT=$(aws_s3 s3 cp s3://policy-test-bucket/public/file.txt -)
if [ "$UNCHANGED_CONTENT" == "public content" ]; then
    pass "public/file.txt content is unchanged after the rejected anonymous PUT."
else
    fail "public/file.txt content changed unexpectedly: $UNCHANGED_CONTENT"
fi

# Removing the policy must immediately revoke anonymous access (no restart needed)
echo "Testing DeleteBucketPolicy revokes anonymous access..."
aws_s3 s3api delete-bucket-policy --bucket policy-test-bucket
AFTER_DELETE_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$ENDPOINT/policy-test-bucket/public/file.txt")
if [ "$AFTER_DELETE_CODE" == "403" ]; then
    pass "Anonymous GetObject is denied again immediately after DeleteBucketPolicy."
else
    fail "Expected 403 after deleting the policy, got $AFTER_DELETE_CODE."
fi

# A bucket policy granting s3:ListBucket allows an anonymous bucket listing
echo "Testing anonymous ListBucket via a dedicated policy..."
LIST_POLICY=$(cat <<EOF
{
    "Version": "2012-10-17",
    "Statement": [{
        "Effect": "Allow",
        "Principal": "*",
        "Action": "s3:ListBucket",
        "Resource": "arn:aws:s3:::policy-test-bucket"
    }]
}
EOF
)
aws_s3 s3api put-bucket-policy --bucket policy-test-bucket --policy "$LIST_POLICY"
LIST_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$ENDPOINT/policy-test-bucket")
LIST_BODY=$(curl -s "$ENDPOINT/policy-test-bucket")
if [ "$LIST_CODE" == "200" ] && echo "$LIST_BODY" | grep -q "<Key>public/file.txt</Key>"; then
    pass "Anonymous ListBucket succeeded once granted by policy."
else
    fail "Anonymous ListBucket did not succeed as expected (status $LIST_CODE)."
fi

# A policy with Effect: Deny must be rejected at write time, not silently accepted
echo "Testing that PutBucketPolicy rejects unsupported policy elements..."
DENY_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-test-bucket/*"}]}'
DENY_OUTPUT=$(aws_s3 s3api put-bucket-policy --bucket policy-test-bucket --policy "$DENY_POLICY" 2>&1)
if echo "$DENY_OUTPUT" | grep -qi "MalformedPolicy\|400"; then
    pass "A policy with Effect: Deny was rejected at write time."
else
    fail "A policy with Effect: Deny was not rejected as expected."
    echo "  Output: $DENY_OUTPUT"
fi

echo ""
echo "=== Bucket Policy Tests Complete ==="
echo ""

echo "=== Share File Tests ==="

# Create a bucket and object to share. The internal API accepts the same
# Access Key/Secret Key headers as the S3 API (InternalAuthenticator supports both).
echo "Creating bucket and object for share tests..."
aws_s3 s3 mb s3://share-test-bucket
echo -n "share me" | aws_s3 s3 cp - s3://share-test-bucket/shared-file.txt

echo "Generating a share link (opaque token) via the internal API..."
SHARE_RESPONSE=$(curl -s -X POST "$ENDPOINT/api/v1/objects/share" \
    -H "X-Access-Key: $AWS_ACCESS_KEY_ID" \
    -H "X-Secret-Key: $AWS_SECRET_ACCESS_KEY" \
    -H "Content-Type: application/json" \
    -d '{"bucket":"share-test-bucket","key":"shared-file.txt","expiresInSeconds":3600}')
SHARE_URL=$(echo "$SHARE_RESPONSE" | jq -r '.url // empty')

if [ -n "$SHARE_URL" ]; then
    pass "Share endpoint returned a URL."
else
    fail "Share endpoint did not return a URL."
    echo "  Response: $SHARE_RESPONSE"
fi

# The link must work with zero credentials - no access key, no signature, just the token
echo "Testing the generated link with no credentials at all..."
SHARE_CONTENT=$(curl -s "$SHARE_URL")
SHARE_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$SHARE_URL")

if [ "$SHARE_CODE" == "200" ] && [ "$SHARE_CONTENT" == "share me" ]; then
    pass "Anonymous curl on the share link succeeded with the expected content."
else
    fail "Anonymous curl on the share link did not succeed as expected."
    echo "  Status: $SHARE_CODE, Content: $SHARE_CONTENT"
fi

# A request for more than the 7-day SigV4 maximum must be rejected
echo "Testing that expiresInSeconds beyond 7 days is rejected..."
TOO_LONG_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$ENDPOINT/api/v1/objects/share" \
    -H "X-Access-Key: $AWS_ACCESS_KEY_ID" \
    -H "X-Secret-Key: $AWS_SECRET_ACCESS_KEY" \
    -H "Content-Type: application/json" \
    -d '{"bucket":"share-test-bucket","key":"shared-file.txt","expiresInSeconds":604801}')

if [ "$TOO_LONG_CODE" == "400" ]; then
    pass "A 7-day+ expiry was rejected."
else
    fail "Expected 400 for an over-long expiry, got $TOO_LONG_CODE."
fi

# Sharing a non-existent object must fail
NON_EXISTENT_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$ENDPOINT/api/v1/objects/share" \
    -H "X-Access-Key: $AWS_ACCESS_KEY_ID" \
    -H "X-Secret-Key: $AWS_SECRET_ACCESS_KEY" \
    -H "Content-Type: application/json" \
    -d '{"bucket":"share-test-bucket","key":"does-not-exist.txt","expiresInSeconds":3600}')

if [ "$NON_EXISTENT_CODE" == "404" ]; then
    pass "Sharing a non-existent object was rejected."
else
    fail "Expected 404 for a non-existent object, got $NON_EXISTENT_CODE."
fi

echo ""
echo "=== Share File Tests Complete ==="
echo ""

echo "=== Conditional Write Tests ==="

echo "Creating buckets for conditional write tests..."
aws_s3 s3 mb s3://cond-write-bucket
aws_s3 s3 mb s3://cond-write-bucket-ver
aws_s3 s3api put-bucket-versioning --bucket cond-write-bucket-ver --versioning-configuration Status=Enabled

# put-object --body requires a real file path (not /dev/stdin), unlike `s3 cp -`
COND_BODY_FILE=$(mktemp)

# If-None-Match: * means "create only if it doesn't already exist"
echo "Testing If-None-Match: * succeeds when the key is absent..."
printf "v1" > "$COND_BODY_FILE"
CREATE_CODE=$(aws_s3 s3api put-object --bucket cond-write-bucket --key new.txt --body "$COND_BODY_FILE" --if-none-match '*' --output json 2>&1)
if echo "$CREATE_CODE" | jq -e '.ETag' > /dev/null 2>&1; then
    pass "If-None-Match: * succeeded for a brand-new key."
else
    fail "If-None-Match: * unexpectedly failed for a brand-new key."
    echo "  Response: $CREATE_CODE"
fi

echo "Testing If-None-Match: * blocks overwriting an existing key..."
printf "v2" > "$COND_BODY_FILE"
OVERWRITE_ERROR=$(aws_s3 s3api put-object --bucket cond-write-bucket --key new.txt --body "$COND_BODY_FILE" --if-none-match '*' 2>&1)
if echo "$OVERWRITE_ERROR" | grep -q "PreconditionFailed\|412"; then
    pass "If-None-Match: * correctly rejected overwriting an existing key."
else
    fail "If-None-Match: * did not reject the overwrite as expected."
    echo "  Response: $OVERWRITE_ERROR"
fi

echo "Testing If-None-Match: * blocks overwriting in a versioned bucket too..."
echo -n "v1" | aws_s3 s3 cp - s3://cond-write-bucket-ver/existing.txt > /dev/null
printf "v2" > "$COND_BODY_FILE"
VERSIONED_OVERWRITE_ERROR=$(aws_s3 s3api put-object --bucket cond-write-bucket-ver --key existing.txt --body "$COND_BODY_FILE" --if-none-match '*' 2>&1)
if echo "$VERSIONED_OVERWRITE_ERROR" | grep -q "PreconditionFailed\|412"; then
    pass "If-None-Match: * correctly rejected the overwrite in a versioned bucket."
else
    fail "If-None-Match: * did not reject the overwrite in a versioned bucket."
    echo "  Response: $VERSIONED_OVERWRITE_ERROR"
fi

# If-Match must match the current ETag for the write to be allowed
echo "Testing If-Match with the correct ETag allows the overwrite..."
CURRENT_ETAG=$(aws_s3 s3api head-object --bucket cond-write-bucket --key new.txt | jq -r '.ETag')
printf "v3" > "$COND_BODY_FILE"
IF_MATCH_OK=$(aws_s3 s3api put-object --bucket cond-write-bucket --key new.txt --body "$COND_BODY_FILE" --if-match "$CURRENT_ETAG" --output json 2>&1)
if echo "$IF_MATCH_OK" | jq -e '.ETag' > /dev/null 2>&1; then
    pass "If-Match with the correct ETag allowed the overwrite."
else
    fail "If-Match with the correct ETag was unexpectedly rejected."
    echo "  Response: $IF_MATCH_OK"
fi

echo "Testing If-Match with the wrong ETag is rejected..."
printf "v4" > "$COND_BODY_FILE"
IF_MATCH_FAIL=$(aws_s3 s3api put-object --bucket cond-write-bucket --key new.txt --body "$COND_BODY_FILE" --if-match '"wrongetag"' 2>&1)
if echo "$IF_MATCH_FAIL" | grep -q "PreconditionFailed\|412"; then
    pass "If-Match with the wrong ETag was correctly rejected."
else
    fail "If-Match with the wrong ETag was not rejected as expected."
    echo "  Response: $IF_MATCH_FAIL"
fi

echo "Testing unconditional PUT still works unchanged..."
printf "v5" > "$COND_BODY_FILE"
UNCONDITIONAL=$(aws_s3 s3api put-object --bucket cond-write-bucket --key new.txt --body "$COND_BODY_FILE" --output json 2>&1)
if echo "$UNCONDITIONAL" | jq -e '.ETag' > /dev/null 2>&1; then
    pass "Unconditional PUT still works."
else
    fail "Unconditional PUT unexpectedly failed."
    echo "  Response: $UNCONDITIONAL"
fi

rm -f "$COND_BODY_FILE"

echo ""
echo "=== Conditional Write Tests Complete ==="
echo ""

echo "=== Public Access Block Tests ==="

aws_s3 s3 mb s3://pab-test-bucket
echo -n "hello" | aws_s3 s3 cp - s3://pab-test-bucket/file.txt

echo "Testing GetPublicAccessBlock 404s when never configured..."
PAB_GET_UNSET=$(aws_s3 s3api get-public-access-block --bucket pab-test-bucket 2>&1)
if echo "$PAB_GET_UNSET" | grep -q "NoSuchPublicAccessBlockConfiguration"; then
    pass "GetPublicAccessBlock correctly 404s when unset."
else
    fail "GetPublicAccessBlock did not 404 as expected."
    echo "  Response: $PAB_GET_UNSET"
fi

echo "Testing PutPublicAccessBlock / GetPublicAccessBlock round-trip..."
aws_s3 s3api put-public-access-block --bucket pab-test-bucket \
    --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=false,BlockPublicPolicy=true,RestrictPublicBuckets=false"
PAB_GET=$(aws_s3 s3api get-public-access-block --bucket pab-test-bucket 2>&1)
if echo "$PAB_GET" | jq -e '.PublicAccessBlockConfiguration.BlockPublicAcls == true and .PublicAccessBlockConfiguration.BlockPublicPolicy == true and .PublicAccessBlockConfiguration.RestrictPublicBuckets == false' > /dev/null 2>&1; then
    pass "PutPublicAccessBlock/GetPublicAccessBlock round-trip matches what was set."
else
    fail "GetPublicAccessBlock did not reflect what was just set."
    echo "  Response: $PAB_GET"
fi

echo "Testing BlockPublicPolicy rejects PutBucketPolicy..."
PAB_POLICY_REJECTED=$(aws_s3 s3api put-bucket-policy --bucket pab-test-bucket --policy "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":\"*\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::pab-test-bucket/*\"}]}" 2>&1)
if echo "$PAB_POLICY_REJECTED" | grep -q "AccessDenied"; then
    pass "BlockPublicPolicy correctly rejected PutBucketPolicy."
else
    fail "BlockPublicPolicy did not reject PutBucketPolicy as expected."
    echo "  Response: $PAB_POLICY_REJECTED"
fi

echo "Testing RestrictPublicBuckets blocks anonymous access despite a public policy..."
aws_s3 s3api put-public-access-block --bucket pab-test-bucket \
    --public-access-block-configuration "BlockPublicAcls=false,IgnorePublicAcls=false,BlockPublicPolicy=false,RestrictPublicBuckets=false"
aws_s3 s3api put-bucket-policy --bucket pab-test-bucket --policy "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":\"*\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::pab-test-bucket/*\"}]}"

ANON_BEFORE_RESTRICT=$(curl -s -o /dev/null -w "%{http_code}" "$ENDPOINT/pab-test-bucket/file.txt")
aws_s3 s3api put-public-access-block --bucket pab-test-bucket \
    --public-access-block-configuration "BlockPublicAcls=false,IgnorePublicAcls=false,BlockPublicPolicy=false,RestrictPublicBuckets=true"
ANON_AFTER_RESTRICT=$(curl -s -o /dev/null -w "%{http_code}" "$ENDPOINT/pab-test-bucket/file.txt")

if [ "$ANON_BEFORE_RESTRICT" == "200" ] && [ "$ANON_AFTER_RESTRICT" == "403" ]; then
    pass "RestrictPublicBuckets correctly blocked anonymous access (200 -> 403)."
else
    fail "RestrictPublicBuckets did not change anonymous access as expected."
    echo "  Before: $ANON_BEFORE_RESTRICT, After: $ANON_AFTER_RESTRICT"
fi

# The owner's authenticated access must be unaffected by RestrictPublicBuckets
OWNER_CONTENT=$(aws_s3 s3 cp s3://pab-test-bucket/file.txt -)
if [ "$OWNER_CONTENT" == "hello" ]; then
    pass "Owner's authenticated access still works under RestrictPublicBuckets."
else
    fail "Owner's authenticated access was unexpectedly affected."
    echo "  Content: $OWNER_CONTENT"
fi

echo "Testing DeletePublicAccessBlock resets to unconfigured..."
aws_s3 s3api delete-public-access-block --bucket pab-test-bucket
PAB_GET_AFTER_DELETE=$(aws_s3 s3api get-public-access-block --bucket pab-test-bucket 2>&1)
if echo "$PAB_GET_AFTER_DELETE" | grep -q "NoSuchPublicAccessBlockConfiguration"; then
    pass "DeletePublicAccessBlock correctly reset the configuration."
else
    fail "DeletePublicAccessBlock did not reset as expected."
    echo "  Response: $PAB_GET_AFTER_DELETE"
fi

echo ""
echo "=== Public Access Block Tests Complete ==="
echo ""

echo "=== Tagging Tests ==="

aws_s3 s3 mb s3://tagging-test-bucket
echo -n "hello" | aws_s3 s3 cp - s3://tagging-test-bucket/file.txt

echo "Testing GetBucketTagging 404s when never configured..."
BUCKET_TAGGING_UNSET=$(aws_s3 s3api get-bucket-tagging --bucket tagging-test-bucket 2>&1)
if echo "$BUCKET_TAGGING_UNSET" | grep -q "NoSuchTagSet"; then
    pass "GetBucketTagging correctly 404s when unset."
else
    fail "GetBucketTagging did not 404 as expected."
    echo "  Response: $BUCKET_TAGGING_UNSET"
fi

echo "Testing PutBucketTagging / GetBucketTagging round-trip..."
aws_s3 s3api put-bucket-tagging --bucket tagging-test-bucket --tagging 'TagSet=[{Key=env,Value=prod},{Key=team,Value=storage}]'
BUCKET_TAGGING_GET=$(aws_s3 s3api get-bucket-tagging --bucket tagging-test-bucket 2>&1)
if echo "$BUCKET_TAGGING_GET" | jq -e '.TagSet | length == 2' > /dev/null 2>&1; then
    pass "PutBucketTagging/GetBucketTagging round-trip matches what was set."
else
    fail "GetBucketTagging did not reflect what was just set."
    echo "  Response: $BUCKET_TAGGING_GET"
fi

echo "Testing DeleteBucketTagging resets to unconfigured..."
aws_s3 s3api delete-bucket-tagging --bucket tagging-test-bucket
BUCKET_TAGGING_AFTER_DELETE=$(aws_s3 s3api get-bucket-tagging --bucket tagging-test-bucket 2>&1)
if echo "$BUCKET_TAGGING_AFTER_DELETE" | grep -q "NoSuchTagSet"; then
    pass "DeleteBucketTagging correctly reset the configuration."
else
    fail "DeleteBucketTagging did not reset as expected."
    echo "  Response: $BUCKET_TAGGING_AFTER_DELETE"
fi

echo "Testing GetObjectTagging 200s with an empty TagSet when never tagged..."
OBJECT_TAGGING_UNSET=$(aws_s3 s3api get-object-tagging --bucket tagging-test-bucket --key file.txt 2>&1)
if echo "$OBJECT_TAGGING_UNSET" | jq -e '.TagSet | length == 0' > /dev/null 2>&1; then
    pass "GetObjectTagging returns an empty TagSet (200, not a 404) when never tagged."
else
    fail "GetObjectTagging did not return an empty TagSet as expected."
    echo "  Response: $OBJECT_TAGGING_UNSET"
fi

echo "Testing PutObjectTagging / GetObjectTagging round-trip..."
aws_s3 s3api put-object-tagging --bucket tagging-test-bucket --key file.txt --tagging 'TagSet=[{Key=project,Value=alarik}]'
OBJECT_TAGGING_GET=$(aws_s3 s3api get-object-tagging --bucket tagging-test-bucket --key file.txt 2>&1)
if echo "$OBJECT_TAGGING_GET" | jq -e '.TagSet[0].Key == "project" and .TagSet[0].Value == "alarik"' > /dev/null 2>&1; then
    pass "PutObjectTagging/GetObjectTagging round-trip matches what was set."
else
    fail "GetObjectTagging did not reflect what was just set."
    echo "  Response: $OBJECT_TAGGING_GET"
fi

# The object itself must still be readable after the tagging metadata rewrite
OBJECT_CONTENT_AFTER_TAGGING=$(aws_s3 s3 cp s3://tagging-test-bucket/file.txt -)
if [ "$OBJECT_CONTENT_AFTER_TAGGING" == "hello" ]; then
    pass "Object content is intact after PutObjectTagging."
else
    fail "Object content was unexpectedly affected by tagging."
    echo "  Content: $OBJECT_CONTENT_AFTER_TAGGING"
fi

TAGGING_BODY_FILE=$(mktemp)
printf "tagged at upload" > "$TAGGING_BODY_FILE"

echo "Testing x-amz-tagging header on PutObject sets tags inline..."
aws_s3 s3api put-object --bucket tagging-test-bucket --key inline-tagged.txt --body "$TAGGING_BODY_FILE" --tagging 'a=1&b=2' > /dev/null
INLINE_TAGGING_GET=$(aws_s3 s3api get-object-tagging --bucket tagging-test-bucket --key inline-tagged.txt 2>&1)
if echo "$INLINE_TAGGING_GET" | jq -e '.TagSet | length == 2' > /dev/null 2>&1; then
    pass "x-amz-tagging header correctly set tags at upload time."
else
    fail "x-amz-tagging header did not set tags as expected."
    echo "  Response: $INLINE_TAGGING_GET"
fi

# A fresh, never-tagged key, distinct from file.txt (already tagged earlier in this section)
printf "never tagged" > "$TAGGING_BODY_FILE"
aws_s3 s3api put-object --bucket tagging-test-bucket --key untagged.txt --body "$TAGGING_BODY_FILE" > /dev/null
rm -f "$TAGGING_BODY_FILE"

echo "Testing x-amz-tagging-count appears only when tags exist..."
TAGGED_COUNT=$(aws_s3 s3api head-object --bucket tagging-test-bucket --key inline-tagged.txt 2>&1 | jq -r '.TagCount // "missing"')
UNTAGGED_COUNT=$(aws_s3 s3api head-object --bucket tagging-test-bucket --key untagged.txt 2>&1 | jq -r '.TagCount // "missing"')
if [ "$TAGGED_COUNT" == "2" ] && [ "$UNTAGGED_COUNT" == "missing" ]; then
    pass "x-amz-tagging-count present only on the tagged object."
else
    fail "x-amz-tagging-count did not match expectations."
    echo "  Tagged: $TAGGED_COUNT, Untagged: $UNTAGGED_COUNT"
fi

echo "Testing DeleteObjectTagging removes tags..."
aws_s3 s3api delete-object-tagging --bucket tagging-test-bucket --key inline-tagged.txt
OBJECT_TAGGING_AFTER_DELETE=$(aws_s3 s3api get-object-tagging --bucket tagging-test-bucket --key inline-tagged.txt 2>&1)
if echo "$OBJECT_TAGGING_AFTER_DELETE" | jq -e '.TagSet | length == 0' > /dev/null 2>&1; then
    pass "DeleteObjectTagging correctly removed all tags."
else
    fail "DeleteObjectTagging did not remove tags as expected."
    echo "  Response: $OBJECT_TAGGING_AFTER_DELETE"
fi

echo ""
echo "=== Tagging Tests Complete ==="
echo ""

echo "=== Lifecycle Tests ==="

aws_s3 s3 mb s3://lifecycle-test-bucket

echo "Testing GetBucketLifecycleConfiguration 404s when never configured..."
LIFECYCLE_GET_UNSET=$(aws_s3 s3api get-bucket-lifecycle-configuration --bucket lifecycle-test-bucket 2>&1)
if echo "$LIFECYCLE_GET_UNSET" | grep -q "NoSuchLifecycleConfiguration"; then
    pass "GetBucketLifecycleConfiguration correctly 404s when unset."
else
    fail "GetBucketLifecycleConfiguration did not 404 as expected."
    echo "  Response: $LIFECYCLE_GET_UNSET"
fi

echo "Testing PutBucketLifecycleConfiguration / GetBucketLifecycleConfiguration round-trip..."
aws_s3 s3api put-bucket-lifecycle-configuration --bucket lifecycle-test-bucket --lifecycle-configuration '{
    "Rules": [{
        "ID": "expire-logs",
        "Filter": {"Prefix": "logs/"},
        "Status": "Enabled",
        "Expiration": {"Days": 30}
    }]
}'
LIFECYCLE_GET=$(aws_s3 s3api get-bucket-lifecycle-configuration --bucket lifecycle-test-bucket 2>&1)
if echo "$LIFECYCLE_GET" | jq -e '.Rules[0].Filter.Prefix == "logs/" and .Rules[0].Expiration.Days == 30' > /dev/null 2>&1; then
    pass "PutBucketLifecycleConfiguration/GetBucketLifecycleConfiguration round-trip matches what was set."
else
    fail "GetBucketLifecycleConfiguration did not reflect what was just set."
    echo "  Response: $LIFECYCLE_GET"
fi

echo "Testing PutBucketLifecycleConfiguration rejects unsupported elements (Transition)..."
LIFECYCLE_REJECTED=$(aws_s3 s3api put-bucket-lifecycle-configuration --bucket lifecycle-test-bucket --lifecycle-configuration '{
    "Rules": [{
        "ID": "transition-rule",
        "Filter": {"Prefix": "documents/"},
        "Status": "Enabled",
        "Transitions": [{"Days": 30, "StorageClass": "GLACIER"}]
    }]
}' 2>&1)
if echo "$LIFECYCLE_REJECTED" | grep -q "MalformedXML"; then
    pass "PutBucketLifecycleConfiguration correctly rejected an unsupported Transition rule."
else
    fail "PutBucketLifecycleConfiguration did not reject the unsupported rule as expected."
    echo "  Response: $LIFECYCLE_REJECTED"
fi

echo "Testing DeleteBucketLifecycle resets to unconfigured..."
aws_s3 s3api delete-bucket-lifecycle --bucket lifecycle-test-bucket
LIFECYCLE_GET_AFTER_DELETE=$(aws_s3 s3api get-bucket-lifecycle-configuration --bucket lifecycle-test-bucket 2>&1)
if echo "$LIFECYCLE_GET_AFTER_DELETE" | grep -q "NoSuchLifecycleConfiguration"; then
    pass "DeleteBucketLifecycle correctly reset the configuration."
else
    fail "DeleteBucketLifecycle did not reset as expected."
    echo "  Response: $LIFECYCLE_GET_AFTER_DELETE"
fi

echo ""
echo "=== Lifecycle Tests Complete ==="
echo ""

# ── Range reads ────────────────────────────────────────────────────────────────
echo "=== Range Read Tests ==="

RANGE_BUCKET="range-test-bucket"
RANGE_SRC=$(mktemp); RANGE_DST=$(mktemp)
printf '0123456789ABCDEF' > "$RANGE_SRC"
aws_s3 s3api create-bucket --bucket "$RANGE_BUCKET" > /dev/null 2>&1
aws_s3 s3api put-object --bucket "$RANGE_BUCKET" --key range-obj --body "$RANGE_SRC" > /dev/null 2>&1

aws_s3 s3api get-object --bucket "$RANGE_BUCKET" --key range-obj \
    --range "bytes=0-3" "$RANGE_DST" > /dev/null 2>&1
if [ "$(cat "$RANGE_DST")" = "0123" ]; then
    pass "Range read bytes=0-3 returned correct slice."
else
    fail "Range read bytes=0-3 returned unexpected content: '$(cat "$RANGE_DST")'"
fi

aws_s3 s3api get-object --bucket "$RANGE_BUCKET" --key range-obj \
    --range "bytes=10-15" "$RANGE_DST" > /dev/null 2>&1
if [ "$(cat "$RANGE_DST")" = "ABCDEF" ]; then
    pass "Range read bytes=10-15 returned correct slice."
else
    fail "Range read bytes=10-15 returned unexpected content: '$(cat "$RANGE_DST")'"
fi

aws_s3 s3api get-object --bucket "$RANGE_BUCKET" --key range-obj \
    --range "bytes=-4" "$RANGE_DST" > /dev/null 2>&1
if [ "$(cat "$RANGE_DST")" = "CDEF" ]; then
    pass "Suffix range read bytes=-4 returned correct slice."
else
    fail "Suffix range read bytes=-4 returned unexpected content: '$(cat "$RANGE_DST")'"
fi

rm -f "$RANGE_SRC" "$RANGE_DST"
aws_s3 s3api delete-object --bucket "$RANGE_BUCKET" --key range-obj > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$RANGE_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Range Read Tests Complete ==="
echo ""

# ── Content-MD5 validation ─────────────────────────────────────────────────────
echo "=== Content-MD5 Tests ==="

MD5_BUCKET="md5-test-bucket"
MD5_SRC=$(mktemp)
printf 'hello world' > "$MD5_SRC"
CORRECT_MD5=$(openssl dgst -md5 -binary "$MD5_SRC" | base64)
BAD_MD5="AAAAAAAAAAAAAAAAAAAAAA=="
aws_s3 s3api create-bucket --bucket "$MD5_BUCKET" > /dev/null 2>&1

MD5_OK=$(aws_s3 s3api put-object \
    --bucket "$MD5_BUCKET" --key md5-obj \
    --body "$MD5_SRC" --content-md5 "$CORRECT_MD5" 2>&1)
if echo "$MD5_OK" | grep -q "ETag"; then
    pass "PutObject with correct Content-MD5 succeeded."
else
    fail "PutObject with correct Content-MD5 unexpectedly failed: $MD5_OK"
fi

MD5_BAD=$(aws_s3 s3api put-object \
    --bucket "$MD5_BUCKET" --key md5-obj \
    --body "$MD5_SRC" --content-md5 "$BAD_MD5" 2>&1)
if echo "$MD5_BAD" | grep -qE "BadDigest|InvalidDigest"; then
    pass "PutObject with wrong Content-MD5 was correctly rejected."
else
    fail "PutObject with wrong Content-MD5 was not rejected: $MD5_BAD"
fi

rm -f "$MD5_SRC"
aws_s3 s3api delete-object --bucket "$MD5_BUCKET" --key md5-obj > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$MD5_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Content-MD5 Tests Complete ==="
echo ""

# ── Custom x-amz-meta-* roundtrip ─────────────────────────────────────────────
echo "=== Custom Metadata Tests ==="

META_BUCKET="meta-test-bucket"
META_SRC=$(mktemp); META_DST=$(mktemp)
printf 'metadata test data' > "$META_SRC"
aws_s3 s3api create-bucket --bucket "$META_BUCKET" > /dev/null 2>&1

aws_s3 s3api put-object --bucket "$META_BUCKET" --key meta-obj \
    --body "$META_SRC" \
    --metadata '{"author":"julian","project":"alarik"}' > /dev/null 2>&1

META_RESP=$(aws_s3 s3api head-object --bucket "$META_BUCKET" --key meta-obj 2>&1)
if echo "$META_RESP" | grep -q '"author"' && echo "$META_RESP" | grep -q '"julian"'; then
    pass "Custom metadata 'author' roundtrip via HeadObject."
else
    fail "Custom metadata 'author' missing from HeadObject response: $META_RESP"
fi
if echo "$META_RESP" | grep -q '"project"' && echo "$META_RESP" | grep -q '"alarik"'; then
    pass "Custom metadata 'project' roundtrip via HeadObject."
else
    fail "Custom metadata 'project' missing from HeadObject response: $META_RESP"
fi

META_GET=$(aws_s3 s3api get-object --bucket "$META_BUCKET" --key meta-obj "$META_DST" 2>&1)
if echo "$META_GET" | grep -q '"author"' && echo "$META_GET" | grep -q '"julian"'; then
    pass "Custom metadata 'author' also present on GetObject response."
else
    fail "Custom metadata 'author' missing from GetObject response: $META_GET"
fi

rm -f "$META_SRC" "$META_DST"
aws_s3 s3api delete-object --bucket "$META_BUCKET" --key meta-obj > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$META_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Custom Metadata Tests Complete ==="
echo ""

# ── Copy conditions (x-amz-copy-source-if-*) ──────────────────────────────────
echo "=== Copy Condition Tests ==="

COPY_COND_BUCKET="copy-cond-bucket"
COPY_COND_SRC=$(mktemp)
printf 'source data' > "$COPY_COND_SRC"
aws_s3 s3api create-bucket --bucket "$COPY_COND_BUCKET" > /dev/null 2>&1

aws_s3 s3api put-object --bucket "$COPY_COND_BUCKET" --key src \
    --body "$COPY_COND_SRC" > /dev/null 2>&1
SRC_ETAG=$(aws_s3 s3api head-object --bucket "$COPY_COND_BUCKET" --key src \
    --query 'ETag' --output text 2>/dev/null | tr -d '"')

CC_OK=$(aws_s3 s3api copy-object \
    --bucket "$COPY_COND_BUCKET" --key dst-ok \
    --copy-source "$COPY_COND_BUCKET/src" \
    --copy-source-if-match "\"$SRC_ETAG\"" 2>&1)
if echo "$CC_OK" | grep -q "ETag"; then
    pass "copy-source-if-match with correct ETag succeeded."
else
    fail "copy-source-if-match with correct ETag failed: $CC_OK"
fi

CC_FAIL=$(aws_s3 s3api copy-object \
    --bucket "$COPY_COND_BUCKET" --key dst-fail \
    --copy-source "$COPY_COND_BUCKET/src" \
    --copy-source-if-match '"wrongetag00000000000000000000000"' 2>&1)
if echo "$CC_FAIL" | grep -qE "PreconditionFailed|412"; then
    pass "copy-source-if-match with wrong ETag was correctly rejected."
else
    fail "copy-source-if-match with wrong ETag was not rejected: $CC_FAIL"
fi

CC_NM_OK=$(aws_s3 s3api copy-object \
    --bucket "$COPY_COND_BUCKET" --key dst-nm-ok \
    --copy-source "$COPY_COND_BUCKET/src" \
    --copy-source-if-none-match '"wrongetag00000000000000000000000"' 2>&1)
if echo "$CC_NM_OK" | grep -q "ETag"; then
    pass "copy-source-if-none-match with non-matching ETag succeeded."
else
    fail "copy-source-if-none-match with non-matching ETag failed: $CC_NM_OK"
fi

CC_NM_FAIL=$(aws_s3 s3api copy-object \
    --bucket "$COPY_COND_BUCKET" --key dst-nm-fail \
    --copy-source "$COPY_COND_BUCKET/src" \
    --copy-source-if-none-match "\"$SRC_ETAG\"" 2>&1)
if echo "$CC_NM_FAIL" | grep -qE "PreconditionFailed|412"; then
    pass "copy-source-if-none-match with matching ETag was correctly rejected."
else
    fail "copy-source-if-none-match with matching ETag was not rejected: $CC_NM_FAIL"
fi

rm -f "$COPY_COND_SRC"
aws_s3 s3 rm "s3://$COPY_COND_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$COPY_COND_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Copy Condition Tests Complete ==="
echo ""

# ── Multipart ETag format ──────────────────────────────────────────────────────
echo "=== Multipart ETag Format Tests ==="

MP_ETAG_BUCKET="mp-etag-bucket-$$"
aws_s3 s3api create-bucket --bucket "$MP_ETAG_BUCKET" > /dev/null 2>&1

dd if=/dev/urandom bs=1M count=12 2>/dev/null | \
    aws_s3 s3 cp - "s3://$MP_ETAG_BUCKET/mp-etag-obj" > /dev/null 2>&1
MP_ETAG=$(aws_s3 s3api head-object --bucket "$MP_ETAG_BUCKET" --key mp-etag-obj \
    --query 'ETag' --output text 2>/dev/null | tr -d '"')

if echo "$MP_ETAG" | grep -qE '^[0-9a-f]{32}-[0-9]+$'; then
    pass "Multipart upload ETag is in S3 format '<md5>-<partcount>': $MP_ETAG"
else
    fail "Multipart upload ETag '$MP_ETAG' does not match expected '<md5>-<partcount>' format."
fi

aws_s3 s3 rm "s3://$MP_ETAG_BUCKET/mp-etag-obj" > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$MP_ETAG_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Multipart ETag Format Tests Complete ==="
echo ""

# ── Presigned URLs (query auth) ────────────────────────────────────────────────
echo "=== Presigned URL Tests ==="

PRESIGN_BUCKET="presign-bucket-$$"
aws_s3 s3api create-bucket --bucket "$PRESIGN_BUCKET" > /dev/null 2>&1
echo "presigned content" | aws_s3 s3 cp - "s3://$PRESIGN_BUCKET/presigned.txt" > /dev/null 2>&1

PRESIGNED_URL=$(aws_s3 s3 presign "s3://$PRESIGN_BUCKET/presigned.txt" --expires-in 300)
PRESIGN_BODY=$(curl -s "$PRESIGNED_URL")
if [ "$PRESIGN_BODY" == "presigned content" ]; then
    pass "Presigned GET URL returns the object content without headers auth."
else
    fail "Presigned GET URL returned unexpected content: $PRESIGN_BODY"
fi

# Tampering with the signature must be rejected
TAMPERED_URL=$(echo "$PRESIGNED_URL" | sed 's/X-Amz-Signature=......../X-Amz-Signature=00000000/')
TAMPERED_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$TAMPERED_URL")
if [ "$TAMPERED_CODE" == "403" ] || [ "$TAMPERED_CODE" == "401" ]; then
    pass "Tampered presigned signature is rejected ($TAMPERED_CODE)."
else
    fail "Tampered presigned signature was not rejected (HTTP $TAMPERED_CODE)."
fi

# Unauthenticated access without presign must be rejected
PLAIN_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$ENDPOINT/$PRESIGN_BUCKET/presigned.txt")
if [ "$PLAIN_CODE" == "403" ] || [ "$PLAIN_CODE" == "401" ]; then
    pass "Unauthenticated GET without presign is rejected ($PLAIN_CODE)."
else
    fail "Unauthenticated GET without presign was not rejected (HTTP $PLAIN_CODE)."
fi

aws_s3 s3 rm "s3://$PRESIGN_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$PRESIGN_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Presigned URL Tests Complete ==="
echo ""

# ── Special characters in object keys ─────────────────────────────────────────
echo "=== Special Character Key Tests ==="

SPECIAL_BUCKET="special-keys-bucket-$$"
aws_s3 s3api create-bucket --bucket "$SPECIAL_BUCKET" > /dev/null 2>&1

# Keys that commonly break S3 implementations (URL encoding, signing, listing)
SPECIAL_KEYS=(
    "file with spaces.txt"
    "ümläut-ánd-àccents.txt"
    "plus+sign.txt"
    "parens(1).txt"
    "equals=and&ampersand.txt"
    "deep/nested/path/file.txt"
    "dots..in..key.txt"
    "semicolon;key.txt"
    "Veeam-style[0;499999].vbk"
)

for key in "${SPECIAL_KEYS[@]}"; do
    echo "content of $key" | aws_s3 s3 cp - "s3://$SPECIAL_BUCKET/$key" > /dev/null 2>&1
    ROUNDTRIP=$(aws_s3 s3 cp "s3://$SPECIAL_BUCKET/$key" - 2>/dev/null)
    if [ "$ROUNDTRIP" == "content of $key" ]; then
        pass "Key round-trip: '$key'"
    else
        fail "Key round-trip failed for '$key' (got: '$ROUNDTRIP')"
    fi
done

# All keys must appear in a listing (--no-paginate: the CLI's auto-pagination
# aggregates pages and drops per-page fields like KeyCount)
LISTED_COUNT=$(aws_s3 s3api list-objects-v2 --bucket "$SPECIAL_BUCKET" --no-paginate --query 'KeyCount' --output text 2>/dev/null)
if [ "$LISTED_COUNT" == "${#SPECIAL_KEYS[@]}" ]; then
    pass "All ${#SPECIAL_KEYS[@]} special-character keys appear in listing."
else
    fail "Expected ${#SPECIAL_KEYS[@]} keys in listing, got: $LISTED_COUNT"
fi

# A key containing a literal `%20` travels on the wire as `%2520`; the server must decode the
# path exactly once. Decoding twice stores and lists `literal percent.txt` instead.
PERCENT_KEY="literal%20percent.txt"
echo "content of $PERCENT_KEY" | aws_s3 s3 cp - "s3://$SPECIAL_BUCKET/$PERCENT_KEY" > /dev/null 2>&1
LISTED_PERCENT_KEY=$(aws_s3 s3api list-objects-v2 --bucket "$SPECIAL_BUCKET" --prefix "$PERCENT_KEY" --no-paginate --query 'Contents[0].Key' --output text 2>/dev/null)
if [ "$LISTED_PERCENT_KEY" == "$PERCENT_KEY" ]; then
    pass "Literal percent escape in key is preserved: '$PERCENT_KEY'"
else
    fail "Literal percent escape in key was mangled (listed as: '$LISTED_PERCENT_KEY')"
fi

aws_s3 s3 rm "s3://$SPECIAL_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$SPECIAL_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Special Character Key Tests Complete ==="
echo ""

# ── Zero-byte objects ─────────────────────────────────────────────────────────
echo "=== Zero-Byte Object Tests ==="

ZERO_BUCKET="zero-byte-bucket-$$"
aws_s3 s3api create-bucket --bucket "$ZERO_BUCKET" > /dev/null 2>&1

ZERO_FILE=$(mktemp)
aws_s3 s3 cp "$ZERO_FILE" "s3://$ZERO_BUCKET/empty.txt" > /dev/null 2>&1

ZERO_SIZE=$(aws_s3 s3api head-object --bucket "$ZERO_BUCKET" --key empty.txt --query 'ContentLength' --output text 2>/dev/null)
if [ "$ZERO_SIZE" == "0" ]; then
    pass "Zero-byte object HEAD reports ContentLength 0."
else
    fail "Zero-byte object HEAD reports ContentLength: $ZERO_SIZE"
fi

# MD5 of empty input is d41d8cd98f00b204e9800998ecf8427e
ZERO_ETAG=$(aws_s3 s3api head-object --bucket "$ZERO_BUCKET" --key empty.txt --query 'ETag' --output text 2>/dev/null | tr -d '"')
if [ "$ZERO_ETAG" == "d41d8cd98f00b204e9800998ecf8427e" ]; then
    pass "Zero-byte object has the canonical empty-MD5 ETag."
else
    fail "Zero-byte object ETag is: $ZERO_ETAG"
fi

ZERO_OUT=$(mktemp)
aws_s3 s3api get-object --bucket "$ZERO_BUCKET" --key empty.txt "$ZERO_OUT" > /dev/null 2>&1
if [ ! -s "$ZERO_OUT" ]; then
    pass "Zero-byte object GET returns an empty body."
else
    fail "Zero-byte object GET returned $(wc -c < "$ZERO_OUT") bytes."
fi
rm -f "$ZERO_FILE" "$ZERO_OUT"

aws_s3 s3 rm "s3://$ZERO_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$ZERO_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Zero-Byte Object Tests Complete ==="
echo ""

# ── ListObjectsV2 pagination & delimiter ──────────────────────────────────────
echo "=== ListObjectsV2 Pagination Tests ==="

LIST_BUCKET="list-v2-bucket-$$"
aws_s3 s3api create-bucket --bucket "$LIST_BUCKET" > /dev/null 2>&1

for i in 1 2 3 4 5; do
    echo "obj $i" | aws_s3 s3 cp - "s3://$LIST_BUCKET/obj-$i.txt" > /dev/null 2>&1
done
echo "nested" | aws_s3 s3 cp - "s3://$LIST_BUCKET/dir-a/nested.txt" > /dev/null 2>&1
echo "nested" | aws_s3 s3 cp - "s3://$LIST_BUCKET/dir-b/nested.txt" > /dev/null 2>&1

# Page 1: max-keys=3 must be truncated with a continuation token
PAGE1=$(aws_s3 s3api list-objects-v2 --bucket "$LIST_BUCKET" --max-keys 3 2>/dev/null)
P1_TRUNC=$(echo "$PAGE1" | jq -r '.IsTruncated')
P1_COUNT=$(echo "$PAGE1" | jq -r '.KeyCount')
P1_TOKEN=$(echo "$PAGE1" | jq -r '.NextContinuationToken // empty')
if [ "$P1_TRUNC" == "true" ] && [ "$P1_COUNT" == "3" ] && [ -n "$P1_TOKEN" ]; then
    pass "ListObjectsV2 page 1: truncated, KeyCount=3, NextContinuationToken present."
else
    fail "ListObjectsV2 page 1 unexpected: IsTruncated=$P1_TRUNC KeyCount=$P1_COUNT token='$P1_TOKEN'"
fi

# Follow the token until the end; total keys must be 7 with no duplicates
TOTAL_KEYS=$(echo "$PAGE1" | jq -r '.Contents[].Key')
TOKEN="$P1_TOKEN"
GUARD=0
while [ -n "$TOKEN" ] && [ "$GUARD" -lt 10 ]; do
    PAGE=$(aws_s3 s3api list-objects-v2 --bucket "$LIST_BUCKET" --max-keys 3 --continuation-token "$TOKEN" 2>/dev/null)
    TOTAL_KEYS="$TOTAL_KEYS
$(echo "$PAGE" | jq -r '.Contents[].Key')"
    TOKEN=$(echo "$PAGE" | jq -r '.NextContinuationToken // empty')
    ((GUARD++))
done
UNIQUE_COUNT=$(echo "$TOTAL_KEYS" | sort -u | grep -c .)
if [ "$UNIQUE_COUNT" == "7" ]; then
    pass "ListObjectsV2 pagination returns all 7 keys exactly once."
else
    fail "ListObjectsV2 pagination returned $UNIQUE_COUNT unique keys, expected 7."
fi

# Delimiter: dir-a/ and dir-b/ must come back as CommonPrefixes, 5 root keys
DELIM=$(aws_s3 s3api list-objects-v2 --bucket "$LIST_BUCKET" --delimiter "/" 2>/dev/null)
PREFIX_COUNT=$(echo "$DELIM" | jq -r '.CommonPrefixes | length')
ROOT_COUNT=$(echo "$DELIM" | jq -r '.Contents | length')
if [ "$PREFIX_COUNT" == "2" ] && [ "$ROOT_COUNT" == "5" ]; then
    pass "Delimiter listing: 2 CommonPrefixes, 5 root keys."
else
    fail "Delimiter listing unexpected: $PREFIX_COUNT prefixes, $ROOT_COUNT root keys."
fi

# Prefix filter (--no-paginate to keep KeyCount in the response)
PREFIXED=$(aws_s3 s3api list-objects-v2 --bucket "$LIST_BUCKET" --prefix "dir-a/" --no-paginate --query 'KeyCount' --output text 2>/dev/null)
if [ "$PREFIXED" == "1" ]; then
    pass "Prefix filter 'dir-a/' returns exactly 1 key."
else
    fail "Prefix filter 'dir-a/' returned KeyCount: $PREFIXED"
fi

aws_s3 s3 rm "s3://$LIST_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$LIST_BUCKET" > /dev/null 2>&1

echo ""
echo "=== ListObjectsV2 Pagination Tests Complete ==="
echo ""

# ── Error responses ───────────────────────────────────────────────────────────
echo "=== Error Response Tests ==="

ERR_BUCKET="error-tests-bucket-$$"
aws_s3 s3api create-bucket --bucket "$ERR_BUCKET" > /dev/null 2>&1

# GET on a missing key must be NoSuchKey
ERR_OUT=$(aws_s3 s3api get-object --bucket "$ERR_BUCKET" --key does-not-exist.txt /dev/null 2>&1)
if echo "$ERR_OUT" | grep -q "NoSuchKey"; then
    pass "GET on missing key returns NoSuchKey."
else
    fail "GET on missing key returned: $ERR_OUT"
fi

# HEAD on a missing key must be a 404 (no body per S3 semantics)
ERR_OUT=$(aws_s3 s3api head-object --bucket "$ERR_BUCKET" --key does-not-exist.txt 2>&1)
if echo "$ERR_OUT" | grep -qE "404|Not Found"; then
    pass "HEAD on missing key returns 404."
else
    fail "HEAD on missing key returned: $ERR_OUT"
fi

# Operations on a missing bucket must be NoSuchBucket
ERR_OUT=$(aws_s3 s3api list-objects-v2 --bucket "no-such-bucket-$$" 2>&1)
if echo "$ERR_OUT" | grep -q "NoSuchBucket"; then
    pass "List on missing bucket returns NoSuchBucket."
else
    fail "List on missing bucket returned: $ERR_OUT"
fi

# Deleting a non-empty bucket must fail with BucketNotEmpty
echo "occupier" | aws_s3 s3 cp - "s3://$ERR_BUCKET/occupier.txt" > /dev/null 2>&1
ERR_OUT=$(aws_s3 s3api delete-bucket --bucket "$ERR_BUCKET" 2>&1)
if echo "$ERR_OUT" | grep -qE "BucketNotEmpty|409"; then
    pass "Deleting a non-empty bucket is rejected (BucketNotEmpty)."
else
    fail "Deleting a non-empty bucket returned: $ERR_OUT"
fi

# Range starting beyond the object size must be 416 InvalidRange
# (verified against S3 docs: suffix ranges larger than the object return the
#  whole object instead - tested in the range section above)
ERR_OUT=$(aws_s3 s3api get-object --bucket "$ERR_BUCKET" --key occupier.txt --range "bytes=999999-1000000" /dev/null 2>&1)
if echo "$ERR_OUT" | grep -qE "InvalidRange|416|Requested Range Not Satisfiable"; then
    pass "Range beyond object size returns 416 InvalidRange."
else
    fail "Range beyond object size returned: $ERR_OUT"
fi

# Suffix range larger than the object must return the ENTIRE object (206), not 416
SUFFIX_OUT=$(mktemp)
aws_s3 s3api get-object --bucket "$ERR_BUCKET" --key occupier.txt --range "bytes=-999999" "$SUFFIX_OUT" > /dev/null 2>&1
FULL_CONTENT=$(cat "$SUFFIX_OUT"; rm -f "$SUFFIX_OUT")
if [ "$FULL_CONTENT" == "occupier" ]; then
    pass "Oversized suffix range returns the entire object."
else
    fail "Oversized suffix range returned: '$FULL_CONTENT'"
fi

aws_s3 s3 rm "s3://$ERR_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$ERR_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Error Response Tests Complete ==="
echo ""

# ── Multipart edge cases ──────────────────────────────────────────────────────
echo "=== Multipart Edge Case Tests ==="

MP_EDGE_BUCKET="mp-edge-bucket-$$"
aws_s3 s3api create-bucket --bucket "$MP_EDGE_BUCKET" > /dev/null 2>&1

# Abort: parts must be gone afterwards
UPLOAD_ID=$(aws_s3 s3api create-multipart-upload --bucket "$MP_EDGE_BUCKET" --key aborted.bin --query 'UploadId' --output text 2>/dev/null)
MP_PART=$(mktemp)
dd if=/dev/urandom of="$MP_PART" bs=1M count=5 2>/dev/null
aws_s3 s3api upload-part --bucket "$MP_EDGE_BUCKET" --key aborted.bin --part-number 1 --upload-id "$UPLOAD_ID" --body "$MP_PART" > /dev/null 2>&1
aws_s3 s3api abort-multipart-upload --bucket "$MP_EDGE_BUCKET" --key aborted.bin --upload-id "$UPLOAD_ID" > /dev/null 2>&1
ERR_OUT=$(aws_s3 s3api list-parts --bucket "$MP_EDGE_BUCKET" --key aborted.bin --upload-id "$UPLOAD_ID" 2>&1)
if echo "$ERR_OUT" | grep -qE "NoSuchUpload|404"; then
    pass "Aborted multipart upload is gone (list-parts returns NoSuchUpload)."
else
    fail "list-parts after abort returned: $ERR_OUT"
fi

# Complete with a wrong ETag must be InvalidPart
UPLOAD_ID=$(aws_s3 s3api create-multipart-upload --bucket "$MP_EDGE_BUCKET" --key badetag.bin --query 'UploadId' --output text 2>/dev/null)
aws_s3 s3api upload-part --bucket "$MP_EDGE_BUCKET" --key badetag.bin --part-number 1 --upload-id "$UPLOAD_ID" --body "$MP_PART" > /dev/null 2>&1
ERR_OUT=$(aws_s3 s3api complete-multipart-upload --bucket "$MP_EDGE_BUCKET" --key badetag.bin --upload-id "$UPLOAD_ID" \
    --multipart-upload '{"Parts":[{"PartNumber":1,"ETag":"\"00000000000000000000000000000000\""}]}' 2>&1)
if echo "$ERR_OUT" | grep -q "InvalidPart"; then
    pass "Complete with a wrong part ETag is rejected (InvalidPart)."
else
    fail "Complete with wrong ETag returned: $ERR_OUT"
fi
aws_s3 s3api abort-multipart-upload --bucket "$MP_EDGE_BUCKET" --key badetag.bin --upload-id "$UPLOAD_ID" > /dev/null 2>&1

# Upload-part on a nonexistent upload id must be NoSuchUpload
ERR_OUT=$(aws_s3 s3api upload-part --bucket "$MP_EDGE_BUCKET" --key ghost.bin --part-number 1 --upload-id "does-not-exist" --body "$MP_PART" 2>&1)
if echo "$ERR_OUT" | grep -qE "NoSuchUpload|404"; then
    pass "upload-part with unknown upload id returns NoSuchUpload."
else
    fail "upload-part with unknown upload id returned: $ERR_OUT"
fi

rm -f "$MP_PART"
aws_s3 s3 rm "s3://$MP_EDGE_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$MP_EDGE_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Multipart Edge Case Tests Complete ==="
echo ""

# ── Content-Type preservation ─────────────────────────────────────────────────
echo "=== Content-Type Tests ==="

CT_BUCKET="content-type-bucket-$$"
aws_s3 s3api create-bucket --bucket "$CT_BUCKET" > /dev/null 2>&1

echo "<html></html>" | aws_s3 s3 cp - "s3://$CT_BUCKET/page.html" --content-type "text/html" > /dev/null 2>&1
CT=$(aws_s3 s3api head-object --bucket "$CT_BUCKET" --key page.html --query 'ContentType' --output text 2>/dev/null)
if [ "$CT" == "text/html" ]; then
    pass "Explicit Content-Type is preserved on HEAD."
else
    fail "Content-Type came back as: $CT"
fi

aws_s3 s3 rm "s3://$CT_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$CT_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Content-Type Tests Complete ==="
echo ""

# ── Bucket notification subresource ───────────────────────────────────────────
echo "=== Bucket Notification Tests ==="

NOTIF_BUCKET="notif-subresource-bucket-$$"
aws_s3 s3api create-bucket --bucket "$NOTIF_BUCKET" > /dev/null 2>&1

# GET ?notification on an unconfigured bucket returns an empty configuration (200),
# NOT a 404 - verified against the GetBucketNotificationConfiguration API reference
NOTIF_GET=$(aws_s3 s3api get-bucket-notification-configuration --bucket "$NOTIF_BUCKET" 2>&1)
if echo "$NOTIF_GET" | grep -qiE "error|exception"; then
    fail "GET notification on unconfigured bucket errored: $NOTIF_GET"
else
    pass "GET notification on an unconfigured bucket returns an empty config (no error)."
fi

# PUT ?notification via the S3 API is deliberately NotImplemented (Alarik webhooks target
# http(s) URLs, not the SNS/SQS/Lambda ARNs the S3 XML format carries)
NOTIF_PUT=$(aws_s3 s3api put-bucket-notification-configuration --bucket "$NOTIF_BUCKET" \
    --notification-configuration '{}' 2>&1)
if echo "$NOTIF_PUT" | grep -qiE "NotImplemented|501"; then
    pass "PUT notification via S3 API is correctly rejected as NotImplemented."
else
    fail "PUT notification via S3 API was not rejected as NotImplemented: $NOTIF_PUT"
fi

aws_s3 s3api delete-bucket --bucket "$NOTIF_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Bucket Notification Tests Complete ==="
echo ""

# ── Conditional reads (If-Match / If-None-Match / If-(Un)Modified-Since) ──────
echo "=== Conditional Read Tests ==="

CONDREAD_BUCKET="cond-read-bucket-$$"
aws_s3 s3api create-bucket --bucket "$CONDREAD_BUCKET" > /dev/null 2>&1
echo "conditional read body" | aws_s3 s3 cp - "s3://$CONDREAD_BUCKET/cond.txt" > /dev/null 2>&1
CONDREAD_ETAG=$(aws_s3 s3api head-object --bucket "$CONDREAD_BUCKET" --key cond.txt | jq -r '.ETag' | tr -d '"')

# If-Match with the correct ETag succeeds
if aws_s3 s3api get-object --bucket "$CONDREAD_BUCKET" --key cond.txt --if-match "$CONDREAD_ETAG" /dev/null > /dev/null 2>&1; then
    pass "GET with matching If-Match succeeds."
else
    fail "GET with matching If-Match failed."
fi

# If-Match with a wrong ETag → 412 PreconditionFailed
IFMATCH_ERR=$(aws_s3 s3api get-object --bucket "$CONDREAD_BUCKET" --key cond.txt --if-match "deadbeefdeadbeefdeadbeefdeadbeef" /dev/null 2>&1)
if echo "$IFMATCH_ERR" | grep -qiE "PreconditionFailed|412"; then
    pass "GET with wrong If-Match is rejected with PreconditionFailed."
else
    fail "GET with wrong If-Match was not rejected: $IFMATCH_ERR"
fi

# If-None-Match with the current ETag → 304 Not Modified
IFNONE_ERR=$(aws_s3 s3api get-object --bucket "$CONDREAD_BUCKET" --key cond.txt --if-none-match "$CONDREAD_ETAG" /dev/null 2>&1)
if echo "$IFNONE_ERR" | grep -qiE "Not Modified|304"; then
    pass "GET with matching If-None-Match returns 304 Not Modified."
else
    fail "GET with matching If-None-Match did not return 304: $IFNONE_ERR"
fi

# If-Modified-Since in the future → 304 (nothing modified since then)
IFMOD_ERR=$(aws_s3 s3api get-object --bucket "$CONDREAD_BUCKET" --key cond.txt --if-modified-since "2035-01-01T00:00:00Z" /dev/null 2>&1)
if echo "$IFMOD_ERR" | grep -qiE "Not Modified|304"; then
    pass "GET with future If-Modified-Since returns 304."
else
    fail "GET with future If-Modified-Since did not return 304: $IFMOD_ERR"
fi

# If-Unmodified-Since in the past → 412 (it *was* modified since then)
IFUNMOD_ERR=$(aws_s3 s3api get-object --bucket "$CONDREAD_BUCKET" --key cond.txt --if-unmodified-since "2000-01-01T00:00:00Z" /dev/null 2>&1)
if echo "$IFUNMOD_ERR" | grep -qiE "PreconditionFailed|412"; then
    pass "GET with past If-Unmodified-Since is rejected with PreconditionFailed."
else
    fail "GET with past If-Unmodified-Since was not rejected: $IFUNMOD_ERR"
fi

aws_s3 s3 rm "s3://$CONDREAD_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$CONDREAD_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Conditional Read Tests Complete ==="
echo ""

# ── ListObjects V1 (marker) & V2 start-after ──────────────────────────────────
echo "=== ListObjects V1 & StartAfter Tests ==="

LISTV1_BUCKET="listv1-bucket-$$"
aws_s3 s3api create-bucket --bucket "$LISTV1_BUCKET" > /dev/null 2>&1
for k in a.txt b.txt c.txt d.txt; do
    echo "$k" | aws_s3 s3 cp - "s3://$LISTV1_BUCKET/$k" > /dev/null 2>&1
done

# V1 first page
V1_PAGE1=$(aws_s3 s3api list-objects --bucket "$LISTV1_BUCKET" --max-keys 2 --no-paginate)
V1_COUNT1=$(echo "$V1_PAGE1" | jq '.Contents | length')
V1_TRUNC1=$(echo "$V1_PAGE1" | jq -r '.IsTruncated')
if [ "$V1_COUNT1" == "2" ] && [ "$V1_TRUNC1" == "true" ]; then
    pass "ListObjects V1 first page: 2 keys, IsTruncated=true."
else
    fail "ListObjects V1 first page unexpected (count=$V1_COUNT1, truncated=$V1_TRUNC1)."
fi

# V1 second page via marker = last key of page 1
V1_MARKER=$(echo "$V1_PAGE1" | jq -r '.Contents[-1].Key')
V1_PAGE2=$(aws_s3 s3api list-objects --bucket "$LISTV1_BUCKET" --max-keys 2 --marker "$V1_MARKER" --no-paginate)
V1_KEYS2=$(echo "$V1_PAGE2" | jq -r '[.Contents[].Key] | join(",")')
if [ "$V1_KEYS2" == "c.txt,d.txt" ]; then
    pass "ListObjects V1 marker continuation returns the remaining keys in order."
else
    fail "ListObjects V1 marker continuation wrong (got: $V1_KEYS2)."
fi

# V2 start-after skips everything up to and including the given key
V2_AFTER=$(aws_s3 s3api list-objects-v2 --bucket "$LISTV1_BUCKET" --start-after b.txt --no-paginate | jq -r '[.Contents[].Key] | join(",")')
if [ "$V2_AFTER" == "c.txt,d.txt" ]; then
    pass "ListObjectsV2 start-after skips keys <= the marker."
else
    fail "ListObjectsV2 start-after wrong (got: $V2_AFTER)."
fi

aws_s3 s3 rm "s3://$LISTV1_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$LISTV1_BUCKET" > /dev/null 2>&1

echo ""
echo "=== ListObjects V1 & StartAfter Tests Complete ==="
echo ""

# ── Bucket location & recreate semantics ──────────────────────────────────────
echo "=== Bucket Location & Recreate Tests ==="

LOC_BUCKET="location-bucket-$$"
aws_s3 s3api create-bucket --bucket "$LOC_BUCKET" > /dev/null 2>&1

# us-east-1's documented quirk: LocationConstraint is null/empty, not the literal region
LOC=$(aws_s3 s3api get-bucket-location --bucket "$LOC_BUCKET" | jq -r '.LocationConstraint')
if [ "$LOC" == "null" ] || [ -z "$LOC" ]; then
    pass "GetBucketLocation reports empty LocationConstraint for us-east-1."
else
    fail "GetBucketLocation unexpected LocationConstraint: $LOC"
fi

# Re-creating a bucket you already own is a 200 no-op in us-east-1
if aws_s3 s3api create-bucket --bucket "$LOC_BUCKET" > /dev/null 2>&1; then
    pass "Re-creating an owned bucket succeeds (us-east-1 idempotency)."
else
    fail "Re-creating an owned bucket failed."
fi

aws_s3 s3api delete-bucket --bucket "$LOC_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Bucket Location & Recreate Tests Complete ==="
echo ""

# ── Versioning semantics (enabled → suspended, delete markers, restore) ──────
echo "=== Versioning Semantics Tests ==="

VERSEM_BUCKET="versem-bucket-$$"
aws_s3 s3api create-bucket --bucket "$VERSEM_BUCKET" > /dev/null 2>&1
aws_s3 s3api put-bucket-versioning --bucket "$VERSEM_BUCKET" --versioning-configuration Status=Enabled

echo "version one" | aws_s3 s3 cp - "s3://$VERSEM_BUCKET/doc.txt" > /dev/null 2>&1
echo "version two" | aws_s3 s3 cp - "s3://$VERSEM_BUCKET/doc.txt" > /dev/null 2>&1

VERSEM_LIST=$(aws_s3 s3api list-object-versions --bucket "$VERSEM_BUCKET" --prefix doc.txt)
VERSEM_V1=$(echo "$VERSEM_LIST" | jq -r '.Versions[] | select(.IsLatest == false) | .VersionId')
VERSEM_LATEST_COUNT=$(echo "$VERSEM_LIST" | jq '[.Versions[] | select(.IsLatest == true)] | length')
if [ "$VERSEM_LATEST_COUNT" == "1" ]; then
    pass "Exactly one version is IsLatest after an overwrite."
else
    fail "Expected exactly 1 IsLatest version, got $VERSEM_LATEST_COUNT."
fi

# Fetch the noncurrent version explicitly
VERSEM_OLD_FILE=$(mktemp)
aws_s3 s3api get-object --bucket "$VERSEM_BUCKET" --key doc.txt --version-id "$VERSEM_V1" "$VERSEM_OLD_FILE" > /dev/null 2>&1
if [ "$(cat "$VERSEM_OLD_FILE")" == "version one" ]; then
    pass "GET with --version-id returns the exact old version's bytes."
else
    fail "GET with --version-id returned wrong content: $(cat "$VERSEM_OLD_FILE")"
fi

# Plain delete creates a delete marker; the object 404s but versions survive
aws_s3 s3api delete-object --bucket "$VERSEM_BUCKET" --key doc.txt > /dev/null 2>&1
if aws_s3 s3api head-object --bucket "$VERSEM_BUCKET" --key doc.txt > /dev/null 2>&1; then
    fail "Object still readable after delete-marker creation."
else
    pass "Object 404s while behind a delete marker."
fi
VERSEM_MARKER=$(aws_s3 s3api list-object-versions --bucket "$VERSEM_BUCKET" --prefix doc.txt | jq -r '.DeleteMarkers[0].VersionId')
if [ -n "$VERSEM_MARKER" ] && [ "$VERSEM_MARKER" != "null" ]; then
    pass "Delete marker appears in list-object-versions."
else
    fail "No delete marker found after plain delete."
fi

# Deleting the delete marker restores the object
aws_s3 s3api delete-object --bucket "$VERSEM_BUCKET" --key doc.txt --version-id "$VERSEM_MARKER" > /dev/null 2>&1
VERSEM_RESTORED=$(aws_s3 s3 cp "s3://$VERSEM_BUCKET/doc.txt" - 2>/dev/null)
if [ "$VERSEM_RESTORED" == "version two" ]; then
    pass "Deleting the delete marker restores the previous current version."
else
    fail "Object not restored after removing delete marker (got: $VERSEM_RESTORED)."
fi

# Suspend versioning: new writes take the "null" version id and overwrite in place
aws_s3 s3api put-bucket-versioning --bucket "$VERSEM_BUCKET" --versioning-configuration Status=Suspended
echo "suspended one" | aws_s3 s3 cp - "s3://$VERSEM_BUCKET/doc.txt" > /dev/null 2>&1
echo "suspended two" | aws_s3 s3 cp - "s3://$VERSEM_BUCKET/doc.txt" > /dev/null 2>&1
VERSEM_NULLS=$(aws_s3 s3api list-object-versions --bucket "$VERSEM_BUCKET" --prefix doc.txt | jq '[.Versions[] | select(.VersionId == "null")] | length')
if [ "$VERSEM_NULLS" == "1" ]; then
    pass "Suspended writes share a single 'null' version (overwritten in place)."
else
    fail "Expected exactly 1 null version under suspension, got $VERSEM_NULLS."
fi
VERSEM_CURRENT=$(aws_s3 s3 cp "s3://$VERSEM_BUCKET/doc.txt" - 2>/dev/null)
if [ "$VERSEM_CURRENT" == "suspended two" ]; then
    pass "Current object under suspension is the newest write."
else
    fail "Current object under suspension wrong (got: $VERSEM_CURRENT)."
fi

# Permanently delete a specific old version - remaining versions unaffected
aws_s3 s3api delete-object --bucket "$VERSEM_BUCKET" --key doc.txt --version-id "$VERSEM_V1" > /dev/null 2>&1
VERSEM_V1_GONE=$(aws_s3 s3api list-object-versions --bucket "$VERSEM_BUCKET" --prefix doc.txt | jq --arg v "$VERSEM_V1" '[.Versions[]? | select(.VersionId == $v)] | length')
if [ "$VERSEM_V1_GONE" == "0" ]; then
    pass "Deleting a specific --version-id permanently removes only that version."
else
    fail "Old version still present after versioned delete."
fi

aws_s3 s3 rm "s3://$VERSEM_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$VERSEM_BUCKET" > /dev/null 2>&1 || true

echo ""
echo "=== Versioning Semantics Tests Complete ==="
echo ""

# ── CopyObject metadata directive ─────────────────────────────────────────────
echo "=== Copy Metadata Directive Tests ==="

COPYMD_BUCKET="copymd-bucket-$$"
aws_s3 s3api create-bucket --bucket "$COPYMD_BUCKET" > /dev/null 2>&1
COPYMD_FILE=$(mktemp)
echo "copy directive body" > "$COPYMD_FILE"
aws_s3 s3api put-object --bucket "$COPYMD_BUCKET" --key src.txt --body "$COPYMD_FILE" \
    --content-type "text/plain" --metadata "origin=source" > /dev/null 2>&1

# Default directive (COPY): metadata and content-type carry over
aws_s3 s3api copy-object --bucket "$COPYMD_BUCKET" --key copied.txt \
    --copy-source "$COPYMD_BUCKET/src.txt" > /dev/null 2>&1
COPYMD_HEAD=$(aws_s3 s3api head-object --bucket "$COPYMD_BUCKET" --key copied.txt)
if [ "$(echo "$COPYMD_HEAD" | jq -r '.Metadata.origin')" == "source" ] \
    && [ "$(echo "$COPYMD_HEAD" | jq -r '.ContentType')" == "text/plain" ]; then
    pass "Copy with default directive preserves metadata and Content-Type."
else
    fail "Copy default directive lost metadata/content-type: $COPYMD_HEAD"
fi

# REPLACE directive: only the new metadata/content-type survive
aws_s3 s3api copy-object --bucket "$COPYMD_BUCKET" --key replaced.txt \
    --copy-source "$COPYMD_BUCKET/src.txt" \
    --metadata-directive REPLACE --metadata "fresh=new" --content-type "application/json" > /dev/null 2>&1
REPLACED_HEAD=$(aws_s3 s3api head-object --bucket "$COPYMD_BUCKET" --key replaced.txt)
if [ "$(echo "$REPLACED_HEAD" | jq -r '.Metadata.fresh')" == "new" ] \
    && [ "$(echo "$REPLACED_HEAD" | jq -r '.Metadata.origin')" == "null" ] \
    && [ "$(echo "$REPLACED_HEAD" | jq -r '.ContentType')" == "application/json" ]; then
    pass "Copy with REPLACE directive swaps metadata and Content-Type."
else
    fail "Copy REPLACE directive wrong result: $REPLACED_HEAD"
fi

# Body must be identical either way
REPLACED_BODY=$(aws_s3 s3 cp "s3://$COPYMD_BUCKET/replaced.txt" - 2>/dev/null)
if [ "$REPLACED_BODY" == "copy directive body" ]; then
    pass "REPLACE-directive copy keeps the body byte-identical."
else
    fail "REPLACE-directive copy corrupted the body."
fi

aws_s3 s3 rm "s3://$COPYMD_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$COPYMD_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Copy Metadata Directive Tests Complete ==="
echo ""

# ── Bucket replication subresource ────────────────────────────────────────────
echo "=== Bucket Replication Subresource Tests ==="

REPLSUB_BUCKET="replsub-bucket-$$"
aws_s3 s3api create-bucket --bucket "$REPLSUB_BUCKET" > /dev/null 2>&1

# GET ?replication on an unconfigured bucket is a 404 with S3's dedicated code
REPLSUB_GET=$(aws_s3 s3api get-bucket-replication --bucket "$REPLSUB_BUCKET" 2>&1)
if echo "$REPLSUB_GET" | grep -q "ReplicationConfigurationNotFound"; then
    pass "GET replication on an unconfigured bucket returns ReplicationConfigurationNotFoundError."
else
    fail "GET replication error wrong: $REPLSUB_GET"
fi

# PUT ?replication via the S3 API is deliberately NotImplemented (targets need credentials
# the AWS XML shape cannot carry)
REPLSUB_PUT=$(aws_s3 s3api put-bucket-replication --bucket "$REPLSUB_BUCKET" \
    --replication-configuration '{"Role":"arn:aws:iam::123456789012:role/none","Rules":[{"Status":"Enabled","Prefix":"","Destination":{"Bucket":"arn:aws:s3:::other"}}]}' 2>&1)
if echo "$REPLSUB_PUT" | grep -qiE "NotImplemented|501"; then
    pass "PUT replication via S3 API is correctly rejected as NotImplemented."
else
    fail "PUT replication was not rejected as NotImplemented: $REPLSUB_PUT"
fi

# DELETE ?replication succeeds (clears configuration), mirroring S3
if aws_s3 s3api delete-bucket-replication --bucket "$REPLSUB_BUCKET" > /dev/null 2>&1; then
    pass "DELETE replication succeeds."
else
    fail "DELETE replication failed."
fi

aws_s3 s3api delete-bucket --bucket "$REPLSUB_BUCKET" > /dev/null 2>&1

echo ""
echo "=== Bucket Replication Subresource Tests Complete ==="
echo ""

# ── aws s3 sync ───────────────────────────────────────────────────────────────
echo "=== Sync Tests ==="

SYNC_BUCKET="sync-bucket-$$"
aws_s3 s3api create-bucket --bucket "$SYNC_BUCKET" > /dev/null 2>&1
SYNC_SRC=$(mktemp -d)
SYNC_DST=$(mktemp -d)
echo "alpha" > "$SYNC_SRC/alpha.txt"
echo "beta" > "$SYNC_SRC/beta.txt"
mkdir -p "$SYNC_SRC/nested"
echo "gamma" > "$SYNC_SRC/nested/gamma.txt"

# Initial sync uploads everything
aws_s3 s3 sync "$SYNC_SRC" "s3://$SYNC_BUCKET" > /dev/null 2>&1
SYNC_COUNT=$(aws_s3 s3api list-objects-v2 --bucket "$SYNC_BUCKET" --no-paginate --query 'KeyCount' --output text)
if [ "$SYNC_COUNT" == "3" ]; then
    pass "Initial sync uploads all 3 files (including nested)."
else
    fail "Initial sync uploaded $SYNC_COUNT files, expected 3."
fi

# A second sync with one changed file re-uploads only that file
sleep 1
echo "alpha v2 - now with more bytes" > "$SYNC_SRC/alpha.txt"
SYNC_OUT=$(aws_s3 s3 sync "$SYNC_SRC" "s3://$SYNC_BUCKET" 2>&1)
SYNC_UPLOADS=$(echo "$SYNC_OUT" | grep -c "upload:")
if [ "$SYNC_UPLOADS" == "1" ]; then
    pass "Incremental sync re-uploads only the 1 changed file."
else
    fail "Incremental sync uploaded $SYNC_UPLOADS files, expected 1: $SYNC_OUT"
fi

# Sync down reproduces the tree byte-identically
aws_s3 s3 sync "s3://$SYNC_BUCKET" "$SYNC_DST" > /dev/null 2>&1
if diff -r "$SYNC_SRC" "$SYNC_DST" > /dev/null 2>&1; then
    pass "Sync down reproduces the local tree byte-identically."
else
    fail "Sync down differs from the source tree."
fi

aws_s3 s3 rm "s3://$SYNC_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$SYNC_BUCKET" > /dev/null 2>&1
rm -rf "$SYNC_SRC" "$SYNC_DST"

echo ""
echo "=== Sync Tests Complete ==="
echo ""

# ── Per-version object tagging ────────────────────────────────────────────────
echo "=== Per-Version Tagging Tests ==="

VERTAG_BUCKET="vertag-bucket-$$"
aws_s3 s3api create-bucket --bucket "$VERTAG_BUCKET" > /dev/null 2>&1
aws_s3 s3api put-bucket-versioning --bucket "$VERTAG_BUCKET" --versioning-configuration Status=Enabled

echo "tag v1" | aws_s3 s3 cp - "s3://$VERTAG_BUCKET/tagged.txt" > /dev/null 2>&1
echo "tag v2" | aws_s3 s3 cp - "s3://$VERTAG_BUCKET/tagged.txt" > /dev/null 2>&1
VERTAG_OLD=$(aws_s3 s3api list-object-versions --bucket "$VERTAG_BUCKET" --prefix tagged.txt | jq -r '.Versions[] | select(.IsLatest == false) | .VersionId')

# Tag only the old version
aws_s3 s3api put-object-tagging --bucket "$VERTAG_BUCKET" --key tagged.txt --version-id "$VERTAG_OLD" \
    --tagging 'TagSet=[{Key=generation,Value=old}]' > /dev/null 2>&1
VERTAG_OLD_TAGS=$(aws_s3 s3api get-object-tagging --bucket "$VERTAG_BUCKET" --key tagged.txt --version-id "$VERTAG_OLD" | jq -r '.TagSet[0].Value')
if [ "$VERTAG_OLD_TAGS" == "old" ]; then
    pass "Tagging a specific --version-id round-trips on that version."
else
    fail "Per-version tag round-trip failed (got: $VERTAG_OLD_TAGS)."
fi

# The current version must be unaffected
VERTAG_CUR_COUNT=$(aws_s3 s3api get-object-tagging --bucket "$VERTAG_BUCKET" --key tagged.txt | jq '.TagSet | length')
if [ "$VERTAG_CUR_COUNT" == "0" ]; then
    pass "Tagging an old version leaves the current version untagged."
else
    fail "Current version unexpectedly has $VERTAG_CUR_COUNT tags."
fi

aws_s3 s3 rm "s3://$VERTAG_BUCKET" --recursive > /dev/null 2>&1
aws_s3 s3api delete-bucket --bucket "$VERTAG_BUCKET" > /dev/null 2>&1 || true

echo ""
echo "=== Per-Version Tagging Tests Complete ==="
echo ""

# ── Trailing checksum (aws-chunked flexible-checksum) uploads ─────────────────
# Modern AWS SDKs/CLIs send PutObject/UploadPart bodies as aws-chunked with a trailing
# checksum (x-amz-content-sha256: STREAMING-UNSIGNED-PAYLOAD-TRAILER). `--checksum-algorithm`
# forces this framing regardless of the CLI's default, so these deterministically exercise the
# server-side trailer decode + checksum validation.
echo "=== Trailing Checksum Tests ==="

CHK_BUCKET="checksum-trailer-bucket"
aws_s3 s3 mb s3://$CHK_BUCKET

CHK_BODY=$(mktemp)
head -c 300000 /dev/urandom > "$CHK_BODY"
CHK_MD5=$(md5 -q "$CHK_BODY" 2>/dev/null || md5sum "$CHK_BODY" | cut -d' ' -f1)

# Two CRCs (IEEE + Castagnoli), one 64-bit CRC (the modern SDK default), one hash.
for ALGO in CRC32 CRC32C CRC64NVME SHA256; do
    echo "Testing put-object with a $ALGO trailing checksum..."
    PUT_OUT=$(aws_s3 s3api put-object --bucket $CHK_BUCKET --key "chk-$ALGO.bin" \
        --body "$CHK_BODY" --checksum-algorithm $ALGO --output json 2>&1)
    if echo "$PUT_OUT" | jq -e '.ETag' >/dev/null 2>&1; then
        pass "put-object with a $ALGO trailing checksum succeeded."
    else
        fail "put-object with a $ALGO trailing checksum failed."
        echo "  Response: $PUT_OUT"
    fi

    CHK_DL=$(mktemp)
    aws_s3 s3 cp s3://$CHK_BUCKET/chk-$ALGO.bin "$CHK_DL" >/dev/null 2>&1
    CHK_DL_MD5=$(md5 -q "$CHK_DL" 2>/dev/null || md5sum "$CHK_DL" | cut -d' ' -f1)
    if [ "$CHK_MD5" == "$CHK_DL_MD5" ]; then
        pass "$ALGO trailing-checksum object round-trips byte-for-byte (framing stripped)."
    else
        fail "$ALGO trailing-checksum object is corrupted (MD5 mismatch)."
        echo "  Original: $CHK_MD5, Downloaded: $CHK_DL_MD5"
    fi
    rm -f "$CHK_DL"
done

# The real-world regression: a plain `aws s3 cp` with a recent CLI defaults to a trailing
# checksum (this is exactly what was failing with "Payload hash mismatch"). Whatever the CLI
# defaults to - CRC32 or the newer CRC64NVME - it must upload and round-trip cleanly.
echo "Testing default aws s3 cp upload (SDK-default trailing checksum)..."
aws_s3 s3 cp "$CHK_BODY" s3://$CHK_BUCKET/default-cp.bin >/dev/null 2>&1
DEFAULT_DL=$(mktemp)
aws_s3 s3 cp s3://$CHK_BUCKET/default-cp.bin "$DEFAULT_DL" >/dev/null 2>&1
DEFAULT_DL_MD5=$(md5 -q "$DEFAULT_DL" 2>/dev/null || md5sum "$DEFAULT_DL" | cut -d' ' -f1)
if [ "$CHK_MD5" == "$DEFAULT_DL_MD5" ]; then
    pass "Default aws s3 cp upload round-trips (SDK-default trailing checksum accepted)."
else
    fail "Default aws s3 cp upload did not round-trip."
    echo "  Original: $CHK_MD5, Downloaded: $DEFAULT_DL_MD5"
fi
rm -f "$DEFAULT_DL"

# A large single-part PUT (put-object never multiparts, up to 5 GB) with a trailing checksum.
echo "Testing a large single-part PUT with a CRC32 trailing checksum..."
CHK_LARGE=$(mktemp)
dd if=/dev/urandom of="$CHK_LARGE" bs=1M count=12 2>/dev/null
CHK_LARGE_MD5=$(md5 -q "$CHK_LARGE" 2>/dev/null || md5sum "$CHK_LARGE" | cut -d' ' -f1)
aws_s3 s3api put-object --bucket $CHK_BUCKET --key large-chk.bin --body "$CHK_LARGE" \
    --checksum-algorithm CRC32 >/dev/null 2>&1
CHK_LARGE_DL=$(mktemp)
aws_s3 s3 cp s3://$CHK_BUCKET/large-chk.bin "$CHK_LARGE_DL" >/dev/null 2>&1
CHK_LARGE_DL_MD5=$(md5 -q "$CHK_LARGE_DL" 2>/dev/null || md5sum "$CHK_LARGE_DL" | cut -d' ' -f1)
if [ "$CHK_LARGE_MD5" == "$CHK_LARGE_DL_MD5" ]; then
    pass "Large CRC32 trailing-checksum upload round-trips byte-for-byte."
else
    fail "Large CRC32 trailing-checksum upload is corrupted (MD5 mismatch)."
fi

# The stored single-object checksum is a FULL_OBJECT checksum, returned only on demand.
echo "Testing stored single-object checksum retrieval (checksum-mode ENABLED)..."
SINGLE_HEAD=$(aws_s3 s3api head-object --bucket $CHK_BUCKET --key large-chk.bin \
    --checksum-mode ENABLED 2>&1)
SINGLE_CRC=$(echo "$SINGLE_HEAD" | jq -r '.ChecksumCRC32 // empty')
SINGLE_TYPE=$(echo "$SINGLE_HEAD" | jq -r '.ChecksumType // empty')
if [ -n "$SINGLE_CRC" ] && [ "$SINGLE_TYPE" == "FULL_OBJECT" ]; then
    pass "Single-object CRC32 is stored and returned as FULL_OBJECT."
else
    fail "Single-object checksum not returned as expected (crc=$SINGLE_CRC type=$SINGLE_TYPE)."
fi
# Without checksum-mode, no checksum headers come back.
PLAIN_HEAD=$(aws_s3 s3api head-object --bucket $CHK_BUCKET --key large-chk.bin 2>&1)
if [ -z "$(echo "$PLAIN_HEAD" | jq -r '.ChecksumCRC32 // empty')" ]; then
    pass "HeadObject omits the checksum unless checksum-mode is ENABLED."
else
    fail "HeadObject returned a checksum without checksum-mode ENABLED."
fi

# GetObjectAttributes returns the stored checksum and size.
echo "Testing GetObjectAttributes..."
ATTRS=$(aws_s3 s3api get-object-attributes --bucket $CHK_BUCKET --key large-chk.bin \
    --object-attributes ETag Checksum ObjectSize 2>&1)
ATTR_CRC=$(echo "$ATTRS" | jq -r '.Checksum.ChecksumCRC32 // empty')
ATTR_SIZE=$(echo "$ATTRS" | jq -r '.ObjectSize // empty')
if [ -n "$ATTR_CRC" ] && [ "$ATTR_SIZE" -gt 0 ]; then
    pass "GetObjectAttributes returns the checksum and object size."
else
    fail "GetObjectAttributes did not return the expected attributes."
    echo "  Response: $ATTRS"
fi

# A real multipart upload with a pinned SHA256 algorithm yields a COMPOSITE object checksum
# (the checksum-of-part-checksums, with a -N part-count suffix).
echo "Testing multipart upload with a COMPOSITE SHA256 checksum..."
MP_KEY="mp-composite.bin"
MP_P1=$(mktemp); MP_P2=$(mktemp)
dd if=/dev/urandom of="$MP_P1" bs=1M count=6 2>/dev/null
dd if=/dev/urandom of="$MP_P2" bs=1M count=6 2>/dev/null
MP_UID=$(aws_s3 s3api create-multipart-upload --bucket $CHK_BUCKET --key $MP_KEY \
    --checksum-algorithm SHA256 | jq -r '.UploadId')
MP_PART1=$(aws_s3 s3api upload-part --bucket $CHK_BUCKET --key $MP_KEY --part-number 1 \
    --upload-id "$MP_UID" --body "$MP_P1" --checksum-algorithm SHA256)
MP_PART2=$(aws_s3 s3api upload-part --bucket $CHK_BUCKET --key $MP_KEY --part-number 2 \
    --upload-id "$MP_UID" --body "$MP_P2" --checksum-algorithm SHA256)
MP_E1=$(echo "$MP_PART1" | jq -r '.ETag'); MP_C1=$(echo "$MP_PART1" | jq -r '.ChecksumSHA256')
MP_E2=$(echo "$MP_PART2" | jq -r '.ETag'); MP_C2=$(echo "$MP_PART2" | jq -r '.ChecksumSHA256')
if [ -n "$MP_C1" ] && [ "$MP_C1" != "null" ]; then
    pass "UploadPart echoed a per-part SHA256 checksum."
else
    fail "UploadPart did not return a per-part checksum."
fi
MP_COMPLETE=$(aws_s3 s3api complete-multipart-upload --bucket $CHK_BUCKET --key $MP_KEY \
    --upload-id "$MP_UID" \
    --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$MP_E1,\"ChecksumSHA256\":\"$MP_C1\"},{\"PartNumber\":2,\"ETag\":$MP_E2,\"ChecksumSHA256\":\"$MP_C2\"}]}")
MP_COMPOSITE=$(echo "$MP_COMPLETE" | jq -r '.ChecksumSHA256 // empty')
MP_TYPE=$(echo "$MP_COMPLETE" | jq -r '.ChecksumType // empty')
if [[ "$MP_COMPOSITE" == *"-2" ]] && [ "$MP_TYPE" == "COMPOSITE" ]; then
    pass "CompleteMultipartUpload returned a COMPOSITE SHA256 checksum with a -2 suffix."
else
    fail "Composite checksum not as expected (checksum=$MP_COMPOSITE type=$MP_TYPE)."
fi
MP_HEAD=$(aws_s3 s3api head-object --bucket $CHK_BUCKET --key $MP_KEY --checksum-mode ENABLED 2>&1)
if [ "$(echo "$MP_HEAD" | jq -r '.ChecksumSHA256 // empty')" == "$MP_COMPOSITE" ]; then
    pass "HeadObject returns the stored COMPOSITE checksum."
else
    fail "HeadObject composite checksum mismatch."
fi

rm -f "$CHK_BODY" "$CHK_LARGE" "$CHK_LARGE_DL" "$MP_P1" "$MP_P2"

echo ""
echo "=== Trailing Checksum Tests Complete ==="
echo ""

echo "=== Object Lock Tests ==="

# An ISO 8601 UTC timestamp <seconds> from now. BSD date (macOS) takes the epoch with -r, GNU
# date with -d @epoch.
lock_timestamp() {
    local at=$(( $(date +%s) + $1 ))
    date -u -r "$at" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$at" +%Y-%m-%dT%H:%M:%SZ
}

# expect_denied <description> <command...> - the command must fail with AccessDenied.
expect_denied() {
    local description=$1
    shift
    local output
    if output=$("$@" 2>&1); then
        fail "$description (the request succeeded)."
    elif echo "$output" | grep -q "AccessDenied"; then
        pass "$description."
    else
        fail "$description (failed, but not with AccessDenied)."
        echo "  Response: $output"
    fi
}

LOCK_BUCKET="bucket-object-lock"
LOCK_BODY=$(mktemp)
echo "object lock payload" > "$LOCK_BODY"

echo "Testing bucket creation with Object Lock..."
aws_s3 s3api create-bucket --bucket $LOCK_BUCKET --object-lock-enabled-for-bucket >/dev/null
if [ "$(aws_s3 s3api get-object-lock-configuration --bucket $LOCK_BUCKET \
    | jq -r '.ObjectLockConfiguration.ObjectLockEnabled')" == "Enabled" ]; then
    pass "A bucket created with --object-lock-enabled-for-bucket reports Object Lock as Enabled."
else
    fail "GetObjectLockConfiguration did not report Enabled."
fi
if [ "$(aws_s3 s3api get-bucket-versioning --bucket $LOCK_BUCKET | jq -r '.Status')" == "Enabled" ]; then
    pass "Enabling Object Lock at creation also enables versioning."
else
    fail "Versioning is not Enabled on the Object Lock bucket."
fi

if aws_s3 s3api put-bucket-versioning --bucket $LOCK_BUCKET \
    --versioning-configuration Status=Suspended >/dev/null 2>&1; then
    fail "Versioning could be suspended on an Object Lock bucket."
else
    pass "Versioning cannot be suspended on an Object Lock bucket."
fi

LOCK_MISSING=$(aws_s3 s3api get-object-lock-configuration --bucket bucket-no-ver-1 2>&1)
if echo "$LOCK_MISSING" | grep -q "ObjectLockConfigurationNotFoundError"; then
    pass "GetObjectLockConfiguration on a bucket without Object Lock returns ObjectLockConfigurationNotFoundError."
else
    fail "Expected ObjectLockConfigurationNotFoundError, got: $LOCK_MISSING"
fi

LOCK_REFUSED=$(aws_s3 s3api put-object --bucket bucket-no-ver-1 --key lock-refused.txt --body "$LOCK_BODY" \
    --object-lock-mode GOVERNANCE --object-lock-retain-until-date "$(lock_timestamp 3600)" 2>&1)
if echo "$LOCK_REFUSED" | grep -q "InvalidRequest"; then
    pass "Lock headers on a bucket without Object Lock are refused."
else
    fail "Expected InvalidRequest for lock headers on a plain bucket, got: $LOCK_REFUSED"
fi

# ── Governance retention ──
echo "Testing governance retention..."
GOV_UNTIL=$(lock_timestamp 3600)
GOV_VERSION=$(aws_s3 s3api put-object --bucket $LOCK_BUCKET --key governed.txt --body "$LOCK_BODY" \
    --object-lock-mode GOVERNANCE --object-lock-retain-until-date "$GOV_UNTIL" | jq -r '.VersionId')
GOV_HEAD=$(aws_s3 s3api head-object --bucket $LOCK_BUCKET --key governed.txt)
if [ "$(echo "$GOV_HEAD" | jq -r '.ObjectLockMode')" == "GOVERNANCE" ] \
    && [ -n "$(echo "$GOV_HEAD" | jq -r '.ObjectLockRetainUntilDate // empty')" ]; then
    pass "HeadObject reports the retention mode and date set at upload."
else
    fail "HeadObject did not report the retention: $GOV_HEAD"
fi
if [ "$(aws_s3 s3api get-object-retention --bucket $LOCK_BUCKET --key governed.txt \
    | jq -r '.Retention.Mode')" == "GOVERNANCE" ]; then
    pass "GetObjectRetention returns the stored retention."
else
    fail "GetObjectRetention did not return GOVERNANCE."
fi

expect_denied "Deleting a governance-locked version without the bypass is denied" \
    aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key governed.txt --version-id "$GOV_VERSION"
expect_denied "Shortening a governance retention without the bypass is denied" \
    aws_s3 s3api put-object-retention --bucket $LOCK_BUCKET --key governed.txt \
    --retention "{\"Mode\":\"GOVERNANCE\",\"RetainUntilDate\":\"$(lock_timestamp 600)\"}"

if aws_s3 s3api put-object-retention --bucket $LOCK_BUCKET --key governed.txt \
    --retention "{\"Mode\":\"GOVERNANCE\",\"RetainUntilDate\":\"$(lock_timestamp 7200)\"}" >/dev/null 2>&1; then
    pass "A governance retention can be extended without the bypass."
else
    fail "Extending a governance retention failed."
fi

if aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key governed.txt --version-id "$GOV_VERSION" \
    --bypass-governance-retention >/dev/null 2>&1 \
    && ! aws_s3 s3api head-object --bucket $LOCK_BUCKET --key governed.txt \
        --version-id "$GOV_VERSION" >/dev/null 2>&1; then
    pass "A governance-locked version is deleted with --bypass-governance-retention."
else
    fail "Deleting a governance-locked version with the bypass did not remove it."
fi

# ── Compliance retention ──
echo "Testing compliance retention..."
COMP_VERSION=$(aws_s3 s3api put-object --bucket $LOCK_BUCKET --key compliant.txt --body "$LOCK_BODY" \
    --object-lock-mode COMPLIANCE --object-lock-retain-until-date "$(lock_timestamp 3600)" | jq -r '.VersionId')

expect_denied "Deleting a compliance-locked version is denied" \
    aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key compliant.txt --version-id "$COMP_VERSION"
expect_denied "Deleting a compliance-locked version is denied even with the governance bypass" \
    aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key compliant.txt --version-id "$COMP_VERSION" \
    --bypass-governance-retention
expect_denied "Shortening a compliance retention is denied even with the governance bypass" \
    aws_s3 s3api put-object-retention --bucket $LOCK_BUCKET --key compliant.txt --bypass-governance-retention \
    --retention "{\"Mode\":\"COMPLIANCE\",\"RetainUntilDate\":\"$(lock_timestamp 600)\"}"
expect_denied "Downgrading a compliance retention to governance is denied" \
    aws_s3 s3api put-object-retention --bucket $LOCK_BUCKET --key compliant.txt --bypass-governance-retention \
    --retention "{\"Mode\":\"GOVERNANCE\",\"RetainUntilDate\":\"$(lock_timestamp 86400)\"}"

COMP_EXTENDED=$(lock_timestamp 7200)
aws_s3 s3api put-object-retention --bucket $LOCK_BUCKET --key compliant.txt \
    --retention "{\"Mode\":\"COMPLIANCE\",\"RetainUntilDate\":\"$COMP_EXTENDED\"}" >/dev/null 2>&1
COMP_STORED=$(aws_s3 s3api get-object-retention --bucket $LOCK_BUCKET --key compliant.txt \
    | jq -r '.Retention.RetainUntilDate')
# The CLI prints the date with an offset (+00:00) where the request used Z.
if [ "${COMP_STORED:0:19}" == "${COMP_EXTENDED:0:19}" ]; then
    pass "A compliance retention can be extended, and reads back to the second."
else
    fail "Extended compliance retention reads back as '$COMP_STORED', expected '$COMP_EXTENDED'."
fi

# A simple DELETE is not a permanent delete: it adds a marker and the version stays.
COMP_MARKER=$(aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key compliant.txt)
if [ "$(echo "$COMP_MARKER" | jq -r '.DeleteMarker')" == "true" ]; then
    pass "A simple DELETE on a locked object creates a delete marker."
else
    fail "A simple DELETE on a locked object did not create a delete marker: $COMP_MARKER"
fi
COMP_CONTENT=$(aws_s3 s3api get-object --bucket $LOCK_BUCKET --key compliant.txt \
    --version-id "$COMP_VERSION" /dev/stdout 2>/dev/null | head -1)
if [ "$COMP_CONTENT" == "object lock payload" ]; then
    pass "The locked version is still readable by version id behind the delete marker."
else
    fail "The locked version is not readable behind the delete marker (got '$COMP_CONTENT')."
fi
# The marker itself is not protected.
if aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key compliant.txt \
    --version-id "$(echo "$COMP_MARKER" | jq -r '.VersionId')" >/dev/null 2>&1; then
    pass "The delete marker over a locked version can be removed."
else
    fail "The delete marker over a locked version could not be removed."
fi

# ── Legal hold ──
echo "Testing legal hold..."
HOLD_VERSION=$(aws_s3 s3api put-object --bucket $LOCK_BUCKET --key held.txt --body "$LOCK_BODY" | jq -r '.VersionId')
if echo "$(aws_s3 s3api get-object-legal-hold --bucket $LOCK_BUCKET --key held.txt 2>&1)" \
    | grep -q "NoSuchObjectLockConfiguration"; then
    pass "GetObjectLegalHold on an object never held returns NoSuchObjectLockConfiguration."
else
    fail "Expected NoSuchObjectLockConfiguration for an object without a legal hold."
fi
aws_s3 s3api put-object-legal-hold --bucket $LOCK_BUCKET --key held.txt --legal-hold Status=ON >/dev/null
if [ "$(aws_s3 s3api get-object-legal-hold --bucket $LOCK_BUCKET --key held.txt | jq -r '.LegalHold.Status')" == "ON" ] \
    && [ "$(aws_s3 s3api head-object --bucket $LOCK_BUCKET --key held.txt | jq -r '.ObjectLockLegalHoldStatus')" == "ON" ]; then
    pass "A legal hold is reported by GetObjectLegalHold and HeadObject."
else
    fail "The legal hold is not reported as ON."
fi
expect_denied "Deleting a version under legal hold is denied, bypass or not" \
    aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key held.txt --version-id "$HOLD_VERSION" \
    --bypass-governance-retention
aws_s3 s3api put-object-legal-hold --bucket $LOCK_BUCKET --key held.txt --legal-hold Status=OFF >/dev/null
if aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key held.txt --version-id "$HOLD_VERSION" >/dev/null 2>&1; then
    pass "Once the legal hold is lifted the version can be deleted."
else
    fail "The version could not be deleted after lifting the legal hold."
fi

# ── Default retention, multi-object delete, multipart ──
echo "Testing the bucket's default retention..."
aws_s3 s3api put-object-lock-configuration --bucket $LOCK_BUCKET --object-lock-configuration \
    '{"ObjectLockEnabled":"Enabled","Rule":{"DefaultRetention":{"Mode":"GOVERNANCE","Days":1}}}' >/dev/null
if [ "$(aws_s3 s3api get-object-lock-configuration --bucket $LOCK_BUCKET \
    | jq -r '.ObjectLockConfiguration.Rule.DefaultRetention | "\(.Mode)/\(.Days)"')" == "GOVERNANCE/1" ]; then
    pass "PutObjectLockConfiguration stores the default retention."
else
    fail "The default retention did not read back as GOVERNANCE/1."
fi

echo "defaulted" | aws_s3 s3 cp - s3://$LOCK_BUCKET/defaulted.txt >/dev/null
echo "free to go" | aws_s3 s3 cp - s3://bucket-ver-1/lock-batch-free.txt >/dev/null
DEFAULT_VERSION=$(aws_s3 s3api list-object-versions --bucket $LOCK_BUCKET --prefix defaulted.txt \
    | jq -r '.Versions[0].VersionId')
if [ "$(aws_s3 s3api head-object --bucket $LOCK_BUCKET --key defaulted.txt | jq -r '.ObjectLockMode')" == "GOVERNANCE" ]; then
    pass "An upload without lock headers takes the bucket's default retention."
else
    fail "The upload did not take the bucket's default retention."
fi

BATCH_RESULT=$(aws_s3 s3api delete-objects --bucket $LOCK_BUCKET \
    --delete "{\"Objects\":[{\"Key\":\"defaulted.txt\",\"VersionId\":\"$DEFAULT_VERSION\"},{\"Key\":\"never-existed.txt\"}]}")
if [ "$(echo "$BATCH_RESULT" | jq -r '.Errors[0].Code')" == "AccessDenied" ] \
    && [ "$(echo "$BATCH_RESULT" | jq -r '.Errors[0].Key')" == "defaulted.txt" ] \
    && [ "$(echo "$BATCH_RESULT" | jq -r '.Deleted | length')" == "1" ]; then
    pass "DeleteObjects reports a locked version as an AccessDenied error and completes the rest of the batch."
else
    fail "DeleteObjects did not report the locked version correctly: $BATCH_RESULT"
fi
BATCH_BYPASS=$(aws_s3 s3api delete-objects --bucket $LOCK_BUCKET --bypass-governance-retention \
    --delete "{\"Objects\":[{\"Key\":\"defaulted.txt\",\"VersionId\":\"$DEFAULT_VERSION\"}]}")
if [ "$(echo "$BATCH_BYPASS" | jq -r '.Deleted[0].Key')" == "defaulted.txt" ] \
    && [ "$(echo "$BATCH_BYPASS" | jq -r '.Errors | length')" == "0" ]; then
    pass "DeleteObjects with --bypass-governance-retention deletes a governance-locked version."
else
    fail "DeleteObjects with the bypass did not delete the version: $BATCH_BYPASS"
fi

echo "Testing a multipart upload into the Object Lock bucket..."
LOCK_LARGE=$(mktemp)
dd if=/dev/urandom of="$LOCK_LARGE" bs=1M count=17 2>/dev/null
aws_s3 s3 cp "$LOCK_LARGE" s3://$LOCK_BUCKET/large-locked.bin >/dev/null
LARGE_HEAD=$(aws_s3 s3api head-object --bucket $LOCK_BUCKET --key large-locked.bin)
LARGE_VERSION=$(echo "$LARGE_HEAD" | jq -r '.VersionId')
if [[ "$(echo "$LARGE_HEAD" | jq -r '.ETag')" == *"-"* ]] \
    && [ "$(echo "$LARGE_HEAD" | jq -r '.ObjectLockMode')" == "GOVERNANCE" ]; then
    pass "A multipart upload is locked with the default retention on completion."
else
    fail "The multipart upload was not locked on completion: $LARGE_HEAD"
fi
expect_denied "Deleting the locked multipart object's version is denied" \
    aws_s3 s3api delete-object --bucket $LOCK_BUCKET --key large-locked.bin --version-id "$LARGE_VERSION"

# A copy does not inherit the source's lock - here it takes the destination's default instead,
# and into a bucket without Object Lock it takes none.
aws_s3 s3api copy-object --bucket bucket-ver-1 --key copy-of-locked.bin \
    --copy-source "$LOCK_BUCKET/large-locked.bin" >/dev/null
if [ "$(aws_s3 s3api head-object --bucket bucket-ver-1 --key copy-of-locked.bin | jq -r '.ObjectLockMode // "none"')" == "none" ]; then
    pass "A copy of a locked object into a bucket without Object Lock carries no lock."
else
    fail "A copy into a bucket without Object Lock unexpectedly carries a lock."
fi

rm -f "$LOCK_BODY" "$LOCK_LARGE"

echo ""
echo "=== Object Lock Tests Complete ==="
echo ""

# ── Summary ───────────────────────────────────────────────────────────────────
echo "=== Results: $PASS_COUNT passed, $FAIL_COUNT failed ==="
[ "$FAIL_COUNT" -eq 0 ] && exit 0 || exit 1