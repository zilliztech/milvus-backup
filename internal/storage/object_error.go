package storage

import (
	"errors"

	gcs "cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/aws/smithy-go"
	"github.com/minio/minio-go/v7"
)

// IsObjectNotFound recognizes a missing key without treating an inaccessible
// bucket or a bad credential as a missing object.
func IsObjectNotFound(err error) bool {
	if errors.Is(err, gcs.ErrObjectNotExist) || bloberror.HasCode(err, bloberror.BlobNotFound) {
		return true
	}
	if awsErr, ok := errors.AsType[smithy.APIError](err); ok && awsErr.ErrorCode() == "NoSuchKey" {
		return true
	}
	if xmlErr, ok := errors.AsType[minio.ErrorResponse](err); ok && xmlErr.Code == "NoSuchKey" {
		return true
	}
	return false
}
