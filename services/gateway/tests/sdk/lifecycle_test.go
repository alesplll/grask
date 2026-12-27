package sdk

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestLifecycle(t *testing.T) {
	endpoint := os.Getenv("GRASK_E2E_ENDPOINT")
	if endpoint == "" {
		t.Skip("run make test-s3-e2e")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint), UsePathStyle: true, Region: "us-east-1",
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: os.Getenv("AWS_ACCESS_KEY_ID"), SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY")}, nil
		}),
		Retryer: aws.NopRetryer{}, RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
	})
	bucket, key := aws.String("grask-go-"+uuid.NewString()), aws.String("nested/data.bin")
	_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: bucket})
	require.NoError(t, err)
	data := []byte("grask\x00\xff")
	put, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, Body: bytes.NewReader(data)})
	require.NoError(t, err)
	require.NotEmpty(t, aws.ToString(put.VersionId))
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
	require.NoError(t, err)
	require.Equal(t, put.VersionId, head.VersionId)
	require.Equal(t, int64(len(data)), aws.ToInt64(head.ContentLength))
	get, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: bucket, Key: key})
	require.NoError(t, err)
	body, err := io.ReadAll(get.Body)
	require.NoError(t, get.Body.Close())
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(data), sha256.Sum256(body))
	require.Equal(t, put.VersionId, get.VersionId)
	list := &s3.ListObjectsV2Input{Bucket: bucket}
	page, err := client.ListObjectsV2(ctx, list)
	require.NoError(t, err)
	require.Len(t, page.Contents, 1)
	require.Equal(t, key, page.Contents[0].Key)
	require.Equal(t, put.ETag, page.Contents[0].ETag)
	_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: bucket, Key: key})
	require.NoError(t, err)
	_, err = client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
	requireMissing(t, err)
	_, err = client.GetObject(ctx, &s3.GetObjectInput{Bucket: bucket, Key: key})
	requireMissing(t, err)
	page, err = client.ListObjectsV2(ctx, list)
	require.NoError(t, err)
	require.Empty(t, page.Contents)
	_, err = client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: bucket})
	require.NoError(t, err)
}

func requireMissing(t *testing.T, err error) {
	t.Helper()
	var response *smithyhttp.ResponseError
	require.ErrorAs(t, err, &response)
	require.Equal(t, http.StatusNotFound, response.HTTPStatusCode())
}
