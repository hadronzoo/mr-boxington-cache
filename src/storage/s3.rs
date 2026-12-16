use async_trait::async_trait;
use aws_sdk_s3::{
    Client,
    config::http::HttpResponse,
    error::{ProvideErrorMetadata, SdkError},
    primitives::{ByteStream, Length},
    types::{ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart},
};
use futures_util::{StreamExt, TryStreamExt};
use std::path::Path;
use tokio_util::io::ReaderStream;

use super::{Blob, BlobStore, PutOutcome};
use crate::{config::Config, model::Digest};

/// Blobs at least this large are written in parts, several at a time. One
/// request streams at a few tens of MB/s, so a single put of a blob of
/// hundreds of MB outlasts a client waiting for the answer.
const MULTIPART_THRESHOLD_BYTES: u64 = 64 * 1024 * 1024;
const MIN_PART_BYTES: u64 = 16 * 1024 * 1024;
const MAX_PARTS: u64 = 10_000;
const PART_CONCURRENCY: usize = 8;

pub struct S3Store {
    client: Client,
    bucket: String,
    prefix: String,
}

impl S3Store {
    pub async fn new(config: &Config) -> anyhow::Result<Self> {
        let bucket = config
            .s3_bucket
            .clone()
            .ok_or_else(|| anyhow::anyhow!("--s3-bucket is required with S3 storage"))?;
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(config.s3_region.clone()));
        if let Some(endpoint) = &config.s3_endpoint {
            loader = loader.endpoint_url(endpoint);
        }
        let sdk_config = loader.load().await;
        let s3_config = aws_sdk_s3::config::Builder::from(&sdk_config)
            .force_path_style(config.s3_path_style)
            .build();
        Ok(Self {
            client: Client::from_conf(s3_config),
            bucket,
            prefix: config.s3_prefix.trim_matches('/').to_owned(),
        })
    }

    fn key(&self, digest: &Digest) -> String {
        format!("{}/blobs/{}", self.prefix, digest.key())
    }
}

#[async_trait]
impl BlobStore for S3Store {
    async fn get(&self, digest: &Digest) -> anyhow::Result<Option<Blob>> {
        let output = match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.key(digest))
            .send()
            .await
        {
            Ok(output) => output,
            // Also a 404, but a missing bucket says nothing about the object,
            // and reporting it missing would make the server forget its row.
            Err(error)
                if error.as_service_error().and_then(|e| e.code()) == Some("NoSuchBucket") =>
            {
                return Err(error.into());
            }
            Err(error)
                if error.as_service_error().is_some_and(|e| e.is_no_such_key())
                    || error
                        .raw_response()
                        .is_some_and(|response| response.status().as_u16() == 404) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let size = output
            .content_length()
            .and_then(|size| u64::try_from(size).ok())
            .ok_or_else(|| anyhow::anyhow!("S3 object response is missing content length"))?;
        let stream = ReaderStream::new(output.body.into_async_read()).boxed();
        Ok(Some(Blob { size, stream }))
    }

    async fn put(&self, digest: &Digest, source: &Path) -> anyhow::Result<PutOutcome> {
        let size = tokio::fs::metadata(source).await?.len();
        if size < MULTIPART_THRESHOLD_BYTES {
            return self.put_whole(digest, source).await;
        }
        // A conditional write is refused only after its whole body is sent, so
        // ask first rather than send hundreds of MB to learn the object exists.
        if self.exists(digest).await? {
            return Ok(PutOutcome::AlreadyExists);
        }
        self.put_parts(digest, source, size).await
    }
}

impl S3Store {
    async fn put_whole(&self, digest: &Digest, source: &Path) -> anyhow::Result<PutOutcome> {
        let body = ByteStream::from_path(source).await?;
        match self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(digest))
            .if_none_match("*")
            .body(body)
            .send()
            .await
        {
            Ok(_) => Ok(PutOutcome::Created),
            Err(error) if precondition_failed(&error) => Ok(PutOutcome::AlreadyExists),
            Err(error) => Err(error.into()),
        }
    }

    async fn exists(&self, digest: &Digest) -> anyhow::Result<bool> {
        match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(self.key(digest))
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(error)
                if error.as_service_error().is_some_and(|e| e.is_not_found())
                    || error
                        .raw_response()
                        .is_some_and(|response| response.status().as_u16() == 404) =>
            {
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Write a blob as a multipart upload whose completion is conditional, so
    /// it stays a create-only write like [`Self::put_whole`]. An upload that
    /// does not complete is aborted, so its parts stop costing storage.
    async fn put_parts(
        &self,
        digest: &Digest,
        source: &Path,
        size: u64,
    ) -> anyhow::Result<PutOutcome> {
        let key = self.key(digest);
        let upload = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(&key)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .send()
            .await?;
        let upload_id = upload
            .upload_id()
            .ok_or_else(|| anyhow::anyhow!("S3 multipart upload response is missing its id"))?;
        let outcome = self.complete_parts(&key, upload_id, source, size).await;
        if !matches!(outcome, Ok(PutOutcome::Created))
            && let Err(error) = self
                .client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&key)
                .upload_id(upload_id)
                .send()
                .await
        {
            tracing::warn!(%key, error = %error, "could not abort a multipart upload");
        }
        outcome
    }

    async fn complete_parts(
        &self,
        key: &str,
        upload_id: &str,
        source: &Path,
        size: u64,
    ) -> anyhow::Result<PutOutcome> {
        let part_bytes = MIN_PART_BYTES.max(size.div_ceil(MAX_PARTS));
        let parts: Vec<CompletedPart> = futures_util::stream::iter(0..size.div_ceil(part_bytes))
            .map(|index| async move {
                let offset = index * part_bytes;
                let part_number = i32::try_from(index + 1)?;
                let body = ByteStream::read_from()
                    .path(source)
                    .offset(offset)
                    .length(Length::Exact(part_bytes.min(size - offset)))
                    .build()
                    .await?;
                let output = self
                    .client
                    .upload_part()
                    .bucket(&self.bucket)
                    .key(key)
                    .upload_id(upload_id)
                    .part_number(part_number)
                    .checksum_algorithm(ChecksumAlgorithm::Crc32)
                    .body(body)
                    .send()
                    .await?;
                anyhow::Ok(
                    CompletedPart::builder()
                        .part_number(part_number)
                        .set_e_tag(output.e_tag().map(str::to_owned))
                        .set_checksum_crc32(output.checksum_crc32().map(str::to_owned))
                        .build(),
                )
            })
            .buffered(PART_CONCURRENCY)
            .try_collect()
            .await?;
        match self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            )
            .if_none_match("*")
            .send()
            .await
        {
            Ok(_) => Ok(PutOutcome::Created),
            Err(error) if precondition_failed(&error) => Ok(PutOutcome::AlreadyExists),
            Err(error) => Err(error.into()),
        }
    }
}

fn precondition_failed<E>(error: &SdkError<E, HttpResponse>) -> bool {
    error
        .raw_response()
        .is_some_and(|response| response.status().as_u16() == 412)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Algorithm;
    use clap::Parser;
    use std::io::Write;

    fn blob(bytes: &[u8]) -> (Digest, tempfile::NamedTempFile) {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(bytes).unwrap();
        let digest = Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: blake3::hash(bytes).to_hex().to_string(),
            size: bytes.len() as u64,
        };
        (digest, file)
    }

    async fn read(store: &S3Store, digest: &Digest) -> Vec<u8> {
        let blob = store.get(digest).await.unwrap().unwrap();
        let chunks: Vec<_> = blob.stream.try_collect().await.unwrap();
        chunks.concat()
    }

    /// Set `MBX_CACHE_TEST_S3_ENDPOINT` to an S3 API (MinIO works) with a
    /// `cache` bucket, and the AWS credential variables for it.
    #[tokio::test]
    async fn writes_large_blobs_in_parts_when_configured() {
        let Ok(endpoint) = std::env::var("MBX_CACHE_TEST_S3_ENDPOINT") else {
            return;
        };
        let prefix = format!("tests/{}", uuid::Uuid::new_v4());
        let config = Config::try_parse_from([
            "mbx-cache",
            "--storage",
            "s3",
            "--s3-bucket",
            "cache",
            "--s3-endpoint",
            &endpoint,
            "--s3-path-style",
            "true",
            "--s3-prefix",
            &prefix,
        ])
        .unwrap();
        let store = S3Store::new(&config).await.unwrap();

        // Not a whole number of parts, so the last one is short.
        let bytes: Vec<u8> = (0..MULTIPART_THRESHOLD_BYTES + MIN_PART_BYTES / 2)
            .map(|index| (index % 251) as u8)
            .collect();
        let (digest, file) = blob(&bytes);
        assert_eq!(
            store.put(&digest, file.path()).await.unwrap(),
            PutOutcome::Created
        );
        assert_eq!(read(&store, &digest).await, bytes);
        assert_eq!(
            store.put(&digest, file.path()).await.unwrap(),
            PutOutcome::AlreadyExists
        );

        // A completion that loses to an existing object reports it, and
        // leaves no parts behind.
        assert_eq!(
            store
                .put_parts(&digest, file.path(), digest.size)
                .await
                .unwrap(),
            PutOutcome::AlreadyExists
        );
        let pending = store
            .client
            .list_multipart_uploads()
            .bucket("cache")
            .prefix(&prefix)
            .send()
            .await
            .unwrap();
        assert!(pending.uploads().is_empty());

        let (small, file) = blob(b"small blob");
        assert_eq!(
            store.put(&small, file.path()).await.unwrap(),
            PutOutcome::Created
        );
        assert_eq!(
            store.put(&small, file.path()).await.unwrap(),
            PutOutcome::AlreadyExists
        );
        assert_eq!(read(&store, &small).await, b"small blob");
    }
}
