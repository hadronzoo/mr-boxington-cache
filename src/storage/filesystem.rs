use async_trait::async_trait;
use futures_util::StreamExt;
use std::path::{Path, PathBuf};
use tokio_util::io::ReaderStream;

use super::{Blob, BlobStore, PutOutcome};
use crate::model::Digest;

pub struct FilesystemStore {
    root: PathBuf,
}

impl FilesystemStore {
    pub async fn new(root: &Path) -> anyhow::Result<Self> {
        tokio::fs::create_dir_all(root.join("blobs")).await?;
        Ok(Self {
            root: root.to_owned(),
        })
    }

    fn path(&self, digest: &Digest) -> anyhow::Result<PathBuf> {
        digest
            .validate()
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        let algorithm = digest
            .algorithm_kind()
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        Ok(self
            .root
            .join("blobs")
            .join(algorithm.as_str())
            .join(&digest.hash[..2])
            .join(&digest.hash)
            .join(digest.size.to_string()))
    }
}

#[async_trait]
impl BlobStore for FilesystemStore {
    async fn get(&self, digest: &Digest) -> anyhow::Result<Option<Blob>> {
        let file = match tokio::fs::File::open(self.path(digest)?).await {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let size = file.metadata().await?.len();
        Ok(Some(Blob {
            size,
            stream: ReaderStream::new(file).boxed(),
        }))
    }

    async fn put(&self, digest: &Digest, source: &Path) -> anyhow::Result<PutOutcome> {
        let destination = self.path(digest)?;
        if tokio::fs::try_exists(&destination).await? {
            return Ok(PutOutcome::AlreadyExists);
        }
        let staging = staging_file(destination.parent().expect("blob path has parent")).await?;
        tokio::fs::copy(source, staging.path()).await?;
        // Without this, a crash can leave the rename durable but the data not,
        // and a truncated file under its final name is never replaced: every
        // later put sees it and answers AlreadyExists. The handle opened before
        // the copy also reports write errors the copy's own handle hit, and it
        // is writable, which Windows needs to flush.
        tokio::fs::File::from_std(staging.as_file().try_clone()?)
            .sync_all()
            .await?;
        match staging.persist_noclobber(&destination) {
            Ok(_) => Ok(PutOutcome::Created),
            Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                Ok(PutOutcome::AlreadyExists)
            }
            Err(error) => Err(error.error.into()),
        }
    }

    /// Also removes the blob's directory once it is empty, so evicted blobs
    /// leave no directories behind.
    async fn delete(&self, digest: &Digest) -> anyhow::Result<()> {
        let path = self.path(digest)?;
        match tokio::fs::remove_file(&path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        // Fails harmlessly while another size of this hash, or an upload's
        // staging file, is in the directory.
        let _ = tokio::fs::remove_dir(path.parent().expect("blob path has parent")).await;
        Ok(())
    }
}

/// A staging file in a blob's directory, creating the directory first.
///
/// A delete can remove the empty directory between the two steps, so a
/// missing directory is created again. Once the staging file exists, the
/// directory is not empty and stays.
async fn staging_file(directory: &Path) -> std::io::Result<tempfile::NamedTempFile> {
    let mut attempts = 0;
    loop {
        let created = match tokio::fs::create_dir_all(directory).await {
            Ok(()) => tempfile::NamedTempFile::new_in(directory),
            Err(error) => Err(error),
        };
        match created {
            // Platforms report a removed directory with different errors.
            Err(_) if attempts < 3 && !tokio::fs::try_exists(directory).await? => {
                attempts += 1;
            }
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Algorithm;

    #[tokio::test]
    async fn deletes_a_blob_and_its_empty_directory_then_stores_it_again() {
        let root = tempfile::tempdir().unwrap();
        let store = FilesystemStore::new(root.path()).await.unwrap();
        let source = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(source.path(), b"blob").await.unwrap();
        let digest = Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: blake3::hash(b"blob").to_hex().to_string(),
            size: 4,
        };
        store.put(&digest, source.path()).await.unwrap();
        let directory = store.path(&digest).unwrap().parent().unwrap().to_owned();

        store.delete(&digest).await.unwrap();
        assert!(store.get(&digest).await.unwrap().is_none());
        assert!(!directory.exists());
        store.delete(&digest).await.unwrap();

        assert_eq!(
            store.put(&digest, source.path()).await.unwrap(),
            PutOutcome::Created
        );
    }
}
