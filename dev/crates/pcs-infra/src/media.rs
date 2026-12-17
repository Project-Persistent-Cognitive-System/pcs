//! Instance-local media referenced by opaque handles in windows and SQLite checkpoints.
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

use base64::{engine::general_purpose::STANDARD, Engine};
use pcs_core::{
    error::PcsError,
    future::BoxFuture,
    ports::MediaIngress,
    schema::{MediaRef, MediaUpload},
};
use uuid::Uuid;

pub const MAX_MEDIA_BYTES: usize = 10 * 1024 * 1024;
pub const MAX_PARTS: usize = 16;

#[derive(Clone)]
pub struct MediaStore(PathBuf);

fn storage(_: impl std::fmt::Display) -> PcsError {
    PcsError::Storage("local media store unavailable".into())
}

impl MediaStore {
    pub fn for_database(db: &Path) -> Self {
        let mut path = db.as_os_str().to_owned();
        path.push(".media");
        Self(PathBuf::from(path))
    }

    fn save_all(&self, uploads: Vec<MediaUpload>) -> Result<Vec<MediaRef>, PcsError> {
        let mut refs = Vec::new();
        if uploads.is_empty() {
            return Ok(refs);
        }
        if uploads.len() > MAX_PARTS {
            return Err(PcsError::Config("too many media attachments".into()));
        }
        fs::create_dir_all(&self.0).map_err(storage)?;
        let mut total = 0usize;
        let result = uploads.into_iter().try_for_each(|upload| {
            let bytes = STANDARD
                .decode(upload.data_base64)
                .map_err(|_| PcsError::Config("invalid media base64".into()))?;
            total = total.saturating_add(bytes.len());
            // Keep ingestion independent of any model's format list. Adapters decide
            // whether they can encode a particular MIME type for an operation.
            let valid = upload
                .media_type
                .strip_prefix("image/")
                .is_some_and(|subtype| {
                    !subtype.is_empty()
                        && subtype.len() <= 64
                        && subtype.bytes().all(|b| {
                            b.is_ascii_lowercase() || b.is_ascii_digit() || b".+-".contains(&b)
                        })
                })
                && !bytes.is_empty();
            if !valid || total > MAX_MEDIA_BYTES {
                return Err(PcsError::Config(
                    "invalid media format or attachment size".into(),
                ));
            }
            let id = Uuid::new_v4();
            let mut file = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(self.0.join(id.to_string()))
                .map_err(storage)?;
            refs.push(MediaRef {
                id,
                media_type: upload.media_type,
            });
            file.write_all(&bytes)
                .and_then(|()| file.sync_all())
                .map_err(storage)
        });
        if let Err(error) = result {
            for item in refs {
                let _ = fs::remove_file(self.0.join(item.id.to_string()));
            }
            return Err(error);
        }
        Ok(refs)
    }

    async fn load(
        &self,
        refs: Vec<MediaRef>,
    ) -> Result<Vec<pcs_core::ports::ResolvedMedia>, PcsError> {
        let root = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut total = 0usize;
            let mut parts = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for item in refs {
                if !seen.insert(item.id) {
                    continue;
                }
                let path = root.join(item.id.to_string());
                let len = usize::try_from(fs::metadata(&path).map_err(storage)?.len())
                    .map_err(storage)?;
                total = total.saturating_add(len);
                if total > MAX_MEDIA_BYTES || parts.len() >= MAX_PARTS {
                    return Err(PcsError::Inference {
                        message: "media context exceeds request limit".into(),
                        retriable: false,
                    });
                }
                parts.push(pcs_core::ports::ResolvedMedia {
                    reference: item,
                    bytes: fs::read(path).map_err(storage)?,
                });
            }
            Ok(parts)
        })
        .await
        .map_err(storage)?
    }
}

impl pcs_core::ports::MediaResolver for MediaStore {
    fn resolve(
        &self,
        refs: Vec<MediaRef>,
    ) -> BoxFuture<'_, Result<Vec<pcs_core::ports::ResolvedMedia>, PcsError>> {
        Box::pin(self.load(refs))
    }
}

impl MediaIngress for MediaStore {
    fn save(&self, uploads: Vec<MediaUpload>) -> BoxFuture<'_, Result<Vec<MediaRef>, PcsError>> {
        if uploads.is_empty() {
            return Box::pin(async { Ok(Vec::new()) });
        }
        let store = self.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.save_all(uploads))
                .await
                .map_err(storage)?
        })
    }
    fn discard<'a>(&'a self, refs: &'a [MediaRef]) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            for item in refs {
                let _ = tokio::fs::remove_file(self.0.join(item.id.to_string())).await;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::ports::MediaResolver;

    fn image(mime: &str, bytes: &[u8]) -> MediaUpload {
        MediaUpload {
            media_type: mime.into(),
            data_base64: STANDARD.encode(bytes),
        }
    }

    #[tokio::test]
    async fn handles_are_instance_local_ordered_and_releasable(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db = dir.path().join("state.sqlite");
        let store = MediaStore::for_database(&db);
        assert!(store.save(vec![]).await?.is_empty());
        assert!(!store.0.exists());
        let refs = store
            .save(vec![
                image("image/png", b"one"),
                image("image/webp", b"two"),
            ])
            .await?;
        assert_eq!(refs.len(), 2);
        assert_ne!(refs[0].id, refs[1].id);
        let other = MediaStore::for_database(&dir.path().join("other.sqlite"));
        assert!(matches!(
            other.resolve(refs.clone()).await,
            Err(PcsError::Storage(_))
        ));

        let reopened = MediaStore::for_database(&db);
        let parts = reopened
            .resolve(vec![refs[1].clone(), refs[0].clone(), refs[1].clone()])
            .await?;
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].reference, refs[1]);
        assert_eq!(parts[0].bytes, b"two");
        assert_eq!(parts[1].reference, refs[0]);
        assert_eq!(parts[1].bytes, b"one");
        store.discard(&refs[..1]).await;
        assert!(matches!(
            reopened.resolve(refs.clone()).await,
            Err(PcsError::Storage(_))
        ));
        assert_eq!(store.resolve(refs[1..].to_vec()).await?[0].bytes, b"two");
        reopened.discard(&refs).await;
        assert_eq!(fs::read_dir(&store.0)?.count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn invalid_batch_rolls_back_new_files_only() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let store = MediaStore::for_database(&dir.path().join("state"));
        let saved = store
            .save(vec![image("image/svg+xml", b"existing")])
            .await?;
        for invalid in [
            MediaUpload {
                media_type: "image/png".into(),
                data_base64: "%%%".into(),
            },
            image("image/png", b""),
            image("text/plain", b"text"),
            image("image/", b"empty subtype"),
            image("image/png;external", b"parameters"),
            image("image/png", &vec![0; MAX_MEDIA_BYTES]),
        ] {
            let result = store.save(vec![image("image/png", b"new"), invalid]).await;
            assert!(matches!(result, Err(PcsError::Config(_))));
            assert_eq!(fs::read_dir(&store.0)?.count(), 1);
        }
        assert_eq!(store.resolve(saved).await?[0].bytes, b"existing");
        Ok(())
    }

    #[tokio::test]
    async fn resolve_rechecks_limits_across_separately_saved_batches(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let store = MediaStore::for_database(&dir.path().join("state"));
        let batch = |n| (0..n).map(|_| image("image/png", b"x")).collect();
        assert!(matches!(
            store.save(batch(MAX_PARTS + 1)).await,
            Err(PcsError::Config(_))
        ));
        assert!(!store.0.exists());
        let mut refs = store.save(batch(MAX_PARTS)).await?;
        assert_eq!(store.resolve(refs.clone()).await?.len(), MAX_PARTS);
        refs.extend(store.save(batch(1)).await?);
        assert!(matches!(
            store.resolve(refs.clone()).await,
            Err(PcsError::Inference {
                retriable: false,
                ..
            })
        ));
        // An oversized file on disk must fail before reading its contents.
        let path = store.0.join(refs[0].id.to_string());
        fs::File::create(path)?.set_len(MAX_MEDIA_BYTES as u64 + 1)?;
        assert!(matches!(
            store.resolve(refs[..1].to_vec()).await,
            Err(PcsError::Inference {
                retriable: false,
                ..
            })
        ));
        Ok(())
    }
}
