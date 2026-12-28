//! The folder or S3 bucket that holds the objects, and what only its owner does with it:
//! listing and deleting.

use crate::{Object, Objects};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone)]
pub struct Bucket(Arc<dyn ObjectStore>);

/// An object as listed.
#[derive(Clone, Debug)]
pub struct Listed {
    path: Path,
    pub size: u64,
    pub modified_ms: u64,
}
impl Listed {
    /// As the [`Object`] displays.
    pub fn name(&self) -> &str {
        self.path.as_ref()
    }
}

fn path(o: &Object) -> Path {
    Path::from(o.to_string())
}

impl Bucket {
    /// `/a/folder`, which must exist, or `s3://bucket` (endpoint and credentials from the
    /// `AWS_*` variables).
    pub fn open(url: &str) -> Result<Self> {
        if let Some(bucket) = url.strip_prefix("s3://") {
            // reqwest is built without one and panics; that there is one already is fine.
            #[allow(deprecated)] // as `orbd::pki::crypto_provider`
            let _ = rustls::crypto::ring::default_provider().install_default();
            let http = std::env::var("AWS_ENDPOINT")
                .or_else(|_| std::env::var("AWS_ENDPOINT_URL"))
                .is_ok_and(|u| u.starts_with("http://"));
            let s = object_store::aws::AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .with_client_options(
                    object_store::ClientOptions::new()
                        .with_allow_http(http)
                        .with_timeout(Duration::from_secs(120)),
                )
                .build()?;
            return Ok(Self(Arc::new(s)));
        }
        // Not created: it may be the mount point of a disk that is not mounted.
        ensure!(
            std::path::Path::new(url).is_dir(),
            "{url} is not a folder (is its disk mounted?)"
        );
        // Without fsync a version could be recorded and its packs lost in a power cut.
        let s = object_store::local::LocalFileSystem::new_with_prefix(url)?.with_fsync(true);
        Ok(Self(Arc::new(s)))
    }

    /// A small object of the owner's own, if it is there.
    pub async fn read_note(&self, name: &str) -> Result<Option<Bytes>> {
        match self.0.get(&Path::from(name)).await {
            Ok(r) => Ok(Some(r.bytes().await?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    pub async fn write_note(&self, name: &str, data: Bytes) -> Result<()> {
        self.0.put(&Path::from(name), data.into()).await?;
        Ok(())
    }

    /// The scope's objects.
    pub async fn list(&self, scope: &str) -> Result<Vec<Listed>> {
        crate::check_scope(scope)?;
        let mut all = Vec::new();
        for dir in ["manifests", "packs"] {
            let dir = Path::from(format!("{dir}/{scope}"));
            let found: Vec<_> = self.0.list(Some(&dir)).try_collect().await?;
            all.extend(found.into_iter().map(|o| {
                let t = std::time::SystemTime::from(o.last_modified);
                Listed {
                    path: o.location,
                    size: o.size,
                    modified_ms: t
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |d| d.as_millis() as u64),
                }
            }));
        }
        Ok(all)
    }

    /// Every scope that has an object.
    pub async fn scopes(&self) -> Result<Vec<String>> {
        let mut all = Vec::new();
        for dir in ["manifests", "packs"] {
            let l = self.0.list_with_delimiter(Some(&Path::from(dir))).await?;
            all.extend(l.common_prefixes.iter().filter_map(|p| {
                let s = p.filename()?.to_owned();
                crate::check_scope(&s).ok().map(|()| s)
            }));
        }
        all.sort();
        all.dedup();
        Ok(all)
    }

    /// Sizes of the scope's packs, by id.
    pub async fn packs(&self, scope: &str) -> Result<HashMap<[u8; 16], u64>> {
        crate::check_scope(scope)?;
        let dir = Path::from(format!("packs/{scope}"));
        let mut out = HashMap::new();
        let mut l = self.0.list(Some(&dir));
        while let Some(o) = l.try_next().await? {
            let mut id = [0; 16];
            let name = o.location.filename().unwrap_or_default();
            if hex::decode_to_slice(name, &mut id).is_ok() {
                out.insert(id, o.size);
            }
        }
        Ok(out)
    }

    pub async fn delete(&self, o: &Listed) -> Result<()> {
        match self.0.delete(&o.path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[async_trait]
impl Objects for Bucket {
    async fn get_range(&self, o: &Object, range: Range<u64>) -> Result<Bytes> {
        self.0
            .get_range(&path(o), range)
            .await
            .with_context(|| format!("reading {o}"))
    }

    async fn put(&self, o: &Object, data: Bytes) -> Result<()> {
        let mode = PutOptions::from(PutMode::Create);
        match self.0.put_opts(&path(o), data.clone().into(), mode).await {
            Ok(_) => Ok(()),
            // The same call again, after its first answer was lost.
            Err(object_store::Error::AlreadyExists { .. }) => {
                let there = self.0.get(&path(o)).await?.bytes().await?;
                ensure!(there == data, "{o} exists with other content");
                Ok(())
            }
            Err(e) => Err(e).with_context(|| format!("storing {o}")),
        }
    }
}
