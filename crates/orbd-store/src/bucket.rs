//! The folder or S3 bucket that holds the objects, and what only its owner does with it:
//! listing and deleting.
//!
//! Every call ends in time, also if a disk or server never answers.

use crate::folder::{Folder, Put};
use crate::{Damage, Object, Objects};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

/// For one answer.
pub const ANSWER: Duration = Duration::from_secs(60);
/// For one object to reach a server: 16 MiB, several at a time, over a slow line.
const UPLOAD: Duration = Duration::from_secs(600);
/// Threads that wait for the folder's disk. If it never answers, no more hang.
const THREADS: usize = 48;

/// The threads that wait for a folder's disk, across all times it is opened.
#[derive(Clone)]
pub struct Threads(Arc<Semaphore>);
impl Default for Threads {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(THREADS)))
    }
}

impl Threads {
    /// How many more may wait.
    pub fn free(&self) -> usize {
        self.0.available_permits()
    }
}

#[derive(Clone)]
pub struct Bucket {
    at: At,
    threads: Threads,
    answer: Duration,
}

#[derive(Clone)]
enum At {
    Folder(Arc<Folder>),
    Remote(Arc<dyn ObjectStore>),
}

/// No answer in time.
#[derive(Debug, thiserror::Error)]
#[error("the store does not answer")]
pub struct NoAnswer;

/// Objects never change.
#[derive(Debug, thiserror::Error)]
#[error("it exists with other content")]
pub struct OtherContent;

/// An object as listed.
#[derive(Clone, Debug)]
pub struct Listed {
    pub object: Object,
    pub size: u64,
    pub modified_ms: u64,
}

fn path(o: &Object) -> Path {
    Path::from(o.to_string())
}

fn is_gone(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::NotFound { .. })
}

async fn within<T>(t: Duration, f: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(t, f).await.map_err(|_| NoAnswer)?
}

impl Bucket {
    /// `/a/folder`, which must exist, or `s3://bucket` (endpoint and credentials from the
    /// `AWS_*` variables). What a crash left half written there is deleted.
    pub async fn open(url: &str) -> Result<Self> {
        Self::open_with(url, ANSWER, Threads::default()).await
    }

    /// The same, waiting this long for any answer. Whoever opens it again and again passes
    /// the same `threads`: a disk that does not answer keeps some each time.
    pub async fn open_with(url: &str, answer: Duration, threads: Threads) -> Result<Self> {
        let at = match url.strip_prefix("s3://") {
            Some(bucket) => At::Remote(s3(bucket)?),
            None => At::Folder(Arc::new(Folder::new(url.into()))),
        };
        let b = Self {
            at,
            threads,
            answer,
        };
        if let At::Folder(f) = &b.at {
            // Not created: it may be the mount point of a disk that is not mounted.
            b.on_disk(f, |f| f.check()).await?;
            b.on_disk(f, |f| f.clean()).await?;
        }
        Ok(b)
    }

    /// Runs `f` on a thread. One that hangs keeps its place among [`THREADS`].
    async fn on_disk<T: Send + 'static>(
        &self,
        folder: &Arc<Folder>,
        f: impl FnOnce(&Folder) -> std::io::Result<T> + Send + 'static,
    ) -> Result<T> {
        let folder = folder.clone();
        within(self.answer, async {
            let place = self.threads.0.clone().acquire_owned().await?;
            let work = move || {
                let _place = place;
                hang_point(&folder);
                f(&folder)
            };
            let done = tokio::task::spawn_blocking(work).await;
            Ok(done.context("a worker panicked")??)
        })
        .await
    }

    /// A small object of the owner's own, if it is there.
    pub async fn read_note(&self, name: &str, max: u64) -> Result<Option<Bytes>> {
        match &self.at {
            At::Folder(f) => {
                let name = name.to_owned();
                let b = self.on_disk(f, move |f| f.read_note(&name, max)).await?;
                Ok(b.map(Bytes::from))
            }
            At::Remote(s) => {
                let read = async {
                    let r = match s.get(&Path::from(name)).await {
                        Err(e) if is_gone(&e) => return Ok(None),
                        r => r?,
                    };
                    ensure!(r.meta.size <= max, "{name} has {} bytes", r.meta.size);
                    Ok(Some(r.bytes().await?))
                };
                let read = within(self.answer, read).await;
                read.map_err(|e| match unset() {
                    Some(names) => e.context(format!("{names} not set")),
                    None => e,
                })
            }
        }
    }

    pub async fn write_note(&self, name: &str, data: Bytes) -> Result<()> {
        match &self.at {
            At::Folder(f) => {
                let name = name.to_owned();
                self.on_disk(f, move |f| f.write_note(&name, &data)).await
            }
            At::Remote(s) => {
                let write = async { Ok(s.put(&Path::from(name), data.into()).await.map(|_| ())?) };
                within(self.answer, write).await
            }
        }
    }

    /// The scope's objects.
    pub async fn list(&self, scope: &str) -> Result<Vec<Listed>> {
        crate::check_scope(scope)?;
        let s = match &self.at {
            At::Folder(f) => {
                let scope = scope.to_owned();
                let all = self.on_disk(f, move |f| f.list(&scope)).await?;
                let listed = |(object, size, modified_ms)| Listed {
                    object,
                    size,
                    modified_ms,
                };
                return Ok(all.into_iter().map(listed).collect());
            }
            At::Remote(s) => s,
        };
        let mut all = Vec::new();
        for dir in ["manifests", "packs"] {
            let mut l = s.list(Some(&Path::from(format!("{dir}/{scope}"))));
            // Page by page: a large scope may take long.
            while let Some(o) = within(self.answer, async { Ok(l.try_next().await?) }).await? {
                // Nothing of ours has another name.
                let Ok(object) = o.location.as_ref().parse::<Object>() else {
                    continue;
                };
                let t = std::time::SystemTime::from(o.last_modified);
                all.push(Listed {
                    object,
                    size: o.size,
                    modified_ms: t
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |d| d.as_millis() as u64),
                });
            }
        }
        Ok(all)
    }

    /// Every scope that has an object.
    pub async fn scopes(&self) -> Result<Vec<String>> {
        let mut all = match &self.at {
            At::Folder(f) => self.on_disk(f, |f| f.scopes()).await?,
            At::Remote(s) => {
                let mut all = Vec::new();
                for dir in ["manifests", "packs"] {
                    let dir = Path::from(dir);
                    let l = async { Ok(s.list_with_delimiter(Some(&dir)).await?) };
                    let l = within(self.answer, l).await?;
                    all.extend(l.common_prefixes.iter().filter_map(|p| {
                        let s = p.filename()?.to_owned();
                        crate::check_scope(&s).ok().map(|()| s)
                    }));
                }
                all
            }
        };
        all.sort();
        all.dedup();
        Ok(all)
    }

    /// Sizes of the scope's packs, by id.
    pub async fn packs(&self, scope: &str) -> Result<HashMap<[u8; 16], u64>> {
        let all = self.list(scope).await?.into_iter();
        let pack = |o: Listed| match o.object {
            Object::Pack { id, .. } => Some((id, o.size)),
            _ => None,
        };
        Ok(all.filter_map(pack).collect())
    }

    pub async fn delete(&self, o: &Object) -> Result<()> {
        match &self.at {
            At::Folder(f) => {
                let o = o.clone();
                self.on_disk(f, move |f| f.delete(&o)).await
            }
            At::Remote(s) => {
                let delete = async {
                    match s.delete(&path(o)).await {
                        Err(e) if !is_gone(&e) => Err(e.into()),
                        _ => Ok(()),
                    }
                };
                within(self.answer, delete).await
            }
        }
    }

    /// Nothing is left of the scope.
    pub async fn delete_scope(&self, scope: &str) -> Result<()> {
        if let At::Folder(f) = &self.at {
            let scope = scope.to_owned();
            let delete = move |f: &Folder| {
                f.delete_scope(&scope);
                Ok(())
            };
            self.on_disk(f, delete).await?;
        }
        Ok(())
    }

    /// Free bytes on a folder's disk; None for a bucket.
    pub async fn free_bytes(&self) -> Result<Option<u64>> {
        match &self.at {
            At::Folder(f) => self.on_disk(f, |f| f.free_bytes()).await.map(Some),
            At::Remote(_) => Ok(None),
        }
    }

    /// Stores a new object. False if it was there already, the same.
    pub async fn put_new(&self, o: &Object, data: Bytes) -> Result<bool> {
        let s = match &self.at {
            At::Folder(f) => {
                let (o2, f2) = (o.clone(), move |f: &Folder, o: &Object| f.put(o, &data));
                let put = self.on_disk(f, move |f| f2(f, &o2)).await;
                return match put.with_context(|| format!("storing {o}"))? {
                    Put::New => Ok(true),
                    Put::Same => Ok(false),
                    Put::Other => Err(OtherContent).with_context(|| format!("storing {o}")),
                };
            }
            At::Remote(s) => s,
        };
        let mode = PutOptions::from(PutMode::Create);
        let put = async {
            match s.put_opts(&path(o), data.clone().into(), mode).await {
                Ok(_) => Ok(true),
                // The same call again, after its first answer was lost.
                Err(object_store::Error::AlreadyExists { .. }) => {
                    let there = s.get(&path(o)).await?;
                    let same = there.meta.size == data.len() as u64 && there.bytes().await? == data;
                    ensure!(same, OtherContent);
                    Ok(false)
                }
                Err(e) => Err(e.into()),
            }
        };
        within(UPLOAD.max(self.answer), put)
            .await
            .with_context(|| format!("storing {o}"))
    }
}

/// Those of a bucket's usual credentials that are missing. Not an error by itself: a machine
/// may have a role instead.
fn unset() -> Option<String> {
    let names = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"];
    let unset = names.into_iter().filter(|n| std::env::var_os(n).is_none());
    let unset = unset.collect::<Vec<_>>().join(" and ");
    (!unset.is_empty()).then_some(unset)
}

fn s3(bucket: &str) -> Result<Arc<dyn ObjectStore>> {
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
                .with_timeout(UPLOAD),
        )
        .build()?;
    Ok(Arc::new(s))
}

/// For tests: `bucket::hang=return(<folder>)` makes that folder's disk never answer.
fn hang_point(_f: &Folder) {
    #[cfg(feature = "failpoints")]
    while fail::eval("bucket::hang", |at| at.is_some_and(|at| _f.path == *at)) == Some(true) {
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[async_trait]
impl Objects for Bucket {
    async fn get_range(&self, o: &Object, range: Range<u64>) -> Result<Bytes> {
        let want = range.end - range.start;
        let read = async {
            let b = match &self.at {
                At::Folder(f) => {
                    let (o, r) = (o.clone(), range.clone());
                    match self.on_disk(f, move |f| f.read(&o, r)).await {
                        Ok(b) => Bytes::from(b),
                        Err(e) => {
                            let kind = e.downcast_ref::<std::io::Error>().map(|e| e.kind());
                            let lost = [ErrorKind::NotFound, ErrorKind::UnexpectedEof];
                            return Err(match kind.is_some_and(|k| lost.contains(&k)) {
                                true => e.context(Damage),
                                false => e,
                            });
                        }
                    }
                }
                At::Remote(s) => {
                    let path = path(o);
                    let read = async { Ok(s.get_range(&path, range.clone()).await) };
                    match within(self.answer, read).await? {
                        Ok(b) => b,
                        Err(e) if is_gone(&e) => return Err(e).context(Damage),
                        // A range beyond its end has no error of its own.
                        Err(e) => {
                            match within(self.answer, async { Ok(s.head(&path).await?) }).await {
                                Ok(m) if m.size < range.end => return Err(e).context(Damage),
                                _ => return Err(e.into()),
                            }
                        }
                    }
                }
            };
            ensure!(b.len() as u64 == want, Damage);
            Ok(b)
        };
        read.await.with_context(|| format!("reading {o}"))
    }

    async fn put(&self, o: &Object, data: Bytes) -> Result<()> {
        self.put_new(o, data).await.map(|_| ())
    }
}
