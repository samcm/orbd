//! Objects in a folder. Every step below the folder is opened relative to the one before
//! and never through a symlink: whoever may write to the folder cannot have the
//! coordinator read, write or delete files elsewhere.

use crate::{Object, crypto};
use nix::dir::{Dir, Type};
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, open, openat};
use nix::sys::stat::{FileStat, Mode, SFlag, fstat, fstatat, mkdirat};
use nix::unistd::{UnlinkatFlags, linkat, unlinkat};
use std::fs::File;
use std::io::{Error, ErrorKind, Read, Result, Write};
use std::os::fd::OwnedFd;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

/// Files being written; one that is left was cut off by a crash.
const TMP: &str = ".tmp-";
const DIRS: [&str; 2] = ["manifests", "packs"];

pub struct Folder(pub PathBuf);

pub enum Put {
    New,
    /// There with the same content.
    Same,
    Other,
}

fn folder() -> OFlag {
    OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC
}

fn is_file(s: &FileStat) -> bool {
    SFlag::from_bits_truncate(s.st_mode) & SFlag::S_IFMT == SFlag::S_IFREG
}

/// The scope's folder and the file's name in it.
fn split(o: &Object) -> (String, String) {
    let s = o.to_string();
    let (dir, name) = s.rsplit_once('/').expect("an object is in a folder");
    (dir.into(), name.into())
}

impl Folder {
    fn root(&self) -> Result<OwnedFd> {
        Ok(open(&self.0, folder(), Mode::empty())?)
    }

    fn dir(&self, path: &str, create: bool) -> Result<OwnedFd> {
        let mut at = self.root()?;
        for name in path.split('/') {
            if create {
                match mkdirat(&at, name, Mode::from_bits_truncate(0o700)) {
                    Ok(()) => File::from(at.try_clone()?).sync_all()?,
                    Err(Errno::EEXIST) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            at = openat(&at, name, folder() | OFlag::O_NOFOLLOW, Mode::empty())?;
        }
        Ok(at)
    }

    /// The names in a folder; none if it is not there.
    fn names(&self, path: &str) -> Result<Vec<(String, Option<Type>)>> {
        let fd = match self.dir(path, false) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(vec![]),
            fd => fd?,
        };
        let mut all = Vec::new();
        for e in Dir::from_fd(fd)?.iter() {
            let e = e?;
            if let Ok(name) = e.file_name().to_str() {
                all.push((name.to_owned(), e.file_type()));
            }
        }
        Ok(all)
    }

    /// Opens a file to read it, and says how long it is.
    fn file(dir: &OwnedFd, name: &str) -> Result<(File, u64)> {
        // Not to wait for the writer of a pipe.
        let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
        let fd = openat(dir, name, flags, Mode::empty())?;
        let s = fstat(&fd)?;
        if !is_file(&s) {
            return Err(Error::other("not a file"));
        }
        Ok((File::from(fd), s.st_size as u64))
    }

    /// `ErrorKind::UnexpectedEof` if the object is shorter.
    pub fn read(&self, o: &Object, range: std::ops::Range<u64>) -> Result<Vec<u8>> {
        let (dir, name) = split(o);
        let (f, size) = Self::file(&self.dir(&dir, false)?, &name)?;
        if size < range.end {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        let mut b = vec![0; (range.end - range.start) as usize];
        f.read_exact_at(&mut b, range.start)?;
        Ok(b)
    }

    pub fn put(&self, o: &Object, data: &[u8]) -> Result<Put> {
        let (dir, name) = split(o);
        let dir = self.dir(&dir, true)?;
        let tmp = Self::write_tmp(&dir, data)?;
        // Unlike a rename, this never replaces a file.
        let linked = linkat(&dir, tmp.as_str(), &dir, name.as_str(), AtFlags::empty());
        let _ = unlinkat(&dir, tmp.as_str(), UnlinkatFlags::NoRemoveDir);
        match linked {
            Ok(()) => {
                File::from(dir).sync_all()?;
                Ok(Put::New)
            }
            Err(Errno::EEXIST) => {
                let (f, size) = Self::file(&dir, &name)?;
                let mut there = Vec::new();
                if size == data.len() as u64 {
                    f.take(size).read_to_end(&mut there)?;
                }
                Ok(match there == data {
                    true => Put::Same,
                    false => Put::Other,
                })
            }
            Err(e @ (Errno::EPERM | Errno::EOPNOTSUPP | Errno::ENOSYS)) => Err(Error::other(
                format!("the store's filesystem must have hard links: {e}"),
            )),
            Err(e) => Err(e.into()),
        }
    }

    fn write_tmp(dir: &OwnedFd, data: &[u8]) -> Result<String> {
        let rnd = crypto::random::<16>().map_err(Error::other)?;
        let tmp = format!("{TMP}{}", hex::encode(rnd));
        let flags =
            OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        let fd = openat(dir, tmp.as_str(), flags, Mode::from_bits_truncate(0o600))?;
        let mut f = File::from(fd);
        // Without fsync a version could be recorded and its packs lost in a power cut.
        let written = f.write_all(data).and_then(|()| f.sync_all());
        crash_point!("folder::after_write");
        if let Err(e) = written {
            let _ = unlinkat(dir, tmp.as_str(), UnlinkatFlags::NoRemoveDir);
            return Err(e);
        }
        Ok(tmp)
    }

    /// None if it is not there.
    pub fn read_note(&self, name: &str, max: u64) -> Result<Option<Vec<u8>>> {
        let (f, size) = match Self::file(&self.root()?, name) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            f => f?,
        };
        if size > max {
            return Err(Error::other(format!("{name} has {size} bytes")));
        }
        let mut b = Vec::new();
        f.take(max).read_to_end(&mut b)?;
        Ok(Some(b))
    }

    pub fn write_note(&self, name: &str, data: &[u8]) -> Result<()> {
        let root = self.root()?;
        let tmp = Self::write_tmp(&root, data)?;
        nix::fcntl::renameat(&root, tmp.as_str(), &root, name)?;
        File::from(root).sync_all()
    }

    /// The scope's objects with their sizes and times; other files are not mentioned.
    pub fn list(&self, scope: &str) -> Result<Vec<(Object, u64, u64)>> {
        let mut all = Vec::new();
        for dir in DIRS {
            let path = format!("{dir}/{scope}");
            let names = self.names(&path)?;
            if names.is_empty() {
                continue;
            }
            let at = self.dir(&path, false)?;
            for (name, _) in names {
                let Ok(o) = format!("{path}/{name}").parse::<Object>() else {
                    continue;
                };
                match fstatat(&at, name.as_str(), AtFlags::AT_SYMLINK_NOFOLLOW) {
                    Ok(s) if is_file(&s) => {
                        let ms = s.st_mtime as u64 * 1000;
                        all.push((o, s.st_size as u64, ms));
                    }
                    Ok(_) | Err(Errno::ENOENT) => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(all)
    }

    fn is_dir(&self, dir: &str, name: &str, t: Option<Type>) -> bool {
        match t {
            Some(t) => t == Type::Directory,
            None => self.dir(&format!("{dir}/{name}"), false).is_ok(),
        }
    }

    pub fn scopes(&self) -> Result<Vec<String>> {
        let mut all = Vec::new();
        for dir in DIRS {
            for (name, t) in self.names(dir)? {
                if crate::check_scope(&name).is_ok() && self.is_dir(dir, &name, t) {
                    all.push(name);
                }
            }
        }
        Ok(all)
    }

    pub fn delete(&self, o: &Object) -> Result<()> {
        let (dir, name) = split(o);
        let gone = self
            .dir(&dir, false)
            .and_then(|d| Ok(unlinkat(&d, name.as_str(), UnlinkatFlags::NoRemoveDir)?));
        match gone {
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            r => r,
        }
    }

    /// Removes the scope's folders if they are empty.
    pub fn delete_scope(&self, scope: &str) {
        for dir in DIRS {
            if let Ok(d) = self.dir(dir, false) {
                let _ = unlinkat(&d, scope, UnlinkatFlags::RemoveDir);
            }
        }
    }

    /// Deletes what a crash left half written.
    pub fn clean(&self) -> Result<()> {
        let mut dirs = vec![String::new()];
        for scope in self.scopes()? {
            dirs.extend(DIRS.map(|d| format!("{d}/{scope}")));
        }
        for path in dirs {
            let at = match path.as_str() {
                "" => self.root()?,
                p => match self.dir(p, false) {
                    Err(e) if e.kind() == ErrorKind::NotFound => continue,
                    d => d?,
                },
            };
            let mut left = Vec::new();
            for e in Dir::from_fd(at.try_clone()?)?.iter() {
                let name = e?.file_name().to_owned();
                if name.to_bytes().starts_with(TMP.as_bytes()) {
                    left.push(name);
                }
            }
            for name in left {
                let _ = unlinkat(&at, name.as_c_str(), UnlinkatFlags::NoRemoveDir);
            }
        }
        Ok(())
    }
}
