//! Pinned Rclone algorithms and bounded streaming state, shared by hash listings and SUM checks.
use anyhow::{Result, bail};
use sha2::{Digest, Sha256};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Algorithm {
    Md5,
    Sha1,
    Whirlpool,
    Crc32,
    Sha256,
    Sha512,
    Blake3,
    Xxh3,
    Xxh128,
    Crc32c,
    Dropbox,
    Hidrive,
    Mailru,
    Quickxor,
}
impl Algorithm {
    pub const ALL: [Self; 14] = [
        Self::Md5,
        Self::Sha1,
        Self::Whirlpool,
        Self::Crc32,
        Self::Sha256,
        Self::Sha512,
        Self::Blake3,
        Self::Xxh3,
        Self::Xxh128,
        Self::Crc32c,
        Self::Dropbox,
        Self::Hidrive,
        Self::Mailru,
        Self::Quickxor,
    ];
    pub fn parse(value: &str) -> Result<Self> {
        let normalized = value.to_lowercase();
        for hash in Self::ALL {
            if normalized == hash.name() || value == hash.alias() {
                return Ok(hash);
            }
        }
        bail!("unknown native hash type: {value}")
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Md5 => "md5",
            Self::Sha1 => "sha1",
            Self::Whirlpool => "whirlpool",
            Self::Crc32 => "crc32",
            Self::Sha256 => "sha256",
            Self::Sha512 => "sha512",
            Self::Blake3 => "blake3",
            Self::Xxh3 => "xxh3",
            Self::Xxh128 => "xxh128",
            Self::Crc32c => "crc32c",
            Self::Dropbox => "dropbox",
            Self::Hidrive => "hidrive",
            Self::Mailru => "mailru",
            Self::Quickxor => "quickxor",
        }
    }
    pub fn alias(self) -> &'static str {
        match self {
            Self::Md5 => "MD5",
            Self::Sha1 => "SHA-1",
            Self::Whirlpool => "Whirlpool",
            Self::Crc32 => "CRC-32",
            Self::Sha256 => "SHA-256",
            Self::Sha512 => "SHA-512",
            Self::Blake3 => "BLAKE3",
            Self::Xxh3 => "XXH3",
            Self::Xxh128 => "XXH128",
            Self::Crc32c => "CRC-32C",
            Self::Dropbox => "DropboxHash",
            Self::Hidrive => "HiDriveHash",
            Self::Mailru => "MailruHash",
            Self::Quickxor => "QuickXorHash",
        }
    }
    pub fn size(self) -> usize {
        match self {
            Self::Md5 | Self::Xxh128 => 16,
            Self::Sha1 | Self::Hidrive | Self::Mailru | Self::Quickxor => 20,
            Self::Whirlpool | Self::Sha512 => 64,
            Self::Crc32 | Self::Crc32c => 4,
            Self::Xxh3 => 8,
            _ => 32,
        }
    }
    pub fn extended(self) -> bool {
        !matches!(self, Self::Md5 | Self::Sha1 | Self::Sha256)
    }
    pub fn start(self) -> State {
        let boxed = |value: Box<dyn sha2::digest::DynDigest + Send>| State::Digest(value);
        match self {
            Self::Md5 => boxed(Box::new(md5::Md5::new())),
            Self::Sha1 => boxed(Box::new(sha1::Sha1::new())),
            Self::Sha256 => boxed(Box::new(Sha256::new())),
            Self::Sha512 => boxed(Box::new(sha2::Sha512::new())),
            Self::Whirlpool => boxed(Box::new(whirlpool::Whirlpool::new())),
            Self::Blake3 => State::Blake3(Box::new(blake3::Hasher::new())),
            Self::Crc32 => State::Crc32(crc32fast::Hasher::new()),
            Self::Crc32c => State::Crc32c(0),
            Self::Xxh3 | Self::Xxh128 => State::Xxh(
                Box::new(xxhash_rust::xxh3::Xxh3::new()),
                self == Self::Xxh128,
            ),
            Self::Dropbox => State::Dropbox {
                block: Sha256::new(),
                root: Sha256::new(),
                used: 0,
            },
            Self::Quickxor => State::Quickxor {
                value: [0; 20],
                length: 0,
            },
            Self::Mailru => {
                let mut sha = sha1::Sha1::new();
                sha.update(b"mrCloud");
                State::Mailru {
                    sha,
                    small: [0; 20],
                    length: 0,
                }
            }
            Self::Hidrive => State::Hidrive(Box::default()),
        }
    }
}
pub enum State {
    Digest(Box<dyn sha2::digest::DynDigest + Send>),
    Blake3(Box<blake3::Hasher>),
    Crc32(crc32fast::Hasher),
    Crc32c(u32),
    Xxh(Box<xxhash_rust::xxh3::Xxh3>, bool),
    Dropbox {
        block: Sha256,
        root: Sha256,
        used: usize,
    },
    Quickxor {
        value: [u8; 20],
        length: u64,
    },
    Mailru {
        sha: sha1::Sha1,
        small: [u8; 20],
        length: u64,
    },
    Hidrive(Box<HiDrive>),
}
impl State {
    pub fn update(&mut self, mut data: &[u8]) {
        match self {
            Self::Digest(h) => h.update(data),
            Self::Blake3(h) => {
                h.update(data);
            }
            Self::Crc32(h) => h.update(data),
            Self::Crc32c(h) => *h = crc32c::crc32c_append(*h, data),
            Self::Xxh(h, _) => h.update(data),
            Self::Dropbox { block, root, used } => {
                while !data.is_empty() {
                    let n = (4 * 1024 * 1024 - *used).min(data.len());
                    block.update(&data[..n]);
                    *used += n;
                    data = &data[n..];
                    if *used == 4 * 1024 * 1024 {
                        root.update(block.finalize_reset());
                        *used = 0;
                    }
                }
            }
            Self::Quickxor { value, length } => {
                for &byte in data {
                    let shift = (*length % 160) * 11 % 160;
                    let pos = (shift / 8) as usize;
                    let word = (byte as u16) << (shift % 8);
                    value[pos] ^= word as u8;
                    value[(pos + 1) % 20] ^= (word >> 8) as u8;
                    *length = length.wrapping_add(1);
                }
            }
            Self::Mailru { sha, small, length } => {
                sha.update(data);
                if *length < 20 {
                    let n = (20 - *length as usize).min(data.len());
                    small[*length as usize..*length as usize + n].copy_from_slice(&data[..n]);
                }
                *length = length.wrapping_add(data.len() as u64);
            }
            Self::Hidrive(h) => h.update(data),
        }
    }
    pub fn finish(self) -> Vec<u8> {
        match self {
            Self::Digest(h) => h.finalize().to_vec(),
            Self::Blake3(h) => h.finalize().as_bytes().to_vec(),
            Self::Crc32(h) => h.finalize().to_be_bytes().to_vec(),
            Self::Crc32c(h) => h.to_be_bytes().to_vec(),
            Self::Xxh(h, wide) => {
                if wide {
                    h.digest128().to_be_bytes().to_vec()
                } else {
                    h.digest().to_be_bytes().to_vec()
                }
            }
            Self::Dropbox {
                block,
                mut root,
                used,
            } => {
                if used > 0 {
                    root.update(block.finalize());
                }
                root.finalize().to_vec()
            }
            Self::Quickxor { mut value, length } => {
                for (i, byte) in length.to_le_bytes().iter().enumerate() {
                    value[12 + i] ^= byte;
                }
                value.to_vec()
            }
            Self::Mailru {
                mut sha,
                small,
                length,
            } => {
                if length <= 20 {
                    small.to_vec()
                } else {
                    sha.update(length.to_string().as_bytes());
                    sha.finalize().to_vec()
                }
            }
            Self::Hidrive(h) => h.finish().to_vec(),
        }
    }
}
/// Each level adds SHA1(child || position) modulo 2^160; zero blocks remain zero.
/// Only 4096 bytes and one accumulator per hierarchy level are retained.
#[derive(Default)]
pub struct HiDrive {
    block: Vec<u8>,
    levels: Vec<Level>,
    last: [u8; 20],
}
#[derive(Default)]
struct Level {
    sum: [u8; 20],
    count: u16,
}
impl HiDrive {
    fn add(&mut self, index: usize, mut child: [u8; 20]) {
        let mut index = index;
        loop {
            if self.levels.len() <= index {
                self.levels.push(Level::default());
            }
            self.last = child;
            let level = &mut self.levels[index];
            if child.iter().any(|b| *b != 0) {
                let mut h = sha1::Sha1::new();
                h.update(child);
                h.update([level.count as u8]);
                let embedded = h.finalize();
                let mut carry = 0u16;
                for i in (0..20).rev() {
                    let n = u16::from(level.sum[i]) + u16::from(embedded[i]) + carry;
                    level.sum[i] = n as u8;
                    carry = n >> 8;
                }
            }
            level.count += 1;
            if level.count < 256 {
                break;
            }
            child = level.sum;
            *level = Level::default();
            index += 1;
        }
    }
    fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let n = (4096 - self.block.len()).min(data.len());
            self.block.extend_from_slice(&data[..n]);
            data = &data[n..];
            if self.block.len() == 4096 {
                self.publish();
            }
        }
    }
    fn publish(&mut self) {
        let child = if self.block.iter().all(|b| *b == 0) {
            [0; 20]
        } else {
            sha1::Sha1::digest(&self.block).into()
        };
        self.add(0, child);
        self.block.clear();
    }
    fn finish(mut self) -> [u8; 20] {
        if !self.block.is_empty() {
            self.block.resize(4096, 0);
            self.publish();
        }
        let mut index = 0;
        while index < self.levels.len() {
            let final_level = index + 1 == self.levels.len();
            let level = &self.levels[index];
            if final_level {
                return if level.count > 1 {
                    level.sum
                } else {
                    self.last
                };
            }
            if level.count > 0 {
                let sum = level.sum;
                self.levels[index] = Level::default();
                self.add(index + 1, sum);
            }
            index += 1;
        }
        [0; 20]
    }
}

/// None is unsupported; Some("") is an individually unavailable backend value.
pub(crate) async fn backend(
    config: &crate::storage::Config,
    endpoint: &crate::model::Endpoint,
    object: &crate::model::Snapshot,
    hash: Algorithm,
) -> Result<Option<String>> {
    if endpoint.remote.is_none() {
        return Ok(Some(
            crate::listing::digest(config, endpoint, object, hash).await?,
        ));
    }
    if hash == Algorithm::Md5 && crate::stored_hash::eligible(config, endpoint, true) {
        return Ok(Some(
            crate::stored_hash::read(config, endpoint, object, true)
                .await?
                .unwrap_or_default(),
        ));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_streams_agree_across_chunk_boundaries_and_special_empty_values() {
        let bytes = (0..(4 * 1024 * 1024 + 83))
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>();
        for algorithm in Algorithm::ALL {
            let mut whole = algorithm.start();
            whole.update(&bytes);
            let expected = whole.finish();
            assert_eq!(expected.len(), algorithm.size());
            for chunk in [1, 19, 20, 64, 159, 4096, 65537, 1024 * 1024] {
                let mut state = algorithm.start();
                for part in bytes.chunks(chunk) {
                    state.update(part);
                }
                assert_eq!(
                    state.finish(),
                    expected,
                    "{} chunk={chunk}",
                    algorithm.name()
                );
            }
        }
        assert_eq!(Algorithm::Hidrive.start().finish(), vec![0; 20]);
        assert_eq!(Algorithm::Quickxor.start().finish(), vec![0; 20]);
        assert_eq!(Algorithm::Mailru.start().finish(), vec![0; 20]);
        assert_eq!(
            hex::encode(Algorithm::Dropbox.start().finish()),
            hex::encode(Sha256::digest([]))
        );
        let mut zeros = Algorithm::Hidrive.start();
        zeros.update(&vec![0; 4096 * 257 + 3]);
        assert_eq!(zeros.finish(), vec![0; 20]);
    }
}
