//! Rclone crypt format: scrypt, AES-EME names, XSalsa20/Poly1305 blocks.
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use crypto_secretbox::{
    XSalsa20Poly1305,
    aead::{Aead, KeyInit},
};
use eme_mode::{
    DynamicEme,
    cipher::{KeyIvInit, block_padding::Pkcs7},
};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;
pub const BLOCK: u64 = 65536;
pub const ENCRYPTED_BLOCK: u64 = BLOCK + 16;
pub const HEADER: u64 = 32;
const MAGIC: &[u8] = b"RCLONE\0\0";

pub(crate) struct Cipher {
    keys: Zeroizing<[u8; 80]>,
}
impl std::fmt::Debug for Cipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CryptCipher(redacted)")
    }
}
impl Cipher {
    pub fn new(password: &str, salt: &str) -> Result<Self> {
        let mut keys = Zeroizing::new([0u8; 80]);
        if !password.is_empty() {
            let default = [
                0xA8, 0x0D, 0xF4, 0x3A, 0x8F, 0xBD, 0x03, 0x08, 0xA7, 0xCA, 0xB8, 0x3E, 0x58, 0x1F,
                0x86, 0xB1,
            ];
            scrypt::scrypt(
                password.as_bytes(),
                if salt.is_empty() {
                    &default
                } else {
                    salt.as_bytes()
                },
                &scrypt::Params::new(14, 8, 1, 32)
                    .map_err(|_| anyhow::anyhow!("invalid crypt scrypt parameters"))?,
                keys.as_mut(),
            )
            .map_err(|_| anyhow::anyhow!("crypt key derivation failed"))?;
        }
        Ok(Self { keys })
    }
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"rustclone-crypt-key-v1");
        digest.update(self.keys.as_slice());
        digest.finalize().into()
    }
    fn eme(&self) -> DynamicEme<aes::Aes256> {
        DynamicEme::new_from_slices(&self.keys[32..64], &self.keys[64..80])
            .expect("fixed-size crypt key")
    }
    pub fn segment(
        &self,
        input: &str,
        decrypt: bool,
        mode: &str,
        encoding: &str,
    ) -> Result<String> {
        if input.is_empty() {
            return Ok(String::new());
        }
        if mode == "obfuscate" {
            return self.obfuscate(input, decrypt);
        }
        ensure!(mode == "standard", "invalid crypt name mode");
        if decrypt {
            let mut bytes = match encoding {
                "base64" => URL_SAFE_NO_PAD.decode(input)?,
                "base32768" => crate::crypt_base32768::decode(input)?,
                _ => {
                    data_encoding::BASE32HEX_NOPAD.decode(input.to_ascii_uppercase().as_bytes())?
                }
            };
            ensure!(
                !bytes.is_empty() && bytes.len() <= 2048 && bytes.len().is_multiple_of(16),
                "invalid encrypted name length"
            );
            let plaintext = self
                .eme()
                .decrypt_padded_mut::<Pkcs7>(&mut bytes)
                .map_err(|_| anyhow::anyhow!("crypt name padding is invalid"))?;
            Ok(String::from_utf8(plaintext.to_vec())?)
        } else {
            ensure!(input.len() < 2048, "crypt filename is too long");
            let bytes = self.eme().encrypt_padded_vec_mut::<Pkcs7>(input.as_bytes());
            Ok(match encoding {
                "base64" => URL_SAFE_NO_PAD.encode(bytes),
                "base32768" => crate::crypt_base32768::encode(&bytes),
                _ => data_encoding::BASE32HEX_NOPAD
                    .encode(&bytes)
                    .to_ascii_lowercase(),
            })
        }
    }
    fn obfuscate(&self, input: &str, decrypt: bool) -> Result<String> {
        let (rotation, text, prefix) = if decrypt {
            let (num, text) = input
                .split_once('.')
                .ok_or_else(|| anyhow::anyhow!("invalid obfuscated name"))?;
            if num == "!" {
                return Ok(text.into());
            }
            let rotation: i64 = num.parse()?;
            ensure!(
                (0..=255).contains(&rotation),
                "invalid obfuscation rotation"
            );
            (rotation, text, String::new())
        } else {
            let rotation = input.chars().map(|c| c as u32 as u64).sum::<u64>() % 256;
            (rotation as i64, input, format!("{rotation}."))
        };
        let rotation = rotation + self.keys[32..64].iter().map(|b| i64::from(*b)).sum::<i64>();
        let mut result = prefix;
        let mut quoted = false;
        for c in text.chars() {
            if decrypt && quoted {
                result.push(c);
                quoted = false;
                continue;
            }
            if c == '!' {
                if decrypt {
                    quoted = true;
                } else {
                    result.push_str("!!");
                }
                continue;
            }
            let n = c as u32 as i64;
            let (base, span, shift, offset) = match n {
                48..=57 => (48, 10, rotation % 9 + 1, n - 48),
                65..=90 => (65, 52, rotation % 25 + 1, n - 65),
                97..=122 => (65, 52, rotation % 25 + 1, n - 65 - 6),
                160..=255 => (160, 96, rotation % 95 + 1, n - 160),
                256..=0x10ffff => (n - n % 256, 256, rotation % 127 + 1, n % 256),
                _ => {
                    result.push(c);
                    continue;
                }
            };
            let mut output =
                (offset + if decrypt { -shift } else { shift }).rem_euclid(span) + base;
            if base == 65 && output >= 91 {
                output += 6;
            }
            if let Some(value) = char::from_u32(output as u32) {
                result.push(value);
            } else if !decrypt {
                result.push('!');
                result.push(c);
            } else {
                anyhow::bail!("invalid Unicode in obfuscated name");
            }
        }
        Ok(result)
    }
    pub fn path(
        &self,
        input: &str,
        directory: bool,
        decrypt: bool,
        config: &crate::crypt::CryptConfig,
    ) -> Result<String> {
        if input.is_empty() {
            return Ok(String::new());
        }
        if config.filename_encryption == "off" {
            let out = if directory {
                input.to_string()
            } else if decrypt {
                let out = input
                    .strip_suffix(&config.suffix)
                    .ok_or_else(|| anyhow::anyhow!("not a crypt filename"))?;
                ensure!(!out.is_empty(), "empty crypt filename");
                out.to_string()
            } else {
                format!("{input}{}", config.suffix)
            };
            crate::storage::validate_key(&out, true)?;
            return Ok(out);
        }
        let parts: Vec<_> = input.split('/').collect();
        let mut out = Vec::new();
        for (i, part) in parts.iter().enumerate() {
            let file = !directory && i == parts.len() - 1;
            if !config.directory_name_encryption && !file {
                out.push(part.to_string());
                continue;
            }
            let (name, version) = if file {
                split_version(part)
            } else {
                (part.to_string(), String::new())
            };
            let name = self.segment(
                &name,
                decrypt,
                &config.filename_encryption,
                &config.filename_encoding,
            )?;
            out.push(if version.is_empty() {
                name
            } else {
                add_version(&name, &version)
            });
        }
        let result = out.join("/");
        crate::storage::validate_key(&result, true)?;
        Ok(result)
    }
    pub fn header() -> Vec<u8> {
        use crypto_secretbox::aead::rand_core::RngCore;
        let mut out = vec![0; 32];
        out[..8].copy_from_slice(MAGIC);
        crypto_secretbox::aead::OsRng.fill_bytes(&mut out[8..]);
        out
    }
    pub fn nonce(header: &[u8]) -> Result<[u8; 24]> {
        ensure!(
            header.len() == 32 && &header[..8] == MAGIC,
            "invalid crypt file header"
        );
        Ok(header[8..].try_into()?)
    }
    pub fn block(
        &self,
        nonce: &[u8; 24],
        index: u64,
        bytes: &[u8],
        decrypt: bool,
    ) -> Result<Vec<u8>> {
        let mut nonce = *nonce;
        let mut carry = index;
        for b in &mut nonce {
            let v = u64::from(*b) + (carry & 255);
            *b = v as u8;
            carry = (carry >> 8) + (v >> 8);
        }
        let cipher =
            XSalsa20Poly1305::new_from_slice(&self.keys[..32]).expect("fixed-size crypt key");
        if decrypt {
            cipher.decrypt((&nonce).into(), bytes)
        } else {
            cipher.encrypt((&nonce).into(), bytes)
        }
        .map_err(|_| {
            anyhow::anyhow!("crypt block authentication failed: wrong password or damaged data")
        })
    }
}
pub fn plaintext_size(size: u64) -> Result<u64> {
    ensure!(size >= HEADER, "encrypted file is shorter than its header");
    let payload = size - HEADER;
    let blocks = payload / ENCRYPTED_BLOCK;
    let rest = payload % ENCRYPTED_BLOCK;
    ensure!(rest == 0 || rest > 16, "truncated encrypted block");
    Ok(blocks * BLOCK + rest.saturating_sub(16))
}
fn split_ext(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(i) if i > 0 => (&name[..i], &name[i..]),
        _ => (name, ""),
    }
}
fn split_version(name: &str) -> (String, String) {
    let (base, ext) = split_ext(name);
    if base.len() >= 23 {
        let n = base.len() - 23;
        if base.is_char_boundary(n) {
            let version = &base[n..];
            if chrono::NaiveDateTime::parse_from_str(version, "-v%Y-%m-%d-%H%M%S-%3f").is_ok()
                && version.get(17..19).is_some_and(|s| s < "60")
            {
                return (format!("{}{ext}", &base[..n]), version.into());
            }
        }
    }
    (name.into(), String::new())
}
fn add_version(name: &str, version: &str) -> String {
    let (base, ext) = split_ext(name);
    format!("{base}{version}{ext}")
}
