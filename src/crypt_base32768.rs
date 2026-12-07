//! Max-Sum/base32768 SafeEncoding, pinned by Rclone v1.76.0.
//! Alphabet copyright 2019 Max Sum (MIT); see licenses/base32768-LICENSE.
use anyhow::{Result, ensure};
use std::sync::LazyLock;
static TABLE: LazyLock<Vec<u32>> = LazyLock::new(|| {
    let mut table = include_str!("crypt_alphabet.txt")
        .chars()
        .map(u32::from)
        .collect::<Vec<_>>();
    table.sort_unstable();
    assert_eq!(table.len(), 1028);
    table
});
fn symbol(value: u32, bits: u32) -> char {
    let index = (value >> 5) as usize + if bits == 15 { 4 } else { 0 };
    char::from_u32(TABLE[index] + (value & 31)).expect("safe BMP alphabet")
}
pub fn encode(input: &[u8]) -> String {
    let mut out = String::new();
    let mut buffer = 0u32;
    let mut bits = 0u32;
    for byte in input {
        buffer = (buffer << 8) | u32::from(*byte);
        bits += 8;
        if bits >= 15 {
            bits -= 15;
            out.push(symbol(buffer >> bits, 15));
            buffer &= (1 << bits) - 1;
        }
    }
    if bits > 0 {
        let width = if bits <= 7 { 7 } else { 15 };
        let padding = width - bits;
        out.push(symbol((buffer << padding) | ((1 << padding) - 1), width));
    }
    out
}
pub fn decode(input: &str) -> Result<Vec<u8>> {
    let chars = input
        .chars()
        .filter(|c| !matches!(c, '\r' | '\n'))
        .collect::<Vec<_>>();
    let mut out = Vec::new();
    let mut buffer = 0u32;
    let mut bits = 0;
    for (position, c) in chars.iter().enumerate() {
        let c = u32::from(*c);
        let index = TABLE
            .binary_search(&(c & !31))
            .map_err(|_| anyhow::anyhow!("invalid base32768 character"))?;
        let (value, width) = if index < 4 {
            ensure!(
                position + 1 == chars.len(),
                "base32768 trailing symbol is not final"
            );
            (index as u32 * 32 + (c & 31), 7)
        } else {
            ((index as u32 - 4) * 32 + (c & 31), 15)
        };
        buffer = (buffer << width) | value;
        bits += width;
        while bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
            buffer &= (1 << bits) - 1;
        }
    }
    ensure!(buffer == (1 << bits) - 1, "invalid base32768 padding");
    Ok(out)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn alphabet_padding_and_all_residue_lengths() -> Result<()> {
        assert_eq!(encode(b"Hello"), "䩲腻㐿");
        for n in 0..=128 {
            let input = (0..n)
                .map(|i| ((i * 17 + 9) % 256) as u8)
                .collect::<Vec<_>>();
            assert_eq!(decode(&encode(&input))?, input);
        }
        assert!(decode("ascii").is_err());
        assert!(decode("ƀƀ").is_err());
        Ok(())
    }
}
