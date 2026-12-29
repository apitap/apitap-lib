//! Tier 1 MySQL binlog text-column charset decoding (`ascii`, `utf8`/`utf8mb3`,
//! `utf8mb4`, `latin1`) with zero extra crate dependencies.
//!
//! MySQL's `latin1` is Windows-1252 (`strings/ctype-latin1.cc`), NOT plain
//! ISO-8859-1, and preserves the 5 undefined cp1252 bytes (`0x81`, `0x8D`,
//! `0x8F`, `0x90`, `0x9D`) as C1 control codepoints `U+0081`, `U+008D`,
//! `U+008F`, `U+0090`, `U+009D` rather than `U+FFFD`.

use crate::error::{Error, Result};

/// Binlog text-column charset class carried on `ColDef` and `TableSchema`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ColCharset {
    /// Binary/raw byte column (`BLOB`, `BINARY`, `VARBINARY`, `BIT`,
    /// `GEOMETRY`), `ENUM`/`SET` (decoded via UTF-8 catalog labels), `JSON`,
    /// numeric, or temporal column — bytes are never transcoded here.
    #[default]
    RawBytes,
    /// `utf8` / `utf8mb3` / `utf8mb4` — validated as strict UTF-8.
    Utf8,
    /// `ascii` — validated as strict 7-bit ASCII (`<= 0x7F`).
    Ascii,
    /// MySQL `latin1` (cp1252 + 5 C1 controls) — transcoded to UTF-8.
    Latin1,
}

impl ColCharset {
    /// Returns `true` when raw binlog bytes cannot be passed straight through
    /// as UTF-8 (`BinlogRawPlan` and `mypar` fast paths must be disabled).
    #[inline]
    pub(crate) const fn needs_binlog_decode(self) -> bool {
        matches!(self, Self::Latin1 | Self::Ascii)
    }

    /// Compact single-character signature code persisted in `MyColState.cs`.
    #[inline]
    pub(crate) const fn code(self) -> char {
        match self {
            Self::RawBytes => '-',
            Self::Utf8 => 'u',
            Self::Ascii => 'a',
            Self::Latin1 => 'l',
        }
    }
}

/// Exact mapping of MySQL `latin1` bytes `0x80..=0xFF` to Unicode codepoints,
/// matching `strings/ctype-latin1.cc` (`cp1252`, keeping undefined slots
/// `0x81`, `0x8D`, `0x8F`, `0x90`, `0x9D` as C1 control codepoints).
pub(crate) const LATIN1_UPPER_TO_UNICODE: [u16; 128] = [
    // 0x80..=0x87
    0x20AC, 0x0081, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021,
    // 0x88..=0x8F
    0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0x008D, 0x017D, 0x008F,
    // 0x90..=0x97
    0x0090, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
    // 0x98..=0x9F
    0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x009D, 0x017E, 0x0178,
    // 0xA0..=0xA7
    0x00A0, 0x00A1, 0x00A2, 0x00A3, 0x00A4, 0x00A5, 0x00A6, 0x00A7,
    // 0xA8..=0xAF
    0x00A8, 0x00A9, 0x00AA, 0x00AB, 0x00AC, 0x00AD, 0x00AE, 0x00AF,
    // 0xB0..=0xB7
    0x00B0, 0x00B1, 0x00B2, 0x00B3, 0x00B4, 0x00B5, 0x00B6, 0x00B7,
    // 0xB8..=0xBF
    0x00B8, 0x00B9, 0x00BA, 0x00BB, 0x00BC, 0x00BD, 0x00BE, 0x00BF,
    // 0xC0..=0xC7
    0x00C0, 0x00C1, 0x00C2, 0x00C3, 0x00C4, 0x00C5, 0x00C6, 0x00C7,
    // 0xC8..=0xCF
    0x00C8, 0x00C9, 0x00CA, 0x00CB, 0x00CC, 0x00CD, 0x00CE, 0x00CF,
    // 0xD0..=0xD7
    0x00D0, 0x00D1, 0x00D2, 0x00D3, 0x00D4, 0x00D5, 0x00D6, 0x00D7,
    // 0xD8..=0xDF
    0x00D8, 0x00D9, 0x00DA, 0x00DB, 0x00DC, 0x00DD, 0x00DE, 0x00DF,
    // 0xE0..=0xE7
    0x00E0, 0x00E1, 0x00E2, 0x00E3, 0x00E4, 0x00E5, 0x00E6, 0x00E7,
    // 0xE8..=0xEF
    0x00E8, 0x00E9, 0x00EA, 0x00EB, 0x00EC, 0x00ED, 0x00EE, 0x00EF,
    // 0xF0..=0xF7
    0x00F0, 0x00F1, 0x00F2, 0x00F3, 0x00F4, 0x00F5, 0x00F6, 0x00F7,
    // 0xF8..=0xFF
    0x00F8, 0x00F9, 0x00FA, 0x00FB, 0x00FC, 0x00FD, 0x00FE, 0x00FF,
];

/// Map a MySQL `CHARACTER_SET_NAME` to its Tier 1 [`ColCharset`], or `None`
/// if unsupported.
pub(crate) fn charset_from_name(name: &str) -> Option<ColCharset> {
    match name.to_ascii_lowercase().as_str() {
        "binary" => Some(ColCharset::RawBytes),
        "ascii" => Some(ColCharset::Ascii),
        "utf8" | "utf8mb3" | "utf8mb4" => Some(ColCharset::Utf8),
        "latin1" => Some(ColCharset::Latin1),
        _ => None,
    }
}

/// Static fast-path mapping from MySQL/MariaDB collation ID to Tier 1
/// [`ColCharset`].
///
/// Collation IDs `248..=254` are intentionally excluded because `248..=250`
/// belong to `gb18030`. Unknown IDs return `None` so the session resolves them
/// once through `information_schema.collations` and rejects unsupported
/// charsets naming both column and charset.
pub(crate) fn collation_id_to_charset(id: u32) -> Option<ColCharset> {
    match id {
        63 => Some(ColCharset::RawBytes),
        11 | 65 => Some(ColCharset::Ascii),
        5 | 8 | 15 | 31 | 47 | 48 | 49 | 94 => Some(ColCharset::Latin1),
        33 | 76 | 83 | 192..=215 | 223 => Some(ColCharset::Utf8),
        45 | 46 | 224..=247 | 255..=335 => Some(ColCharset::Utf8),
        _ => None,
    }
}

/// Validate or transcode one raw binlog string cell into UTF-8 bytes in `out`.
pub(crate) fn decode_text_into(
    raw: &[u8],
    charset: ColCharset,
    col_name: Option<&str>,
    out: &mut Vec<u8>,
) -> Result<()> {
    match charset {
        ColCharset::RawBytes => {
            out.extend_from_slice(raw);
            Ok(())
        }
        ColCharset::Ascii => {
            if let Some(&b) = raw.iter().find(|&&b| b >= 0x80) {
                return Err(Error::Transfer(format!(
                    "mysql binlog: column '{}' (charset ascii) contains non-ASCII byte {b:#04x}",
                    col_name.unwrap_or("?")
                )));
            }
            out.extend_from_slice(raw);
            Ok(())
        }
        ColCharset::Utf8 => {
            if std::str::from_utf8(raw).is_err() {
                return Err(Error::Transfer(format!(
                    "mysql binlog: column '{}' (charset utf8/utf8mb4) contains invalid UTF-8 bytes",
                    col_name.unwrap_or("?")
                )));
            }
            out.extend_from_slice(raw);
            Ok(())
        }
        ColCharset::Latin1 => {
            if raw.is_ascii() {
                out.extend_from_slice(raw);
                return Ok(());
            }
            out.reserve(raw.len());
            let mut buf = [0u8; 4];
            for &b in raw {
                if b < 0x80 {
                    out.push(b);
                } else {
                    let cp = LATIN1_UPPER_TO_UNICODE[(b - 0x80) as usize];
                    let ch = char::from_u32(u32::from(cp))
                        .expect("LATIN1_UPPER_TO_UNICODE holds valid Unicode scalar values");
                    out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latin1_all_256_bytes_match_mysql_cp1252_including_c1_controls() {
        let mut raw = Vec::with_capacity(256);
        for b in 0u8..=255 {
            raw.push(b);
        }
        let mut out = Vec::new();
        decode_text_into(&raw, ColCharset::Latin1, Some("note"), &mut out).unwrap();
        let decoded = std::str::from_utf8(&out).expect("must emit valid UTF-8");
        let chars: Vec<char> = decoded.chars().collect();
        assert_eq!(chars.len(), 256);

        // 0x00..=0x7F identity
        for b in 0u8..=0x7F {
            assert_eq!(chars[b as usize], b as char, "byte {b:#04x}");
        }
        // Key cp1252 mappings + the 5 preserved C1 control codepoints
        let specials: &[(u8, char)] = &[
            (0x80, '\u{20AC}'), // €
            (0x81, '\u{0081}'), // C1 control (NOT U+FFFD)
            (0x82, '\u{201A}'), // ‚
            (0x83, '\u{0192}'), // ƒ
            (0x84, '\u{201E}'), // „
            (0x85, '\u{2026}'), // …
            (0x86, '\u{2020}'), // †
            (0x87, '\u{2021}'), // ‡
            (0x88, '\u{02C6}'), // ˆ
            (0x89, '\u{2030}'), // ‰
            (0x8A, '\u{0160}'), // Š
            (0x8B, '\u{2039}'), // ‹
            (0x8C, '\u{0152}'), // Œ
            (0x8D, '\u{008D}'), // C1 control (NOT U+FFFD)
            (0x8E, '\u{017D}'), // Ž
            (0x8F, '\u{008F}'), // C1 control (NOT U+FFFD)
            (0x90, '\u{0090}'), // C1 control (NOT U+FFFD)
            (0x91, '\u{2018}'), // ‘
            (0x92, '\u{2019}'), // ’
            (0x93, '\u{201C}'), // “
            (0x94, '\u{201D}'), // ”
            (0x95, '\u{2022}'), // •
            (0x96, '\u{2013}'), // –
            (0x97, '\u{2014}'), // —
            (0x98, '\u{02DC}'), // ˜
            (0x99, '\u{2122}'), // ™
            (0x9A, '\u{0161}'), // š
            (0x9B, '\u{203A}'), // ›
            (0x9C, '\u{0153}'), // œ
            (0x9D, '\u{009D}'), // C1 control (NOT U+FFFD)
            (0x9E, '\u{017E}'), // ž
            (0x9F, '\u{0178}'), // Ÿ
        ];
        for &(b, want) in specials {
            assert_eq!(chars[b as usize], want, "byte {b:#04x}");
        }
        // 0xA0..=0xFF identity
        for b in 0xA0u8..=0xFF {
            let want = char::from_u32(u32::from(b)).unwrap();
            assert_eq!(chars[b as usize], want, "byte {b:#04x}");
        }
        assert_eq!(chars[0xE9], 'é');
        assert_eq!(chars[0xFF], 'ÿ');
        assert!(!chars.contains(&'\u{FFFD}'));
    }

    #[test]
    fn ascii_utf8_and_raw_bytes_validation() {
        let ascii_all: Vec<u8> = (0u8..=0x7F).collect();
        let mut out = Vec::new();
        decode_text_into(&ascii_all, ColCharset::Ascii, Some("code"), &mut out).unwrap();
        assert_eq!(out, ascii_all);

        for bad_b in [0x80u8, 0xFFu8] {
            let mut out = Vec::new();
            let err = decode_text_into(&[b'a', bad_b], ColCharset::Ascii, Some("code_col"), &mut out)
                .unwrap_err()
                .to_string();
            assert!(err.contains("code_col"), "{err}");
            assert!(err.contains("ascii"), "{err}");
        }

        let mut out = Vec::new();
        decode_text_into("café🎉".as_bytes(), ColCharset::Utf8, Some("name"), &mut out).unwrap();
        assert_eq!(out, "café🎉".as_bytes());

        for bad in [&[0xFF, 0xFE][..], &[0x80][..], &[0xC3][..]] {
            let mut out = Vec::new();
            let err = decode_text_into(bad, ColCharset::Utf8, Some("utf_col"), &mut out)
                .unwrap_err()
                .to_string();
            assert!(err.contains("utf_col"), "{err}");
        }

        let mut out = Vec::new();
        let raw = [0x80u8, 0x81, 0xFF, 0x00, 0xC3];
        decode_text_into(&raw, ColCharset::RawBytes, Some("blob_col"), &mut out).unwrap();
        assert_eq!(out, raw);
    }

    #[test]
    fn charset_names_and_collation_ids_match_tier1() {
        assert_eq!(charset_from_name("binary"), Some(ColCharset::RawBytes));
        assert_eq!(charset_from_name("ASCII"), Some(ColCharset::Ascii));
        assert_eq!(charset_from_name("utf8"), Some(ColCharset::Utf8));
        assert_eq!(charset_from_name("utf8mb3"), Some(ColCharset::Utf8));
        assert_eq!(charset_from_name("UTF8MB4"), Some(ColCharset::Utf8));
        assert_eq!(charset_from_name("latin1"), Some(ColCharset::Latin1));
        for unsupported in ["gbk", "sjis", "big5", "latin2", "cp1251", "utf16", "ucs2", "gb18030"] {
            assert_eq!(charset_from_name(unsupported), None, "{unsupported}");
        }

        assert_eq!(collation_id_to_charset(63), Some(ColCharset::RawBytes));
        for id in [11, 65] {
            assert_eq!(collation_id_to_charset(id), Some(ColCharset::Ascii), "id={id}");
        }
        for id in [5, 8, 15, 31, 47, 48, 49, 94] {
            assert_eq!(collation_id_to_charset(id), Some(ColCharset::Latin1), "id={id}");
        }
        for id in [33, 45, 46, 76, 83, 192, 215, 223, 224, 247, 255, 309, 335] {
            assert_eq!(collation_id_to_charset(id), Some(ColCharset::Utf8), "id={id}");
        }
        // Unsupported collations including gb18030 (248..=250) must return None.
        for id in [9, 13, 28, 51, 216, 222, 248, 249, 250, 254, 999] {
            assert_eq!(collation_id_to_charset(id), None, "id={id}");
        }

        assert!(ColCharset::Latin1.needs_binlog_decode());
        assert!(ColCharset::Ascii.needs_binlog_decode());
        assert!(!ColCharset::Utf8.needs_binlog_decode());
        assert!(!ColCharset::RawBytes.needs_binlog_decode());
    }
}
