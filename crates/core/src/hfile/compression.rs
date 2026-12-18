/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
//! Compression codec support for HFile blocks.

use crate::hfile::error::{HFileError, Result};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use std::borrow::Cow;
use std::io::{Read, Write};

/// The most bytes one byte of deflate data can inflate to.
const MAX_DEFLATE_RATIO: usize = 1032;

/// The most bytes reserved before inflating; a larger block grows as it inflates.
const MAX_RESERVED_INFLATE: usize = 1024 * 1024;

/// How much to reserve for inflating `compressed_len` bytes that are said to
/// hold `uncompressed_size`. The size comes from the file, so it is trusted only
/// as far as that much compressed data can inflate to, and up to a fixed cap.
pub(crate) fn inflated_capacity(uncompressed_size: usize, compressed_len: usize) -> usize {
    uncompressed_size
        .min(compressed_len.saturating_mul(MAX_DEFLATE_RATIO))
        .min(MAX_RESERVED_INFLATE)
}

/// Compression codec IDs used in HFile.
/// These IDs are stored in the HFile trailer and must not change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompressionCodec {
    /// LZO compression (ID: 0)
    Lzo = 0,
    /// GZIP compression (ID: 1)
    Gzip = 1,
    /// No compression (ID: 2)
    #[default]
    None = 2,
    /// Snappy compression (ID: 3)
    Snappy = 3,
    /// LZ4 compression (ID: 4)
    Lz4 = 4,
    /// BZIP2 compression (ID: 5)
    Bzip2 = 5,
    /// ZSTD compression (ID: 6)
    Zstd = 6,
}

impl CompressionCodec {
    pub(crate) fn compress<'a>(&self, data: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        match self {
            Self::None => Ok(Cow::Borrowed(data)),
            Self::Gzip => {
                let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
                encoder.write_all(data)?;
                Ok(Cow::Owned(encoder.finish()?))
            }
            _ => Err(HFileError::UnsupportedCompression(*self as u32)),
        }
    }

    /// Decode compression codec from ID stored in HFile.
    pub fn from_id(id: u32) -> Result<Self> {
        match id {
            0 => Ok(CompressionCodec::Lzo),
            1 => Ok(CompressionCodec::Gzip),
            2 => Ok(CompressionCodec::None),
            3 => Ok(CompressionCodec::Snappy),
            4 => Ok(CompressionCodec::Lz4),
            5 => Ok(CompressionCodec::Bzip2),
            6 => Ok(CompressionCodec::Zstd),
            _ => Err(HFileError::UnsupportedCompression(id)),
        }
    }

    /// Decompress data using this codec.
    ///
    /// # Arguments
    /// * `compressed_data` - The compressed data bytes
    /// * `uncompressed_size` - Expected size of uncompressed data
    ///
    /// # Returns
    /// Decompressed data as a byte vector
    pub fn decompress(&self, compressed_data: &[u8], uncompressed_size: usize) -> Result<Vec<u8>> {
        match self {
            CompressionCodec::None => Ok(compressed_data.to_vec()),
            CompressionCodec::Gzip => {
                let mut decoder = GzDecoder::new(compressed_data);
                let capacity = inflated_capacity(uncompressed_size, compressed_data.len());
                let mut decompressed = Vec::with_capacity(capacity);
                decoder.read_to_end(&mut decompressed).map_err(|e| {
                    HFileError::DecompressionError(format!("GZIP decompression failed: {e}"))
                })?;
                Ok(decompressed)
            }
            CompressionCodec::Lzo => Err(HFileError::DecompressionError(
                "LZO compression not yet supported".to_string(),
            )),
            CompressionCodec::Snappy => Err(HFileError::DecompressionError(
                "Snappy compression not yet supported".to_string(),
            )),
            CompressionCodec::Lz4 => Err(HFileError::DecompressionError(
                "LZ4 compression not yet supported".to_string(),
            )),
            CompressionCodec::Bzip2 => Err(HFileError::DecompressionError(
                "BZIP2 compression not yet supported".to_string(),
            )),
            CompressionCodec::Zstd => Err(HFileError::DecompressionError(
                "ZSTD compression not yet supported".to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    #[test]
    fn test_inflated_capacity_is_bounded_by_the_data_and_a_fixed_cap() {
        assert_eq!(inflated_capacity(100, 10), 100);
        assert_eq!(inflated_capacity(usize::MAX, 10), 10 * MAX_DEFLATE_RATIO);
        // A 2 MiB block that claims a near-2 GiB size reserves only the cap.
        assert_eq!(
            inflated_capacity(i32::MAX as usize, 2 * 1024 * 1024),
            MAX_RESERVED_INFLATE
        );
    }

    #[test]
    fn test_from_id_maps_known_codec_ids() -> Result<()> {
        assert_eq!(CompressionCodec::from_id(0)?, CompressionCodec::Lzo);
        assert_eq!(CompressionCodec::from_id(1)?, CompressionCodec::Gzip);
        assert_eq!(CompressionCodec::from_id(2)?, CompressionCodec::None);
        assert_eq!(CompressionCodec::from_id(3)?, CompressionCodec::Snappy);
        assert_eq!(CompressionCodec::from_id(4)?, CompressionCodec::Lz4);
        assert_eq!(CompressionCodec::from_id(5)?, CompressionCodec::Bzip2);
        assert_eq!(CompressionCodec::from_id(6)?, CompressionCodec::Zstd);
        Ok(())
    }

    #[test]
    fn test_from_id_rejects_unknown_codec_id() {
        let err = CompressionCodec::from_id(42).unwrap_err();
        assert!(matches!(err, HFileError::UnsupportedCompression(42)));
    }

    #[test]
    fn test_decompress_none_returns_input_bytes() -> Result<()> {
        let input = b"uncompressed hfile block";
        let output = CompressionCodec::None.decompress(input, input.len())?;
        assert_eq!(output, input);
        Ok(())
    }

    #[test]
    fn test_decompress_gzip_decodes_payload() -> Result<()> {
        let input = b"gzip-compressed hfile block";
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(input)?;
        let compressed = encoder.finish()?;

        let output = CompressionCodec::Gzip.decompress(&compressed, input.len())?;
        assert_eq!(output, input);
        Ok(())
    }

    #[test]
    fn test_decompress_gzip_rejects_invalid_payload() {
        let err = CompressionCodec::Gzip
            .decompress(b"not gzip data", 0)
            .unwrap_err();
        assert!(matches!(err, HFileError::DecompressionError(message) if message.contains("GZIP")));
    }

    #[test]
    fn test_decompress_unsupported_codecs_return_errors() {
        for codec in [
            CompressionCodec::Lzo,
            CompressionCodec::Snappy,
            CompressionCodec::Lz4,
            CompressionCodec::Bzip2,
            CompressionCodec::Zstd,
        ] {
            let err = codec.decompress(b"compressed", 0).unwrap_err();
            assert!(
                matches!(err, HFileError::DecompressionError(message) if message.contains("not yet supported"))
            );
        }
    }
}
