use crate::types::TileFormat;
use std::fmt;

/// A single tile read from a [`crate::GpkgTilePyramid`].
///
/// Wraps the encoded image bytes (PNG, JPEG, or WebP) with helpers to inspect
/// its format, MIME type, and pixel dimensions without decoding the image.
#[derive(Clone, PartialEq, Eq)]
pub struct GpkgTile {
    pub(super) data: Vec<u8>,
}

impl GpkgTile {
    /// Detect the image format from the first bytes of the tile data.
    pub fn format(&self) -> Option<TileFormat> {
        TileFormat::detect(&self.data)
    }

    /// Return the GeoPackage MIME type of the detected image format, if
    /// recognized.
    pub fn mime_type(&self) -> Option<&'static str> {
        self.format().map(TileFormat::mime_type)
    }

    /// Read the pixel dimensions `(width, height)` from the image header
    /// without decoding the image.
    ///
    /// Returns `None` if the format is unrecognized, unsupported, or the header
    /// is truncated or malformed.
    pub fn dimensions(&self) -> Option<(u32, u32)> {
        self.format()?.image_size(&self.data)
    }

    /// Return the encoded image bytes.
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// Consume the tile and return the underlying encoded image bytes without
    /// copying.
    pub fn into_bytes(self) -> Vec<u8> {
        self.data
    }
}

impl AsRef<[u8]> for GpkgTile {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl From<GpkgTile> for Vec<u8> {
    fn from(tile: GpkgTile) -> Self {
        tile.data
    }
}

impl fmt::Debug for GpkgTile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GpkgTile")
            .field("format", &self.format())
            .field("data_len", &self.data.len())
            .finish()
    }
}
