#[cfg(feature = "image")]
use crate::error::{GpkgError, Result};
use crate::types::TileFormat;
use std::fmt;

/// A single tile read from a [`crate::GpkgTilePyramid`].
///
/// Wraps the encoded image bytes (PNG, JPEG, or WebP) with helpers to inspect
/// its format, MIME type, and pixel dimensions without decoding the image.
/// Enable the `image` feature to decode tiles into `image::DynamicImage` via
/// `GpkgTile::decode()`.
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

    /// Decode the tile's encoded image bytes into an [`image::DynamicImage`].
    ///
    /// Supports PNG, JPEG, and WebP tiles. Returns
    /// [`GpkgError::UnsupportedTileFormat`] if the data is TIFF or not a
    /// recognized format, or [`GpkgError::Image`] if decoding fails.
    ///
    /// Example:
    /// ```no_run
    /// # #[cfg(feature = "image")]
    /// # fn main() -> rusqlite_gpkg::Result<()> {
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let pyramid = gpkg.get_tile_pyramid("imagery")?;
    /// if let Some(tile) = pyramid.tile(0, 0, 0)? {
    ///     let _img = tile.decode()?;
    /// }
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "image"))]
    /// # fn main() {}
    /// ```
    #[cfg(feature = "image")]
    #[cfg_attr(docsrs, doc(cfg(feature = "image")))]
    pub fn decode(&self) -> Result<image::DynamicImage> {
        decode_tile_bytes(&self.data)
    }
}

#[cfg(feature = "image")]
pub(super) fn decode_tile_bytes(data: &[u8]) -> Result<image::DynamicImage> {
    let format = match TileFormat::detect(data) {
        Some(TileFormat::Png) => image::ImageFormat::Png,
        Some(TileFormat::Jpeg) => image::ImageFormat::Jpeg,
        Some(TileFormat::Webp) => image::ImageFormat::WebP,
        format @ (Some(TileFormat::Tiff) | None) => {
            return Err(GpkgError::UnsupportedTileFormat { format });
        }
    };
    Ok(image::load_from_memory_with_format(data, format)?)
}

#[cfg(feature = "image")]
#[cfg_attr(docsrs, doc(cfg(feature = "image")))]
impl TryFrom<&GpkgTile> for image::DynamicImage {
    type Error = GpkgError;

    fn try_from(tile: &GpkgTile) -> Result<Self> {
        tile.decode()
    }
}

#[cfg(feature = "image")]
#[cfg_attr(docsrs, doc(cfg(feature = "image")))]
impl TryFrom<GpkgTile> for image::DynamicImage {
    type Error = GpkgError;

    fn try_from(tile: GpkgTile) -> Result<Self> {
        tile.decode()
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
