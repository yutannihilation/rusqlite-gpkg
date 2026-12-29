//! Read a damaged GeoPackage. Nothing here may panic, whatever the file has:
//! every problem must be an `Err`.
//!
//! The input is not the file itself but the changes to make to a valid one.
//! Random bytes are hardly ever a database that SQLite opens, and the inputs
//! stay small this way.

#![no_main]

use arbitrary::Arbitrary;
use geo_types::{Geometry, GeometryCollection, line_string, point, polygon};
use libfuzzer_sys::fuzz_target;
use rusqlite_gpkg::{
    ColumnSpec, ColumnType, DimensionSpec, GeometryTypeSpec, Gpkg, Result, TileMatrixSet, params,
};
use std::sync::LazyLock;

#[derive(Arbitrary, Debug)]
struct Input<'a> {
    /// The bytes to overwrite, and where. The offsets wrap around.
    patches: Vec<(u32, &'a [u8])>,
    /// Cut the file at this offset.
    truncate_at: Option<u32>,
}

/// A small GeoPackage that has all the kinds of content.
static VALID_GPKG: LazyLock<Vec<u8>> = LazyLock::new(|| valid_gpkg().expect("a valid GeoPackage"));

fn valid_gpkg() -> Result<Vec<u8>> {
    let columns: Vec<ColumnSpec> = [
        ("int", ColumnType::Integer),
        ("double", ColumnType::Double),
        ("text", ColumnType::Varchar),
        ("bool", ColumnType::Boolean),
        ("blob", ColumnType::Blob),
        ("date", ColumnType::Date),
        ("datetime", ColumnType::Datetime),
    ]
    .map(|(name, column_type)| ColumnSpec {
        name: name.to_string(),
        column_type,
    })
    .into();

    let gpkg = Gpkg::open_in_memory()?;

    let layer = gpkg.create_layer(
        "layer",
        "geom",
        GeometryTypeSpec::Any,
        DimensionSpec::xy(),
        4326,
        &columns,
    )?;
    let table = gpkg.create_attribute_table("attributes", &columns)?;
    for i in 0..3_i64 {
        let properties = params![
            i,
            0.5,
            "text",
            true,
            vec![0_u8, 1],
            "2024-01-01",
            "2024-01-01T00:00:00.000Z",
        ];
        let geometry = match i {
            0 => Some(Geometry::from(point!(x: 1., y: 2.))),
            1 => Some(Geometry::GeometryCollection(GeometryCollection::from(
                vec![
                    Geometry::from(line_string![(x: 0., y: 1.), (x: 2., y: 3.)]),
                    Geometry::from(polygon![(x: 0., y: 0.), (x: 1., y: 0.), (x: 1., y: 1.)]),
                ],
            ))),
            _ => None,
        };
        layer.insert(geometry, properties)?;
        table.insert(properties)?;
    }

    let tile_matrix_set =
        TileMatrixSet::for_raster(4326, [139.0, 35.0, 140.0, 36.0], (512, 512), 256)?;
    let pyramid = gpkg.create_tile_pyramid("tiles", &tile_matrix_set)?;
    // Only the header of the image is read.
    let mut png = b"\x89PNG\r\n\x1a\n\0\0\0\x0dIHDR".to_vec();
    png.extend_from_slice(&256_u32.to_be_bytes());
    png.extend_from_slice(&256_u32.to_be_bytes());
    png.extend_from_slice(&[8, 6, 0, 0, 0]);
    pyramid.put_tile(1, 0, 0, &png)?;

    gpkg.to_bytes()
}

fn read_layers(gpkg: &Gpkg) -> Result<()> {
    for name in gpkg.list_layers()? {
        let Ok(layer) = gpkg.get_layer(&name) else {
            continue;
        };
        let _ = layer.feature_count();
        // This visits all the coordinates.
        let _ = layer.extent();
        let _ = layer.features_in_bbox([0., 0., 1., 1.]);
        if let Ok(batches) = layer.features_batch(2) {
            // FIXME: the iterator never ends if the primary keys are not in
            // order, which a damaged file can have: the next batch, i.e. the
            // rows after the last key, is then the same batch again. Remove
            // the limit when this is fixed.
            for features in batches.take(100).flatten() {
                for feature in features {
                    let _ = feature.geometry();
                }
            }
        }
        let _ = layer.for_each_feature(|feature| {
            let _ = feature.geometry();
            for value in feature.properties() {
                let _ = value;
            }
            Ok(())
        });
    }
    Ok(())
}

fn read_attribute_tables(gpkg: &Gpkg) -> Result<()> {
    for name in gpkg.list_attribute_tables()? {
        if let Ok(table) = gpkg.get_attribute_table(&name) {
            let _ = table.rows();
        }
    }
    Ok(())
}

fn read_tile_pyramids(gpkg: &Gpkg) -> Result<()> {
    for name in gpkg.list_tile_pyramids()? {
        let Ok(pyramid) = gpkg.get_tile_pyramid(&name) else {
            continue;
        };
        let _ = pyramid.extent();
        for matrix in &pyramid.tile_matrix_set().matrices {
            let zoom_level = matrix.zoom_level;
            for (column, row) in pyramid.tile_indices(zoom_level).unwrap_or_default() {
                let _ = pyramid.tile_bounds(zoom_level, column, row);
                if let Ok(Some(tile)) = pyramid.tile(zoom_level, column, row) {
                    let _ = (tile.format(), tile.dimensions());
                }
            }
        }
    }
    Ok(())
}

fuzz_target!(|input: Input| {
    let mut bytes = VALID_GPKG.clone();
    let len = bytes.len();
    for (offset, patch) in input.patches {
        let start = offset as usize % len;
        let patch = &patch[..patch.len().min(len - start)];
        bytes[start..start + patch.len()].copy_from_slice(patch);
    }
    if let Some(len) = input.truncate_at {
        bytes.truncate(len as usize);
    }

    // An error ends only the part that it is about.
    if let Ok(gpkg) = Gpkg::from_bytes(&bytes) {
        let _ = read_layers(&gpkg);
        let _ = read_attribute_tables(&gpkg);
        let _ = read_tile_pyramids(&gpkg);
    }
});
