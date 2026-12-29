//! Change the geometries of a layer with SQL, as other tools do, and compare
//! the two ways of building its spatial index: the triggers, which call
//! `ST_MinX()` etc. and leave the rest to SQLite, and the bulk build of
//! `src/rtree.rs`. Both must give the same index.
//!
//! The geometries can be any bytes, so this also covers the parser.

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use rusqlite::{Connection, MAIN_DB};
use rusqlite_gpkg::{DimensionSpec, GeometryTypeSpec, Gpkg, register_spatial_functions};
use std::sync::LazyLock;

#[derive(Arbitrary, Debug)]
enum Change<'a> {
    Insert(Blob<'a>),
    /// The ids are small so that they often hit an existing row.
    Update(u8, Blob<'a>),
    UpdateId(u8, u8),
    Delete(u8),
}

#[derive(Arbitrary, Debug)]
enum Blob<'a> {
    Null,
    Raw(&'a [u8]),
    /// A valid line string, which random bytes seldom are.
    LineString([(f64, f64); 2]),
}

impl Blob<'_> {
    fn into_bytes(self) -> Option<Vec<u8>> {
        match self {
            Blob::Null => None,
            Blob::Raw(bytes) => Some(bytes.to_vec()),
            Blob::LineString(coords) => {
                // Little endian, no envelope, and the SRS id 0
                let mut bytes = b"GP\x00\x01\x00\x00\x00\x00".to_vec();
                // Little endian, and the type of a line string
                bytes.extend_from_slice(&[1, 2, 0, 0, 0]);
                bytes.extend_from_slice(&(coords.len() as u32).to_le_bytes());
                for (x, y) in coords {
                    bytes.extend_from_slice(&x.to_le_bytes());
                    bytes.extend_from_slice(&y.to_le_bytes());
                }
                Some(bytes)
            }
        }
    }
}

/// A GeoPackage that has a layer of points.
static POINT_LAYER: LazyLock<Vec<u8>> = LazyLock::new(|| {
    // The size of a node of an R-tree follows the size of a page. With small
    // pages, a node has room for 18 entries instead of 51, so a few features
    // make a tree of several nodes.
    //
    // The size of a page can't be changed for a database in memory, so this
    // needs a file. It is not used after this.
    let path = std::env::temp_dir().join(format!("geometry_blob_{}.gpkg", std::process::id()));
    Connection::open(&path)
        .unwrap()
        .execute_batch("PRAGMA page_size = 512; VACUUM;")
        .unwrap();
    let gpkg = Gpkg::open(&path).unwrap();

    let layer = gpkg
        .create_layer(
            "layer",
            "geom",
            GeometryTypeSpec::Any,
            // Z and M are optional.
            DimensionSpec::from_zm(2, 2).unwrap(),
            4326,
            &[],
        )
        .unwrap();
    for i in 0..40 {
        let point = geo_types::Point::new(f64::from(i % 7), f64::from(i % 11));
        layer.insert(point, []).unwrap();
    }

    let bytes = gpkg.to_bytes().unwrap();
    drop((layer, gpkg));
    std::fs::remove_file(&path).unwrap();

    let node_count: i64 = open(&bytes)
        .query_row("SELECT COUNT(*) FROM rtree_layer_geom_node", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert!(node_count > 1, "the R-tree has only one node");
    bytes
});

fn open(bytes: &[u8]) -> Connection {
    let mut conn = Connection::open_in_memory().unwrap();
    conn.deserialize_read_exact(MAIN_DB, bytes, bytes.len(), false)
        .unwrap();
    register_spatial_functions(&conn).unwrap();
    conn
}

/// Check that the index is consistent in itself, and return its entries.
fn index_entries(conn: &Connection) -> Vec<(i64, [f64; 4])> {
    let check: String = conn
        .query_row("SELECT rtreecheck('rtree_layer_geom')", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(check, "ok");

    conn.prepare("SELECT id, minx, maxx, miny, maxy FROM rtree_layer_geom ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                [row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?],
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fuzz_target!(|changes: Vec<Change>| {
    let mut conn = open(&POINT_LAYER);
    for change in changes {
        // The triggers reject what is not a geometry, which leaves the layer
        // as it was.
        let _ = match change {
            Change::Insert(blob) => {
                conn.execute("INSERT INTO layer (geom) VALUES (?1)", [blob.into_bytes()])
            }
            Change::Update(id, blob) => conn.execute(
                "UPDATE layer SET geom = ?2 WHERE fid = ?1",
                (id, blob.into_bytes()),
            ),
            Change::UpdateId(from, to) => {
                conn.execute("UPDATE layer SET fid = ?2 WHERE fid = ?1", (from, to))
            }
            Change::Delete(id) => conn.execute("DELETE FROM layer WHERE fid = ?1", [id]),
        };
    }
    let by_triggers = index_entries(&conn);

    let gpkg = Gpkg::from_bytes(&*conn.serialize(MAIN_DB).unwrap()).unwrap();
    let layer = gpkg.get_layer("layer").unwrap();
    layer.rebuild_spatial_index().unwrap();
    let by_bulk_build = index_entries(&open(&gpkg.to_bytes().unwrap()));

    assert_eq!(by_triggers, by_bulk_build);

    // Write what was read. Some geometries can be read but not written, but
    // what was written once must survive being read and written again.
    let original_count = layer.feature_count().unwrap() as usize;
    let written = layer
        .bulk_write(|| {
            for original in layer.features()? {
                if let Ok(geometry) = original.geometry() {
                    let _ = layer.insert(&geometry, []);
                }
            }
            let written = layer.features()?.split_off(original_count);
            for feature in &written {
                layer.insert(&feature.geometry()?, [])?;
            }
            Ok(written)
        })
        .unwrap();
    let rewritten = layer
        .features()
        .unwrap()
        .split_off(original_count + written.len());
    assert_eq!(written.len(), rewritten.len());
    for (a, b) in written.iter().zip(&rewritten) {
        assert_eq!(a.geometry().unwrap().buf(), b.geometry().unwrap().buf());
    }
});
