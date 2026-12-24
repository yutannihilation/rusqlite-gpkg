use crate::error::Result;
use rusqlite::Connection;
use std::ops::Deref;

/// A transaction that can be nested, and is rolled back on drop unless
/// committed.
///
/// `Connection::unchecked_transaction()` fails if a transaction is already
/// active, and `Connection::savepoint()` needs `&mut Connection`, which is not
/// available because the connection is shared through `Rc`. So, this issues the
/// statements directly: `BEGIN` for the outermost transaction, and `SAVEPOINT`
/// for the ones inside it.
///
/// Nested transactions share a savepoint name; SQLite resolves it to the
/// innermost one. This relies on them being finished in the reverse order of
/// their creation, so this type must not be exposed to users.
pub(crate) struct Transaction<'a> {
    conn: &'a Connection,
    is_nested: bool,
    is_committed: bool,
}

impl<'a> Transaction<'a> {
    pub(crate) fn begin(conn: &'a Connection) -> Result<Self> {
        let is_nested = !conn.is_autocommit();
        if is_nested {
            conn.execute_batch("SAVEPOINT rusqlite_gpkg")?;
        } else {
            conn.execute_batch("BEGIN")?;
        }
        Ok(Self {
            conn,
            is_nested,
            is_committed: false,
        })
    }

    /// Commit the changes. If this fails, they are rolled back.
    pub(crate) fn commit(mut self) -> Result<()> {
        if self.is_nested {
            self.conn.execute_batch("RELEASE rusqlite_gpkg")?;
        } else {
            self.conn.execute_batch("COMMIT")?;
        }
        self.is_committed = true;
        Ok(())
    }
}

impl Deref for Transaction<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        // SQLite rolls back the whole transaction by itself on some errors
        // (e.g. a full disk). There is nothing left to roll back then.
        if self.is_committed || self.conn.is_autocommit() {
            return;
        }
        // An error can't be reported from here.
        let _ = if self.is_nested {
            self.conn
                .execute_batch("ROLLBACK TO rusqlite_gpkg; RELEASE rusqlite_gpkg")
        } else {
            self.conn.execute_batch("ROLLBACK")
        };
    }
}

#[cfg(test)]
mod tests {
    use crate::gpkg::Gpkg;
    use crate::types::{ColumnSpec, ColumnType, DimensionSpec, TileFormat, TileMatrixSet};
    use crate::{GeometryType, GpkgError, GpkgLayer, Result, params};
    use geo_types::Point;

    fn create_points(gpkg: &Gpkg, layer_name: &str) -> Result<GpkgLayer> {
        gpkg.create_layer(
            layer_name,
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            }],
        )
    }

    fn values(layer: &GpkgLayer) -> Result<Vec<i64>> {
        layer
            .features()?
            .iter()
            .map(|f| f.property("value").expect("value").try_into())
            .collect()
    }

    fn some_error() -> GpkgError {
        GpkgError::ReadOnly
    }

    #[test]
    fn transaction_commits_on_ok() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;

        let returned = gpkg.transaction(|| {
            layer.insert(Point::new(1.0, 2.0), params![1])?;
            layer.insert(Point::new(3.0, 4.0), params![2])?;
            assert!(!gpkg.conn.is_autocommit());
            Ok::<_, GpkgError>("ok")
        })?;

        assert_eq!(returned, "ok");
        assert!(gpkg.conn.is_autocommit());
        assert_eq!(values(&layer)?, vec![1, 2]);
        Ok(())
    }

    #[test]
    fn transaction_rolls_back_on_error() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;
        layer.insert(Point::new(0.0, 0.0), params![0])?;

        // An error type other than GpkgError can be used.
        let result: std::result::Result<(), Box<dyn std::error::Error>> = gpkg.transaction(|| {
            layer.insert(Point::new(1.0, 2.0), params![1])?;
            create_points(&gpkg, "other")?;
            Err("failed".into())
        });

        assert_eq!(result.unwrap_err().to_string(), "failed");
        assert!(gpkg.conn.is_autocommit());
        assert_eq!(values(&layer)?, vec![0]);
        assert_eq!(gpkg.list_layers()?, vec!["points"]);

        // The spatial index is rolled back, too.
        let indexed: i64 =
            gpkg.conn
                .query_row("SELECT count(*) FROM rtree_points_geom", [], |r| r.get(0))?;
        assert_eq!(indexed, 1);
        Ok(())
    }

    #[test]
    fn transaction_rolls_back_on_panic() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            gpkg.transaction(|| -> Result<()> {
                layer.insert(Point::new(1.0, 2.0), params![1])?;
                panic!("expected panic");
            })
        }));

        assert!(result.is_err());
        assert!(gpkg.conn.is_autocommit());
        assert_eq!(values(&layer)?, Vec::<i64>::new());
        Ok(())
    }

    #[test]
    fn nested_transaction_rolls_back_only_its_own_changes() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;

        gpkg.transaction(|| {
            layer.insert(Point::new(1.0, 1.0), params![1])?;
            gpkg.transaction(|| {
                layer.insert(Point::new(2.0, 2.0), params![2])?;
                let innermost: Result<()> = gpkg.transaction(|| {
                    layer.insert(Point::new(3.0, 3.0), params![3])?;
                    Err(some_error())
                });
                assert!(innermost.is_err());
                layer.insert(Point::new(4.0, 4.0), params![4])
            })?;
            let failed: Result<()> = gpkg.transaction(|| {
                layer.insert(Point::new(5.0, 5.0), params![5])?;
                Err(some_error())
            });
            assert!(failed.is_err());
            layer.insert(Point::new(6.0, 6.0), params![6])
        })?;

        assert!(gpkg.conn.is_autocommit());
        assert_eq!(values(&layer)?, vec![1, 2, 4, 6]);
        Ok(())
    }

    #[test]
    fn outer_transaction_rolls_back_finished_inner_one() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;

        let result: Result<()> = gpkg.transaction(|| {
            gpkg.transaction(|| layer.insert(Point::new(1.0, 1.0), params![1]))?;
            Err(some_error())
        });

        assert!(result.is_err());
        assert_eq!(values(&layer)?, Vec::<i64>::new());
        Ok(())
    }

    // These methods use a transaction internally.
    #[test]
    fn methods_with_own_transaction_work_in_transaction() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        create_points(&gpkg, "points")?;
        let extent = [139.0, 35.0, 140.0, 36.0];
        let tile_matrix_set = TileMatrixSet::for_raster(4326, extent, (256, 256), 256)?;
        // The header of a lossless WebP image of 256 x 256 pixels.
        let mut webp = b"RIFF\x12\x00\x00\x00WEBPVP8L\x05\x00\x00\x00\x2f".to_vec();
        webp.extend_from_slice(&(255u32 | (255 << 14)).to_le_bytes());
        webp.push(0);

        gpkg.transaction(|| {
            gpkg.create_tile_pyramid("deleted", &tile_matrix_set)?;
            gpkg.delete_tile_pyramid("deleted")?;
            let tiles = gpkg.create_tile_pyramid("tiles", &tile_matrix_set)?;
            tiles.put_tile(0, 0, 0, &webp)?;
            gpkg.delete_layer("points")
        })?;

        assert!(gpkg.list_layers()?.is_empty());
        assert_eq!(gpkg.list_tile_pyramids()?, vec!["tiles"]);
        let tile = gpkg.get_tile_pyramid("tiles")?.tile(0, 0, 0)?;
        assert_eq!(tile.expect("tile").format(), Some(TileFormat::Webp));
        Ok(())
    }

    #[test]
    fn read_only_gpkg_can_read_in_transaction() -> Result<()> {
        let gpkg = Gpkg::open_read_only("src/test/test_generated.gpkg")?;
        let n =
            gpkg.transaction(|| Ok::<_, GpkgError>(gpkg.get_layer("points")?.features()?.len()))?;
        assert_eq!(n, 5);
        Ok(())
    }
}
