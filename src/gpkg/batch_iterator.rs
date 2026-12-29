use super::paged_query::PagedQuery;
use crate::Result;
use crate::gpkg::GpkgFeature;
use crate::types::ColumnSpec;
use std::collections::HashMap;
use std::rc::Rc;

/// Iterator that yields batches of features from a layer.
///
/// Each call to `next()` returns a `Result<Vec<GpkgFeature>>` containing up to
/// `batch_size` features. This provides a chunked alternative to `features()`,
/// which always allocates a single vector for the whole layer.
pub struct GpkgFeatureBatchIterator<'a> {
    pub(super) query: PagedQuery<'a>,
    pub(super) property_columns: Vec<ColumnSpec>,
    pub(super) property_index_by_name: Rc<HashMap<String, usize>>,
    pub(super) end_or_invalid_state: bool,
}

impl<'a> Iterator for GpkgFeatureBatchIterator<'a> {
    type Item = Result<Vec<GpkgFeature>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.end_or_invalid_state {
            return None;
        }

        let mut features = Vec::with_capacity(self.query.rows_to_reserve());
        let result = self.query.for_each_row(|row| {
            features.push(super::layer_reader::row_to_feature(
                row,
                &self.property_columns,
                &self.property_index_by_name,
            )?);
            Ok(())
        });
        if let Err(e) = result {
            // I don't know in what case some error happens, but I bet it's unrecoverable.
            self.end_or_invalid_state = true;
            return Some(Err(e));
        }

        // If the result is less than the batch size, it means it reached the end.
        let result_size = features.len();
        if result_size < self.query.page_size() {
            self.end_or_invalid_state = true;
        }

        let last_id = features.last()?.id();
        self.query.advance(last_id.into());

        Some(Ok(features))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::Result;
    use crate::Value;
    use crate::error::GpkgError;
    use crate::gpkg::{Gpkg, GpkgFeature, GpkgLayer, assert_corrupt, corrupt_to_loop};
    use crate::ogc_sql::{RowRange, sql_select_features};
    use crate::types::{ColumnSpec, ColumnType, DimensionSpec};
    use geo_types::Point;
    use wkb::reader::GeometryType;

    fn assert_batch_iteration(total: usize, batch_size: u32) -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns: Vec<ColumnSpec> = Vec::new();
        let layer = gpkg.create_layer(
            "batch_points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        for i in 0..total {
            layer.insert(Point::new(i as f64, i as f64), std::iter::empty::<&Value>())?;
        }

        let mut counts = Vec::new();
        for batch in layer.features_batch(batch_size)? {
            let features = batch?;
            counts.push(features.len());
        }

        let total_seen: usize = counts.iter().sum();
        assert_eq!(total_seen, total);

        if total == 0 {
            assert!(counts.is_empty());
            return Ok(());
        }

        let expected_full_batches = total / batch_size as usize;
        let expected_remainder = total % batch_size as usize;

        for (idx, count) in counts.iter().enumerate() {
            let is_last = idx == counts.len() - 1;
            if !is_last || expected_remainder == 0 {
                assert_eq!(*count, batch_size as usize);
            } else {
                assert_eq!(*count, expected_remainder);
            }
        }

        assert_eq!(
            counts.len(),
            expected_full_batches + if expected_remainder == 0 { 0 } else { 1 }
        );

        Ok(())
    }

    #[test]
    fn batch_iterator_handles_empty_layer() -> Result<()> {
        assert_batch_iteration(0, 3)?;
        Ok(())
    }

    #[test]
    fn batch_iterator_handles_smaller_than_batch() -> Result<()> {
        assert_batch_iteration(2, 5)?;
        Ok(())
    }

    #[test]
    fn batch_iterator_handles_exact_multiple() -> Result<()> {
        assert_batch_iteration(6, 3)?;
        Ok(())
    }

    #[test]
    fn batch_iterator_handles_remainder() -> Result<()> {
        assert_batch_iteration(7, 3)?;
        Ok(())
    }

    #[test]
    fn batch_iterator_handles_huge_batch_size() -> Result<()> {
        // Reserving memory for this many features would abort the process.
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, &[1, 2, 3])?;
        let mut batches = layer.features_batch(u32::MAX)?;
        assert_eq!(ids(batches.next().unwrap()?), [1, 2, 3]);
        assert!(batches.next().is_none());
        Ok(())
    }

    #[test]
    fn batch_iterator_rejects_zero_batch_size() {
        assert!(matches!(
            assert_batch_iteration(0, 0),
            Err(GpkgError::InvalidBatchSize)
        ));
    }

    pub(crate) fn create_points(gpkg: &Gpkg, ids: &[i64]) -> Result<GpkgLayer> {
        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        for id in ids {
            layer.insert(Point::new(0.0, 0.0), std::iter::empty::<&Value>())?;
            let rowid = gpkg.conn.last_insert_rowid();
            gpkg.conn
                .execute("UPDATE points SET fid = ?1 WHERE fid = ?2", [*id, rowid])?;
        }
        Ok(layer)
    }

    fn ids(features: Vec<GpkgFeature>) -> Vec<i64> {
        features.iter().map(|feature| feature.id()).collect()
    }

    #[test]
    fn batch_iterator_handles_sparse_and_extreme_ids() -> Result<()> {
        let expected = [i64::MIN, -5, 0, 3, 1000, i64::MAX];
        let gpkg = Gpkg::open_in_memory()?;
        // Not in the order of the insertion. (`i64::MAX` must be the last,
        // because AUTOINCREMENT cannot go further.)
        let layer = create_points(&gpkg, &[1000, -5, 3, i64::MIN, 0, i64::MAX])?;

        for batch_size in 1..=7 {
            let mut seen = Vec::new();
            for batch in layer.features_batch(batch_size)? {
                seen.extend(ids(batch?));
            }
            assert_eq!(seen, expected, "batch_size = {batch_size}");
        }
        Ok(())
    }

    #[test]
    fn batch_iterator_is_not_shifted_by_changes_between_batches() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, &[10, 20, 30, 40, 50])?;
        let mut batches = layer.features_batch(2)?;
        assert_eq!(ids(batches.next().unwrap()?), [10, 20]);

        // With `OFFSET`, 30 and 40 would be skipped.
        gpkg.conn
            .execute("DELETE FROM points WHERE fid <= 20", [])?;
        assert_eq!(ids(batches.next().unwrap()?), [30, 40]);

        // With `OFFSET`, 30 and 40 would be returned again.
        gpkg.conn.execute(
            "INSERT INTO points (fid, geom) SELECT fid - 25, geom FROM points",
            [],
        )?;
        assert_eq!(ids(batches.next().unwrap()?), [50]);
        assert!(batches.next().is_none());
        Ok(())
    }

    #[test]
    fn batch_iterator_ends_with_error_if_ids_are_out_of_order() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        create_points(&gpkg, &[1, 2, 3, 4, 5, 6])?;
        let gpkg = corrupt_to_loop(&gpkg, "points")?;
        let layer = gpkg.get_layer("points")?;
        assert_eq!(ids(layer.features()?), [1, 1, 2, 1, 1, 1]);

        for batch_size in 1..=3 {
            let mut batches = layer.features_batch(batch_size)?;
            assert_eq!(
                ids(batches.next().unwrap()?),
                [1, 1, 2][..batch_size as usize],
                "batch_size = {batch_size}"
            );
            // Without the check, the iteration would never end.
            assert_corrupt(&batches.next().unwrap().err().unwrap());
            assert!(batches.next().is_none());
        }
        Ok(())
    }

    #[test]
    fn batch_iterator_reads_as_many_columns_as_sqlite_allows() -> Result<()> {
        // SQLite allows 2000 columns, both in a table and in a result set.
        let columns: Vec<ColumnSpec> = (0..2000 - 2)
            .map(|i| ColumnSpec {
                name: format!("c{i}"),
                column_type: ColumnType::Integer,
            })
            .collect();
        let gpkg = Gpkg::open_in_memory()?;
        let layer = gpkg.create_layer(
            "wide",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;
        for i in 0..3 {
            layer.insert(
                Point::new(0.0, 0.0),
                &vec![Value::Integer(i); columns.len()],
            )?;
        }

        let mut seen = Vec::new();
        for batch in layer.features_batch(2)? {
            seen.extend(ids(batch?));
        }
        assert_eq!(seen, [1, 2, 3]);
        Ok(())
    }

    #[test]
    fn batches_are_read_without_scanning_or_sorting() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        create_points(&gpkg, &[])?;
        let sql = sql_select_features("points", "geom", "fid", [], RowRange::After(10));
        let plan: Vec<String> = gpkg
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
            .query_map([1], |row| row.get("detail"))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(
            plan,
            ["SEARCH points USING INTEGER PRIMARY KEY (rowid>?)"],
            "{sql}"
        );
        Ok(())
    }

    #[test]
    fn batch_iterator_handles_single_item_batches() -> Result<()> {
        assert_batch_iteration(4, 1)?;
        Ok(())
    }
}
