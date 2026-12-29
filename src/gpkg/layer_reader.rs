use crate::error::{GpkgError, Result};
use crate::ogc_sql::{
    RowRange, rtree_name, sql_select_features, sql_select_features_in_bbox, table_exists,
};
use crate::rtree::has_rtree;
use crate::types::{ColumnSpec, property_index_by_name, select_columns};
use std::borrow::Cow;
use std::collections::HashMap;
use std::rc::Rc;

use super::paged_query::{PageKey, PagedQuery};
use super::{GpkgFeature, GpkgFeatureBatchIterator, GpkgFeatureRef, GpkgLayer};

// When issueing the SELECT query, always place these columns first so that
// we don't need to find the positions every time.
pub(super) const GEOMETRY_INDEX: usize = 0;
pub(super) const PRIMARY_INDEX: usize = 1;

/// Reads the features of a layer with only some of the property columns.
///
/// Create one with [`GpkgLayer::select_columns()`]. It has the same methods for
/// reading features as [`GpkgLayer`]. The features have only the selected
/// properties, in the order of the selection.
#[derive(Debug)]
pub struct GpkgLayerReader<'a> {
    layer: &'a GpkgLayer,
    property_columns: Cow<'a, [ColumnSpec]>,
    property_index_by_name: Rc<HashMap<String, usize>>,
}

impl<'a> GpkgLayerReader<'a> {
    /// Read all the property columns.
    pub(super) fn new(layer: &'a GpkgLayer) -> Self {
        Self {
            layer,
            property_columns: Cow::Borrowed(&layer.property_columns),
            property_index_by_name: layer.property_index_by_name.clone(),
        }
    }

    pub(super) fn with_columns(layer: &'a GpkgLayer, columns: &[&str]) -> Result<Self> {
        let property_columns = select_columns(&layer.property_columns, columns)?;
        let property_index_by_name = property_index_by_name(&property_columns);
        Ok(Self {
            layer,
            property_columns: Cow::Owned(property_columns),
            property_index_by_name,
        })
    }

    /// The selected property columns, in the order of
    /// [`GpkgFeature::properties()`].
    pub fn property_columns(&self) -> &[ColumnSpec] {
        &self.property_columns
    }

    /// Return the position of a property among the selected ones.
    ///
    /// It can differ from [`GpkgLayer::property_index()`], which is the
    /// position among all the properties of the layer. Use this one for the
    /// features that this reader returns.
    pub fn property_index(&self, name: &str) -> Option<usize> {
        self.property_index_by_name.get(name).copied()
    }

    /// See [`GpkgLayer::features()`].
    pub fn features(&self) -> Result<Vec<GpkgFeature>> {
        self.collect_features(&self.select_sql(RowRange::All), [])
    }

    /// See [`GpkgLayer::features_in_bbox()`].
    pub fn features_in_bbox(&self, bbox: [f64; 4]) -> Result<Vec<GpkgFeature>> {
        self.collect_features(&self.select_in_bbox_sql()?, bbox)
    }

    /// See [`GpkgLayer::features_batch()`].
    pub fn features_batch(&self, batch_size: u32) -> Result<GpkgFeatureBatchIterator<'a>> {
        Ok(GpkgFeatureBatchIterator {
            query: self.paged_query(&self.layer.conn, batch_size)?,
            property_columns: self.property_columns.to_vec(),
            property_index_by_name: self.property_index_by_name.clone(),
            end_or_invalid_state: false,
        })
    }

    /// See [`GpkgLayer::for_each_feature()`].
    pub fn for_each_feature<F>(&self, f: F) -> Result<()>
    where
        F: FnMut(GpkgFeatureRef<'_>) -> Result<()>,
    {
        self.try_for_each_feature(f)
    }

    /// See [`GpkgLayer::try_for_each_feature()`].
    pub fn try_for_each_feature<F, E>(&self, f: F) -> std::result::Result<(), E>
    where
        F: FnMut(GpkgFeatureRef<'_>) -> std::result::Result<(), E>,
        E: From<GpkgError>,
    {
        self.visit_features(&self.select_sql(RowRange::All), [], f)
    }

    /// See [`GpkgLayer::for_each_feature_in_bbox()`].
    pub fn for_each_feature_in_bbox<F>(&self, bbox: [f64; 4], f: F) -> Result<()>
    where
        F: FnMut(GpkgFeatureRef<'_>) -> Result<()>,
    {
        self.try_for_each_feature_in_bbox(bbox, f)
    }

    /// See [`GpkgLayer::try_for_each_feature_in_bbox()`].
    pub fn try_for_each_feature_in_bbox<F, E>(
        &self,
        bbox: [f64; 4],
        f: F,
    ) -> std::result::Result<(), E>
    where
        F: FnMut(GpkgFeatureRef<'_>) -> std::result::Result<(), E>,
        E: From<GpkgError>,
    {
        self.visit_features(&self.select_in_bbox_sql()?, bbox, f)
    }

    fn collect_features<P: rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
    ) -> Result<Vec<GpkgFeature>> {
        // Cached for the queries by bounding box, of which there can be many
        // small ones.
        let mut stmt = self.layer.conn.prepare_cached(sql)?;
        stmt.query_and_then(params, |row| {
            row_to_feature(row, &self.property_columns, &self.property_index_by_name)
        })?
        .collect()
    }

    fn visit_features<P, F, E>(&self, sql: &str, params: P, mut f: F) -> std::result::Result<(), E>
    where
        P: rusqlite::Params,
        F: FnMut(GpkgFeatureRef<'_>) -> std::result::Result<(), E>,
        E: From<GpkgError>,
    {
        let mut stmt = self
            .layer
            .conn
            .prepare_cached(sql)
            .map_err(GpkgError::from)?;
        let mut rows = stmt.query(params).map_err(GpkgError::from)?;
        while let Some(row) = rows.next().map_err(GpkgError::from)? {
            let feature =
                GpkgFeatureRef::new(row, &self.property_columns, &self.property_index_by_name)?;
            f(feature)?;
        }

        Ok(())
    }

    /// Query the features in pages of `page_size`. `conn` is the connection of
    /// the layer, or of the `Gpkg` for a query that outlives the layer.
    pub(crate) fn paged_query<'c>(
        &self,
        conn: &'c rusqlite::Connection,
        page_size: u32,
    ) -> Result<PagedQuery<'c>> {
        let key = PageKey {
            table_name: &self.layer.layer_name,
            column_name: &self.layer.primary_key.name,
            row_index: PRIMARY_INDEX,
        };
        PagedQuery::new(conn, page_size, key, |range| self.select_sql(range))
    }

    fn select_sql(&self, range: RowRange) -> String {
        sql_select_features(
            &self.layer.layer_name,
            &self.layer.geometry_column,
            &self.layer.primary_key.name,
            self.property_columns.iter().map(|spec| spec.name.as_str()),
            range,
        )
    }

    pub(super) fn select_in_bbox_sql(&self) -> Result<String> {
        let layer = self.layer;
        // During `bulk_write()`, the R-tree is out of date. It has no triggers
        // then, so it is not used. Triggers can also be left without their
        // R-tree table, by a tool that dropped only the table.
        let use_rtree = has_rtree(&layer.conn, &layer.layer_name, &layer.geometry_column)?
            && table_exists(
                &layer.conn,
                &rtree_name(&layer.layer_name, &layer.geometry_column),
            )?;
        Ok(sql_select_features_in_bbox(
            &layer.layer_name,
            &layer.geometry_column,
            &layer.primary_key.name,
            self.property_columns.iter().map(|spec| spec.name.as_str()),
            use_rtree,
        ))
    }
}

/// Read the primary key of a row as its ID.
pub(super) fn read_id(row: &rusqlite::Row<'_>, index: usize) -> Result<i64> {
    match row.get_ref(index)? {
        rusqlite::types::ValueRef::Integer(id) => Ok(id),
        other => Err(GpkgError::NonIntegerPrimaryKey {
            column: row.as_ref().column_name(index)?.to_string(),
            actual: other.data_type(),
        }),
    }
}

pub(super) fn row_to_feature(
    row: &rusqlite::Row<'_>,
    property_columns: &[ColumnSpec],
    property_index_by_name: &Rc<HashMap<String, usize>>,
) -> Result<GpkgFeature> {
    let geometry = row.get(GEOMETRY_INDEX)?;
    let id = read_id(row, PRIMARY_INDEX)?;
    let mut properties = Vec::with_capacity(property_columns.len());
    for i in 0..property_columns.len() {
        properties.push(row.get(i + 2)?);
    }

    Ok(GpkgFeature {
        id,
        geometry,
        properties,
        property_index_by_name: property_index_by_name.clone(),
    })
}

#[cfg(test)]
pub(super) mod tests {
    use crate::{
        ColumnSpec, ColumnType, DimensionSpec, GeometryType, Gpkg, GpkgError, GpkgFeature,
        GpkgLayer, Result, Value, ValueRef, params,
    };
    use geo_types::Point;

    const ALL: [f64; 4] = [0.0, 0.0, 10.0, 10.0];

    /// Create a layer with the properties `a`, `b "2"`, and `c`, and two
    /// features.
    fn create_layer(gpkg: &Gpkg) -> Result<GpkgLayer> {
        let columns = [
            ("a", ColumnType::Integer),
            ("b \"2\"", ColumnType::Varchar),
            ("c", ColumnType::Double),
        ]
        .map(|(name, column_type)| ColumnSpec {
            name: name.to_string(),
            column_type,
        });
        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;
        layer.insert(Point::new(1.0, 1.0), params![1, "one", 1.5])?;
        layer.insert(Point::new(2.0, 2.0), params![2, "two", 2.5])?;
        Ok(layer)
    }

    pub(in crate::gpkg) fn assert_same_features(
        actual: &[GpkgFeature],
        expected: &[GpkgFeature],
    ) -> Result<()> {
        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(expected) {
            assert_eq!(actual.id(), expected.id());
            assert_eq!(actual.geometry()?.buf(), expected.geometry()?.buf());
            assert_eq!(actual.properties(), expected.properties());
        }
        Ok(())
    }

    /// Read the features in every way, and check that all of them return the
    /// same.
    fn read(layer: &GpkgLayer, columns: &[&str]) -> Result<Vec<GpkgFeature>> {
        let reader = layer.select_columns(columns)?;
        let features = reader.features()?;

        let mut others = vec![reader.features_in_bbox(ALL)?];
        // The iterator can outlive the reader.
        let batches = layer.select_columns(columns)?.features_batch(1)?;
        others.push(
            batches
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect(),
        );
        let mut visited = Vec::new();
        reader.for_each_feature(|f| {
            assert_eq!(f.property_count(), columns.len());
            visited.push(f.to_owned()?);
            Ok(())
        })?;
        others.push(visited);
        let mut visited = Vec::new();
        reader.for_each_feature_in_bbox(ALL, |f| {
            visited.push(f.to_owned()?);
            Ok(())
        })?;
        others.push(visited);

        for other in others {
            assert_same_features(&other, &features)?;
        }
        Ok(features)
    }

    #[test]
    fn reads_only_the_selected_columns_in_the_given_order() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg)?;

        let columns = ["c", "b \"2\""];
        let reader = layer.select_columns(&columns)?;
        let names: Vec<_> = reader.property_columns().iter().map(|c| &c.name).collect();
        assert_eq!(names, columns);
        assert_eq!(reader.property_index("c"), Some(0));
        assert_eq!(reader.property_index("b \"2\""), Some(1));
        assert_eq!(reader.property_index("a"), None);

        let features = read(&layer, &columns)?;
        assert_eq!(features.len(), 2);
        let second = &features[1];
        assert_eq!(second.id(), 2);
        assert_eq!(second.properties(), [Value::from(2.5), Value::from("two")]);
        assert_eq!(second.property("c"), Some(Value::from(2.5)));
        assert_eq!(second.property_ref("b \"2\""), Some(&Value::from("two")));
        assert_eq!(second.property("a"), None);

        let mut values = Vec::new();
        reader.for_each_feature(|feature| {
            assert_eq!(feature.property("c")?, feature.property_at(0)?);
            assert!(matches!(feature.property("b \"2\"")?, ValueRef::Text(_)));
            for result in [feature.property("a"), feature.property_at(2)] {
                assert!(matches!(result, Err(GpkgError::MissingProperty { .. })));
            }
            values.push(f64::try_from(feature.property("c")?)?);
            Ok(())
        })?;
        assert_eq!(values, [1.5, 2.5]);

        // The layer itself is not affected.
        assert_eq!(layer.features()?[0].properties().len(), 3);
        Ok(())
    }

    #[test]
    fn reads_only_the_geometry() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg)?;
        let features = read(&layer, &[])?;
        assert_eq!(features.len(), 2);
        assert!(features[0].properties().is_empty());
        Ok(())
    }

    #[test]
    fn rejects_columns_that_are_not_properties() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg)?;
        for name in ["missing", "geom", "fid", "A"] {
            let result = layer.select_columns(&["a", name]);
            assert!(
                matches!(&result, Err(GpkgError::MissingProperty { property }) if property == name),
                "{result:?}"
            );
        }
        Ok(())
    }
}
