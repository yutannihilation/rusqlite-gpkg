use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatchReader};
use arrow_schema::{FieldRef, SchemaRef};
use geoarrow_array::{GeoArrowArray, builder::WkbBuilder};
use geoarrow_schema::WkbType;

use crate::{
    ColumnSpec, Gpkg, GpkgError, GpkgLayer, ValueRef,
    gpkg::{PagedQuery, gpkg_geometry_to_wkb_bytes, read_id, read_value},
    ogc_sql::sql_select_features,
};

/// Iterator that yields Arrow `RecordBatch`es of features from a GeoPackage layer.
///
/// `ArrowGpkgReader` is the primary entry point for Arrow users. Construct it with
/// [`ArrowGpkgReader::new`] and then iterate to receive batches of features.
/// The reader holds a prepared `rusqlite::Statement`, so it borrows the `Gpkg`
/// that created it and must not outlive that `Gpkg`.
///
/// The record batches contain the property columns, followed by the geometry column. Call
/// [`with_primary_key`][Self::with_primary_key] to get the primary key as well.
pub struct ArrowGpkgReader<'a> {
    query: PagedQuery<'a>,
    primary_key_column: String,
    /// Whether the record batches contain the primary key.
    reads_primary_key: bool,
    property_columns: Vec<ColumnSpec>,
    /// The type of the geometry columns, with the CRS of the layer.
    wkb_type: WkbType,
    batch_size: usize,
    end_or_invalid_state: bool,
    schema_ref: SchemaRef,
}

impl<'a> ArrowGpkgReader<'a> {
    /// Create a new Arrow reader for a layer.
    ///
    /// `batch_size` must be greater than zero.
    ///
    /// Why this takes a `&Gpkg` instead of a `Read` implementor:
    /// - `rusqlite` opens databases from a path, not a streaming `Read`.
    /// - the prepared `Statement` held by this reader borrows the `Gpkg`'s
    ///   connection, so the `Gpkg` must live outside this struct to define the
    ///   statement's lifetime.
    pub fn new(gpkg: &'a Gpkg, layer_name: &str, batch_size: u32) -> crate::error::Result<Self> {
        if batch_size == 0 {
            return Err(GpkgError::InvalidBatchSize);
        }
        let layer = gpkg.get_layer(layer_name)?;
        let query = PagedQuery::new(&gpkg.conn, batch_size, |range| {
            sql_select_features(
                layer.layer_name(),
                layer.geometry_column(),
                layer.primary_key_column(),
                layer
                    .property_columns()
                    .iter()
                    .map(|spec| spec.name.as_str()),
                range,
            )
        })?;
        let wkb_type = super::wkb_type_from_srs_id(gpkg, layer.srs_id())?;
        Ok(Self::new_inner(query, &layer, wkb_type, batch_size))
    }

    /// Add the primary key to the record batches, as the first column.
    ///
    /// The column has the name of the primary key column of the layer (usually `fid`), and is a
    /// non-nullable `Int64`. The other columns stay as they are, so the geometry is still the last
    /// one. Call this before reading the first batch, because it changes the schema.
    ///
    /// If a primary key is not an integer (e.g., text), reading the batch returns
    /// [`GpkgError::NonIntegerPrimaryKey`].
    ///
    /// The Arrow writers don't take the column for the primary key: they create a `fid` column of
    /// their own, so writing a batch that already has a `fid` column fails. Drop or rename the
    /// column first.
    ///
    /// ```no_run
    /// use rusqlite_gpkg::{ArrowGpkgReader, Gpkg};
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let reader = ArrowGpkgReader::new(&gpkg, "points", 1024)?.with_primary_key();
    /// for batch in reader {
    ///     let batch = batch?;
    ///     let _ids = batch.column(0);
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn with_primary_key(mut self) -> Self {
        if !self.reads_primary_key {
            self.reads_primary_key = true;
            self.schema_ref =
                super::prepend_primary_key(&self.schema_ref, &self.primary_key_column);
        }
        self
    }

    pub(crate) fn new_inner(
        query: PagedQuery<'a>,
        layer: &GpkgLayer,
        wkb_type: WkbType,
        batch_size: u32,
    ) -> Self {
        let schema_ref = Self::construct_arrow_schema(
            layer.property_columns(),
            layer.geometry_column(),
            &wkb_type,
        );

        Self {
            query,
            batch_size: batch_size as usize,
            primary_key_column: layer.primary_key_column().to_string(),
            reads_primary_key: false,
            property_columns: layer.property_columns().to_vec(),
            wkb_type,
            end_or_invalid_state: false,
            schema_ref,
        }
    }

    fn construct_arrow_schema(
        property_columns: &[ColumnSpec],
        geometry_column: &str,
        wkb_type: &WkbType,
    ) -> SchemaRef {
        let mut fields: Vec<FieldRef> = property_columns
            .iter()
            .map(|col| {
                let field = match col.column_type {
                    crate::ColumnType::Boolean => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Boolean, true)
                    }
                    crate::ColumnType::Double => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Float64, true)
                    }
                    crate::ColumnType::Integer => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Int64, true)
                    }
                    crate::ColumnType::Varchar
                    | crate::ColumnType::Date
                    | crate::ColumnType::Datetime
                    | crate::ColumnType::Other => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Utf8, true)
                    }
                    crate::ColumnType::Blob => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Binary, true)
                    }
                    crate::ColumnType::Geometry => super::wkb_field(&col.name, wkb_type),
                };

                Arc::new(field)
            })
            .collect();

        fields.push(Arc::new(super::wkb_field(geometry_column, wkb_type)));

        Arc::new(arrow_schema::Schema::new(fields))
    }

    fn create_record_batch_builder(&self) -> GpkgRecordBatchBuilder {
        let string_builder = || {
            arrow_array::builder::StringBuilder::with_capacity(self.batch_size, 8 * self.batch_size)
        };
        let builders: Vec<GpkgArrayBuilder> = self
            .property_columns
            .iter()
            .map(|col| match col.column_type {
                crate::ColumnType::Boolean => GpkgArrayBuilder::Boolean(
                    arrow_array::builder::BooleanBuilder::with_capacity(self.batch_size),
                ),
                crate::ColumnType::Varchar
                | crate::ColumnType::Date
                | crate::ColumnType::Datetime => GpkgArrayBuilder::Varchar(string_builder()),
                crate::ColumnType::Other => GpkgArrayBuilder::Other(string_builder()),
                crate::ColumnType::Double => GpkgArrayBuilder::Double(
                    arrow_array::builder::Float64Builder::with_capacity(self.batch_size),
                ),
                crate::ColumnType::Integer => GpkgArrayBuilder::Integer(
                    arrow_array::builder::Int64Builder::with_capacity(self.batch_size),
                ),
                crate::ColumnType::Blob => {
                    GpkgArrayBuilder::Blob(arrow_array::builder::BinaryBuilder::with_capacity(
                        self.batch_size,
                        8 * self.batch_size,
                    ))
                }
                crate::ColumnType::Geometry => {
                    GpkgArrayBuilder::Geometry(super::wkb_builder(&self.wkb_type, self.batch_size))
                }
            })
            .collect();

        GpkgRecordBatchBuilder {
            schema_ref: self.schema_ref.clone(),
            primary_key_builder: self
                .reads_primary_key
                .then(|| arrow_array::builder::Int64Builder::with_capacity(self.batch_size)),
            builders,
            geo_builder: super::wkb_builder(&self.wkb_type, self.batch_size),
        }
    }

    /// Read the current batch, and move to the next one if the batch is full.
    fn get_record_batch(&mut self) -> crate::error::Result<arrow_array::RecordBatch> {
        let mut builders = self.create_record_batch_builder();
        let mut n_rows = 0;
        let mut last_key = None;
        let mut rows = self.query.query()?;
        while let Some(row) = rows.next()? {
            builders.push(row)?;
            n_rows += 1;
            // Only a full batch is followed by another one.
            if n_rows == self.batch_size {
                last_key = Some(super::non_null_primary_key(row, 1)?);
            }
        }
        drop(rows);

        if let Some(key) = last_key {
            self.query.advance(key);
        }

        builders.finish()
    }
}

impl<'a> Iterator for ArrowGpkgReader<'a> {
    type Item = Result<arrow_array::RecordBatch, arrow_schema::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.end_or_invalid_state {
            return None;
        }

        let result = self.get_record_batch();

        let features = match result {
            Ok(features) => features,
            Err(e) => {
                // I don't know in what case some error happens, but I bet it's unrecoverable.
                self.end_or_invalid_state = true;
                return Some(Err(e.into()));
            }
        };

        // If the result is less than the batch size, it means it reached the end.
        let result_size = features.num_rows();
        if result_size < self.batch_size {
            self.end_or_invalid_state = true;
            if result_size == 0 {
                return None;
            }
        }

        Some(Ok(features))
    }
}

impl<'a> RecordBatchReader for ArrowGpkgReader<'a> {
    fn schema(&self) -> SchemaRef {
        self.schema_ref.clone()
    }
}

enum GpkgArrayBuilder {
    Boolean(arrow_array::builder::BooleanBuilder),
    Varchar(arrow_array::builder::StringBuilder),
    Double(arrow_array::builder::Float64Builder),
    Integer(arrow_array::builder::Int64Builder),
    Blob(arrow_array::builder::BinaryBuilder),
    /// A `ColumnType::Other` column, whose values are converted to strings.
    Other(arrow_array::builder::StringBuilder),
    // Note: Since WkbBuilder doesn't implement ArrayBuilder trait, we cannot use Box<dyn ArrayBuilder> to unify this
    Geometry(WkbBuilder<i32>),
}

impl GpkgArrayBuilder {
    fn push(&mut self, value: ValueRef<'_>) -> crate::error::Result<()> {
        match self {
            GpkgArrayBuilder::Boolean(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Integer(i) => builder.append_value(i == 1),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "INTEGER or NULL",
                        actual: super::value_type_name(other),
                    });
                }
            },
            GpkgArrayBuilder::Varchar(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Text(t) => builder.append_value(t),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "TEXT or NULL",
                        actual: super::value_type_name(other),
                    });
                }
            },
            GpkgArrayBuilder::Double(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Real(f) => builder.append_value(f),
                // NUMERIC and DECIMAL columns store whole numbers as integers.
                ValueRef::Integer(i) => builder.append_value(i as f64),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "REAL, INTEGER, or NULL",
                        actual: super::value_type_name(other),
                    });
                }
            },
            GpkgArrayBuilder::Integer(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Integer(i) => builder.append_value(i),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "INTEGER or NULL",
                        actual: super::value_type_name(other),
                    });
                }
            },
            GpkgArrayBuilder::Blob(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Blob(b) => builder.append_value(b),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "BLOB or NULL",
                        actual: super::value_type_name(other),
                    });
                }
            },
            GpkgArrayBuilder::Other(builder) => {
                builder.append_option(super::value_to_string(value))
            }
            GpkgArrayBuilder::Geometry(builder) => push_geometry(builder, value)?,
        }

        Ok(())
    }
}

struct GpkgRecordBatchBuilder {
    pub(crate) schema_ref: SchemaRef,
    /// `None` if the primary key is not read.
    pub(crate) primary_key_builder: Option<arrow_array::builder::Int64Builder>,
    pub(crate) builders: Vec<GpkgArrayBuilder>,
    pub(crate) geo_builder: WkbBuilder<i32>,
}

impl GpkgRecordBatchBuilder {
    pub(crate) fn push(&mut self, row: &rusqlite::Row<'_>) -> crate::error::Result<()> {
        if let Some(builder) = &mut self.primary_key_builder {
            builder.append_value(read_id(row, 1)?);
        }

        for (i, builder) in self.builders.iter_mut().enumerate() {
            let column_index = i + 2;
            builder.push(read_value(row, column_index)?)?;
        }

        push_geometry(&mut self.geo_builder, read_value(row, 0)?)?;

        Ok(())
    }

    fn finish(self) -> crate::error::Result<arrow_array::RecordBatch> {
        let mut columns: Vec<ArrayRef> = self
            .builders
            .into_iter()
            .map(|b| match b {
                GpkgArrayBuilder::Boolean(mut builder) => {
                    arrow_array::builder::ArrayBuilder::finish(&mut builder)
                }
                GpkgArrayBuilder::Varchar(mut builder) | GpkgArrayBuilder::Other(mut builder) => {
                    arrow_array::builder::ArrayBuilder::finish(&mut builder)
                }
                GpkgArrayBuilder::Double(mut builder) => {
                    arrow_array::builder::ArrayBuilder::finish(&mut builder)
                }
                GpkgArrayBuilder::Integer(mut builder) => {
                    arrow_array::builder::ArrayBuilder::finish(&mut builder)
                }
                GpkgArrayBuilder::Blob(mut builder) => {
                    arrow_array::builder::ArrayBuilder::finish(&mut builder)
                }
                GpkgArrayBuilder::Geometry(builder) => builder.finish().into_array_ref(),
            })
            .collect();
        columns.push(self.geo_builder.finish().into_array_ref());
        if let Some(mut builder) = self.primary_key_builder {
            columns.insert(0, Arc::new(builder.finish()));
        }

        Ok(arrow_array::RecordBatch::try_new(self.schema_ref, columns)?)
    }
}

fn push_geometry(builder: &mut WkbBuilder<i32>, value: ValueRef<'_>) -> crate::error::Result<()> {
    match value {
        ValueRef::Null => builder.push_wkb(None)?,
        ValueRef::Blob(b) => {
            builder.push_wkb(Some(gpkg_geometry_to_wkb_bytes(b)?))?;
        }
        other => {
            return Err(GpkgError::InvalidArrowValue {
                expected: "BLOB or NULL",
                actual: super::value_type_name(other),
            });
        }
    }
    Ok(())
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use super::ArrowGpkgReader;
    use crate::Result;
    use crate::error::GpkgError;
    use crate::gpkg::Gpkg;
    use crate::params;
    use crate::types::{ColumnSpec, ColumnType, DimensionSpec};
    use arrow_array::{
        BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchReader, StringArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    use geo_types::Point;
    use geoarrow_array::GeoArrowArrayAccessor;
    use geoarrow_array::array::WkbArray;
    use geoarrow_schema::error::GeoArrowError;
    use rusqlite::config::DbConfig;
    use std::error::Error;
    use std::sync::Arc;
    use wkb::reader::GeometryType;

    #[test]
    fn returns_error_for_invalid_utf8() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = [ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];
        gpkg.create_layer(
            "t",
            "geom",
            wkb::reader::GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;
        gpkg.conn
            .execute("INSERT INTO t (name) VALUES (CAST(X'FF' AS TEXT))", [])?;

        let mut reader = ArrowGpkgReader::new(&gpkg, "t", 10)?;
        let error = reader.next().expect("an item").unwrap_err();
        assert!(error.to_string().contains("utf-8"), "{error}");
        // The error ends the iterator.
        assert!(reader.next().is_none());
        Ok(())
    }

    #[test]
    fn rejects_zero_batch_size() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        create_test_layer(&gpkg)?;
        assert!(matches!(
            ArrowGpkgReader::new(&gpkg, "points", 0),
            Err(GpkgError::InvalidBatchSize)
        ));
        Ok(())
    }

    #[test]
    fn invalid_wkb_keeps_the_original_error() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        create_test_layer(&gpkg)?;
        // The triggers of the R-tree would reject the geometry.
        gpkg.conn
            .set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER, false)?;
        // A valid GeoPackage header (little endian, no envelope) without WKB after it
        gpkg.conn.execute(
            "INSERT INTO arrow_points (geom) VALUES (?1)",
            [b"GP\x00\x01\x00\x00\x00\x00".as_slice()],
        )?;

        let err = ArrowGpkgReader::new(&gpkg, "arrow_points", 10)?
            .next()
            .expect("an item")
            .expect_err("invalid WKB");
        let arrow_schema::ArrowError::ExternalError(err) = err else {
            panic!("{err:?}");
        };
        let err = err.downcast_ref::<GpkgError>().expect("GpkgError");
        assert!(
            matches!(err, GpkgError::GeoArrow(GeoArrowError::Wkb(_))),
            "{err:?}"
        );
        assert!(std::error::Error::source(err).is_some_and(|e| e.is::<GeoArrowError>()));
        Ok(())
    }

    fn create_test_layer(gpkg: &Gpkg) -> Result<crate::GpkgLayer> {
        let columns = vec![
            ColumnSpec {
                name: "active".to_string(),
                column_type: ColumnType::Boolean,
            },
            ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "score".to_string(),
                column_type: ColumnType::Double,
            },
            ColumnSpec {
                name: "count".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        gpkg.create_layer(
            "arrow_points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )
    }

    #[test]
    fn record_batch_has_expected_types_and_values() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_test_layer(&gpkg)?;

        let first_geom = Point::new(1.0, 2.0);
        let second_geom = Point::new(3.0, 4.0);

        layer.insert(first_geom, params![true, "alpha", 1.25, 7])?;
        layer.insert(second_geom, params![false, "beta", 2.5, 9])?;

        let mut iter = ArrowGpkgReader::new(&gpkg, layer.layer_name(), 10)?;
        let batch = iter.next().transpose()?.expect("first batch");

        let schema = batch.schema();
        let fields = schema.fields();
        assert_eq!(fields.len(), 5);
        assert_eq!(fields[0].name(), "active");
        assert_eq!(fields[1].name(), "name");
        assert_eq!(fields[2].name(), "score");
        assert_eq!(fields[3].name(), "count");
        assert_eq!(fields[4].name(), "geom");
        assert_eq!(fields[0].data_type(), &DataType::Boolean);
        assert_eq!(fields[1].data_type(), &DataType::Utf8);
        assert_eq!(fields[2].data_type(), &DataType::Float64);
        assert_eq!(fields[3].data_type(), &DataType::Int64);

        let active = batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("boolean array");
        let name = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string array");
        let score = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("float array");
        let count = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int array");

        assert!(active.value(0));
        assert!(!active.value(1));
        assert_eq!(name.value(0), "alpha");
        assert_eq!(name.value(1), "beta");
        assert_eq!(score.value(0), 1.25);
        assert_eq!(score.value(1), 2.5);
        assert_eq!(count.value(0), 7);
        assert_eq!(count.value(1), 9);

        let geom_field = fields[4].as_ref();
        let geom_array = WkbArray::try_from((batch.column(4).as_ref(), geom_field)).unwrap();
        let geom = geom_array.value(0).unwrap();
        let mut expected = Vec::new();
        wkb::writer::write_geometry(&mut expected, &Point::new(1.0, 2.0), &Default::default())?;
        assert_eq!(geom.buf(), expected.as_slice());

        Ok(())
    }

    #[test]
    fn record_batch_reads_date_and_datetime_columns() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "d".to_string(),
                column_type: ColumnType::Date,
            },
            ColumnSpec {
                name: "dt".to_string(),
                column_type: ColumnType::Datetime,
            },
        ];

        let layer = gpkg.create_layer(
            "arrow_dates",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        layer.insert(
            Point::new(1.0, 2.0),
            params!["2024-01-15", "2024-01-15T10:30:00.000Z"],
        )?;

        let mut iter = ArrowGpkgReader::new(&gpkg, layer.layer_name(), 10)?;
        let batch = iter.next().transpose()?.expect("first batch");

        let schema = batch.schema();
        let fields = schema.fields();
        assert_eq!(fields[0].name(), "d");
        assert_eq!(fields[0].data_type(), &DataType::Utf8);
        assert_eq!(fields[1].name(), "dt");
        assert_eq!(fields[1].data_type(), &DataType::Utf8);

        let d = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string array");
        let dt = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string array");
        assert_eq!(d.value(0), "2024-01-15");
        assert_eq!(dt.value(0), "2024-01-15T10:30:00.000Z");

        Ok(())
    }

    #[test]
    fn record_batch_iterator_respects_offsets_and_limits() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "rank".to_string(),
            column_type: ColumnType::Integer,
        }];
        let layer = gpkg.create_layer(
            "arrow_offsets",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        for i in 0..5 {
            layer.insert(Point::new(i as f64, i as f64), params![i as i64])?;
        }

        let mut values = Vec::new();
        let mut batch_sizes = Vec::new();
        let iter = ArrowGpkgReader::new(&gpkg, layer.layer_name(), 2)?;
        for batch in iter {
            let batch = batch?;
            batch_sizes.push(batch.num_rows());
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int array");
            for row in 0..array.len() {
                values.push(array.value(row));
            }
        }

        assert_eq!(values, vec![0, 1, 2, 3, 4]);
        assert_eq!(batch_sizes, vec![2, 2, 1]);

        Ok(())
    }

    fn read_ranks(gpkg: &Gpkg, batch_size: u32) -> Result<Vec<i64>> {
        let mut ranks = Vec::new();
        for batch in ArrowGpkgReader::new(gpkg, "points", batch_size)? {
            let batch = batch?;
            let array = batch.column(0).as_any().downcast_ref::<Int64Array>();
            ranks.extend(array.expect("int array").values());
        }
        Ok(ranks)
    }

    /// Replace the table of a layer with one whose primary key is not an integer.
    fn create_layer_with_text_primary_key(gpkg: &Gpkg, keys: &[Option<&str>]) -> Result<()> {
        gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        gpkg.conn.execute_batch(
            "DROP TABLE points;
             CREATE TABLE points (code TEXT PRIMARY KEY, geom POINT, rank INTEGER);",
        )?;
        for (rank, key) in keys.iter().enumerate() {
            gpkg.conn.execute(
                "INSERT INTO points (code, rank) VALUES (?1, ?2)",
                rusqlite::params![key, rank as i64],
            )?;
        }
        Ok(())
    }

    #[test]
    fn reads_batches_of_layer_with_text_primary_key() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let keys = [Some(""), Some("10"), Some("9"), Some("a"), Some("b")];
        create_layer_with_text_primary_key(&gpkg, &keys)?;
        for batch_size in 1..=6 {
            assert_eq!(read_ranks(&gpkg, batch_size)?, [0, 1, 2, 3, 4]);
        }
        Ok(())
    }

    #[test]
    fn null_primary_key_at_the_end_of_batch_is_an_error() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        create_layer_with_text_primary_key(&gpkg, &[None, None, Some("a")])?;
        // The rows after the NULL must not be lost silently.
        for batch_size in [1, 2] {
            assert!(read_ranks(&gpkg, batch_size).is_err());
        }
        assert_eq!(read_ranks(&gpkg, 3)?.len(), 3);
        assert_eq!(read_ranks(&gpkg, 4)?.len(), 3);
        Ok(())
    }

    #[test]
    fn reader_is_not_shifted_by_changes_between_batches() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let keys = [Some("a"), Some("b"), Some("c"), Some("d"), Some("e")];
        create_layer_with_text_primary_key(&gpkg, &keys)?;
        let mut reader = ArrowGpkgReader::new(&gpkg, "points", 2)?;
        assert_eq!(reader.next().unwrap()?.num_rows(), 2);
        gpkg.conn
            .execute("DELETE FROM points WHERE code <= 'b'", [])?;
        assert_eq!(reader.next().unwrap()?.num_rows(), 2);
        assert_eq!(reader.next().unwrap()?.num_rows(), 1);
        assert!(reader.next().is_none());
        Ok(())
    }

    #[test]
    fn reads_columns_of_other_type_as_strings() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('pts', 'features', 'pts', 4326);
             INSERT INTO gpkg_geometry_columns VALUES ('pts', 'geom', 'POINT', 4326, 0, 0);
             CREATE TABLE pts (fid INTEGER PRIMARY KEY, geom POINT, extra, size BIGINT);
             INSERT INTO pts (extra, size)
             VALUES (1, 10), (2.0, 20), ('text', 30), (NULL, 40), (x'00AF', 50);",
        )?;

        let batch = ArrowGpkgReader::new(&gpkg, "pts", 10)?.next().unwrap()?;
        let extra = batch.column(0).as_any().downcast_ref::<StringArray>();
        assert_eq!(
            extra.unwrap().iter().collect::<Vec<_>>(),
            [Some("1"), Some("2.0"), Some("text"), None, Some("00AF")]
        );
        let size = batch.column(1).as_any().downcast_ref::<Int64Array>();
        assert_eq!(size.unwrap().values(), &[10, 20, 30, 40, 50]);

        Ok(())
    }

    #[test]
    fn copies_columns_of_types_unknown_to_geopackage() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('pts', 'features', 'pts', 4326);
             INSERT INTO gpkg_geometry_columns VALUES ('pts', 'geom', 'POINT', 4326, 0, 0);
             CREATE TABLE pts (fid INTEGER PRIMARY KEY, geom POINT,
                               price DECIMAL(10, 2), flag BOOL, span INTERVAL);
             INSERT INTO pts (price, flag, span) VALUES (9, 1, '1 day'), (10.5, 0, 2);",
        )?;

        let batch = ArrowGpkgReader::new(&gpkg, "pts", 10)?.next().unwrap()?;
        crate::ArrowGpkgWriter::new(&gpkg, "copy")?.write(&batch)?;

        let copy = gpkg.get_layer("copy")?;
        let types: Vec<_> = copy
            .property_columns()
            .iter()
            .map(|c| c.column_type)
            .collect();
        assert_eq!(
            types,
            [ColumnType::Double, ColumnType::Boolean, ColumnType::Varchar]
        );
        let features = copy.features()?;
        assert!(
            features[0]
                .properties()
                .iter()
                .eq(params![9.0, true, "1 day"])
        );
        assert!(
            features[1]
                .properties()
                .iter()
                .eq(params![10.5, false, "2"])
        );
        Ok(())
    }

    #[test]
    fn with_primary_key_adds_it_as_the_first_column() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_test_layer(&gpkg)?;
        for i in 0..5 {
            layer.insert(Point::new(f64::from(i), 0.0), params![true, "a", 0.5, i])?;
        }
        // Make the ids differ from the positions of the rows.
        gpkg.conn
            .execute("DELETE FROM arrow_points WHERE fid = 2", [])?;

        let default_schema = ArrowGpkgReader::new(&gpkg, "arrow_points", 2)?.schema();
        for batch_size in 1..=5 {
            // Calling it twice adds only one column.
            let reader = ArrowGpkgReader::new(&gpkg, "arrow_points", batch_size)?
                .with_primary_key()
                .with_primary_key();
            let schema = reader.schema();
            assert_eq!(schema.field(0), &Field::new("fid", DataType::Int64, false));
            assert_eq!(schema.fields()[1..], default_schema.fields()[..]);

            let mut ids: Vec<i64> = Vec::new();
            let mut counts: Vec<i64> = Vec::new();
            for batch in reader {
                let batch = batch?;
                assert_eq!(batch.schema(), schema);
                let int_column = |i: usize| batch.column(i).as_any().downcast_ref::<Int64Array>();
                ids.extend(int_column(0).unwrap().values());
                counts.extend(int_column(4).unwrap().values());
                WkbArray::try_from((batch.column(5).as_ref(), schema.field(5)))?;
            }
            assert_eq!(ids, [1, 3, 4, 5]);
            assert_eq!(counts, [0, 2, 3, 4]);
        }
        Ok(())
    }

    #[test]
    fn with_primary_key_rejects_non_integer_keys() -> Result<()> {
        for key in [Some("a"), None] {
            let gpkg = Gpkg::open_in_memory()?;
            create_layer_with_text_primary_key(&gpkg, &[key])?;
            let mut reader = ArrowGpkgReader::new(&gpkg, "points", 10)?.with_primary_key();
            let err = reader.next().expect("an item").expect_err("not an integer");
            assert!(
                matches!(
                    err.source().and_then(|e| e.downcast_ref()),
                    Some(GpkgError::NonIntegerPrimaryKey { column, .. }) if column == "code"
                ),
                "{err:?}"
            );
            assert!(reader.next().is_none());
        }
        Ok(())
    }

    #[test]
    fn batch_with_primary_key_is_written_after_renaming_it() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_test_layer(&gpkg)?;
        layer.insert(Point::new(1.0, 2.0), params![true, "a", 0.5, 7])?;
        let mut reader = ArrowGpkgReader::new(&gpkg, "arrow_points", 10)?.with_primary_key();
        let batch = reader.next().expect("one batch")?;

        // The column conflicts with the primary key of the new layer.
        let err = crate::ArrowGpkgWriter::new(&gpkg, "copy")?
            .write(&batch)
            .expect_err("duplicate column");
        assert!(err.to_string().contains("duplicate column name"), "{err}");

        let schema = batch.schema();
        let mut fields = schema.fields().to_vec();
        fields[0] = Arc::new(schema.field(0).clone().with_name("original_fid"));
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema, batch.columns().to_vec())?;
        crate::ArrowGpkgWriter::new(&gpkg, "copy")?.write(&batch)?;
        let features = gpkg.get_layer("copy")?.features()?;
        assert!(
            features[0]
                .properties()
                .iter()
                .eq(params![1, true, "a", 0.5, 7])
        );
        Ok(())
    }
}
