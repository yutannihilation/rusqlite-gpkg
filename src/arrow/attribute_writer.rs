use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use super::{ColumnArray, check_same_columns, field_to_column_spec};
use crate::Gpkg;
use crate::error::Result;
use crate::gpkg::GpkgAttributeTable;

/// Writes Arrow `RecordBatch`es into a GeoPackage attribute table (no geometry).
///
/// `ArrowGpkgAttributeWriter` creates a new GeoPackage attribute table from the
/// Arrow schema of the first batch and then inserts rows from each batch written
/// via [`write`][Self::write].
///
/// A primary key column is handled as in [`ArrowGpkgWriter`][crate::ArrowGpkgWriter].
///
/// All batches must have the same columns as the first one: the same names and
/// GeoPackage column types in the same order, and the same primary key. Otherwise, [`write`][Self::write]
/// returns [`GpkgError::ArrowSchemaMismatch`][crate::GpkgError::ArrowSchemaMismatch].
/// Arrow types that are stored in the same way, such as `Utf8` and `LargeUtf8`,
/// can be mixed.
///
/// ## Example
///
/// ```no_run
/// use rusqlite_gpkg::{ArrowGpkgAttributeWriter, Gpkg};
/// # fn example(batch: arrow_array::RecordBatch) -> Result<(), Box<dyn std::error::Error>> {
/// let gpkg = Gpkg::open_in_memory()?;
/// let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "my_table")?;
/// writer.write(&batch)?;
/// # Ok(())
/// # }
/// ```
pub struct ArrowGpkgAttributeWriter<'a> {
    gpkg: &'a Gpkg,
    table_name: String,
    state: Option<AttributeWriterState>,
}

struct AttributeWriterState {
    /// The schema of the first batch, which the following ones must match.
    schema: SchemaRef,
    insert_sql: String,
    /// Column indices in the Arrow schema of the columns to insert: the property columns, and the
    /// primary key, if any.
    col_indices: Vec<usize>,
}

impl<'a> ArrowGpkgAttributeWriter<'a> {
    /// Create a new writer targeting the given attribute table name.
    ///
    /// The table is not created until the first [`write`][Self::write] call.
    pub fn new(gpkg: &'a Gpkg, table_name: &str) -> Result<Self> {
        Ok(Self {
            gpkg,
            table_name: table_name.to_string(),
            state: None,
        })
    }

    /// Write a `RecordBatch` into the GeoPackage attribute table.
    ///
    /// On the first call, the table is created from the batch's schema.
    ///
    /// Each batch is written in a single transaction. If it fails, nothing of
    /// the batch is written, and if it is the first one, the table is not
    /// created either.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match &self.state {
            Some(state) => {
                check_same_columns(&state.schema, &batch.schema(), None)?;
                self.gpkg.transaction(|| self.write_batch(state, batch))
            }
            None => {
                let state = self.gpkg.transaction(|| {
                    let state = self.initialize(batch.schema())?;
                    self.write_batch(&state, batch)?;
                    Ok(state)
                })?;
                // Keep the state only after the table creation is committed.
                self.state = Some(state);
                Ok(())
            }
        }
    }

    fn initialize(&self, schema: SchemaRef) -> Result<AttributeWriterState> {
        let primary_key_index = super::primary_key_index(&schema);
        let mut col_indices: Vec<usize> = (0..schema.fields().len())
            .filter(|&i| Some(i) != primary_key_index)
            .collect();
        let mut columns = col_indices
            .iter()
            .map(|&i| field_to_column_spec(schema.field(i)))
            .collect::<Result<Vec<_>>>()?;

        let table = self
            .gpkg
            .create_attribute_table(&self.table_name, &columns)?;

        // The new table already has a primary key, so only the insert statement needs it.
        if let Some(index) = primary_key_index {
            col_indices.push(index);
            columns.push(table.primary_key().clone());
        }
        let insert_sql = GpkgAttributeTable::build_insert_sql(&self.table_name, &columns);

        Ok(AttributeWriterState {
            schema,
            insert_sql,
            col_indices,
        })
    }

    fn write_batch(&self, state: &AttributeWriterState, batch: &RecordBatch) -> Result<()> {
        super::check_primary_key_values(batch)?;

        let mut stmt = self.gpkg.conn.prepare_cached(&state.insert_sql)?;
        let columns: Vec<ColumnArray> = state
            .col_indices
            .iter()
            .map(|&i| ColumnArray::new(batch.schema_ref().field(i).name(), batch.column(i)))
            .collect::<Result<_>>()?;

        for row_idx in 0..batch.num_rows() {
            // The parameters are 1-based.
            for (i, column) in columns.iter().enumerate() {
                stmt.raw_bind_parameter(i + 1, column.value(row_idx)?)?;
            }
            stmt.raw_execute()?;
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use super::ArrowGpkgAttributeWriter;
    use crate::GpkgError;
    use crate::Result;
    use crate::arrow::attribute_reader::ArrowGpkgAttributeReader;
    use crate::gpkg::Gpkg;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    #[test]
    fn write_and_read_back_attribute_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        let name_array = Arc::new(StringArray::from(vec!["alpha", "beta"]));
        let value_array = Arc::new(Int64Array::from(vec![10, 20]));

        let schema = Arc::new(Schema::new(vec![
            Arc::new(Field::new("name", arrow_schema::DataType::Utf8, true)),
            Arc::new(Field::new("value", arrow_schema::DataType::Int64, true)),
        ]));

        let batch =
            RecordBatch::try_new(schema, vec![name_array, value_array]).expect("valid batch");

        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "test_attrs")?;
        writer.write(&batch)?;

        // Read back
        let mut reader = ArrowGpkgAttributeReader::new(&gpkg, "test_attrs", 100)?;
        let read_batch = reader.next().unwrap()?;

        assert_eq!(read_batch.num_rows(), 2);
        assert_eq!(read_batch.num_columns(), 3);

        let names = read_batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alpha");
        assert_eq!(names.value(1), "beta");

        let values = read_batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), 10);
        assert_eq!(values.value(1), 20);

        Ok(())
    }

    #[test]
    fn write_multiple_batches_attribute_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        let schema = Arc::new(Schema::new(vec![Arc::new(Field::new(
            "rank",
            arrow_schema::DataType::Int64,
            true,
        ))]));

        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "multi_batch_attrs")?;

        for i in 0..3 {
            let rank_array = Arc::new(Int64Array::from(vec![i as i64]));
            let batch =
                RecordBatch::try_new(schema.clone(), vec![rank_array]).expect("valid batch");
            writer.write(&batch)?;
        }

        let table = gpkg.get_attribute_table("multi_batch_attrs")?;
        let rows = table.rows()?;
        assert_eq!(rows.len(), 3);

        Ok(())
    }

    #[test]
    fn write_rejects_batch_with_different_columns() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        // The value of each column is its name.
        let make_batch = |names: &[&str]| {
            RecordBatch::try_from_iter(
                names
                    .iter()
                    .map(|&name| (name, Arc::new(StringArray::from(vec![name])) as _)),
            )
            .expect("valid batch")
        };
        let other_type = RecordBatch::try_from_iter([
            ("a", Arc::new(StringArray::from(vec!["a"])) as _),
            ("b", Arc::new(Int64Array::from(vec![1])) as _),
        ])
        .expect("valid batch");

        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "attrs")?;
        writer.write(&make_batch(&["a", "b"]))?;

        for (case, batch) in [
            ("fewer columns", make_batch(&["a"])),
            ("more columns", make_batch(&["a", "b", "c"])),
            ("order", make_batch(&["b", "a"])),
            ("name", make_batch(&["a", "c"])),
            ("type", other_type),
        ] {
            let err = writer.write(&batch).expect_err(case);
            assert!(
                matches!(err, GpkgError::ArrowSchemaMismatch { .. }),
                "{case}: {err:?}"
            );
        }
        assert_eq!(gpkg.get_attribute_table("attrs")?.rows()?.len(), 1);

        writer.write(&make_batch(&["a", "b"]))?;
        assert_eq!(gpkg.get_attribute_table("attrs")?.rows()?.len(), 2);

        // Another Arrow type of the same column type is fine.
        let large = |value| Arc::new(arrow_array::LargeStringArray::from(vec![value])) as _;
        let batch = RecordBatch::try_from_iter([("a", large("a")), ("b", large("b"))])
            .expect("valid batch");
        writer.write(&batch)?;
        let rows = gpkg.get_attribute_table("attrs")?.rows()?;
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2].property("b"), Some("b".into()));
        Ok(())
    }

    #[test]
    fn failed_batch_is_rolled_back() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let make_batch = |values: Vec<i64>| {
            let schema = Arc::new(Schema::new(vec![Arc::new(Field::new(
                "value",
                arrow_schema::DataType::Int64,
                true,
            ))]));
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))])
                .expect("valid batch")
        };
        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "attrs")?;
        writer.write(&make_batch(vec![1]))?;

        // Make the third row of the next batch fail.
        gpkg.conn.execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON attrs WHEN NEW.value = 4
             BEGIN SELECT RAISE(ABORT, 'failed'); END",
        )?;
        assert!(writer.write(&make_batch(vec![2, 3, 4])).is_err());
        assert_eq!(gpkg.get_attribute_table("attrs")?.rows()?.len(), 1);

        writer.write(&make_batch(vec![2, 3]))?;
        assert_eq!(gpkg.get_attribute_table("attrs")?.rows()?.len(), 3);
        Ok(())
    }

    #[test]
    fn writes_values_and_nulls_of_all_supported_types() -> Result<()> {
        use arrow_array::*;
        use rusqlite::types::Value::{self, Blob, Integer, Null, Real, Text};

        let text = || Text("a".to_string());
        let blob = || Blob(vec![1, 2]);
        let bytes = || vec![Some([1_u8, 2].as_slice()), None];
        let columns: Vec<(ArrayRef, Value)> = vec![
            (
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                Integer(1),
            ),
            (
                Arc::new(Int8Array::from(vec![Some(i8::MIN), None])),
                Integer(i8::MIN.into()),
            ),
            (
                Arc::new(Int16Array::from(vec![Some(i16::MIN), None])),
                Integer(i16::MIN.into()),
            ),
            (
                Arc::new(Int32Array::from(vec![Some(i32::MIN), None])),
                Integer(i32::MIN.into()),
            ),
            (
                Arc::new(Int64Array::from(vec![Some(i64::MIN), None])),
                Integer(i64::MIN),
            ),
            (
                Arc::new(UInt8Array::from(vec![Some(u8::MAX), None])),
                Integer(u8::MAX.into()),
            ),
            (
                Arc::new(UInt16Array::from(vec![Some(u16::MAX), None])),
                Integer(u16::MAX.into()),
            ),
            (
                Arc::new(UInt32Array::from(vec![Some(u32::MAX), None])),
                Integer(u32::MAX.into()),
            ),
            (Arc::new(UInt64Array::from(vec![Some(7), None])), Integer(7)),
            (
                Arc::new(Float32Array::from(vec![Some(0.5), None])),
                Real(0.5),
            ),
            (
                Arc::new(Float64Array::from(vec![Some(0.1), None])),
                Real(0.1),
            ),
            (Arc::new(StringArray::from(vec![Some("a"), None])), text()),
            (
                Arc::new(LargeStringArray::from(vec![Some("a"), None])),
                text(),
            ),
            (
                Arc::new(StringViewArray::from(vec![Some("a"), None])),
                text(),
            ),
            (Arc::new(BinaryArray::from(bytes())), blob()),
            (Arc::new(LargeBinaryArray::from(bytes())), blob()),
            (Arc::new(BinaryViewArray::from(bytes())), blob()),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(
            columns
                .iter()
                .enumerate()
                .map(|(i, (array, _))| (format!("c{i}"), Arc::clone(array), true)),
        )?;

        let gpkg = Gpkg::open_in_memory()?;
        ArrowGpkgAttributeWriter::new(&gpkg, "test_attrs")?.write(&batch)?;

        for (i, (array, expected)) in columns.iter().enumerate() {
            let values = gpkg
                .conn
                .prepare(&format!("SELECT c{i} FROM test_attrs ORDER BY rowid"))?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<Value>>>()?;
            // The value of the first row must not remain in the second one, which is NULL.
            assert_eq!(values, [expected.clone(), Null], "{}", array.data_type());
        }
        Ok(())
    }
}
