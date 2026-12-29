use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use geoarrow_schema::WkbType;

use super::array_builder::ArrayBuilder;
use crate::error::Result;
use crate::gpkg::{PagedQuery, read_value};
use crate::{ColumnSpec, ColumnType};

/// Reads the rows of a table as `RecordBatch`es. This is the common part of
/// [`ArrowGpkgReader`][crate::ArrowGpkgReader] and
/// [`ArrowGpkgAttributeReader`][crate::ArrowGpkgAttributeReader].
pub(super) struct BatchReader<'a> {
    query: PagedQuery<'a>,
    /// The columns of the record batches. The first one is the primary key.
    columns: Vec<BatchColumn>,
    /// The type of the geometry columns. `None` for a table without geometries.
    wkb_type: Option<WkbType>,
    batch_size: usize,
    end_or_invalid_state: bool,
    schema_ref: SchemaRef,
}

struct BatchColumn {
    spec: ColumnSpec,
    /// The position of the column in the result of the query.
    row_index: usize,
}

impl<'a> BatchReader<'a> {
    /// `geometry` is the name and the type of the geometry column, if the table has one.
    ///
    /// `query` must return the geometry column (if any), the primary key, and the property
    /// columns, in this order. In the record batches, the geometry column is the last one.
    pub(super) fn new(
        query: PagedQuery<'a>,
        batch_size: u32,
        primary_key: &ColumnSpec,
        property_columns: &[ColumnSpec],
        geometry: Option<(&str, WkbType)>,
    ) -> Self {
        let primary_key_index = usize::from(geometry.is_some());
        let mut columns: Vec<BatchColumn> =
            std::iter::once(super::primary_key_to_read(primary_key))
                .chain(property_columns.iter().cloned())
                .enumerate()
                .map(|(i, spec)| BatchColumn {
                    spec,
                    row_index: primary_key_index + i,
                })
                .collect();
        let wkb_type = geometry.map(|(name, wkb_type)| {
            columns.push(BatchColumn {
                spec: ColumnSpec {
                    name: name.to_string(),
                    column_type: ColumnType::Geometry,
                },
                row_index: 0,
            });
            wkb_type
        });

        let mut fields: Vec<Field> = columns
            .iter()
            .map(|column| column_spec_to_field(&column.spec, wkb_type.as_ref()))
            .collect();
        super::mark_primary_key(&mut fields[0]);

        Self {
            query,
            columns,
            wkb_type,
            batch_size: batch_size as usize,
            end_or_invalid_state: false,
            schema_ref: Arc::new(Schema::new(fields)),
        }
    }

    pub(super) fn schema(&self) -> SchemaRef {
        self.schema_ref.clone()
    }

    /// Read the current batch, and move to the next one if the batch is full.
    fn read_batch(&mut self) -> Result<RecordBatch> {
        let mut builders: Vec<ArrayBuilder> = self
            .columns
            .iter()
            .map(|column| {
                ArrayBuilder::new(
                    column.spec.column_type,
                    self.wkb_type.as_ref(),
                    self.batch_size,
                )
            })
            .collect();
        let mut n_rows = 0;
        let mut last_key = None;
        let mut rows = self.query.query()?;
        while let Some(row) = rows.next()? {
            for (column, builder) in self.columns.iter().zip(&mut builders) {
                builder.push(read_value(row, column.row_index)?)?;
            }
            n_rows += 1;
            // Only a full batch is followed by another one.
            if n_rows == self.batch_size {
                last_key = Some(super::non_null_primary_key(row, self.columns[0].row_index)?);
            }
        }
        drop(rows);

        if let Some(key) = last_key {
            self.query.advance(key);
        }

        let arrays = builders.into_iter().map(ArrayBuilder::finish).collect();
        Ok(RecordBatch::try_new(self.schema_ref.clone(), arrays)?)
    }
}

impl Iterator for BatchReader<'_> {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.end_or_invalid_state {
            return None;
        }

        let batch = match self.read_batch() {
            Ok(batch) => batch,
            Err(e) => {
                // I don't know in what case some error happens, but I bet it's unrecoverable.
                self.end_or_invalid_state = true;
                return Some(Err(e.into()));
            }
        };

        // If the result is less than the batch size, it means it reached the end.
        let result_size = batch.num_rows();
        if result_size < self.batch_size {
            self.end_or_invalid_state = true;
            if result_size == 0 {
                return None;
            }
        }

        Some(Ok(batch))
    }
}

/// The Arrow field to read a column as. The type must match the array that [`ArrayBuilder::new`]
/// builds.
fn column_spec_to_field(spec: &ColumnSpec, wkb_type: Option<&WkbType>) -> Field {
    let data_type = match (spec.column_type, wkb_type) {
        (ColumnType::Geometry, Some(wkb_type)) => return super::wkb_field(&spec.name, wkb_type),
        (ColumnType::Boolean, _) => DataType::Boolean,
        (ColumnType::Double, _) => DataType::Float64,
        (ColumnType::Integer, _) => DataType::Int64,
        (ColumnType::Varchar | ColumnType::Date | ColumnType::Datetime | ColumnType::Other, _) => {
            DataType::Utf8
        }
        (ColumnType::Blob, _) | (ColumnType::Geometry, None) => DataType::Binary,
    };
    Field::new(&spec.name, data_type, true)
}
