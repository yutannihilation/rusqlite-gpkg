use super::layer_reader::{GEOMETRY_INDEX, PRIMARY_INDEX, read_id};
use super::{GpkgFeature, gpkg_geometry_to_wkb, parse_wkb};
use crate::Value;
use crate::error::{GpkgError, Result};
use crate::types::ColumnSpec;
use std::collections::HashMap;
use std::rc::Rc;
use wkb::reader::Wkb;

/// A feature that borrows from the current row of a query.
///
/// [`GpkgLayer::for_each_feature()`](crate::GpkgLayer::for_each_feature) passes
/// one to its closure for each row. Nothing is copied out of SQLite: the
/// geometry and the properties are read from the row when they are asked for,
/// and text and blob values point into SQLite's own memory. That is why a
/// `GpkgFeatureRef` cannot be kept after the closure returns; use
/// [`to_owned()`](Self::to_owned) to get a [`GpkgFeature`] that can.
///
/// Reading a property can fail, because the value is only looked at when it is
/// asked for (SQLite does not guarantee that a text value is valid UTF-8, for
/// example). So the accessors return a `Result`, unlike those of
/// [`GpkgFeature`].
pub struct GpkgFeatureRef<'a> {
    row: &'a rusqlite::Row<'a>,
    id: i64,
    geometry: Option<&'a [u8]>,
    property_columns: &'a [ColumnSpec],
    property_index_by_name: &'a Rc<HashMap<String, usize>>,
}

// With this many property columns or fewer, comparing the names one by one is
// faster than hashing the name to look it up.
const MAX_COLUMNS_TO_SCAN: usize = 8;

impl<'a> GpkgFeatureRef<'a> {
    /// Wrap a row of a query that selects the geometry, the primary key, and
    /// then the property columns.
    ///
    /// The primary key and the geometry are checked here, so that a row that
    /// `GpkgLayer::features()` rejects is rejected in the same way.
    pub(super) fn new(
        row: &'a rusqlite::Row<'a>,
        property_columns: &'a [ColumnSpec],
        property_index_by_name: &'a Rc<HashMap<String, usize>>,
    ) -> Result<Self> {
        let id = read_id(row, PRIMARY_INDEX)?;
        let geometry = match row.get_ref(GEOMETRY_INDEX)? {
            rusqlite::types::ValueRef::Null => None,
            rusqlite::types::ValueRef::Blob(bytes) => Some(bytes),
            other => {
                let name = row.as_ref().column_name(GEOMETRY_INDEX)?;
                return Err(rusqlite::Error::InvalidColumnType(
                    GEOMETRY_INDEX,
                    name.to_string(),
                    other.data_type(),
                )
                .into());
            }
        };

        Ok(Self {
            row,
            id,
            geometry,
            property_columns,
            property_index_by_name,
        })
    }

    /// Return the primary key value.
    pub fn id(&self) -> i64 {
        self.id
    }

    /// Decode the geometry column into WKB.
    ///
    /// This returns [`GpkgError::UnsupportedGeometryType`] for a curve.
    ///
    /// The WKB borrows from the row, like the feature itself.
    pub fn geometry(&self) -> Result<Wkb<'a>> {
        let bytes = self.geometry.ok_or(GpkgError::NullGeometryValue)?;
        gpkg_geometry_to_wkb(bytes)
    }

    /// Read a property by name.
    ///
    /// This returns [`GpkgError::MissingProperty`] if the layer has no
    /// property column of that name.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// layer.for_each_feature(|feature| {
    ///     let name: &str = feature.property("name")?.try_into()?;
    ///     println!("{name}");
    ///     Ok(())
    /// })?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn property(&self, name: &str) -> Result<ValueRef<'a>> {
        let index = if self.property_columns.len() <= MAX_COLUMNS_TO_SCAN {
            self.property_columns
                .iter()
                .position(|column| column.name == name)
        } else {
            self.property_index_by_name.get(name).copied()
        };
        match index {
            Some(index) => read_property(self.row, index),
            None => Err(GpkgError::MissingProperty {
                property: name.to_string(),
            }),
        }
    }

    /// Read a property by its position among the property columns.
    ///
    /// The position is the one that
    /// [`GpkgLayer::property_index()`](crate::GpkgLayer::property_index)
    /// returns, and the index of the column in
    /// [`GpkgLayer::property_columns`](crate::GpkgLayer::property_columns).
    /// Looking it up once before the loop avoids hashing the name for every
    /// feature.
    ///
    /// If the feature was read with
    /// [`GpkgLayer::select_columns()`](crate::GpkgLayer::select_columns), the
    /// position is among the selected columns. Get it from
    /// [`GpkgLayerReader::property_index()`](crate::GpkgLayerReader::property_index)
    /// instead: the one of the layer can be that of another column.
    ///
    /// This returns [`GpkgError::MissingProperty`] if `index` is out of range.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::{Gpkg, GpkgError};
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// let value_idx = layer
    ///     .property_index("value")
    ///     .ok_or_else(|| GpkgError::MissingProperty {
    ///         property: "value".to_string(),
    ///     })?;
    /// let mut sum = 0.0;
    /// layer.for_each_feature(|feature| {
    ///     let value: f64 = feature.property_at(value_idx)?.try_into()?;
    ///     sum += value;
    ///     Ok(())
    /// })?;
    /// # Ok::<(), GpkgError>(())
    /// ```
    pub fn property_at(&self, index: usize) -> Result<ValueRef<'a>> {
        if index >= self.property_columns.len() {
            return Err(GpkgError::MissingProperty {
                property: format!("#{index}"),
            });
        }
        read_property(self.row, index)
    }

    /// Return the number of properties.
    pub fn property_count(&self) -> usize {
        self.property_columns.len()
    }

    /// Iterate over the property values, in the order of
    /// [`GpkgLayer::property_columns`](crate::GpkgLayer::property_columns), or
    /// of [`GpkgLayerReader::property_columns`](crate::GpkgLayerReader::property_columns)
    /// if only some of the columns were selected.
    pub fn properties(&self) -> impl Iterator<Item = Result<ValueRef<'a>>> + use<'a> {
        let row = self.row;
        (0..self.property_columns.len()).map(move |index| read_property(row, index))
    }

    /// Copy the feature into a [`GpkgFeature`], which owns its data and can be
    /// kept after the row is gone.
    pub fn to_owned(&self) -> Result<GpkgFeature> {
        // Collecting into a `Result` would not reserve memory for all of them.
        let mut properties = Vec::with_capacity(self.property_count());
        for value in self.properties() {
            properties.push(value?.into());
        }

        Ok(GpkgFeature {
            id: self.id,
            geometry: self.geometry.map(<[u8]>::to_vec),
            properties,
            property_index_by_name: Rc::clone(self.property_index_by_name),
        })
    }
}

// The property columns follow the geometry and the primary key.
const FIRST_PROPERTY_INDEX: usize = 2;

fn read_property<'a>(row: &'a rusqlite::Row<'a>, index: usize) -> Result<ValueRef<'a>> {
    read_value(row, index + FIRST_PROPERTY_INDEX)
}

/// Read a column of a row without copying the value.
pub(crate) fn read_value<'a>(row: &'a rusqlite::Row<'_>, column: usize) -> Result<ValueRef<'a>> {
    let value = match row.get_ref(column)? {
        rusqlite::types::ValueRef::Null => ValueRef::Null,
        rusqlite::types::ValueRef::Integer(value) => ValueRef::Integer(value),
        rusqlite::types::ValueRef::Real(value) => ValueRef::Real(value),
        rusqlite::types::ValueRef::Text(bytes) => {
            // SQLite does not guarantee that a TEXT value is valid UTF-8.
            let text =
                std::str::from_utf8(bytes).map_err(|e| rusqlite::Error::Utf8Error(column, e))?;
            ValueRef::Text(text)
        }
        rusqlite::types::ValueRef::Blob(bytes) => ValueRef::Blob(bytes),
    };
    Ok(value)
}

/// Borrowed dynamic value of a property, the counterpart of [`Value`].
///
/// [`GpkgFeatureRef`] returns its properties as `ValueRef`s. Text and blob
/// values borrow from the row they were read from, so reading them does not
/// allocate. Convert with `try_into()` as with [`Value`], or match directly;
/// `Value::from()` makes an owned copy.
///
/// ```
/// use rusqlite_gpkg::{Value, ValueRef};
///
/// let value = ValueRef::Text("alpha");
/// let name: &str = value.try_into()?;
/// assert_eq!(name, "alpha");
/// assert_eq!(Value::from(value), Value::Text("alpha".to_string()));
/// # Ok::<(), rusqlite_gpkg::GpkgError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ValueRef<'a> {
    Null,
    Integer(i64),
    Real(f64),
    Text(&'a str),
    Blob(&'a [u8]),
}

impl From<ValueRef<'_>> for Value {
    #[inline]
    fn from(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(value) => Value::Integer(value),
            ValueRef::Real(value) => Value::Real(value),
            ValueRef::Text(value) => Value::Text(value.to_string()),
            ValueRef::Blob(value) => Value::Blob(value.to_vec()),
        }
    }
}

impl ValueRef<'_> {
    /// The name of the SQLite type, for error messages.
    pub(crate) fn type_name(&self) -> &'static str {
        match self {
            ValueRef::Null => "NULL",
            ValueRef::Integer(_) => "INTEGER",
            ValueRef::Real(_) => "REAL",
            ValueRef::Text(_) => "TEXT",
            ValueRef::Blob(_) => "BLOB",
        }
    }

    /// The SQLite type and the value, for error messages. A long text is cut, and only the length of
    /// a BLOB is shown.
    #[cfg(feature = "arrow")]
    pub(crate) fn describe(&self) -> String {
        const MAX_CHARS: usize = 100;
        let type_name = self.type_name();
        match self {
            ValueRef::Null => type_name.to_string(),
            ValueRef::Integer(value) => format!("{type_name} {value}"),
            ValueRef::Real(value) => format!("{type_name} {value:?}"),
            ValueRef::Text(value) => match value.char_indices().nth(MAX_CHARS) {
                Some((end, _)) => format!("{type_name} {:?}...", &value[..end]),
                None => format!("{type_name} {value:?}"),
            },
            ValueRef::Blob(value) => format!("{type_name} of length {}", value.len()),
        }
    }
}

#[inline]
fn invalid_type(expected: &'static str, value: ValueRef<'_>) -> GpkgError {
    GpkgError::ValueTypeMismatch {
        expected,
        actual: value.type_name(),
    }
}

// The conversions below accept the same values as those of `Value`.

macro_rules! impl_try_from_int {
    ($($t:ty),+) => {
        $(
            impl TryFrom<ValueRef<'_>> for $t {
                type Error = GpkgError;

                #[inline]
                fn try_from(value: ValueRef<'_>) -> Result<Self> {
                    match value {
                        ValueRef::Integer(v) => <$t>::try_from(v).map_err(|_| {
                            GpkgError::ValueOutOfRange {
                                target: stringify!($t),
                            }
                        }),
                        _ => Err(invalid_type(stringify!($t), value)),
                    }
                }
            }
        )+
    };
}

impl_try_from_int!(i64, i32, i16, i8, isize, u64, u32, u16, u8, usize);

impl TryFrom<ValueRef<'_>> for f64 {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'_>) -> Result<Self> {
        match value {
            ValueRef::Real(v) => Ok(v),
            ValueRef::Integer(v) => Ok(v as f64),
            _ => Err(invalid_type("f64", value)),
        }
    }
}

impl TryFrom<ValueRef<'_>> for f32 {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'_>) -> Result<Self> {
        match value {
            ValueRef::Real(v) => Ok(v as f32),
            ValueRef::Integer(v) => Ok(v as f32),
            _ => Err(invalid_type("f32", value)),
        }
    }
}

impl TryFrom<ValueRef<'_>> for bool {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'_>) -> Result<Self> {
        match value {
            ValueRef::Integer(v) => Ok(v != 0),
            _ => Err(invalid_type("bool", value)),
        }
    }
}

impl<'a> TryFrom<ValueRef<'a>> for &'a str {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'a>) -> Result<Self> {
        match value {
            ValueRef::Text(s) => Ok(s),
            _ => Err(invalid_type("&str", value)),
        }
    }
}

impl TryFrom<ValueRef<'_>> for String {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'_>) -> Result<Self> {
        match value {
            ValueRef::Text(s) => Ok(s.to_string()),
            _ => Err(invalid_type("String", value)),
        }
    }
}

impl<'a> TryFrom<ValueRef<'a>> for &'a [u8] {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'a>) -> Result<Self> {
        match value {
            ValueRef::Blob(bytes) => Ok(bytes),
            _ => Err(invalid_type("&[u8]", value)),
        }
    }
}

impl TryFrom<ValueRef<'_>> for Vec<u8> {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'_>) -> Result<Self> {
        match value {
            ValueRef::Blob(bytes) => Ok(bytes.to_vec()),
            _ => Err(invalid_type("Vec<u8>", value)),
        }
    }
}

impl<'a> TryFrom<ValueRef<'a>> for Wkb<'a> {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'a>) -> Result<Self> {
        match value {
            ValueRef::Blob(bytes) => {
                // A GeoPackage geometry starts with the magic "GP".
                if bytes.len() >= 4 && bytes[0] == 0x47 && bytes[1] == 0x50 {
                    return gpkg_geometry_to_wkb(bytes);
                }
                parse_wkb(bytes)
            }
            _ => Err(invalid_type("Wkb", value)),
        }
    }
}

impl<'a, T> TryFrom<ValueRef<'a>> for Option<T>
where
    T: TryFrom<ValueRef<'a>, Error = GpkgError>,
{
    type Error = GpkgError;

    #[inline]
    fn try_from(value: ValueRef<'a>) -> Result<Self> {
        match value {
            ValueRef::Null => Ok(None),
            _ => Ok(Some(T::try_from(value)?)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ValueRef;
    use crate::gpkg::layer_reader::tests::assert_same_features;
    use crate::params;
    use crate::{ColumnSpec, ColumnType, DimensionSpec, GeometryType, Gpkg, GpkgError, GpkgLayer};
    use crate::{Result, Value};
    use geo_traits::{CoordTrait, GeometryTrait, PointTrait};
    use geo_types::Point;

    #[cfg(feature = "arrow")]
    #[test]
    fn describe_shows_the_type_and_the_value() {
        let long_text = "あ".repeat(101);
        let cut_text = format!("TEXT \"{}\"...", "あ".repeat(100));
        for (value, expected) in [
            (ValueRef::Null, "NULL"),
            (ValueRef::Integer(-1), "INTEGER -1"),
            (ValueRef::Real(1.0), "REAL 1.0"),
            (ValueRef::Text(""), r#"TEXT """#),
            (ValueRef::Text("a\nb"), r#"TEXT "a\nb""#),
            (ValueRef::Text(&long_text), &cut_text),
            (ValueRef::Blob(&[0, 1]), "BLOB of length 2"),
        ] {
            assert_eq!(value.describe(), expected);
        }
    }

    /// Create a layer of points with the properties `name` (text) and `value`
    /// (integer), and one feature per item of `rows`.
    fn create_layer(gpkg: &Gpkg, rows: &[(&str, i64)]) -> Result<GpkgLayer> {
        let columns = [
            ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            },
        ];
        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;
        for (name, value) in rows {
            layer.insert(
                Point::new(*value as f64, -(*value as f64)),
                params![*name, *value],
            )?;
        }
        Ok(layer)
    }

    fn point_xy(wkb: &wkb::reader::Wkb<'_>) -> (f64, f64) {
        match wkb.as_type() {
            geo_traits::GeometryType::Point(point) => {
                let coord = point.coord().expect("coord");
                (coord.x(), coord.y())
            }
            _ => panic!("not a point"),
        }
    }

    #[test]
    fn for_each_feature_visits_every_feature_in_order() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1), ("beta", 2), ("gamma", 3)])?;

        let mut seen = Vec::new();
        layer.for_each_feature(|feature| {
            let name: &str = feature.property("name")?.try_into()?;
            let value: i64 = feature.property("value")?.try_into()?;
            let xy = point_xy(&feature.geometry()?);
            seen.push((feature.id(), name.to_string(), value, xy));
            Ok(())
        })?;

        assert_eq!(
            seen,
            [
                (1, "alpha".to_string(), 1, (1.0, -1.0)),
                (2, "beta".to_string(), 2, (2.0, -2.0)),
                (3, "gamma".to_string(), 3, (3.0, -3.0)),
            ]
        );
        Ok(())
    }

    #[test]
    fn for_each_feature_on_empty_layer_does_not_call_the_closure() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[])?;

        let mut calls = 0;
        layer.for_each_feature(|_| {
            calls += 1;
            Ok(())
        })?;
        assert_eq!(calls, 0);
        Ok(())
    }

    #[test]
    fn properties_can_be_read_by_position() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1), ("beta", 2)])?;
        let name_idx = layer.property_index("name").expect("name");
        let value_idx = layer.property_index("value").expect("value");

        let mut sum = 0;
        let mut names = Vec::new();
        layer.for_each_feature(|feature| {
            assert_eq!(feature.property_count(), 2);
            let value: i64 = feature.property_at(value_idx)?.try_into()?;
            sum += value;
            let name: String = feature.property_at(name_idx)?.try_into()?;
            names.push(name);

            let all = feature.properties().collect::<Result<Vec<_>>>()?;
            assert_eq!(all, [feature.property("name")?, feature.property("value")?]);
            Ok(())
        })?;

        assert_eq!(sum, 3);
        assert_eq!(names, ["alpha", "beta"]);
        Ok(())
    }

    #[test]
    fn missing_property_is_an_error() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1)])?;

        let result = layer.for_each_feature(|feature| {
            feature.property("missing")?;
            Ok(())
        });
        assert!(matches!(
            result,
            Err(GpkgError::MissingProperty { property }) if property == "missing"
        ));

        // The geometry and the primary key are not properties.
        let result = layer.for_each_feature(|feature| {
            feature.property("geom")?;
            Ok(())
        });
        assert!(matches!(result, Err(GpkgError::MissingProperty { .. })));

        let result = layer.for_each_feature(|feature| {
            feature.property_at(2)?;
            Ok(())
        });
        assert!(matches!(result, Err(GpkgError::MissingProperty { .. })));
        Ok(())
    }

    #[test]
    fn to_owned_gives_the_same_feature_as_features() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1), ("beta", 2)])?;
        gpkg.conn
            .execute("UPDATE points SET name = NULL WHERE fid = 2", [])?;

        let mut owned = Vec::new();
        layer.for_each_feature(|feature| {
            owned.push(feature.to_owned()?);
            Ok(())
        })?;

        let expected = layer.features()?;
        assert_same_features(&owned, &expected)?;
        assert_eq!(owned[0].property("name"), Some(Value::from("alpha")));
        assert_eq!(owned[1].property("name"), Some(Value::Null));
        Ok(())
    }

    #[test]
    fn null_geometry_is_reported_when_read() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1)])?;
        gpkg.conn.execute("UPDATE points SET geom = NULL", [])?;

        layer.for_each_feature(|feature| {
            assert_eq!(feature.id(), 1);
            assert!(matches!(
                feature.geometry(),
                Err(GpkgError::NullGeometryValue)
            ));
            // The properties can still be read.
            assert_eq!(feature.property("name")?, ValueRef::Text("alpha"));
            Ok(())
        })
    }

    #[test]
    fn geometry_that_is_not_a_blob_stops_the_iteration() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1)])?;
        // The triggers of the spatial index reject a geometry that is not a blob.
        let triggers = gpkg
            .conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'trigger'")?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(!triggers.is_empty());
        for trigger in triggers {
            gpkg.conn
                .execute(&format!(r#"DROP TRIGGER "{trigger}""#), [])?;
        }
        gpkg.conn
            .execute("UPDATE points SET geom = 'not a geometry'", [])?;

        let mut calls = 0;
        let result = layer.for_each_feature(|_| {
            calls += 1;
            Ok(())
        });
        assert!(matches!(
            result,
            Err(GpkgError::Sql(rusqlite::Error::InvalidColumnType(0, name, _))) if name == "geom"
        ));
        assert_eq!(calls, 0);
        Ok(())
    }

    #[test]
    fn invalid_utf8_is_an_error_only_when_the_value_is_read() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1)])?;
        gpkg.conn
            .execute("UPDATE points SET name = CAST(x'fffe' AS TEXT)", [])?;

        // A property that is not read is not looked at.
        layer.for_each_feature(|feature| {
            assert_eq!(feature.property("value")?, ValueRef::Integer(1));
            Ok(())
        })?;

        // Columns are selected as geometry, primary key, and then properties.
        let result = layer.for_each_feature(|feature| {
            feature.property("name")?;
            Ok(())
        });
        assert!(matches!(
            result,
            Err(GpkgError::Sql(rusqlite::Error::Utf8Error(2, _)))
        ));
        Ok(())
    }

    #[test]
    fn error_from_the_closure_stops_the_iteration() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1), ("beta", 2), ("gamma", 3)])?;

        let mut calls = 0;
        let result = layer.for_each_feature(|feature| {
            calls += 1;
            // "alpha" is not an integer.
            let _: i64 = feature.property("name")?.try_into()?;
            Ok(())
        });
        assert!(matches!(
            result,
            Err(GpkgError::ValueTypeMismatch {
                expected: "i64",
                actual: "TEXT"
            })
        ));
        assert_eq!(calls, 1);
        Ok(())
    }

    #[test]
    fn try_for_each_feature_passes_the_error_of_the_closure_through() -> Result<()> {
        #[derive(Debug)]
        enum MyError {
            Gpkg(GpkgError),
            Found(i64),
        }
        impl From<GpkgError> for MyError {
            fn from(e: GpkgError) -> Self {
                MyError::Gpkg(e)
            }
        }

        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer(&gpkg, &[("alpha", 1), ("beta", 2), ("gamma", 3)])?;

        // An error of the caller's own type also serves to stop early.
        let mut calls = 0;
        let result = layer.try_for_each_feature(|feature| -> std::result::Result<(), MyError> {
            calls += 1;
            let name: &str = feature.property("name")?.try_into()?;
            if name == "beta" {
                return Err(MyError::Found(feature.id()));
            }
            Ok(())
        });
        assert!(matches!(result, Err(MyError::Found(2))));
        assert_eq!(calls, 2);

        // An error of this crate is converted.
        let result = layer.try_for_each_feature(|feature| -> std::result::Result<(), MyError> {
            feature.property("missing")?;
            Ok(())
        });
        assert!(matches!(
            result,
            Err(MyError::Gpkg(GpkgError::MissingProperty { .. }))
        ));
        Ok(())
    }

    #[test]
    fn value_ref_conversions_match_those_of_value() -> Result<()> {
        let blob = [1_u8, 2, 3];
        let values = [
            ValueRef::Null,
            ValueRef::Integer(0),
            ValueRef::Integer(1),
            ValueRef::Integer(300),
            ValueRef::Integer(-1),
            ValueRef::Real(1.5),
            ValueRef::Text("alpha"),
            ValueRef::Blob(&blob),
        ];

        // Compare the outcome of both conversions, including the error.
        macro_rules! assert_same {
            ($value:expr, $($t:ty),+) => {
                $(
                    let borrowed: Result<$t> = $value.try_into();
                    let owned: Result<$t> = Value::from($value).try_into();
                    assert_eq!(
                        format!("{borrowed:?}"),
                        format!("{owned:?}"),
                        "{:?} as {}",
                        $value,
                        stringify!($t)
                    );
                )+
            };
        }
        for value in values {
            assert_same!(
                value,
                i64,
                i32,
                i16,
                i8,
                isize,
                u64,
                u32,
                u16,
                u8,
                usize,
                f64,
                f32,
                bool,
                String,
                Vec<u8>,
                Option<i64>,
                Option<u8>,
                Option<f64>,
                Option<bool>,
                Option<String>,
                Option<Vec<u8>>
            );
        }

        let name: &str = ValueRef::Text("alpha").try_into()?;
        assert_eq!(name, "alpha");
        let name: Option<&str> = ValueRef::Null.try_into()?;
        assert_eq!(name, None);
        let name: Option<String> = ValueRef::Text("alpha").try_into()?;
        assert_eq!(name.as_deref(), Some("alpha"));
        let bytes: &[u8] = ValueRef::Blob(&blob).try_into()?;
        assert_eq!(bytes, blob);
        assert!(matches!(
            <&str>::try_from(ValueRef::Integer(1)),
            Err(GpkgError::ValueTypeMismatch {
                expected: "&str",
                actual: "INTEGER"
            })
        ));
        assert!(matches!(
            <&[u8]>::try_from(ValueRef::Text("alpha")),
            Err(GpkgError::ValueTypeMismatch {
                expected: "&[u8]",
                actual: "TEXT"
            })
        ));
        Ok(())
    }

    #[test]
    fn value_ref_converts_a_geometry_blob_to_wkb() -> Result<()> {
        let mut wkb_bytes = Vec::new();
        wkb::writer::write_geometry(&mut wkb_bytes, &Point::new(1.0, 2.0), &Default::default())?;
        // The header of a GeoPackage geometry: magic, version, flags (little
        // endian, no envelope), and the SRS id.
        let mut gpkg_bytes = vec![0x47, 0x50, 0x00, 0x01];
        gpkg_bytes.extend_from_slice(&4326_i32.to_le_bytes());
        gpkg_bytes.extend_from_slice(&wkb_bytes);

        // Both plain WKB and a GeoPackage geometry are accepted, as for `Value`.
        for bytes in [&wkb_bytes, &gpkg_bytes] {
            let wkb: wkb::reader::Wkb<'_> = ValueRef::Blob(bytes).try_into()?;
            assert_eq!(wkb.dimension(), wkb::reader::Dimension::Xy);
            assert_eq!(point_xy(&wkb), (1.0, 2.0));
        }
        assert!(matches!(
            wkb::reader::Wkb::try_from(ValueRef::Text("POINT (1 2)")),
            Err(GpkgError::ValueTypeMismatch { .. })
        ));
        Ok(())
    }
}
