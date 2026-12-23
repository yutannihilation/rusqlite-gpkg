use crate::error::GpkgError;
use crate::types::{ColumnType, GeometryTypeSpec};

#[inline]
pub(crate) fn geometry_type_to_str(geometry_type: GeometryTypeSpec) -> &'static str {
    let geometry_type = match geometry_type {
        GeometryTypeSpec::Any => return "GEOMETRY",
        GeometryTypeSpec::Only(geometry_type) => geometry_type,
    };
    match geometry_type {
        wkb::reader::GeometryType::GeometryCollection => "GEOMETRYCOLLECTION",
        wkb::reader::GeometryType::Point => "POINT",
        wkb::reader::GeometryType::LineString => "LINESTRING",
        wkb::reader::GeometryType::Polygon => "POLYGON",
        wkb::reader::GeometryType::MultiPoint => "MULTIPOINT",
        wkb::reader::GeometryType::MultiLineString => "MULTILINESTRING",
        wkb::reader::GeometryType::MultiPolygon => "MULTIPOLYGON",
        _ => unreachable!(),
    }
}

#[inline]
pub(crate) fn geometry_type_from_str(
    geometry_type_str: &str,
) -> Result<GeometryTypeSpec, GpkgError> {
    let s = geometry_type_str;
    let geometry_type = if s.eq_ignore_ascii_case("GEOMETRY") {
        return Ok(GeometryTypeSpec::Any);
    } else if s.eq_ignore_ascii_case("GEOMETRYCOLLECTION") {
        wkb::reader::GeometryType::GeometryCollection
    } else if s.eq_ignore_ascii_case("POINT") {
        wkb::reader::GeometryType::Point
    } else if s.eq_ignore_ascii_case("LINESTRING") {
        wkb::reader::GeometryType::LineString
    } else if s.eq_ignore_ascii_case("POLYGON") {
        wkb::reader::GeometryType::Polygon
    } else if s.eq_ignore_ascii_case("MULTIPOINT") {
        wkb::reader::GeometryType::MultiPoint
    } else if s.eq_ignore_ascii_case("MULTILINESTRING") {
        wkb::reader::GeometryType::MultiLineString
    } else if s.eq_ignore_ascii_case("MULTIPOLYGON") {
        wkb::reader::GeometryType::MultiPolygon
    } else {
        return Err(GpkgError::UnsupportedGeometryType(
            geometry_type_str.to_string(),
        ));
    };
    Ok(GeometryTypeSpec::Only(geometry_type))
}

#[inline]
pub(crate) fn column_type_to_str(column_type: ColumnType) -> &'static str {
    match column_type {
        ColumnType::Integer => "INTEGER",
        ColumnType::Double => "DOUBLE",
        ColumnType::Varchar => "TEXT",
        ColumnType::Boolean => "BOOLEAN",
        ColumnType::Geometry => "GEOMETRY",
        ColumnType::Blob => "BLOB",
        ColumnType::Date => "DATE",
        ColumnType::Datetime => "DATETIME",
    }
}

#[inline]
pub(crate) fn column_type_from_str(column_type_str: &str) -> Option<ColumnType> {
    // Split off type arguments, if any
    let s = match column_type_str.split_once('(') {
        Some((prefix, _)) => prefix,
        None => column_type_str,
    };

    if s.eq_ignore_ascii_case("TINYINT")
        || s.eq_ignore_ascii_case("SMALLINT")
        || s.eq_ignore_ascii_case("MEDIUMINT")
        || s.eq_ignore_ascii_case("INT")
        || s.eq_ignore_ascii_case("INTEGER")
    {
        Some(ColumnType::Integer)
    } else if s.eq_ignore_ascii_case("DOUBLE")
        || s.eq_ignore_ascii_case("FLOAT")
        || s.eq_ignore_ascii_case("REAL")
    {
        Some(ColumnType::Double)
    } else if s.eq_ignore_ascii_case("TEXT") {
        Some(ColumnType::Varchar)
    } else if s.eq_ignore_ascii_case("BOOLEAN") {
        Some(ColumnType::Boolean)
    } else if s.eq_ignore_ascii_case("DATE") {
        Some(ColumnType::Date)
    } else if s.eq_ignore_ascii_case("DATETIME") {
        Some(ColumnType::Datetime)
    } else if s.eq_ignore_ascii_case("BLOB") {
        Some(ColumnType::Blob)
    } else if s.eq_ignore_ascii_case("GEOMETRY")
        || s.eq_ignore_ascii_case("POINT")
        || s.eq_ignore_ascii_case("LINESTRING")
        || s.eq_ignore_ascii_case("POLYGON")
        || s.eq_ignore_ascii_case("MULTIPOINT")
        || s.eq_ignore_ascii_case("MULTILINESTRING")
        || s.eq_ignore_ascii_case("MULTIPOLYGON")
        || s.eq_ignore_ascii_case("GEOMETRYCOLLECTION")
    {
        Some(ColumnType::Geometry)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::column_type_from_str;
    use crate::types::ColumnType;

    #[test]
    fn column_type_from_str_ignores_type_arguments() {
        let column_type_str = "TEXT(120)";
        let result = column_type_from_str(column_type_str);
        assert_eq!(result, Some(ColumnType::Varchar));
    }
}
