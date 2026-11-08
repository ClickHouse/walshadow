//! PG → CH type bridge.
//!
//! `EmitterConfig.tables` (TOML) is operator-pinned override; bridge is
//! fallback for relations matched by namespace pattern only. DDL applicator
//! consumes bridge via `ch_ddl::DdlApplicator`. Default reconstructed from
//! PG `attmissingval[1]`.
//!
//! ## Type matrix
//!
//! | PG type | CH type | Note |
//! |---|---|---|
//! | `bool` | `Bool` | |
//! | `char` | `Int8` | PG's `"char"` 1-byte type |
//! | `int2/4/8` | `Int16/32/64` | |
//! | `oid` | `UInt32` | |
//! | `float4/8` | `Float32/64` | |
//! | `numeric(p,s)` | `Decimal(p,s)` (p ≤ 76, or 153 with `Decimal512`), else `String` | |
//! | `varchar(n)`, `bpchar(n)`, `text`, `name` | `String` | CH has no length cap |
//! | `bytea` | `String` | CH binary lands in String columns |
//! | `date` | `Date32` | infinity requires explicit substitution |
//! | `time(p)` | `Time64(p)` | p ≤ 6, microseconds since midnight |
//! | `timetz` | `String` | preserves UTC offset text |
//! | `timestamp` / `timestamptz` | `DateTime64(p, 'UTC')` p ≤ 6 | |
//! | `interval` | `String` | |
//! | `uuid` | `UUID` | |
//! | `inet` / `cidr` | `String` | |
//! | `json` / `jsonb` | `String` | document text |
//! | `hstore` | `Map(String, Nullable(String))` | by type name |
//! | `vector` / `halfvec` | `Array(Float32)` | pgvector, by type name |
//! | `geography` / `geometry` | `Point`, `MultiPoint`, `LineString`, `Polygon`, `MultiLineString`, `MultiPolygon` | 2-D typmod subtype, `MultiPoint` on CH 26.8+; else `String` WKT |
//! | `<elem>[]` | `Array(Nullable(<elem>))` | 1-D supported elems, else String |
//! | unknown | `String` | oracle converts, never raw bytes |
//!
//! Nullability: `not_null = false` wraps inner in `Nullable(_)` unless
//! column is in CH `ORDER BY` (PK columns must stay non-nullable; caller
//! enforces). CH nests only scalars and `Point` in `Nullable`, so arrays,
//! maps and other geo types store NULL as empty.
//!
//! ## Default expression
//!
//! `attmissingval` arrives as on-disk PG bytes (pinned worker, SQL path for
//! types with a wire codec) or element text (other SQL-path types). Tier-3
//! bytes resolve to text through shadow PG first.
//! The default encodes into its column as a row would, and
//! `column_literal` renders that cell as the `ADD COLUMN` default

use crate::ascii_buf::{AsciiArray, AsciiBuf};
use crate::ch::types::{self, ServerVersion};
use crate::decode::codecs::format_time_us;
use crate::decode::heap_decoder::{TextDatum, text_datum};
use crate::emit::column::{ColumnBuf, decimal_le_to_text, encode_default};
use crate::mimalloc;
use crate::schema::{
    BOOLOID, BPCHAROID, BYTEAOID, CHAROID, CIDOID, CIDROID, DATEOID, FLOAT4OID, FLOAT8OID, INETOID,
    INT2OID, INT4OID, INT8OID, INTERVALOID, JSONBOID, JSONOID, MONEYOID, MissingDefault, NAMEOID,
    NUMERICOID, OID8OID, OIDOID, PG_LSNOID, RelAttr, TEXTOID, TIMEOID, TIMESTAMPOID,
    TIMESTAMPTZOID, TIMETZOID, UUIDOID, VARCHAROID, XID8OID, XIDOID,
};
use clickhouse_c::{Allocator, Kind, TypeAst};
use walrus::time::civil_from_days;

/// PG `VARHDRSZ`, 4-byte varlena header, used by `typmod` packing
const VARHDRSZ: i32 = 4;
/// CH `Decimal256` precision ceiling
const CH_DECIMAL256_MAX_PRECISION: i32 = 76;
/// CH `Decimal512` precision ceiling, CH 26.12+
const CH_DECIMAL512_MAX_PRECISION: i32 = 153;
/// PG `MAX_TIMESTAMP_PRECISION` and `MAX_TIME_PRECISION`
const PG_TEMPORAL_MAX_PRECISION: i32 = 6;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedColumn {
    pub ch_type: String,
    /// SQL fragment after `DEFAULT ` (no keyword); `None` when no
    /// missing-default or rendering not possible
    pub default_sql: Option<String>,
}

/// `pk_member = true` forces non-nullable: CH refuses `Nullable` in `ORDER BY`.
/// `server_version` gates types later CH added
pub fn map(att: &RelAttr, pk_member: bool, server_version: ServerVersion) -> ResolvedColumn {
    let mut inner = base_type_for(att, server_version);
    let wants_null = !pk_member && !att.not_null;
    if wants_null && inner == "Point" && !server_version.nullable_tuple() {
        inner = "String".into();
    }
    let nullable = wants_null && !types::nullable_forbidden(&inner, server_version);
    let ch_type = if nullable {
        format!("Nullable({inner})")
    } else {
        inner.clone()
    };
    let default_sql = render_default(att, &inner);
    ResolvedColumn {
        ch_type,
        default_sql,
    }
}

/// Inner CH type without `Nullable(_)`; [`map`] adds wrap
pub fn base_type_for(att: &RelAttr, server_version: ServerVersion) -> String {
    match att.type_oid {
        BOOLOID => "Bool".into(),
        CHAROID => "Int8".into(),
        INT2OID => "Int16".into(),
        INT4OID => "Int32".into(),
        INT8OID | MONEYOID => "Int64".into(),
        OIDOID | XIDOID | CIDOID => "UInt32".into(),
        OID8OID | XID8OID | PG_LSNOID => "UInt64".into(),
        FLOAT4OID => "Float32".into(),
        FLOAT8OID => "Float64".into(),
        NUMERICOID => numeric_ch_type(att.typmod, server_version.decimal512()),
        TEXTOID | VARCHAROID | BPCHAROID | NAMEOID | BYTEAOID => "String".into(),
        DATEOID => "Date32".into(),
        // `ch::exec_drain` sends `enable_time_time64_type` that Time64 DDL needs
        // CH time types cannot store `timetz` UTC offsets or intervals
        TIMEOID => format!("Time64({})", temporal_precision(att.typmod)),
        TIMETZOID | INTERVALOID => "String".into(),
        TIMESTAMPOID | TIMESTAMPTZOID => datetime64_ch_type(att.typmod),
        UUIDOID => "UUID".into(),
        INETOID | CIDROID => "String".into(),
        JSONOID | JSONBOID => "String".into(),
        // Extension / array types carry dynamic OIDs, so match on the type
        // name: `hstore` → Map, `vector` (pgvector) → Array(Float32),
        // PostGIS → its typmod's geo type, `_<elem>` (PG array convention) →
        // Array of a supported element, else the String fallback.
        _ => {
            if matches!(att.type_name.as_str(), "geometry" | "geography") {
                postgis_ch_type(att.typmod, server_version.multipoint()).into()
            } else if att.type_name == "hstore" {
                "Map(String, Nullable(String))".into()
            } else if att.type_name == "vector" || att.type_name == "halfvec" {
                "Array(Float32)".into()
            } else if let Some(arr) = array_ch_type(att) {
                arr
            } else {
                "String".into()
            }
        }
    }
}

/// CH geo type of a PostGIS typmod: subtype in bits 2..8, Z and M in bits 1
/// and 0. CH geo types are 2-D and have no collection, so the rest render WKT
fn postgis_ch_type(typmod: i32, multipoint: bool) -> &'static str {
    if typmod < 0 || typmod & 0b11 != 0 {
        return "String";
    }
    match (typmod >> 2) & 0x3f {
        1 => "Point",
        2 => "LineString",
        3 => "Polygon",
        4 if multipoint => "MultiPoint",
        5 => "MultiLineString",
        6 => "MultiPolygon",
        _ => "String",
    }
}

/// PG array type name (`_int4`, `_text`, …) or domain element base →
/// `Array(Nullable(<elem>))` for supported element types; `None` (→ String
/// fallback) for anything else, including multi-dim-only element names
/// walshadow can't render natively.
fn array_ch_type(att: &RelAttr) -> Option<String> {
    let elem = match &att.domain_elem {
        Some(elem) => &elem.base_name,
        None => att.type_name.strip_prefix('_')?,
    };
    let inner = match elem {
        "int2" => "Int16",
        "int4" => "Int32",
        "int8" => "Int64",
        "oid" => "UInt32",
        "float4" => "Float32",
        "float8" => "Float64",
        "bool" => "Bool",
        "text" | "varchar" | "bpchar" | "name" | "citext" => "String",
        "uuid" => "UUID",
        _ => "String",
    };
    Some(format!("Array(Nullable({inner}))"))
}

/// Render post-`DEFAULT ` fragment from `missing_default` (PG fast-path
/// `ALTER TABLE ... ADD COLUMN ... DEFAULT k`). `None` when no fast-path
/// default or value not cleanly expressible as CH literal
fn render_default(att: &RelAttr, ch_inner: &str) -> Option<String> {
    if let Some(MissingDefault::Text(text)) = &att.missing_default
        && matches!(text_datum(att.type_oid, text.as_bytes()), TextDatum::Null)
    {
        return None;
    }
    if let Some(buf) = encode_default(att, ch_inner) {
        return column_literal(&buf, ch_inner);
    }
    let Some(MissingDefault::Text(text)) = &att.missing_default else {
        return None;
    };
    pending_text_literal(text, ch_inner)
}

/// Decode `pg_attribute.atttypmod` for `numeric(p, s)`. Falls back to
/// `String` when precision exceeds CH ceiling, scale outside `0 ≤ s ≤ p`, or
/// typmod unset (`-1` unconstrained numeric may hold NaN/±Inf that `Decimal`
/// can't hold)
fn numeric_ch_type(typmod: i32, decimal512: bool) -> String {
    if typmod < VARHDRSZ {
        return "String".into();
    }
    let packed = typmod - VARHDRSZ;
    let precision = (packed >> 16) & 0xFFFF;
    let scale_raw = packed & 0xFFFF;
    // PG packs scale as signed 16-bit (PG 15+ allows negative). CH
    // `Decimal(p,s)` requires `0 ≤ s ≤ p`
    let scale = if scale_raw & 0x8000 != 0 {
        scale_raw | !0xFFFF
    } else {
        scale_raw
    };
    let max = if decimal512 {
        CH_DECIMAL512_MAX_PRECISION
    } else {
        CH_DECIMAL256_MAX_PRECISION
    };
    if !(1..=max).contains(&precision) || scale < 0 || scale > precision {
        return "String".into();
    }
    format!("Decimal({precision}, {scale})")
}

/// Use UTC: PG stores `timestamptz` as microseconds since epoch, without a time zone
fn datetime64_ch_type(typmod: i32) -> String {
    format!("DateTime64({}, 'UTC')", temporal_precision(typmod))
}

/// PG stores fractional precision (0..=6) in typmod for time and timestamp types
fn temporal_precision(typmod: i32) -> i32 {
    if (0..=PG_TEMPORAL_MAX_PRECISION).contains(&typmod) {
        typmod
    } else {
        PG_TEMPORAL_MAX_PRECISION
    }
}

/// First cell of `buf`, a non-nullable `ch_inner` column, as a CH SQL
/// literal for after `DEFAULT `. `None` for shapes a literal can't spell
pub(crate) fn column_literal(buf: &ColumnBuf, ch_inner: &str) -> Option<String> {
    let bytes = match buf {
        ColumnBuf::String { offsets, data, .. } => {
            let cell = &data[..usize::try_from(*offsets.first()?).ok()?];
            return Some(sql_bytes_literal(cell));
        }
        ColumnBuf::Fixed { width, bytes } => bytes.get(..*width)?,
        _ => return None,
    };
    let ast = TypeAst::parse(ch_inner, Allocator::global(&mimalloc::MiMalloc)).ok()?;
    let view = ast.view();
    let int = |n: i128| Some(n.to_string());
    let le = |n: usize| -> Option<[u8; 16]> {
        let mut wide = [0u8; 16];
        wide[..n].copy_from_slice(bytes.get(..n)?);
        Some(wide)
    };
    let signed = |n: usize| {
        let shift = 128 - 8 * n as u32;
        le(n).map(|w| (i128::from_le_bytes(w) << shift) >> shift)
    };
    let unsigned = |n: usize| le(n).map(|w| u128::from_le_bytes(w) as i128);
    // Ticks at `scale` digits to microseconds
    let micros = |ticks: i64, scale: u32| match scale.checked_sub(6) {
        Some(down) => ticks / 10i64.pow(down),
        None => ticks.saturating_mul(10i64.pow(6 - scale)),
    };
    match view.kind()? {
        Kind::Bool => Some(if bytes[0] != 0 { "true" } else { "false" }.into()),
        Kind::Int8 => int(signed(1)?),
        Kind::Int16 => int(signed(2)?),
        Kind::Int32 => int(signed(4)?),
        Kind::Int64 => int(signed(8)?),
        Kind::UInt8 => int(unsigned(1)?),
        Kind::UInt16 => int(unsigned(2)?),
        Kind::UInt32 => int(unsigned(4)?),
        Kind::UInt64 => int(unsigned(8)?),
        Kind::Float32 => Some(format_float(f64::from(f32::from_le_bytes(
            bytes.try_into().ok()?,
        )))),
        Kind::Float64 => Some(format_float(f64::from_le_bytes(bytes.try_into().ok()?))),
        Kind::Decimal32
        | Kind::Decimal64
        | Kind::Decimal128
        | Kind::Decimal256
        | Kind::Decimal512 => Some(decimal_le_to_text(
            bytes,
            u8::try_from(view.decimal_scale()?).ok()?,
        )),
        // `toDate32` counts days from 1970-01-01
        Kind::Date32 => Some(format!(
            "toDate32({})",
            i32::from_le_bytes(bytes.try_into().ok()?)
        )),
        Kind::Time64 => {
            let ticks = i64::from_le_bytes(bytes.try_into().ok()?);
            let txt = format_time_us(micros(ticks, view.datetime64_scale()?));
            Some(sql_string_literal(&txt))
        }
        Kind::DateTime64 => {
            let prec = view.datetime64_scale()?;
            let unix = micros(i64::from_le_bytes(bytes.try_into().ok()?), prec);
            let txt = render_pg_timestamp(unix - walrus::pg::replication::PG_EPOCH_USEC);
            Some(format!(
                "toDateTime64({}, {prec}, 'UTC')",
                sql_string_literal(&txt)
            ))
        }
        Kind::Uuid => {
            let mut pg: [u8; 16] = bytes.try_into().ok()?;
            pg[..8].reverse();
            pg[8..].reverse();
            Some(format!("toUUID({})", sql_string_literal(&format_uuid(&pg))))
        }
        _ => None,
    }
}

fn format_float(f: f64) -> String {
    if f.is_nan() {
        "nan".into()
    } else if f.is_infinite() {
        if f > 0.0 { "inf".into() } else { "-inf".into() }
    } else {
        // Force a decimal so CH parses Float not Int
        let s = format!("{f}");
        if s.contains('.') || s.contains('e') || s.contains('E') {
            s
        } else {
            format!("{s}.0")
        }
    }
}

/// PG `timestamp` / `timestamptz` (PG-epoch microseconds) → CH-parseable ISO
/// string, up to 6 fractional digits
fn render_pg_timestamp(pg_micros: i64) -> AsciiBuf<32> {
    const DAY_US: i64 = 86_400 * 1_000_000;
    let unix_micros = pg_micros.saturating_add(walrus::pg::replication::PG_EPOCH_USEC);
    let (year, month, day) = civil_from_days(unix_micros.div_euclid(DAY_US));
    let day_us = unix_micros.rem_euclid(DAY_US).unsigned_abs();
    let mut out = AsciiBuf::new();
    if year < 0 {
        out.push(b'-');
    }
    out.push_uint(year.unsigned_abs(), 4);
    out.push(b'-');
    out.push_uint(month.into(), 2);
    out.push(b'-');
    out.push_uint(day.into(), 2);
    out.push(b' ');
    out.push_uint(day_us / 3_600_000_000, 2);
    out.push(b':');
    out.push_uint(day_us / 60_000_000 % 60, 2);
    out.push(b':');
    out.push_uint(day_us / 1_000_000 % 60, 2);
    let micros = day_us % 1_000_000;
    if micros != 0 {
        out.push(b'.');
        out.push_uint(micros, 6);
    }
    out
}

fn datetime64_scale(ch_inner: &str) -> Option<u32> {
    let ast = TypeAst::parse(ch_inner, Allocator::global(&mimalloc::MiMalloc)).ok()?;
    ast.view().datetime64_scale()
}

fn format_uuid(b: &[u8; 16]) -> AsciiArray<36> {
    let mut out = [b'-'; 36];
    let mut at = 0;
    for (i, byte) in b.iter().enumerate() {
        out[at] = b"0123456789abcdef"[(byte >> 4) as usize];
        out[at + 1] = b"0123456789abcdef"[(byte & 0xf) as usize];
        at += if matches!(i, 3 | 5 | 7 | 9) { 3 } else { 2 };
    }
    AsciiArray::new(out)
}

/// CH SQL string literal. Doubles single quotes and backslashes; raw UTF-8
/// stays literal inside `'…'`
pub(crate) fn sql_string_literal(s: &str) -> String {
    sql_bytes_literal(s.as_bytes())
}

/// [`sql_string_literal`] of arbitrary bytes, those outside UTF-8 spelled
/// `\xHH`, which CH string literals decode to the raw byte
fn sql_bytes_literal(b: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(b.len() + 2);
    out.push('\'');
    for chunk in b.utf8_chunks() {
        for ch in chunk.valid().chars() {
            match ch {
                '\'' => out.push_str("''"),
                '\\' => out.push_str("\\\\"),
                other => out.push(other),
            }
        }
        for byte in chunk.invalid() {
            write!(out, "\\x{byte:02x}").expect("String write");
        }
    }
    out.push('\'');
    out
}

/// PG text of a type only shadow PG decodes. CH casts a default to its column
/// type, which parses most PG text forms as is, but not an array's `{…}` nor
/// the UTC offset `timestamptz_out` appends (`+00`)
fn pending_text_literal(text: &str, ch_inner: &str) -> Option<String> {
    match types::kind(ch_inner) {
        Some(Kind::Array) if text.starts_with('[') && text.ends_with(']') => {
            Some(sql_bytes_literal(text.as_bytes()))
        }
        Some(Kind::Array) => {
            let items: Vec<String> = pg_array_items(text)?
                .iter()
                .map(|item| {
                    item.as_deref()
                        .map_or_else(|| "NULL".into(), sql_string_literal)
                })
                .collect();
            Some(format!("[{}]", items.join(", ")))
        }
        // No text form ClickHouse casts to these
        Some(Kind::Map | Kind::Object | Kind::QBit) => None,
        // Shadow renders WKT, catalog fallback hex EWKB. CH `readWKTPoint` refuses EMPTY
        Some(k) if types::is_geo(k) => (text.starts_with(|c: char| c.is_ascii_alphabetic())
            && !text.ends_with("EMPTY"))
        .then(|| format!("readWKT{ch_inner}({})", sql_string_literal(text))),
        // BC and ±infinity have no DateTime64 form
        Some(Kind::DateTime64) if text.ends_with(" BC") || text.ends_with("infinity") => None,
        Some(Kind::DateTime64) => Some(format!(
            "parseDateTime64BestEffort({}, {}, 'UTC')",
            sql_string_literal(text),
            datetime64_scale(ch_inner).unwrap_or(6)
        )),
        _ => Some(sql_bytes_literal(text.as_bytes())),
    }
}

/// Elements of a one-dimensional `array_out` text (`{1,NULL,"a b"}`), `None`
/// for any other shape, eg multidimensional or with explicit bounds
fn pg_array_items(text: &str) -> Option<Vec<Option<String>>> {
    let body = text.strip_prefix('{')?.strip_suffix('}')?;
    let mut items = Vec::new();
    if body.is_empty() {
        return Some(items);
    }
    let mut chars = body.chars().peekable();
    loop {
        let item = if chars.next_if_eq(&'"').is_some() {
            let mut item = String::new();
            loop {
                match chars.next()? {
                    '\\' => item.push(chars.next()?),
                    '"' => break,
                    c => item.push(c),
                }
            }
            Some(item)
        } else {
            let mut raw = String::new();
            while let Some(c) = chars.next_if(|&c| c != ',') {
                if matches!(c, '{' | '}' | '"') {
                    return None;
                }
                raw.push(c);
            }
            (!raw.eq_ignore_ascii_case("NULL")).then_some(raw)
        };
        items.push(item);
        match chars.next() {
            None => return Some(items),
            Some(',') => {}
            Some(_) => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::datum::{Datum, build};
    use crate::decode::heap_decoder::{SIZE_OF_HEAP_HEADER, form_block_data, raw_missing_array};
    use crate::schema::RelAttr;

    fn map(att: &RelAttr, pk_member: bool) -> ResolvedColumn {
        super::map(att, pk_member, ServerVersion::default())
    }

    fn base_type_for(att: &RelAttr) -> String {
        super::base_type_for(att, ServerVersion::default())
    }

    /// Literal of `v` stored as a `type_oid` fast default, for `ch_inner`
    fn literal(type_oid: u32, type_len: i16, v: &Datum, ch_inner: &str) -> Option<String> {
        // Lone datum follows xl_heap_header and pad up to t_hoff
        let elem = &form_block_data(&[], &[Some(v.clone())])[SIZE_OF_HEAP_HEADER + 1..];
        let mut att = attr(type_oid, -1, true, None);
        att.type_len = type_len;
        att.missing_default = Some(crate::schema::MissingDefault::Raw(raw_missing_array(
            type_oid, elem,
        )));
        render_default(&att, ch_inner)
    }

    fn attr(oid: u32, typmod: i32, not_null: bool, missing: Option<&str>) -> RelAttr {
        RelAttr {
            attnum: 1,
            name: "c".into(),
            type_oid: oid,
            typmod,
            not_null,
            dropped: false,
            type_name: "test".into(),
            type_byval: true,
            type_len: 4,
            type_align: b'i',
            type_storage: b'p',
            missing_default: missing.map(|s| crate::schema::MissingDefault::Text(s.into())),
            domain_elem: None,
        }
    }

    #[test]
    fn time_default_matches_typoutput() {
        let cases = [
            (0i64, "00:00:00"),
            (3_661_000_000, "01:01:01"),
            (3_661_000_001, "01:01:01.000001"),
            (3_661_500_000, "01:01:01.5"),
            (86_399_999_999, "23:59:59.999999"),
            (86_400_000_000, "24:00:00"),
        ];
        for (micros, expected) in cases {
            assert_eq!(
                literal(TIMEOID, 8, &build::micros(micros), "Time64(6)"),
                Some(sql_string_literal(expected)),
                "micros={micros}"
            );
        }
    }

    #[test]
    fn timetz_default_matches_typoutput() {
        let cases = [
            (0i64, 0i32, "00:00:00+00"),
            (0, -3_600, "00:00:00+01"),    // UTC+1
            (0, 19_800, "00:00:00-05:30"), // UTC-5:30
            (3_661_500_000, -19_800, "01:01:01.5+05:30"),
            (0, -3_601, "00:00:00+01:00:01"),
            (0, 3_661, "00:00:00-01:01:01"),
            (86_400_000_000, 0, "24:00:00+00"),
        ];
        for (micros, tz, expected) in cases {
            assert_eq!(
                literal(TIMETZOID, 12, &build::timetz(micros, tz), "String"),
                Some(sql_string_literal(expected)),
                "micros={micros} tz={tz}"
            );
        }
    }

    #[test]
    fn render_pg_timestamp_covers_datum_extremes() {
        // pg_micros=0 is PG epoch (2000-01-01)
        assert_eq!(render_pg_timestamp(0).as_str(), "2000-01-01 00:00:00");
        // PG spells timestamp infinity as the i64 bounds; both stay in the
        // widest form the buffer holds
        assert_eq!(
            render_pg_timestamp(i64::MAX).as_str(),
            "294247-01-10 04:00:54.775807"
        );
        assert_eq!(
            render_pg_timestamp(i64::MIN).as_str(),
            "-290278-12-22 19:59:05.224192"
        );
    }

    fn named_attr(oid: u32, type_name: &str, not_null: bool) -> RelAttr {
        let mut a = attr(oid, -1, not_null, None);
        a.type_name = type_name.into();
        a
    }

    #[test]
    fn arrays_map_to_native_ch_array() {
        assert_eq!(
            base_type_for(&named_attr(1007, "_int4", true)),
            "Array(Nullable(Int32))"
        );
        assert_eq!(
            base_type_for(&named_attr(1016, "_int8", true)),
            "Array(Nullable(Int64))"
        );
        assert_eq!(
            base_type_for(&named_attr(1009, "_text", true)),
            "Array(Nullable(String))"
        );
        // Unsupported element type keeps array shape with String elements.
        assert_eq!(
            base_type_for(&named_attr(1231, "_numeric", true)),
            "Array(Nullable(String))"
        );
        let mut counters = named_attr(16387, "_counter", true);
        counters.domain_elem = Some(crate::schema::DomainElem {
            oid: 16386,
            base_oid: INT4OID,
            base_typmod: -1,
            base_name: "int4".into(),
        });
        assert_eq!(base_type_for(&counters), "Array(Nullable(Int32))");
    }

    #[test]
    fn hstore_maps_to_ch_map() {
        assert_eq!(
            base_type_for(&named_attr(99999, "hstore", true)),
            "Map(String, Nullable(String))"
        );
    }

    #[test]
    fn json_maps_to_ch_string() {
        for oid in [JSONOID, JSONBOID] {
            assert_eq!(base_type_for(&attr(oid, -1, true, None)), "String");
            assert_eq!(map(&attr(oid, -1, true, None), false).ch_type, "String");
            assert_eq!(
                map(&attr(oid, -1, false, None), false).ch_type,
                "Nullable(String)"
            );
        }
    }

    /// Typmods as PostGIS 3.7 stores them; only Point stays Nullable
    #[test]
    fn postgis_typmods_pick_geo_types() {
        let cases = [
            (-1, "Nullable(String)"),
            (4, "Nullable(Point)"),
            (1_107_460, "Nullable(Point)"),
            (1_107_462, "Nullable(String)"),
            (5, "Nullable(String)"),
            (7, "Nullable(String)"),
            (8, "LineString"),
            (1_107_468, "Polygon"),
            (16, "MultiPoint"),
            (20, "MultiLineString"),
            (24, "MultiPolygon"),
            (28, "Nullable(String)"),
        ];
        for name in ["geometry", "geography"] {
            for (typmod, want) in cases {
                let att = RelAttr {
                    typmod,
                    ..named_attr(99_997, name, false)
                };
                let ch_type = super::map(&att, false, ServerVersion(26, 9)).ch_type;
                assert_eq!(ch_type, want, "{name} {typmod}");
            }
        }
        let geo = |typmod, not_null| RelAttr {
            typmod,
            ..named_attr(99_997, "geometry", not_null)
        };
        let ch_type = |att, v| super::map(&att, false, v).ch_type;
        assert_eq!(
            ch_type(geo(16, false), ServerVersion(26, 7)),
            "Nullable(String)"
        );
        assert_eq!(
            ch_type(geo(4, false), ServerVersion(26, 8)),
            "Nullable(String)"
        );
        assert_eq!(ch_type(geo(4, true), ServerVersion(26, 8)), "Point");
    }

    #[test]
    fn vector_maps_to_array_float32() {
        assert_eq!(
            base_type_for(&named_attr(99998, "vector", false)),
            "Array(Float32)"
        );
    }

    #[test]
    fn composite_types_never_wrapped_in_nullable() {
        // nullable source array/hstore → bare Array/Map (CH forbids Nullable)
        assert_eq!(
            map(&named_attr(1007, "_int4", false), false).ch_type,
            "Array(Nullable(Int32))"
        );
        assert_eq!(
            map(&named_attr(99999, "hstore", false), false).ch_type,
            "Map(String, Nullable(String))"
        );
    }

    #[test]
    fn int_types_map_to_signed_ch() {
        assert_eq!(base_type_for(&attr(INT2OID, -1, true, None)), "Int16");
        assert_eq!(base_type_for(&attr(INT4OID, -1, true, None)), "Int32");
        assert_eq!(base_type_for(&attr(INT8OID, -1, true, None)), "Int64");
        assert_eq!(base_type_for(&attr(OIDOID, -1, true, None)), "UInt32");
    }

    #[test]
    fn nullable_wraps_when_not_pk_and_not_not_null() {
        let r = map(&attr(INT4OID, -1, false, None), false);
        assert_eq!(r.ch_type, "Nullable(Int32)");
        let r = map(&attr(INT4OID, -1, true, None), false);
        assert_eq!(r.ch_type, "Int32");
        let r = map(&attr(INT4OID, -1, false, None), true);
        assert_eq!(r.ch_type, "Int32", "pk_member forces non-nullable");
    }

    #[test]
    fn numeric_typmod_decodes_precision_and_scale() {
        // typmod = ((precision << 16) | scale) + VARHDRSZ
        let tm = ((10i32 << 16) | 2) + VARHDRSZ;
        assert_eq!(
            base_type_for(&attr(NUMERICOID, tm, true, None)),
            "Decimal(10, 2)"
        );
        // numeric (no typmod) → String
        assert_eq!(base_type_for(&attr(NUMERICOID, -1, true, None)), "String");
        // p=38 Decimal128 boundary
        let tm = ((38i32 << 16) | 4) + VARHDRSZ;
        assert_eq!(
            base_type_for(&attr(NUMERICOID, tm, true, None)),
            "Decimal(38, 4)"
        );
        let tm = ((39i32 << 16) | 4) + VARHDRSZ;
        assert_eq!(
            base_type_for(&attr(NUMERICOID, tm, true, None)),
            "Decimal(39, 4)"
        );
        // p=76 Decimal256 ceiling
        let tm = ((76i32 << 16) | 10) + VARHDRSZ;
        assert_eq!(
            base_type_for(&attr(NUMERICOID, tm, true, None)),
            "Decimal(76, 10)"
        );
        // p=77 beyond Decimal256 → String, Decimal512 up to p=153
        let tm = ((77i32 << 16) | 10) + VARHDRSZ;
        assert_eq!(base_type_for(&attr(NUMERICOID, tm, true, None)), "String");
        let wide = |p: i32| {
            super::base_type_for(
                &attr(NUMERICOID, (p << 16) + VARHDRSZ, true, None),
                ServerVersion(26, 12),
            )
        };
        assert_eq!(wide(77), "Decimal(77, 0)");
        assert_eq!(wide(153), "Decimal(153, 0)");
        assert_eq!(wide(154), "String");
        // negative scale → String
        let tm = ((10i32 << 16) | 0xFFFF) + VARHDRSZ;
        assert_eq!(base_type_for(&attr(NUMERICOID, tm, true, None)), "String");
        let tm = ((50i32 << 16) | 2) + VARHDRSZ;
        assert_eq!(
            base_type_for(&attr(NUMERICOID, tm, true, None)),
            "Decimal(50, 2)"
        );
        // scale > precision → String
        let tm = ((50i32 << 16) | 60) + VARHDRSZ;
        assert_eq!(base_type_for(&attr(NUMERICOID, tm, true, None)), "String");
    }

    #[test]
    fn integer_like_system_types_map_native() {
        for (oid, want) in [
            (XIDOID, "UInt32"),
            (CIDOID, "UInt32"),
            (XID8OID, "UInt64"),
            (PG_LSNOID, "UInt64"),
            (OID8OID, "UInt64"),
            (MONEYOID, "Int64"),
        ] {
            assert_eq!(base_type_for(&attr(oid, -1, true, None)), want, "oid {oid}");
        }
    }

    #[test]
    fn time_maps_native_timetz_and_interval_text() {
        assert_eq!(base_type_for(&attr(TIMEOID, -1, true, None)), "Time64(6)");
        assert_eq!(base_type_for(&attr(TIMEOID, 0, true, None)), "Time64(0)");
        assert_eq!(base_type_for(&attr(TIMETZOID, -1, true, None)), "String");
        assert_eq!(base_type_for(&attr(INTERVALOID, -1, true, None)), "String");
    }

    #[test]
    fn timestamp_typmod_drives_precision() {
        assert_eq!(
            base_type_for(&attr(TIMESTAMPOID, 3, true, None)),
            "DateTime64(3, 'UTC')"
        );
        assert_eq!(
            base_type_for(&attr(TIMESTAMPTZOID, -1, true, None)),
            "DateTime64(6, 'UTC')"
        );
    }

    #[test]
    fn text_family_collapses_to_string() {
        for oid in [TEXTOID, VARCHAROID, BPCHAROID, NAMEOID, BYTEAOID] {
            assert_eq!(base_type_for(&attr(oid, -1, true, None)), "String");
        }
    }

    #[test]
    fn unknown_oid_falls_through_to_string() {
        assert_eq!(base_type_for(&attr(99999, -1, true, None)), "String");
    }

    #[test]
    fn default_for_int_renders_literal_number() {
        let r = map(&attr(INT4OID, -1, true, Some("7")), false);
        assert_eq!(r.ch_type, "Int32");
        assert_eq!(r.default_sql.as_deref(), Some("7"));
    }

    #[test]
    fn unparseable_default_renders_no_default() {
        let r = map(&attr(INT4OID, -1, true, Some("seven")), false);
        assert_eq!(r.default_sql, None);
    }

    #[test]
    fn default_for_text_quotes_and_escapes() {
        let r = map(&attr(TEXTOID, -1, true, Some("o'rly")), false);
        assert_eq!(r.default_sql.as_deref(), Some("'o''rly'"));
    }

    #[test]
    fn default_for_bool_renders_true_false() {
        let bool_attr = |missing| RelAttr {
            type_len: 1,
            ..attr(BOOLOID, -1, true, Some(missing))
        };
        let r = map(&bool_attr("t"), false);
        assert_eq!(r.default_sql.as_deref(), Some("true"));
        let r = map(&bool_attr("f"), false);
        assert_eq!(r.default_sql.as_deref(), Some("false"));
    }

    /// Fringe varlena type with no local codec
    const TSVECTOROID: u32 = 3614;

    #[test]
    fn unresolved_disk_default_never_renders_as_string() {
        let value = build::bytes([0, 0, 0, 0x20]);
        for ch_type in ["JSON", "String", "Array(Nullable(Int32))"] {
            assert_eq!(literal(TSVECTOROID, -1, &value, ch_type), None);
        }
    }

    /// Preserve PostgreSQL `jsonb_out` text
    #[test]
    fn default_for_jsonb_text_renders_the_document() {
        let r = map(&attr(JSONBOID, -1, true, Some(r#"{"a": 1}"#)), false);
        assert_eq!(r.default_sql.as_deref(), Some(r#"'{"a": 1}'"#));
    }

    #[test]
    fn column_value_text_escapes_singles() {
        let lit = literal(TEXTOID, -1, &build::text("a'b"), "String").unwrap();
        assert_eq!(lit, "'a''b'");
    }

    #[test]
    fn column_value_int_round_trips() {
        let lit = literal(INT4OID, 4, &build::int4(-42), "Int32").unwrap();
        assert_eq!(lit, "-42");
    }

    #[test]
    fn column_value_numeric_to_decimal_drops_quotes() {
        let pi = build::numeric("3.14");
        assert_eq!(
            literal(NUMERICOID, -1, &pi, "Decimal(10, 2)").unwrap(),
            "3.14"
        );
        assert_eq!(
            literal(NUMERICOID, -1, &pi, "Decimal(10, 4)").unwrap(),
            "3.1400"
        );
        assert_eq!(
            literal(NUMERICOID, -1, &build::numeric("-0.05"), "Decimal(10, 2)").unwrap(),
            "-0.05"
        );
        assert_eq!(literal(NUMERICOID, -1, &pi, "String").unwrap(), "'3.14'");
        assert_eq!(
            literal(NUMERICOID, -1, &build::numeric("NaN"), "Decimal(10, 2)"),
            None
        );
    }

    #[test]
    fn column_value_interval_renders_pg_text() {
        // micros, days, months
        let mut v = 0i64.to_le_bytes().to_vec();
        v.extend_from_slice(&1i32.to_le_bytes());
        v.extend_from_slice(&0i32.to_le_bytes());
        let lit = literal(INTERVALOID, 16, &Datum::fixed(&v), "String").unwrap();
        assert!(lit.starts_with('\''), "{lit}");
        assert!(lit.contains("day"), "{lit}");
    }

    #[test]
    fn column_value_uuid_uses_touuid_cast() {
        let uuid = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54,
            0x32, 0x10,
        ];
        let lit = literal(UUIDOID, 16, &build::uuid(uuid), "UUID").unwrap();
        assert_eq!(
            lit, "toUUID('01234567-89ab-cdef-fedc-ba9876543210')",
            "uuid format mismatch: {lit}"
        );
    }

    #[test]
    fn column_value_timestamp_routes_through_to_datetime64() {
        let lit = literal(TIMESTAMPTZOID, 8, &build::micros(0), "DateTime64(6, 'UTC')").unwrap();
        assert!(
            lit.starts_with("toDateTime64('2000-01-01"),
            "PG epoch should render as 2000-01-01: {lit}"
        );
        assert!(lit.ends_with(", 6, 'UTC')"), "{lit}");
    }

    #[test]
    fn column_value_date_shifts_to_unix_epoch() {
        // 2024-01-01 is day 8766 after 2000-01-01, day 19723 after 1970-01-01
        let lit = literal(DATEOID, 4, &build::date(8766), "Date32").unwrap();
        assert_eq!(lit, "toDate32(19723)");
        let lit = literal(DATEOID, 4, &build::date(0), "Date32").unwrap();
        assert_eq!(lit, "toDate32(10957)");
    }

    #[test]
    fn bytea_default_escapes_invalid_utf8() {
        let lit = literal(BYTEAOID, -1, &build::bytes([0xFF, b'\'', 0xFE]), "String").unwrap();
        assert_eq!(lit, r"'\xff''\xfe'");
        let lit = literal(BYTEAOID, -1, &build::bytes(b"ok"), "String").unwrap();
        assert_eq!(lit, "'ok'");
    }

    #[test]
    fn absent_default_renders_nothing() {
        assert_eq!(
            render_default(&attr(INT4OID, -1, true, None), "Int32"),
            None
        );
    }

    #[test]
    fn float_default_keeps_decimal() {
        assert_eq!(format_float(0.0), "0.0");
        assert_eq!(format_float(1.5), "1.5");
        assert_eq!(format_float(f64::NAN), "nan");
        assert_eq!(format_float(f64::INFINITY), "inf");
        assert_eq!(format_float(f64::NEG_INFINITY), "-inf");
    }

    #[test]
    fn datetime64_precision_clamps() {
        assert_eq!(datetime64_ch_type(0), "DateTime64(0, 'UTC')");
        assert_eq!(datetime64_ch_type(6), "DateTime64(6, 'UTC')");
        assert_eq!(datetime64_ch_type(9), "DateTime64(6, 'UTC')");
        assert_eq!(datetime64_ch_type(-1), "DateTime64(6, 'UTC')");
    }

    fn array_attr(type_name: &str, missing: &str) -> RelAttr {
        RelAttr {
            type_name: type_name.into(),
            type_byval: false,
            type_len: -1,
            ..attr(0, -1, true, Some(missing))
        }
    }

    #[test]
    fn timestamptz_text_default_parses_the_utc_offset() {
        let r = map(
            &attr(
                TIMESTAMPTZOID,
                -1,
                true,
                Some("2026-08-27 12:47:00.842306+00"),
            ),
            false,
        );
        assert_eq!(
            r.default_sql.as_deref(),
            Some("parseDateTime64BestEffort('2026-08-27 12:47:00.842306+00', 6, 'UTC')")
        );
        let r = map(
            &attr(TIMESTAMPOID, 3, true, Some("2024-01-01 00:00:00")),
            false,
        );
        assert_eq!(
            r.default_sql.as_deref(),
            Some("parseDateTime64BestEffort('2024-01-01 00:00:00', 3, 'UTC')")
        );
        for text in ["infinity", "-infinity", "0044-03-15 12:00:00+00 BC"] {
            let r = map(&attr(TIMESTAMPTZOID, -1, true, Some(text)), false);
            assert_eq!(r.default_sql, None, "{text}");
        }
    }

    #[test]
    fn array_text_default_renders_a_clickhouse_array() {
        for (type_name, text, expected) in [
            ("_int4", "{90}", Some("['90']")),
            ("_int8", "{1,NULL,-3}", Some("['1', NULL, '-3']")),
            (
                "_text",
                r#"{"x y","q\"\\",NULL,"NULL",it's}"#,
                Some(r#"['x y', 'q"\\', NULL, 'NULL', 'it''s']"#),
            ),
            ("_int4", "{}", Some("[]")),
            ("_int4", "{{1,2},{3,4}}", None),
            ("_int4", "[0:1]={1,2}", None),
            ("_text", r#"{"unterminated}"#, None),
        ] {
            let r = map(&array_attr(type_name, text), false);
            assert_eq!(r.default_sql.as_deref(), expected, "{type_name} {text}");
        }
    }

    #[test]
    fn vector_text_default_casts_from_its_bracketed_text() {
        for type_name in ["vector", "halfvec"] {
            let r = map(&array_attr(type_name, "[1,2,3]"), false);
            assert_eq!(r.ch_type, "Array(Float32)");
            assert_eq!(r.default_sql.as_deref(), Some("'[1,2,3]'"), "{type_name}");
        }
    }

    #[test]
    fn map_text_default_is_dropped() {
        let r = map(&array_attr("hstore", r#""a"=>"1""#), false);
        assert_eq!(r.ch_type, "Map(String, Nullable(String))");
        assert_eq!(r.default_sql, None);
    }

    #[test]
    fn other_pending_text_defaults_cast_from_their_text() {
        let r = map(&attr(NUMERICOID, -1, true, Some("3.14")), false);
        assert_eq!(r.default_sql.as_deref(), Some("'3.14'"));
    }

    #[test]
    fn array_elements_map_per_type() {
        for (name, inner) in [
            ("_int2", "Int16"),
            ("_oid", "UInt32"),
            ("_float4", "Float32"),
            ("_float8", "Float64"),
            ("_bool", "Bool"),
            ("_uuid", "UUID"),
        ] {
            assert_eq!(
                base_type_for(&named_attr(0, name, true)),
                format!("Array(Nullable({inner}))")
            );
        }
        assert_eq!(base_type_for(&attr(CHAROID, -1, true, None)), "Int8");
    }

    #[test]
    fn scalar_values_render_as_ch_literals() {
        use crate::decode::codecs::encode_tid;
        use crate::schema::{
            CHAROID, FLOAT4OID, FLOAT8OID, INETOID, INT2OID, INT8OID, MACADDR8OID, MACADDROID,
            OID8OID, OIDOID, TIDOID,
        };
        let cases = [
            (
                CHAROID,
                1,
                Datum::fixed(&(-3i8).to_le_bytes()),
                "Int8",
                "-3",
            ),
            (INT2OID, 2, build::int2(7), "Int16", "7"),
            (INT8OID, 8, build::int8(-1 << 40), "Int64", "-1099511627776"),
            (OIDOID, 4, build::oid(4_000_000_000), "UInt32", "4000000000"),
            (
                OID8OID,
                8,
                build::oid8(u64::MAX),
                "UInt64",
                "18446744073709551615",
            ),
            (
                FLOAT4OID,
                4,
                Datum::fixed(&2.0f32.to_le_bytes()),
                "Float32",
                "2.0",
            ),
            (
                FLOAT8OID,
                8,
                Datum::fixed(&f64::NEG_INFINITY.to_le_bytes()),
                "Float64",
                "-inf",
            ),
            (NUMERICOID, -1, build::numeric("NaN"), "String", "'NaN'"),
            (
                NUMERICOID,
                -1,
                build::numeric("Infinity"),
                "String",
                "'Infinity'",
            ),
            (
                NUMERICOID,
                -1,
                build::numeric("-Infinity"),
                "String",
                "'-Infinity'",
            ),
            (
                INETOID,
                -1,
                build::bytes([2, 32, 10, 0, 0, 1]),
                "String",
                "'10.0.0.1'",
            ),
            (
                MACADDROID,
                6,
                Datum::fixed(&[0x08, 0, 0x2b, 1, 2, 3]),
                "String",
                "'08:00:2b:01:02:03'",
            ),
            (
                MACADDR8OID,
                8,
                Datum::fixed(&[0x08, 0, 0x2b, 1, 2, 3, 4, 5]),
                "String",
                "'08:00:2b:01:02:03:04:05'",
            ),
            (
                TIDOID,
                6,
                Datum::fixed(&encode_tid(12, 3)),
                "String",
                "'(12,3)'",
            ),
        ];
        for (type_oid, type_len, value, ch_inner, want) in cases {
            assert_eq!(
                literal(type_oid, type_len, &value, ch_inner).as_deref(),
                Some(want),
                "{type_oid} {value:?}"
            );
        }
    }

    #[test]
    fn malformed_array_text_has_no_default() {
        assert_eq!(pg_array_items(r#"{"a"x}"#), None);
        assert_eq!(pending_text_literal(r#"{"a"x}"#, "Array(String)"), None);
    }

    #[test]
    fn pending_geo_text_reads_wkt() {
        assert_eq!(
            pending_text_literal("LINESTRING(1 2,3 4)", "LineString").as_deref(),
            Some("readWKTLineString('LINESTRING(1 2,3 4)')")
        );
        let ewkb = "0101000000000000000000F03F0000000000000040";
        for text in [ewkb, "POINT EMPTY"] {
            assert_eq!(pending_text_literal(text, "Point"), None, "{text}");
        }
    }

    #[test]
    fn pending_scalar_text_is_quoted_as_is() {
        assert_eq!(
            pending_text_literal("a'b", "String").as_deref(),
            Some("'a''b'")
        );
    }

    #[test]
    fn fixed_cells_render_by_target_width() {
        let fixed = |bytes: &[u8]| ColumnBuf::Fixed {
            width: bytes.len(),
            bytes: bytes.to_vec(),
        };
        let cases: [(&[u8], &str, &str); 12] = [
            (&[0xFE], "Int8", "-2"),
            (&(-3i16).to_le_bytes(), "Int16", "-3"),
            (&(-5i64).to_le_bytes(), "Int64", "-5"),
            (&[0xFE], "UInt8", "254"),
            (&u16::MAX.to_le_bytes(), "UInt16", "65535"),
            (&u32::MAX.to_le_bytes(), "UInt32", "4294967295"),
            (&u64::MAX.to_le_bytes(), "UInt64", "18446744073709551615"),
            (&1.5f32.to_le_bytes(), "Float32", "1.5"),
            (&(-0.25f64).to_le_bytes(), "Float64", "-0.25"),
            (&7i64.to_le_bytes(), "Time64(3)", "'00:00:00.007'"),
            (&(-5i32).to_le_bytes(), "Decimal(9, 0)", "-5"),
            (&[0xFF; 64], "Decimal(100, 1)", "-0.1"),
        ];
        for (bytes, ch, want) in cases {
            assert_eq!(
                column_literal(&fixed(bytes), ch).as_deref(),
                Some(want),
                "{ch}"
            );
        }
        assert_eq!(column_literal(&fixed(&[1]), "IPv4"), None);
        let nullable = ColumnBuf::NullableFixed {
            width: 1,
            null_map: vec![0],
            inner: vec![1],
        };
        assert_eq!(column_literal(&nullable, "Int8"), None);
    }
}
