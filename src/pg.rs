//! Source-PG sidecar SQL helpers shared across sweep/backfill/config paths.

use std::error::Error;

use foldhash::HashMap;
use tokio_postgres::types::{FromSql, Oid, PgLsn, Type, accepts};
use tokio_postgres::{Client, Row};

use crate::ops::bridge::TypeRow;
use crate::schema::{DomainElem, MissingDefault, RelAttr};

pub use walrus::pg::backup::parse_pg_lsn;

pub fn parse_array_one_element(raw: &str) -> Option<String> {
    let inner = raw.strip_prefix('{')?.strip_suffix('}')?;
    if inner.is_empty() || inner == "NULL" {
        return None;
    }
    let Some(rest) = inner.strip_prefix('"') else {
        return Some(inner.to_owned());
    };
    let mut output = String::with_capacity(rest.len());
    let mut chars = rest.chars();
    loop {
        match chars.next()? {
            '"' => return chars.next().is_none().then_some(output),
            '\\' => output.push(chars.next()?),
            character => output.push(character),
        }
    }
}

/// Attribute rows shared by catalog fetchers. Physical layout comes straight
/// off pg_attribute: DROP COLUMN zeroes atttypid but preserves
/// attlen/attalign/attbyval/attstorage (PG `src/backend/catalog/heap.c`
/// `RemoveAttributeById`). Type names come from [`TYPE_SQL`] rows at
/// [`RawAttr::build`]
pub const ATTR_SQL: &str = "SELECT \
        a.attnum::int2, \
        a.attname::text, \
        a.atttypid::oid, \
        a.atttypmod::int4, \
        a.attnotnull::bool, \
        a.attisdropped::bool, \
        a.attbyval::bool, \
        a.attlen::int2, \
        a.attalign, \
        a.attstorage, \
        CASE WHEN a.atthasmissing THEN a.attmissingval::text END, \
        CASE WHEN a.atthasmissing AND t.typsend::oid <> 0 THEN anyarray_send(a.attmissingval) END \
     FROM pg_attribute a \
     LEFT JOIN pg_type t ON t.oid = a.atttypid \
     WHERE a.attrelid = $1 AND a.attnum >= 1 \
     ORDER BY a.attnum";

pub const TYPE_SQL: &str =
    "SELECT oid, typname::text, typbasetype, typtypmod, typelem FROM pg_type";

/// Key [`TYPE_SQL`] shaped rows by oid
pub fn type_rows(rows: &[Row]) -> HashMap<Oid, TypeRow> {
    rows.iter()
        .map(|r| {
            let row = TypeRow {
                oid: r.get(0),
                typname: r.get(1),
                typbasetype: r.get(2),
                typtypmod: r.get(3),
                typelem: r.get(4),
            };
            (row.oid, row)
        })
        .collect()
}

/// One [`ATTR_SQL`] row before type resolution and missing-default decoding
pub struct RawAttr {
    pub attnum: i16,
    pub name: String,
    /// atttypid, 0 for dropped slots
    pub type_oid: Oid,
    pub typmod: i32,
    pub not_null: bool,
    pub dropped: bool,
    pub type_byval: bool,
    pub type_len: i16,
    pub type_align: u8,
    pub type_storage: u8,
    /// `attmissingval::text` array literal
    pub missing: Option<String>,
    /// `anyarray_send(attmissingval)`, preferred over `missing` where the
    /// type's send form converts to on-disk bytes
    pub missing_send: Option<Vec<u8>>,
}

impl RawAttr {
    pub fn from_row(row: &Row) -> Self {
        Self {
            attnum: row.get(0),
            name: row.get(1),
            type_oid: row.get(2),
            typmod: row.get(3),
            not_null: row.get(4),
            dropped: row.get(5),
            type_byval: row.get(6),
            type_len: row.get(7),
            type_align: char_at(row, 8),
            type_storage: char_at(row, 9),
            missing: row.get(10),
            missing_send: row.get(11),
        }
    }

    /// `types` as [`resolve_type`] requires
    pub fn build(self, types: &HashMap<Oid, TypeRow>) -> Result<RelAttr, String> {
        let mut attr = RelAttr {
            attnum: self.attnum,
            name: self.name,
            type_oid: self.type_oid,
            typmod: self.typmod,
            not_null: self.not_null,
            dropped: self.dropped,
            type_name: String::new(),
            type_byval: self.type_byval,
            type_len: self.type_len,
            type_align: self.type_align,
            type_storage: self.type_storage,
            missing_default: None,
            domain_elem: None,
        };
        resolve_type(&mut attr, types)?;
        attr.missing_default = self
            .missing_send
            .as_deref()
            .and_then(|send| crate::backfill::tuple::missing_from_send(attr.type_oid, send))
            .map(MissingDefault::Raw)
            .or_else(|| {
                self.missing
                    .as_deref()
                    .and_then(parse_array_one_element)
                    .map(MissingDefault::Text)
            });
        Ok(attr)
    }
}

/// Replace atttypid and atttypmod in `attr` with domain base type, name and
/// array element. `types` must hold atttypid and its domain bases, and for
/// arrays the element and its domain bases
pub fn resolve_type(attr: &mut RelAttr, types: &HashMap<Oid, TypeRow>) -> Result<(), String> {
    if attr.type_oid == 0 {
        return Ok(());
    }
    let (typ, typmod) = base_type(types, attr.type_oid, attr.typmod)?;
    attr.domain_elem = None;
    if typ.typelem != 0 {
        let (base, base_typmod) = base_type(types, typ.typelem, -1)?;
        attr.domain_elem = (base.oid != typ.typelem).then(|| DomainElem {
            oid: typ.typelem,
            base_oid: base.oid,
            base_typmod,
            base_name: base.typname.clone(),
        });
    }
    attr.type_oid = typ.oid;
    attr.typmod = typmod;
    attr.type_name.clone_from(&typ.typname);
    Ok(())
}

/// Domain to base type and typmod, as PG `getBaseTypeAndTypmod`
fn base_type(
    types: &HashMap<Oid, TypeRow>,
    mut oid: Oid,
    mut typmod: i32,
) -> Result<(&TypeRow, i32), String> {
    loop {
        let typ = types
            .get(&oid)
            .ok_or_else(|| format!("no pg_type row for type {oid}"))?;
        if typ.typbasetype == 0 {
            return Ok((typ, typmod));
        }
        oid = typ.typbasetype;
        typmod = typ.typtypmod;
    }
}

pub fn socket_conninfo(socket_dir: &str, port: u16, user: &str, dbname: &str) -> String {
    format!("host={socket_dir} port={port} user={user} dbname={dbname}")
}

/// PG identifier: double-quoted, embedded quotes doubled.
pub fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

type SqlError = Box<dyn Error + Sync + Send>;

/// `xid8`, epoch-qualified transaction id
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Xid8(pub u64);

impl<'a> FromSql<'a> for Xid8 {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, SqlError> {
        Ok(Self(u64::from_be_bytes(raw.try_into()?)))
    }

    accepts!(XID8);
}

/// `xid`, transaction id without epoch
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Xid(pub u32);

impl<'a> FromSql<'a> for Xid {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, SqlError> {
        Ok(Self(u32::from_be_bytes(raw.try_into()?)))
    }

    accepts!(XID);
}

/// `tid`, heap tuple slot as (block, offset)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tid(pub u32, pub u16);

impl<'a> FromSql<'a> for Tid {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, SqlError> {
        let raw: [u8; 6] = raw.try_into()?;
        Ok(Self(
            u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]),
            u16::from_be_bytes([raw[4], raw[5]]),
        ))
    }

    accepts!(TID);
}

/// `"char"` column at `idx`
pub fn char_at(row: &Row, idx: usize) -> u8 {
    row.get::<_, i8>(idx) as u8
}

/// Next xid to assign on the connected server
pub async fn next_xid(client: &Client) -> Result<Xid8, tokio_postgres::Error> {
    let row = client
        .query_one("SELECT pg_snapshot_xmax(pg_current_snapshot())", &[])
        .await?;
    Ok(row.get(0))
}

/// `pg_current_wal_lsn()` of the connected server.
pub async fn current_wal_lsn(client: &Client) -> anyhow::Result<u64> {
    let row = client.query_one("SELECT pg_current_wal_lsn()", &[]).await?;
    let lsn: PgLsn = row.get(0);
    Ok(lsn.into())
}

/// `pg_namespace.oid`; writes to it force capture-all (relcache invals
/// enumerate rels only for pg_class/pg_attribute/pg_index/pg_constraint
/// changes — PG `src/backend/utils/cache/inval.c` — while namespace rename
/// changes every embedded namespace text with zero per-relation invals)
pub const PG_NAMESPACE_OID: u32 = 2615;

pub fn is_system_namespace(ns: &str, runtime_config_schema: Option<&str>) -> bool {
    ns == "pg_catalog"
        || ns == "information_schema"
        || ns == "pg_toast"
        || ns.starts_with("pg_")
        || runtime_config_schema.is_some_and(|s| !s.is_empty() && s == ns)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_ident_doubles_embedded_quotes() {
        assert_eq!(quote_ident("plain"), "\"plain\"");
        assert_eq!(quote_ident("we\"ird"), "\"we\"\"ird\"");
    }

    #[test]
    fn parse_array_one_element_scalars() {
        assert_eq!(parse_array_one_element("{7}").as_deref(), Some("7"));
        assert_eq!(parse_array_one_element("{t}").as_deref(), Some("t"));
        assert_eq!(parse_array_one_element("{3.14}").as_deref(), Some("3.14"),);
        assert_eq!(
            parse_array_one_element("{-9223372036854775808}").as_deref(),
            Some("-9223372036854775808"),
        );
    }

    #[test]
    fn parse_array_one_element_quoted_text() {
        assert_eq!(
            parse_array_one_element("{\"hello\"}").as_deref(),
            Some("hello"),
        );
        assert_eq!(
            parse_array_one_element("{\"hello, world\"}").as_deref(),
            Some("hello, world"),
        );
        assert_eq!(
            parse_array_one_element("{\"a\\\"b\"}").as_deref(),
            Some("a\"b"),
        );
    }

    #[test]
    fn parse_array_one_element_empty_and_null() {
        assert!(parse_array_one_element("{}").is_none());
        assert!(parse_array_one_element("{NULL}").is_none());
        assert!(parse_array_one_element("nope").is_none());
    }

    #[test]
    fn raw_attr_build_dropped_slot() {
        let raw = RawAttr {
            attnum: 2,
            name: "........pg.dropped.2........".into(),
            type_oid: 0,
            typmod: -1,
            not_null: false,
            dropped: true,
            type_byval: false,
            type_len: -1,
            type_align: b'i',
            type_storage: b'x',
            missing: None,
            missing_send: None,
        };
        let attr = raw.build(&HashMap::default()).unwrap();
        assert!(attr.dropped);
        assert_eq!(attr.type_name, "");
        assert_eq!(attr.type_len, -1);
        assert_eq!(attr.type_align, b'i');
        assert_eq!(attr.type_storage, b'x');
    }

    #[test]
    fn xid8_reads_big_endian() {
        let raw = [0, 0, 0, 7, 0, 0, 0, 9];
        assert_eq!(
            Xid8::from_sql(&Type::XID8, &raw).unwrap(),
            Xid8((7 << 32) | 9)
        );
        assert!(Xid8::from_sql(&Type::XID8, &raw[1..]).is_err());
        assert!(<Xid8 as FromSql>::accepts(&Type::XID8));
        assert!(!<Xid8 as FromSql>::accepts(&Type::INT8));
    }

    #[test]
    fn xid_reads_big_endian() {
        let raw = [0, 0, 1, 2];
        assert_eq!(Xid::from_sql(&Type::XID, &raw).unwrap(), Xid(258));
        assert!(Xid::from_sql(&Type::XID, &raw[1..]).is_err());
        assert!(<Xid as FromSql>::accepts(&Type::XID));
        assert!(!<Xid as FromSql>::accepts(&Type::XID8));
    }

    #[test]
    fn tid_reads_block_then_offset() {
        let raw = [0, 0, 1, 2, 0, 3];
        assert_eq!(Tid::from_sql(&Type::TID, &raw).unwrap(), Tid(258, 3));
        assert!(Tid::from_sql(&Type::TID, &raw[1..]).is_err());
        assert!(<Tid as FromSql>::accepts(&Type::TID));
    }

    #[test]
    fn system_namespaces_excluded_from_replicate_all() {
        assert!(is_system_namespace("pg_catalog", None));
        assert!(is_system_namespace("pg_toast", None));
        assert!(is_system_namespace("information_schema", None));
        assert!(is_system_namespace("pg_temp_3", None));
        assert!(!is_system_namespace("public", None));
        assert!(is_system_namespace("walshadow", Some("walshadow")));
        assert!(!is_system_namespace("walshadow", Some("")));
        assert!(!is_system_namespace("public", Some("walshadow")));
    }

    #[test]
    fn raw_attr_build_rejects_unknown_type() {
        let raw = RawAttr {
            attnum: 1,
            name: "id".into(),
            type_oid: 23,
            typmod: -1,
            not_null: true,
            dropped: false,
            type_byval: true,
            type_len: 4,
            type_align: b'i',
            type_storage: b'p',
            missing: None,
            missing_send: None,
        };
        assert!(raw.build(&HashMap::default()).is_err());
    }

    /// (oid, typname, typbasetype, typtypmod, typelem)
    fn types(rows: &[(Oid, &str, Oid, i32, Oid)]) -> HashMap<Oid, TypeRow> {
        rows.iter()
            .map(|&(oid, typname, typbasetype, typtypmod, typelem)| {
                let row = TypeRow {
                    oid,
                    typname: typname.into(),
                    typbasetype,
                    typtypmod,
                    typelem,
                };
                (oid, row)
            })
            .collect()
    }

    const NUMERIC_10_2: i32 = (10 << 16) + 2 + 4;

    /// `cents` over `price` over numeric(10,2), `numbers` over int4[], and
    /// `cents_array` over cents[]
    fn domain_types() -> HashMap<Oid, TypeRow> {
        types(&[
            (23, "int4", 0, -1, 0),
            (1007, "_int4", 0, -1, 23),
            (1700, "numeric", 0, -1, 0),
            (16400, "price", 1700, NUMERIC_10_2, 0),
            (16402, "cents", 16400, -1, 0),
            (16403, "_cents", 0, -1, 16402),
            (16404, "numbers", 1007, -1, 0),
            (16406, "cents_array", 16403, -1, 0),
        ])
    }

    fn resolve(type_oid: Oid) -> RelAttr {
        let raw = RawAttr {
            attnum: 1,
            name: "c".into(),
            type_oid,
            typmod: -1,
            not_null: false,
            dropped: false,
            type_byval: false,
            type_len: -1,
            type_align: b'i',
            type_storage: b'x',
            missing: None,
            missing_send: None,
        };
        raw.build(&domain_types()).unwrap()
    }

    #[test]
    fn raw_attr_build_resolves_domains() {
        let ty = |a: RelAttr| (a.type_oid, a.typmod, a.type_name, a.domain_elem);
        let cents = Some(DomainElem {
            oid: 16402,
            base_oid: 1700,
            base_typmod: NUMERIC_10_2,
            base_name: "numeric".into(),
        });
        let cents_array = (16403, -1, "_cents".into(), cents);
        assert_eq!(
            ty(resolve(16402)),
            (1700, NUMERIC_10_2, "numeric".into(), None)
        );
        assert_eq!(ty(resolve(16404)), (1007, -1, "_int4".into(), None));
        assert_eq!(ty(resolve(16403)), cents_array, "array of domain");
        assert_eq!(
            ty(resolve(16406)),
            cents_array,
            "domain over array of domain"
        );
    }
}
