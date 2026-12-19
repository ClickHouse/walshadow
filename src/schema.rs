//! Postgres relation and schema-change vocabulary

use std::sync::Arc;

use tokio_postgres::types::Oid;
use walrus::pg::walparser::RelFileNode;

use foldhash::HashMap;

/// `FirstNormalObjectId`, PG src/include/access/transam.h
pub const FIRST_NORMAL_OBJECT_ID: u32 = 16384;

/// `pg_default` and `pg_global`, PG src/include/catalog/pg_tablespace.dat
pub const DEFAULT_TABLESPACE_OID: u32 = 1663;
pub const GLOBAL_TABLESPACE_OID: u32 = 1664;

pub const BOOLOID: u32 = 16;
pub const BYTEAOID: u32 = 17;
pub const CHAROID: u32 = 18;
pub const NAMEOID: u32 = 19;
pub const INT8OID: u32 = 20;
pub const INT2OID: u32 = 21;
pub const INT4OID: u32 = 23;
pub const TEXTOID: u32 = 25;
pub const OIDOID: u32 = 26;
pub const TIDOID: u32 = 27;
pub const XIDOID: u32 = 28;
pub const CIDOID: u32 = 29;
pub const JSONOID: u32 = 114;
pub const CIDROID: u32 = 650;
pub const FLOAT4OID: u32 = 700;
pub const FLOAT8OID: u32 = 701;
pub const MACADDR8OID: u32 = 774;
pub const MONEYOID: u32 = 790;
pub const MACADDROID: u32 = 829;
pub const INETOID: u32 = 869;
pub const TEXTARRAYOID: u32 = 1009;
pub const BPCHAROID: u32 = 1042;
pub const VARCHAROID: u32 = 1043;
pub const DATEOID: u32 = 1082;
pub const TIMEOID: u32 = 1083;
pub const TIMESTAMPOID: u32 = 1114;
pub const TIMESTAMPTZOID: u32 = 1184;
pub const INTERVALOID: u32 = 1186;
pub const TIMETZOID: u32 = 1266;
pub const NUMERICOID: u32 = 1700;
pub const UUIDOID: u32 = 2950;
pub const PG_LSNOID: u32 = 3220;
pub const JSONBOID: u32 = 3802;
pub const XID8OID: u32 = 5069;
/// PG 19+
pub const OID8OID: u32 = 6437;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RelName {
    pub namespace: Arc<str>,
    pub name: Arc<str>,
}

impl RelName {
    pub fn new(namespace: &str, name: &str) -> Self {
        Self {
            namespace: Arc::from(namespace),
            name: Arc::from(name),
        }
    }
}

impl std::fmt::Display for RelName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.namespace, self.name)
    }
}

/// Batch identity down the insert path: the same relation name in two source
/// databases routes to two destinations, so the database is part of the key
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TableKey {
    pub db_oid: u32,
    pub rel: RelName,
}

impl TableKey {
    pub fn new(db_oid: u32, rel: RelName) -> Self {
        Self { db_oid, rel }
    }
}

impl std::fmt::Display for TableKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@db{}", self.rel, self.db_oid)
    }
}

/// `pg_toast` regnamespace; TOAST tables ship as `pg_toast_<relid>`
pub const PG_TOAST_NS: &str = "pg_toast";

#[derive(Debug, Clone, PartialEq)]
pub struct RelDescriptor {
    pub rfn: RelFileNode,
    pub oid: Oid,
    /// `pg_class.reltoastrelid`, 0 = no TOAST table
    pub toast_oid: Oid,
    pub namespace_oid: Oid,
    pub rel_name: RelName,
    pub kind: u8,
    pub persistence: u8,
    pub replident: ReplIdent,
    pub attributes: Vec<RelAttr>,
    /// Declarative partition ancestors, parent first. Each omits its own
    /// ancestors. Empty outside partition trees and for legacy `INHERITS`
    pub ancestors: Vec<Arc<RelDescriptor>>,
}

impl RelDescriptor {
    pub fn is_toast(&self) -> bool {
        &*self.rel_name.namespace == PG_TOAST_NS
    }

    pub fn is_partition(&self) -> bool {
        !self.ancestors.is_empty()
    }

    pub fn parent_oid(&self) -> Option<Oid> {
        self.ancestors.first().map(|a| a.oid)
    }

    pub fn live_attnum(&self, name: &str) -> Option<i16> {
        self.attributes
            .iter()
            .find(|a| !a.dropped && a.name == name)
            .map(|a| a.attnum)
    }

    pub fn live_attr(&self, attnum: i16) -> Option<&RelAttr> {
        self.attributes
            .iter()
            .find(|a| !a.dropped && a.attnum == attnum)
    }

    /// Copy embedded as another relation's ancestor
    pub fn as_ancestor(&self) -> Arc<Self> {
        Arc::new(Self {
            ancestors: Vec::new(),
            ..self.clone()
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReplIdent {
    Default {
        pk_attnums: Option<Vec<i16>>,
    },
    Nothing,
    Full {
        pk_attnums: Option<Vec<i16>>,
    },
    UsingIndex {
        index_oid: Oid,
        key_attnums: Vec<i16>,
    },
}

impl ReplIdent {
    /// Build from `pg_class.relreplident` plus the `pg_index` rows it names:
    /// the primary key for `d`/`f`, the replica-identity index for `i`
    pub fn from_parts(
        c: u8,
        pk_attnums: Option<Vec<i16>>,
        using_index: Option<(Oid, Vec<i16>)>,
    ) -> Result<Self, String> {
        match c {
            b'd' => Ok(ReplIdent::Default { pk_attnums }),
            b'n' => Ok(ReplIdent::Nothing),
            b'f' => Ok(ReplIdent::Full { pk_attnums }),
            // PG treats a dropped identity index as NOTHING, relreplident stays 'i'
            b'i' => Ok(
                using_index.map_or(ReplIdent::Nothing, |(index_oid, key_attnums)| {
                    ReplIdent::UsingIndex {
                        index_oid,
                        key_attnums,
                    }
                }),
            ),
            other => Err(format!(
                "unknown relreplident {:?} (expected one of d/n/f/i)",
                char::from(other)
            )),
        }
    }
}

/// Resolve stored primary/index keys, including primary key metadata under `Full`
pub fn replident_key_attnums(desc: &RelDescriptor) -> &[i16] {
    match &desc.replident {
        ReplIdent::Default {
            pk_attnums: Some(keys),
        }
        | ReplIdent::Full {
            pk_attnums: Some(keys),
        }
        | ReplIdent::UsingIndex {
            key_attnums: keys, ..
        } => keys,
        _ => &[],
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelAttr {
    pub attnum: i16,
    pub name: String,
    /// Domain base type and typmod, as PG `getBaseTypeAndTypmod`
    pub type_oid: Oid,
    pub typmod: i32,
    pub not_null: bool,
    pub dropped: bool,
    pub type_name: String,
    pub type_byval: bool,
    pub type_len: i16,
    pub type_align: u8,
    pub type_storage: u8,
    pub missing_default: Option<MissingDefault>,
    pub domain_elem: Option<DomainElem>,
}

/// Element of an array over a domain. Array headers carry `oid`, values
/// convert as `base_oid`
#[derive(Debug, Clone, PartialEq)]
pub struct DomainElem {
    pub oid: Oid,
    pub base_oid: Oid,
    pub base_typmod: i32,
    pub base_name: String,
}

/// Fast default (`attmissingval`), read by `missing_datum`. Shadow catalog
/// reads yield `Raw` on-disk bytes, as do source-PG SQL reads of types whose
/// send form converts to on-disk bytes; `Text` (element's `anyarray_out` form)
/// covers other SQL-read types, oracle rendered DDL defaults, and descriptor
/// logs older than raw reads
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingDefault {
    Raw(Vec<u8>),
    Text(String),
}

impl From<&str> for MissingDefault {
    fn from(s: &str) -> Self {
        MissingDefault::Text(s.to_owned())
    }
}

#[derive(Debug, Clone)]
pub enum SchemaEvent {
    Added {
        desc: Arc<RelDescriptor>,
    },
    Changed {
        old: Arc<RelDescriptor>,
        new: Arc<RelDescriptor>,
        diff: SchemaDiff,
    },
    Dropped {
        oid: Oid,
        rel_name: RelName,
        partition: Option<DroppedPartition>,
    },
}

/// Dropped partition's last captured shape
#[derive(Debug, Clone)]
pub struct DroppedPartition {
    pub desc: Arc<RelDescriptor>,
    /// Ancestors dropped at the same boundary
    pub dropped: Vec<Oid>,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct SchemaDiff {
    pub added_columns: Vec<RelAttr>,
    pub dropped_columns: Vec<i16>,
    pub renamed_columns: Vec<(i16, String, String)>,
    /// `(old, new)` attribute pairs sharing an attnum
    pub type_changes: Vec<(RelAttr, RelAttr)>,
}

impl SchemaDiff {
    pub fn is_empty(&self) -> bool {
        self.added_columns.is_empty()
            && self.dropped_columns.is_empty()
            && self.renamed_columns.is_empty()
            && self.type_changes.is_empty()
    }
}

pub fn compute_schema_diff(old: &RelDescriptor, new: &RelDescriptor) -> SchemaDiff {
    let mut diff = SchemaDiff::default();
    // shortcut: attnum 0 is a sentinel (no real column has attnum 0); downstream
    // must rekey the name-keyed route from old to new, no column DDL applies here
    if old.rel_name != new.rel_name {
        diff.renamed_columns
            .push((0, old.rel_name.to_string(), new.rel_name.to_string()));
    }
    let mut old_by_num: HashMap<i16, &RelAttr> = old
        .attributes
        .iter()
        .filter(|a| !a.dropped)
        .map(|a| (a.attnum, a))
        .collect();
    for new_attr in new.attributes.iter().filter(|a| !a.dropped) {
        match old_by_num.remove(&new_attr.attnum) {
            None => diff.added_columns.push(new_attr.clone()),
            Some(old_attr) => {
                if old_attr.name != new_attr.name {
                    diff.renamed_columns.push((
                        new_attr.attnum,
                        old_attr.name.clone(),
                        new_attr.name.clone(),
                    ));
                }
                if old_attr.type_oid != new_attr.type_oid
                    || old_attr.typmod != new_attr.typmod
                    || old_attr.not_null != new_attr.not_null
                {
                    diff.type_changes.push((old_attr.clone(), new_attr.clone()));
                }
            }
        }
    }
    diff.dropped_columns = old_by_num.into_keys().collect();
    diff.dropped_columns.sort_unstable();
    diff
}

/// Build an int4 relation keyed on attribute 1. Use given attribute numbers;
/// blank names mark dropped columns
#[cfg(test)]
pub(crate) fn int4_rel(oid: Oid, name: &str, kind: u8, columns: &[(i16, &str)]) -> RelDescriptor {
    RelDescriptor {
        rfn: RelFileNode {
            spc_node: 1663,
            db_node: 5,
            rel_node: if kind == b'p' { 0 } else { oid },
        },
        oid,
        toast_oid: 0,
        namespace_oid: 2200,
        rel_name: RelName::new("public", name),
        kind,
        persistence: b'p',
        replident: ReplIdent::Default {
            pk_attnums: Some(vec![1]),
        },
        attributes: columns
            .iter()
            .map(|(attnum, name)| RelAttr {
                attnum: *attnum,
                name: (*name).into(),
                type_oid: if name.is_empty() { 0 } else { INT4OID },
                typmod: -1,
                not_null: false,
                dropped: name.is_empty(),
                type_name: "int4".into(),
                type_byval: true,
                type_len: 4,
                type_align: b'i',
                type_storage: b'p',
                missing_default: None,
                domain_elem: None,
            })
            .collect(),
        ancestors: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_postgres::types::Oid;

    #[test]
    fn replident_missing_index_is_nothing_and_unknown_code_errors() {
        assert_eq!(
            ReplIdent::from_parts(b'i', None, None).unwrap(),
            ReplIdent::Nothing
        );
        assert!(
            ReplIdent::from_parts(b'x', None, None)
                .unwrap_err()
                .contains("'x'")
        );
    }

    fn mk_attr(attnum: i16, name: &str, oid: Oid, not_null: bool) -> RelAttr {
        RelAttr {
            attnum,
            name: name.into(),
            type_oid: oid,
            typmod: -1,
            not_null,
            dropped: false,
            type_name: "test".into(),
            type_byval: true,
            type_len: 4,
            type_align: b'i',
            type_storage: b'p',
            missing_default: None,
            domain_elem: None,
        }
    }

    fn mk_desc(oid: Oid, attrs: Vec<RelAttr>) -> RelDescriptor {
        RelDescriptor {
            rfn: RelFileNode {
                spc_node: 1663,
                db_node: 5,
                rel_node: oid,
            },
            oid,
            toast_oid: 0,
            namespace_oid: 2200,
            rel_name: RelName::new("public", &format!("t{oid}")),
            kind: b'r',
            persistence: b'p',
            ancestors: Vec::new(),
            replident: ReplIdent::Default { pk_attnums: None },
            attributes: attrs,
        }
    }

    #[test]
    fn schema_diff_detects_added_columns() {
        let old = mk_desc(16400, vec![mk_attr(1, "id", 23, true)]);
        let new = mk_desc(
            16400,
            vec![mk_attr(1, "id", 23, true), mk_attr(2, "name", 25, false)],
        );
        let d = compute_schema_diff(&old, &new);
        assert_eq!(d.added_columns.len(), 1);
        assert_eq!(d.added_columns[0].attnum, 2);
        assert!(d.dropped_columns.is_empty());
        assert!(d.renamed_columns.is_empty());
        assert!(d.type_changes.is_empty());
    }

    #[test]
    fn schema_diff_detects_dropped_columns() {
        let old = mk_desc(
            16400,
            vec![mk_attr(1, "id", 23, true), mk_attr(2, "name", 25, false)],
        );
        let new = mk_desc(16400, vec![mk_attr(1, "id", 23, true)]);
        let d = compute_schema_diff(&old, &new);
        assert_eq!(d.dropped_columns, [2]);
        assert!(d.added_columns.is_empty());
    }

    #[test]
    fn schema_diff_detects_rename_at_same_attnum() {
        let old = mk_desc(
            16400,
            vec![
                mk_attr(1, "id", 23, true),
                mk_attr(2, "old_name", 25, false),
            ],
        );
        let new = mk_desc(
            16400,
            vec![
                mk_attr(1, "id", 23, true),
                mk_attr(2, "new_name", 25, false),
            ],
        );
        let d = compute_schema_diff(&old, &new);
        assert_eq!(
            d.renamed_columns,
            vec![(2, "old_name".into(), "new_name".into())]
        );
        assert!(d.added_columns.is_empty());
        assert!(d.dropped_columns.is_empty());
        assert!(d.type_changes.is_empty());
    }

    #[test]
    fn schema_diff_detects_type_change_at_same_attnum() {
        let old = mk_desc(16400, vec![mk_attr(1, "c", 23, true)]); // int4
        let new = mk_desc(16400, vec![mk_attr(1, "c", 20, true)]); // int8
        let d = compute_schema_diff(&old, &new);
        assert_eq!(d.type_changes.len(), 1);
        assert_eq!(d.type_changes[0].0.type_oid, 23);
        assert_eq!(d.type_changes[0].1.type_oid, 20);
    }

    #[test]
    fn schema_diff_skips_pg_dropped_columns_in_old() {
        // PG retains DROP COLUMN as attisdropped=true in pg_attribute; diff must
        // ignore them, not re-surface as still-present on the new side
        let mut a = mk_attr(2, "x", 25, false);
        a.dropped = true;
        let old = mk_desc(16400, vec![mk_attr(1, "id", 23, true), a]);
        let new = mk_desc(16400, vec![mk_attr(1, "id", 23, true)]);
        let d = compute_schema_diff(&old, &new);
        assert!(d.dropped_columns.is_empty());
        assert!(d.added_columns.is_empty());
    }

    #[test]
    fn schema_diff_detects_relation_rename() {
        let mut old = mk_desc(16400, vec![mk_attr(1, "id", 23, true)]);
        old.rel_name = RelName::new("public", "old_name");
        let mut new = old.clone();
        new.rel_name = RelName::new("public", "new_name");
        let d = compute_schema_diff(&old, &new);
        assert!(!d.is_empty());
        assert_eq!(
            d.renamed_columns,
            vec![(0, "public.old_name".into(), "public.new_name".into())]
        );
        assert!(d.added_columns.is_empty());
        assert!(d.dropped_columns.is_empty());
        assert!(d.type_changes.is_empty());
    }

    #[test]
    fn schema_diff_is_empty_when_shapes_match() {
        let a = mk_desc(
            16400,
            vec![mk_attr(1, "id", 23, true), mk_attr(2, "name", 25, false)],
        );
        let b = a.clone();
        let d = compute_schema_diff(&a, &b);
        assert!(d.is_empty());
    }
}
