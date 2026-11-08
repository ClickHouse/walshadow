//! ClickHouse type names inspected through clickhouse-c's parser

use clickhouse_c::{Allocator, Kind, TypeAst, TypeRef};

use crate::mimalloc;

/// Oldest destination server `(major, minor)`, gating types later CH added.
/// Default stands for a server that reported no version
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ServerVersion(pub u64, pub u64);

impl ServerVersion {
    pub fn decimal512(self) -> bool {
        self >= Self(26, 12)
    }

    pub fn multipoint(self) -> bool {
        self >= Self(26, 8)
    }

    /// CH `src/Core/Settings.cpp` turns `enable_nullable_tuple_type` on from 26.9
    pub fn nullable_tuple(self) -> bool {
        self >= Self(26, 9)
    }
}

/// Outer kind, `None` when `ty` does not parse
pub fn kind(ty: &str) -> Option<Kind> {
    TypeAst::parse(ty, Allocator::global(&mimalloc::MiMalloc))
        .ok()?
        .view()
        .kind()
}

pub fn is_nullable(ty: &str) -> bool {
    kind(ty) == Some(Kind::Nullable)
}

pub fn is_geo(kind: Kind) -> bool {
    matches!(
        kind,
        Kind::Point
            | Kind::Ring
            | Kind::LineString
            | Kind::MultiPoint
            | Kind::Polygon
            | Kind::MultiLineString
            | Kind::MultiPolygon
    )
}

/// CH refuses `Nullable` over Array-backed types, see CH `src/DataTypes/DataTypeArray.h`.
/// `Point` is a Tuple, which older servers also refuse
pub fn nullable_forbidden(ty: &str, server_version: ServerVersion) -> bool {
    match kind(ty) {
        Some(Kind::Array | Kind::Map) => true,
        Some(Kind::Point) => !server_version.nullable_tuple(),
        k => k.is_some_and(is_geo),
    }
}

/// Kind under an optional `Nullable`, `None` when `ty` does not parse
pub fn inner_kind(ty: &str) -> Option<Kind> {
    strip_nullable(
        TypeAst::parse(ty, Allocator::global(&mimalloc::MiMalloc))
            .ok()?
            .view(),
    )
    .kind()
}

/// `T` for `Nullable(T)`, else `view`
pub fn strip_nullable(view: TypeRef<'_>) -> TypeRef<'_> {
    if view.kind() == Some(Kind::Nullable)
        && let Some(inner) = view.child(0)
    {
        inner
    } else {
        view
    }
}

/// ClickHouse sort keys require comparable types without nested
/// Variant/Dynamic/JSON; see `KeyDescription::getKeyFromAST`
pub fn sortable(ty: &str) -> bool {
    TypeAst::parse(ty, Allocator::global(&mimalloc::MiMalloc))
        .is_ok_and(|ast| sortable_view(ast.view()))
}

fn sortable_view(view: TypeRef<'_>) -> bool {
    !matches!(
        view.kind(),
        None | Some(
            Kind::Variant
                | Kind::Dynamic
                | Kind::Json
                | Kind::Object
                | Kind::AggregateFunction
                | Kind::SimpleAggregateFunction
                | Kind::QBit
        )
    ) && (0..view.n_children()).all(|i| view.child(i).is_some_and(sortable_view))
}
