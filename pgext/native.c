#define CHC_IMPLEMENTATION
#define PGCH_IMPLEMENTATION

#include "postgres.h"

#include "access/htup_details.h"
#include "catalog/dependency.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "libpq/pqformat.h"
#include "utils/builtins.h"
#include "utils/catcache.h"
#include "utils/geo_decls.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "varatt.h"

#include "clickhouse.h"
#include "pg-clickhouse-encode.h"
#include "pg-clickhouse.h"

#include "walshadow.h"

/* hstore_to_matrix returns Nx2 text arrays accepted as Map entries */
#define WS_HSTORE_EXPANDER "hstore_to_matrix"
/* PostGIS renders WKT for String targets, ISO WKB for ClickHouse geo types */
#define WS_WKT_EXPANDER "st_astext"
#define WS_WKB_EXPANDER "st_asbinary"

/* ISO WKB type codes, 2-D only */
#define WS_WKB_POINT 1
#define WS_WKB_LINESTRING 2
#define WS_WKB_POLYGON 3
#define WS_WKB_MULTIPOINT 4
#define WS_WKB_MULTILINESTRING 5
#define WS_WKB_MULTIPOLYGON 6

/* Minimum per column: source OID, typmod, two length prefixes */
#define WS_COL_META_BYTES 16

typedef struct WsNativeCol {
    Oid source_oid;
    int32 source_typmod;
    const char* name;
    int name_len;
    chc_type* type;

    int16 typlen;
    bool typbyval;
    FmgrInfo infn;
    Oid ioparam;
    bool infn_ready;
    FmgrInfo recvfn;
    Oid recv_ioparam;
    bool recvfn_ready;

    FmgrInfo expander;
    Oid expander_type;
    /* ISO WKB type a geo target takes, zero for other targets */
    uint32 wkb_type;
} WsNativeCol;

typedef struct WsCellContext {
    const WsNativeCol* col;
    uint32 col_index;
    uint32 row;
} WsCellContext;

typedef struct WsRespIo {
    chc_io io;
    StringInfo out;
} WsRespIo;

static int
ws_resp_write(void* ud, const void* buf, size_t len, chc_err* err) {
    WsRespIo* self = (WsRespIo*)ud;

    if (len > (size_t)(WS_MAX_RESPONSE_BYTES - self->out->len)) {
        snprintf(
            err->msg,
            sizeof(err->msg),
            "Native block exceeds %d byte response cap",
            WS_MAX_RESPONSE_BYTES
        );
        return CHC_ERR_IO;
    }
    appendBinaryStringInfo(self->out, buf, (int)len);
    return CHC_OK;
}

static void
ws_cell_errcontext(void* arg) {
    WsCellContext* ctx = (WsCellContext*)arg;

    errcontext(
        "walshadow oracle column %u (\"%.*s\"), row %u, source type %u",
        ctx->col_index,
        ctx->col->name_len,
        ctx->col->name,
        ctx->row,
        ctx->col->source_oid
    );
}

static const char*
ws_get_lenstr(StringInfo req, int* out_len) {
    uint32 len = pq_getmsgint(req, 4);

    if (len > (uint32)(req->len - req->cursor)) {
        ereport(
            ERROR,
            (errcode(ERRCODE_PROTOCOL_VIOLATION),
             errmsg("walshadow string length %u past end of request", len))
        );
    }
    *out_len = (int)len;
    return pq_getmsgbytes(req, (int)len);
}

/* Rebuild Datum from on-disk body with varlena header stripped */
static Datum
ws_reconstruct_datum(const WsNativeCol* col, const char* body, uint32 len) {
    if (col->typlen == -1) {
        /* Restore varlena header expected by Datum consumers */
        bytea* raw = (bytea*)palloc(VARHDRSZ + len);

        SET_VARSIZE(raw, VARHDRSZ + len);
        memcpy(VARDATA(raw), body, len);
        return PointerGetDatum(raw);
    }
    if (col->typlen == -2) {
        char* s = (char*)palloc(len + 1);

        memcpy(s, body, len);
        s[len] = '\0';
        return PointerGetDatum(s);
    }
    /* pg_type has no typlen 0, and -1/-2 are handled above */
    Assert(col->typlen > 0);
    if (len < (uint32)col->typlen) {
        ereport(
            ERROR,
            (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
             errmsg(
                 "raw body %u shorter than typlen %d for oid %u",
                 len,
                 col->typlen,
                 col->source_oid
             ))
        );
    }
    if (col->typbyval) {
        Datum d = 0;
        Size n  = Min((Size)col->typlen, sizeof(Datum));

        memcpy(&d, body, n);
        return d;
    } else {
        char* p = (char*)palloc(col->typlen);

        memcpy(p, body, col->typlen);
        return PointerGetDatum(p);
    }
}

/* Attribute defaults carry typinput text, not on-disk bodies */
static Datum
ws_input_datum(WsNativeCol* col, const char* body, uint32 len) {
    if (!col->infn_ready) {
        Oid infunc;

        getTypeInputInfo(col->source_oid, &infunc, &col->ioparam);
        fmgr_info_cxt(infunc, &col->infn, CurrentMemoryContext);
        col->infn_ready = true;
    }
    char* s   = pnstrdup(body, len);
    Datum val = InputFunctionCall(&col->infn, s, col->ioparam, col->source_typmod);
    pfree(s);
    return val;
}

/* COPY fields carry typsend bytes, typreceive must consume all of them */
static Datum
ws_receive_datum(WsNativeCol* col, const char* body, uint32 len) {
    if (!col->recvfn_ready) {
        Oid recvfunc;

        getTypeBinaryInputInfo(col->source_oid, &recvfunc, &col->recv_ioparam);
        fmgr_info_cxt(recvfunc, &col->recvfn, CurrentMemoryContext);
        col->recvfn_ready = true;
    }
    /* Receive functions expect a writable, NUL-terminated buffer */
    StringInfoData buf = {
        .data   = (char*)palloc(len + 1),
        .len    = (int)len,
        .maxlen = (int)len + 1,
    };
    memcpy(buf.data, body, len);
    buf.data[len] = '\0';
    Datum val =
        ReceiveFunctionCall(&col->recvfn, &buf, col->recv_ioparam, col->source_typmod);
    if (buf.cursor != buf.len) {
        ereport(
            ERROR,
            (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
             errmsg(
                 "incorrect binary data format for type %u: %d of %u bytes consumed",
                 col->source_oid,
                 buf.cursor,
                 len
             ))
        );
    }
    return val;
}

/* Require one expander owned by source type's extension */
static bool
ws_find_expander(Oid source_oid, const char* name, Oid* out) {
    Oid ext = getExtensionOfObject(TypeRelationId, source_oid);

    if (!OidIsValid(ext)) {
        return false;
    }
    Oid found      = InvalidOid;
    int nfound     = 0;
    CatCList* list = SearchSysCacheList1(PROCNAMEARGSNSP, CStringGetDatum(name));
    for (int i = 0; i < list->n_members; i++) {
        HeapTuple tup     = &list->members[i]->tuple;
        Form_pg_proc form = (Form_pg_proc)GETSTRUCT(tup);

        if (form->pronargs != 1 || form->proargtypes.values[0] != source_oid) {
            continue;
        }
        if (getExtensionOfObject(ProcedureRelationId, form->oid) != ext) {
            continue;
        }
        found = form->oid;
        nfound++;
    }
    ReleaseSysCacheList(list);
    if (nfound != 1) {
        return false;
    }
    *out = found;
    return true;
}

static void
ws_resolve_expander(WsNativeCol* col) {
    const chc_type* root = col->type;
    chc_kind kind;

    while ((kind = chc_type_kind(root)) == CHC_NULLABLE ||
           kind == CHC_LOW_CARDINALITY) {
        root = chc_type_child(root, 0);
    }

    const char* name = WS_WKB_EXPANDER;
    Oid result       = BYTEAOID;
    switch (kind) {
    case CHC_MAP:
        name   = WS_HSTORE_EXPANDER;
        result = TEXTARRAYOID;
        break;
    case CHC_STRING:
        name   = WS_WKT_EXPANDER;
        result = TEXTOID;
        break;
    case CHC_POINT:
        col->wkb_type = WS_WKB_POINT;
        break;
    case CHC_RING:
    case CHC_LINE_STRING:
        col->wkb_type = WS_WKB_LINESTRING;
        break;
    case CHC_POLYGON:
        col->wkb_type = WS_WKB_POLYGON;
        break;
    case CHC_MULTI_POINT:
        col->wkb_type = WS_WKB_MULTIPOINT;
        break;
    case CHC_MULTI_LINE_STRING:
        col->wkb_type = WS_WKB_MULTILINESTRING;
        break;
    case CHC_MULTI_POLYGON:
        col->wkb_type = WS_WKB_MULTIPOLYGON;
        break;
    default:
        return;
    }
    Oid funcid;
    if (ws_find_expander(col->source_oid, name, &funcid)) {
        fmgr_info_cxt(funcid, &col->expander, CurrentMemoryContext);
        col->expander_type = result;
    }
}

static Datum
ws_expand(WsNativeCol* col, Datum val, Oid* valtype) {
    if (!OidIsValid(col->expander.fn_oid)) {
        return val;
    }
    *valtype = col->expander_type;
    return FunctionCall1(&col->expander, val);
}

/* PostGIS writes the WKB, so its bounds and byte order hold */
typedef struct WsWkb {
    const uint8* p;
    const uint8* end;
    bool little;
} WsWkb;

static uint64
ws_wkb_word(WsWkb* r, int n) {
    uint64 v = 0;

    Assert(r->end - r->p >= n);
    for (int i = 0; i < n; i++) {
        v |= (uint64)r->p[r->little ? i : n - 1 - i] << (8 * i);
    }
    r->p += n;
    return v;
}

/* Byte order then type, which must be `want` */
static void
ws_wkb_header(WsWkb* r, uint32 want) {
    Assert(r->p < r->end && *r->p <= 1);
    r->little   = *r->p++ == 1;
    uint32 type = (uint32)ws_wkb_word(r, 4);
    if (type != want) {
        ereport(
            ERROR,
            (errcode(ERRCODE_DATATYPE_MISMATCH),
             errmsg("WKB geometry type %u, target column takes type %u", type, want),
             errhint("ClickHouse geo types hold one 2-D geometry type each"))
        );
    }
}

static void
ws_wkb_point(pgch_writer* w, size_t col, WsWkb* r) {
    Point pt;
    uint64 x = ws_wkb_word(r, 8);
    uint64 y = ws_wkb_word(r, 8);

    memcpy(&pt.x, &x, sizeof pt.x);
    memcpy(&pt.y, &y, sizeof pt.y);
    pgch_append_datum(w, col, PointPGetDatum(&pt), POINTOID, false);
}

static void
ws_wkb_points(pgch_writer* w, size_t col, WsWkb* r) {
    uint32 n = (uint32)ws_wkb_word(r, 4);

    pgch_array_begin(w, col);
    for (uint32 i = 0; i < n; i++) {
        ws_wkb_point(w, 0, r);
    }
    pgch_array_end(w);
}

static void
ws_wkb_rings(pgch_writer* w, size_t col, WsWkb* r) {
    uint32 n = (uint32)ws_wkb_word(r, 4);

    pgch_array_begin(w, col);
    for (uint32 i = 0; i < n; i++) {
        ws_wkb_points(w, 0, r);
    }
    pgch_array_end(w);
}

/* Multi-geometry of `part` geometries, each with its own header */
static void
ws_wkb_parts(pgch_writer* w, size_t col, WsWkb* r, uint32 part) {
    uint32 n = (uint32)ws_wkb_word(r, 4);

    pgch_array_begin(w, col);
    for (uint32 i = 0; i < n; i++) {
        ws_wkb_header(r, part);
        if (part == WS_WKB_POINT) {
            ws_wkb_point(w, 0, r);
        } else if (part == WS_WKB_LINESTRING) {
            ws_wkb_points(w, 0, r);
        } else {
            ws_wkb_rings(w, 0, r);
        }
    }
    pgch_array_end(w);
}

/* ISO WKB into a geo column of WKB `type` */
static void
ws_append_wkb(pgch_writer* w, size_t col, uint32 type, const bytea* wkb) {
    WsWkb r = {
        .p   = (const uint8*)VARDATA_ANY(wkb),
        .end = (const uint8*)VARDATA_ANY(wkb) + VARSIZE_ANY_EXHDR(wkb),
    };

    ws_wkb_header(&r, type);
    switch (type) {
    case WS_WKB_POINT:
        ws_wkb_point(w, col, &r);
        break;
    case WS_WKB_LINESTRING:
        ws_wkb_points(w, col, &r);
        break;
    case WS_WKB_POLYGON:
        ws_wkb_rings(w, col, &r);
        break;
    default:
        /* Multi type codes are their part code plus 3 */
        ws_wkb_parts(w, col, &r, type - 3);
        break;
    }
    Assert(r.p == r.end);
}

static void
ws_append_cell(pgch_writer* w, size_t col, WsNativeCol* c, StringInfo req) {
    uint8 tag = pq_getmsgbyte(req);

    if (tag == WS_CELL_DEFAULT) {
        pgch_append_default(w, col);
        return;
    }
    if (tag != WS_CELL_DISK_RAW && tag != WS_CELL_TEXT && tag != WS_CELL_LITERAL &&
        tag != WS_CELL_BINARY) {
        ereport(
            ERROR,
            (errcode(ERRCODE_PROTOCOL_VIOLATION),
             errmsg("unknown walshadow cell tag %u", tag))
        );
    }
    if (tag != WS_CELL_LITERAL && !OidIsValid(c->source_oid)) {
        ereport(
            ERROR,
            (errcode(ERRCODE_PROTOCOL_VIOLATION),
             errmsg("walshadow cell carries a value but declares no source type"))
        );
    }

    uint32 len = pq_getmsgint(req, 4);
    if (len > (uint32)(req->len - req->cursor)) {
        ereport(
            ERROR,
            (errcode(ERRCODE_PROTOCOL_VIOLATION),
             errmsg("walshadow cell length %u past end of request", len))
        );
    }
    const char* body = pq_getmsgbytes(req, (int)len);

    if (tag == WS_CELL_LITERAL) {
        /* Literal bypasses source type conversion */
        pgch_append_datum(
            w, col, PointerGetDatum(cstring_to_text_with_len(body, len)), TEXTOID, false
        );
        return;
    }
    Datum val;
    switch (tag) {
    case WS_CELL_DISK_RAW:
        val = ws_reconstruct_datum(c, body, len);
        break;
    case WS_CELL_BINARY:
        val = ws_receive_datum(c, body, len);
        break;
    default:
        val = ws_input_datum(c, body, len);
        break;
    }
    Oid valtype = c->source_oid;
    val         = ws_expand(c, val, &valtype);
    if (c->expander_type == BYTEAOID) {
        ws_append_wkb(w, col, c->wkb_type, DatumGetByteaPP(val));
        return;
    }
    pgch_append_datum(w, col, val, valtype, false);
}

void
ws_handle_encode_native(StringInfo req, StringInfo resp) {
    uint32 n_rows = pq_getmsgint(req, 4);
    uint32 n_cols = pq_getmsgint(req, 4);

    if (n_rows == 0 || n_cols == 0) {
        ereport(
            ERROR,
            (errcode(ERRCODE_PROTOCOL_VIOLATION),
             errmsg(
                 "walshadow oracle request has %u rows and %u columns", n_rows, n_cols
             ))
        );
    }
    /* Bound allocations by minimum wire size */
    if ((uint64)n_cols * (WS_COL_META_BYTES + n_rows) >
        (uint64)(req->len - req->cursor)) {
        ereport(
            ERROR,
            (errcode(ERRCODE_PROTOCOL_VIOLATION),
             errmsg(
                 "walshadow oracle request declares %u x %u cells, %d bytes remain",
                 n_cols,
                 n_rows,
                 req->len - req->cursor
             ))
        );
    }

    WsNativeCol* cols = (WsNativeCol*)palloc0(sizeof(WsNativeCol) * n_cols);
    pgch_col* decls   = (pgch_col*)palloc0(sizeof(pgch_col) * n_cols);
    chc_err err       = { 0 };
    for (uint32 i = 0; i < n_cols; i++) {
        WsNativeCol* c = &cols[i];

        c->source_oid    = (Oid)pq_getmsgint(req, 4);
        c->source_typmod = (int32)pq_getmsgint(req, 4);
        c->name          = ws_get_lenstr(req, &c->name_len);
        int type_len;
        const char* type_name = ws_get_lenstr(req, &type_len);
        if (c->name_len == 0 || type_len == 0) {
            ereport(
                ERROR,
                (errcode(ERRCODE_PROTOCOL_VIOLATION),
                 errmsg("walshadow oracle column %u has an empty name or type", i))
            );
        }

        if (chc_type_parse(type_name, type_len, &pgch_alloc, &c->type, &err) !=
            CHC_OK) {
            pgch_raise(&err, ERRCODE_INVALID_PARAMETER_VALUE, "target type: ", NULL);
        }
        if (OidIsValid(c->source_oid)) {
            get_typlenbyval(c->source_oid, &c->typlen, &c->typbyval);
            ws_resolve_expander(c);
        }

        decls[i].name     = c->name;
        decls[i].name_len = c->name_len;
        decls[i].type     = c->type;
    }

    pgch_writer* w = pgch_writer_new(CurrentMemoryContext, decls, n_cols);
    /* CH forbids Nullable(Array) and Nullable(Map), default both to empty */
    pgch_writer_set_null_array(w, PGCH_NULL_ARRAY_EMPTY);

    /* n_cols is non-zero, so the callback always has a column to name */
    WsCellContext cellctx      = { .col = &cols[0] };
    ErrorContextCallback errcb = {
        .previous = error_context_stack,
        .callback = ws_cell_errcontext,
        .arg      = &cellctx,
    };
    error_context_stack        = &errcb;
    pgch_checkpoint checkpoint = { 0 };
    for (uint32 r = 0; r < n_rows; r++) {
        MemoryContext rowctx = CurrentMemoryContext;

        cellctx.row = r;
        pgch_writer_checkpoint(w, &checkpoint);
        PG_TRY();
        {
            for (uint32 i = 0; i < n_cols; i++) {
                cellctx.col       = &cols[i];
                cellctx.col_index = i;
                ws_append_cell(w, i, &cols[i], req);
            }
        }
        PG_CATCH();
        {
            MemoryContextSwitchTo(rowctx);
            pgch_writer_rollback(w, &checkpoint);
            PG_RE_THROW();
        }
        PG_END_TRY();
    }
    pgch_checkpoint_free(&checkpoint);
    error_context_stack = errcb.previous;

    /* One value per cell, so the loop above is the row count */
    Assert(pgch_writer_rows(w) == n_rows);

    /* Block occupies response remainder */
    pq_sendbyte(resp, WS_STATUS_OK);
    WsRespIo rio = {
        .io  = { .ud = &rio, .write = ws_resp_write },
        .out = resp,
    };
    chc_block_opts opts = { 0 };
    if (chc_block_write(&rio.io, pgch_writer_build(w), &opts, &err) != CHC_OK) {
        pgch_raise(&err, ERRCODE_FDW_ERROR, "block write: ", NULL);
    }
}
