/*
 * Read stored TOAST values from shadow's physical heaps.
 *
 * Shadow stores TOAST heaps and indexes while replaying source WAL, so daemon
 * can read values locally instead of using ClickHouse chunk mirror. Return
 * stored chunks without decompression. Daemon handles pglz/lz4, va_tcinfo,
 * and raw-size validation.
 *
 * HeapTupleSatisfiesToast ignores xmax. Values remain readable after referring
 * row version dies until pruning or vacuum removes chunks.
 *
 * Ordered scan cannot distinguish reused value IDs when snapshot includes
 * multiple generations. Require sequence starting at zero with no gaps and
 * exact total size. Reject partial or interleaved runs instead of combining
 * chunks from different generations.
 *
 * These checks cannot detect a replacement with matching size or distinguish
 * a partial replacement from a partially reclaimed original. PostgreSQL reuses
 * a value ID only after all its chunks are gone (SnapshotAny probe in
 * GetNewOidWithIndex, catalog/catalog.c). Report newest chunk xmin so daemon
 * can compare it with xid ceiling at referring record
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/heaptoast.h"
#include "access/htup_details.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "access/toast_internals.h"
#include "access/transam.h"
#include "access/xlogdefs.h"
#include "access/xlogrecovery.h"
#include "libpq/pqformat.h"
#include "utils/fmgroids.h"
#include "utils/rel.h"
#include "utils/snapshot.h"

#include "walshadow.h"

/* pg_toast_* attribute numbers (PG catalog/toasting.c) */
#define WS_TOAST_ATT_ID 1
#define WS_TOAST_ATT_SEQ 2
#define WS_TOAST_ATT_DATA 3

/* Per-value result, newest xmin and length */
#define WS_FETCH_HDR_BYTES 9

/*
 * Read stored bytes [offset, offset + len) of one value of `size` bytes,
 * appending `[result:u8][newest xmin:u32][len:u32][stored bytes]` to `out`.
 *
 * Range lets a value larger than one response cross in several requests.
 * Chunks must be dense and sized as toast_save_datum writes them, the same
 * check heap_fetch_toast_slice makes (PG `src/backend/access/heap/heaptoast.c`).
 * Range ending at value end scans past last chunk, so an over-long run under a
 * reused ID mismatches. Include newest xmin to detect replacements these checks
 * cannot distinguish.
 *
 * Mismatch length is value position where scanned run ended
 */
static void
ws_fetch_range(
    Relation toastrel,
    Relation toastidx,
    Snapshot snap,
    Oid value_id,
    uint32 size,
    uint32 offset,
    uint32 len,
    StringInfo out
) {
    /* -1 when size is zero, so every chunk is past the end */
    int32 last  = size == 0 ? -1 : (int32)((size - 1) / TOAST_MAX_CHUNK_SIZE);
    int32 first = (int32)(offset / TOAST_MAX_CHUNK_SIZE);
    bool tail   = offset + len == size;
    int32 stop  = tail ? last : (int32)((offset + len - 1) / TOAST_MAX_CHUNK_SIZE);
    int hdr     = out->len;

    appendStringInfoSpaces(out, WS_FETCH_HDR_BYTES);
    ScanKeyData keys[3];
    int nkeys = 1;
    ScanKeyInit(
        &keys[0],
        (AttrNumber)WS_TOAST_ATT_ID,
        BTEqualStrategyNumber,
        F_OIDEQ,
        ObjectIdGetDatum(value_id)
    );
    if (first > 0) {
        ScanKeyInit(
            &keys[nkeys++],
            (AttrNumber)WS_TOAST_ATT_SEQ,
            BTGreaterEqualStrategyNumber,
            F_INT4GE,
            Int32GetDatum(first)
        );
    }
    if (!tail) {
        ScanKeyInit(
            &keys[nkeys++],
            (AttrNumber)WS_TOAST_ATT_SEQ,
            BTLessEqualStrategyNumber,
            F_INT4LE,
            Int32GetDatum(stop)
        );
    }
    TupleDesc tupdesc    = RelationGetDescr(toastrel);
    int32 next           = first;
    uint64 pos           = (uint64)first * TOAST_MAX_CHUNK_SIZE;
    bool dense           = true;
    TransactionId newest = InvalidTransactionId;
    SysScanDesc toastscan =
        systable_beginscan_ordered(toastrel, toastidx, snap, nkeys, keys);
    HeapTuple ttup;
    while ((ttup = systable_getnext_ordered(toastscan, ForwardScanDirection)) != NULL) {
        /* TOAST columns are NOT NULL, see catalog/toasting.c */
        bool isnull;
        int32 seq =
            DatumGetInt32(heap_getattr(ttup, WS_TOAST_ATT_SEQ, tupdesc, &isnull));
        Assert(!isnull);

        /* Frozen and bootstrap xmin cannot date chunks, report zero */
        TransactionId xmin = HeapTupleHeaderGetXmin(ttup->t_data);
        if (TransactionIdIsNormal(xmin) &&
            (!TransactionIdIsValid(newest) || TransactionIdFollows(xmin, newest))) {
            newest = xmin;
        }

        Pointer chunk =
            DatumGetPointer(heap_getattr(ttup, WS_TOAST_ATT_DATA, tupdesc, &isnull));
        Assert(!isnull);
        /* Same three cases as heap_fetch_toast_slice */
        int32 chunksize;
        char* chunkdata;
        if (!VARATT_IS_EXTENDED(chunk)) {
            chunksize = VARSIZE(chunk) - VARHDRSZ;
            chunkdata = VARDATA(chunk);
        } else if (VARATT_IS_SHORT(chunk)) {
            chunksize = VARSIZE_SHORT(chunk) - VARHDRSZ_SHORT;
            chunkdata = VARDATA_SHORT(chunk);
        } else {
            ereport(
                ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg(
                     "walshadow: compressed or external TOAST chunk for "
                     "value %u in %s",
                     value_id,
                     RelationGetRelationName(toastrel)
                 ))
            );
        }

        if (seq != next || seq > last ||
            chunksize != (seq < last
                              ? (int32)TOAST_MAX_CHUNK_SIZE
                              : (int32)(size - (uint32)last * TOAST_MAX_CHUNK_SIZE))) {
            dense = false;
        }
        if (dense) {
            uint64 lo = Max(pos, offset);
            uint64 hi = Min(pos + (uint64)chunksize, (uint64)offset + len);
            appendBinaryStringInfo(out, chunkdata + (lo - pos), (int)(hi - lo));
        }
        next++;
        pos += (uint64)chunksize;
    }
    systable_endscan_ordered(toastscan);

    uint8 result;
    if (next == first) {
        result = WS_FETCH_MISSING;
    } else if (!dense || next != stop + 1) {
        result = WS_FETCH_MISMATCH;
    } else {
        result = WS_FETCH_OK;
    }

    /* Report scanned position on failure, include bytes only on success */
    int end  = out->len;
    out->len = hdr;
    pq_writeint8(out, result);
    pq_writeint32(out, (uint32)newest);
    pq_writeint32(out, result == WS_FETCH_OK ? len : (uint32)pos);
    if (result == WS_FETCH_OK) {
        out->len = end;
    }
}

void
ws_handle_fetch_toast(StringInfo req, StringInfo resp) {
    uint64 min_replay_lsn = pq_getmsgint64(req);
    Oid toast_relid       = (Oid)pq_getmsgint(req, 4);
    uint32 nvalues        = pq_getmsgint(req, 4);

    if (nvalues == 0 || nvalues > WS_MAX_FETCH_VALUES) {
        ereport(
            ERROR,
            (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
             errmsg(
                 "walshadow fetch of %u values, want 1..%d",
                 nvalues,
                 WS_MAX_FETCH_VALUES
             ))
        );
    }

    Oid* ids        = palloc_array(Oid, nvalues);
    uint32* sizes   = palloc_array(uint32, nvalues);
    uint32* offsets = palloc_array(uint32, nvalues);
    uint32* lens    = palloc_array(uint32, nvalues);
    Size want       = 0;
    for (uint32 i = 0; i < nvalues; i++) {
        ids[i]     = (Oid)pq_getmsgint(req, 4);
        sizes[i]   = pq_getmsgint(req, 4);
        offsets[i] = pq_getmsgint(req, 4);
        lens[i]    = pq_getmsgint(req, 4);
        /* Only an empty value has an empty range */
        if (offsets[i] > sizes[i] || lens[i] > sizes[i] - offsets[i] ||
            (lens[i] == 0 && sizes[i] != 0)) {
            ereport(
                ERROR,
                (errcode(ERRCODE_PROTOCOL_VIOLATION),
                 errmsg(
                     "walshadow fetch of bytes %u+%u from a %u byte value",
                     offsets[i],
                     lens[i],
                     sizes[i]
                 ))
            );
        }
        /* Reject oversized batch before reads or StringInfo allocation */
        want += lens[i];
        if (want > WS_MAX_RESPONSE_BYTES) {
            ereport(
                ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg(
                     "walshadow fetch of %zu bytes over the %d cap",
                     want,
                     WS_MAX_RESPONSE_BYTES
                 ))
            );
        }
    }

    /*
     * Sample before opening relation so early rejection acquires no lock.
     * Caller's bound is minimum replay position. Chunks precede referring
     * record, so replay only needs to reach that record.
     */
    uint64 replay_lsn = (uint64)GetXLogReplayRecPtr(NULL);
    if (min_replay_lsn != 0 && replay_lsn < min_replay_lsn) {
        ereport(
            ERROR,
            (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
             errmsg(
                 "walshadow: replay at %X/%08X is below the requested %X/%08X",
                 LSN_FORMAT_ARGS((XLogRecPtr)replay_lsn),
                 LSN_FORMAT_ARGS((XLogRecPtr)min_replay_lsn)
             ))
        );
    }

    /*
     * Shadow can drop relation before ClickHouse requests its values because
     * no reclamation fence delays DROP TABLE. Report each value as missing,
     * matching behavior after replayed TRUNCATE
     */
    Relation toastrel = try_table_open(toast_relid, AccessShareLock);
    if (toastrel == NULL) {
        ereport(
            LOG,
            (errmsg(
                "walshadow: toast relation %u is gone, %u values answer missing",
                toast_relid,
                nvalues
            ))
        );
        pq_sendbyte(resp, WS_STATUS_OK);
        pq_sendint32(resp, nvalues);
        for (uint32 i = 0; i < nvalues; i++) {
            pq_sendbyte(resp, WS_FETCH_MISSING);
            pq_sendint32(resp, 0);
            pq_sendint32(resp, 0);
        }
        return;
    }
    Relation* toastidxs;
    int num_indexes;
    int validIndex =
        toast_open_indexes(toastrel, AccessShareLock, &toastidxs, &num_indexes);

    /*
     * PostgreSQL 18 exports SnapshotToastData; 16 and 17 initialize it with
     * InitToastSnapshot. Zero lsn and whenTaken disable PostgreSQL 16
     * old-snapshot check
     */
    SnapshotData snap = { .snapshot_type = SNAPSHOT_TOAST };

    /* Error mid-scan is safe, ws_dispatch resets resp before reporting */
    pq_sendbyte(resp, WS_STATUS_OK);
    pq_sendint32(resp, nvalues);
    enlargeStringInfo(resp, (int)(want + WS_FETCH_HDR_BYTES * nvalues));
    for (uint32 i = 0; i < nvalues; i++) {
        ws_fetch_range(
            toastrel,
            toastidxs[validIndex],
            &snap,
            ids[i],
            sizes[i],
            offsets[i],
            lens[i],
            resp
        );
    }

    toast_close_indexes(toastidxs, num_indexes, AccessShareLock);
    table_close(toastrel, AccessShareLock);
}
