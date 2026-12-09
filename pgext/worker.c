/*
 * worker.c — walshadow bridge background worker.
 *
 * Serves catalog reads and on-disk decode to the walshadow daemon over a unix
 * socket. Loaded through shared_preload_libraries, so it needs no pg_proc row
 * and no CREATE EXTENSION: on a shadow standby the catalog is a physical copy
 * of source's and cannot be written. walshadow writes shadow's
 * postgresql.conf, so the worker is something it can guarantee.
 *
 * One request at a time, whichever connection is ready first. Every request
 * runs in its own transaction; errors are caught, reported on the wire, and
 * the loop continues. walshadow.h defines protocol constants and layouts.
 */
#include "postgres.h"

#include <errno.h>
#include <limits.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "fmgr.h"
#include "libpq/pqformat.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "port/pg_bswap.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/varlena.h"
#include "utils/wait_event.h"

#include "walshadow.h"

PG_MODULE_MAGIC;

#define WS_MAX_CONNS 8
/*
 * Each worker handles one request at a time and connects to one database
 * Number sockets in `walshadow.databases` order, starting at zero
 */
#define WS_MAX_WORKERS 8
#define WS_MAX_DATABASES 8
#define WS_MAX_SOCKETS (WS_MAX_WORKERS * WS_MAX_DATABASES)
#define WS_LISTEN_BACKLOG 16
#define WS_IDLE_POLL_MS 1000
#define WS_MAX_SCAN_OIDS 65536
/*
 * A 32 MiB request against default socket buffers costs hundreds of
 * EAGAIN round trips; ask for a wide window and accept whatever the
 * kernel grants (it halves the request and clamps to wmem_max).
 */
#define WS_SOCKBUF_BYTES (4 * 1024 * 1024)

/* wait-set positions, in the order ws_build_wait_set adds them */
#define WS_POS_LATCH 0
#define WS_POS_PM_DEATH 1
#define WS_POS_LISTEN 2
#define WS_POS_CONN0 3

/* ... and in the per-connection io set */
#define WS_IO_POS_LATCH 0
#define WS_IO_POS_PM_DEATH 1
#define WS_IO_POS_SOCKET 2

/*
 * One accepted connection. `io` is created once and its socket event mask
 * flipped between readable and writeable, because building a fresh epoll
 * set per EAGAIN is what a large transfer would otherwise pay for.
 */
typedef struct WsConn {
    pgsocket fd;
    WaitEventSet* io;
} WsConn;

PGDLLEXPORT void
ws_worker_main(Datum main_arg);
PGDLLEXPORT void
ws_replay_main(Datum main_arg);

static char* ws_socket_path        = NULL;
static char* ws_replay_socket_path = NULL;
static char* ws_databases          = NULL;
static int ws_bridge_workers       = 1;
static int ws_io_timeout_ms        = 30000;
static int ws_lock_timeout_ms      = 1000;

static MemoryContext ws_request_ctx = NULL;
static char ws_bound_path[MAXPGPATH];
/* Replay worker has no database, so serves only ops that need none */
static bool ws_replay_only = false;

/* -------------------------------------------------------------------------
 * socket plumbing
 * ------------------------------------------------------------------------- */

static void
ws_unlink_socket(int code, Datum arg) {
    /* registered once the path is bound, so there is always one */
    Assert(ws_bound_path[0] != '\0');
    (void)unlink(ws_bound_path);
}

/*
 * A leftover socket file from a crash is walshadow's to remove, but anything
 * else on the path is a misconfiguration and unlinking it would destroy data
 * that is not ours.
 */
static void
ws_reject_non_socket(const char* guc, const char* path) {
    struct stat st;

    if (lstat(path, &st) < 0) {
        return; /* absent (or unreadable, and bind will say) */
    }
    if (!S_ISSOCK(st.st_mode)) {
        ereport(
            ERROR,
            (errcode(ERRCODE_CONFIG_FILE_ERROR),
             errmsg("%s \"%s\" exists and is not a socket", guc, path))
        );
    }
}

/*
 * A live listener on the same path is another cluster's worker and taking it
 * over would silently answer that daemon's requests from the wrong catalog.
 *
 * Only a refused connect and an absent path prove nobody is listening. Any
 * other failure says nothing about the peer, and unlinking on it would be the
 * takeover this check exists to prevent.
 */
static bool
ws_path_has_listener(const char* path) {
    pgsocket fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd == PGINVALID_SOCKET) {
        return true; /* cannot prove it is dead */
    }

    struct sockaddr_un addr = { .sun_family = AF_UNIX };
    strlcpy(addr.sun_path, path, sizeof(addr.sun_path));
    bool alive = connect(fd, (struct sockaddr*)&addr, sizeof(addr)) == 0 ||
                 (errno != ECONNREFUSED && errno != ENOENT);
    closesocket(fd);
    return alive;
}

/* `guc` names the setting `path` came from, for error messages */
static pgsocket
ws_listen(const char* guc, const char* path) {
    struct sockaddr_un addr = { .sun_family = AF_UNIX };

    if (strlen(path) >= sizeof(addr.sun_path)) {
        ereport(
            ERROR,
            (errcode(ERRCODE_CONFIG_FILE_ERROR),
             errmsg("%s is longer than %zu bytes", guc, sizeof(addr.sun_path) - 1))
        );
    }

    ws_reject_non_socket(guc, path);
    if (ws_path_has_listener(path)) {
        ereport(
            ERROR,
            (errcode(ERRCODE_OBJECT_IN_USE),
             errmsg("%s \"%s\" already has a listener", guc, path))
        );
    }
    (void)unlink(path);

    pgsocket fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd == PGINVALID_SOCKET) {
        ereport(
            ERROR,
            (errcode_for_socket_access(),
             errmsg("walshadow: could not create socket: %m"))
        );
    }

    strlcpy(addr.sun_path, path, sizeof(addr.sun_path));
    if (bind(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        int bind_errno = errno;

        closesocket(fd);
        errno = bind_errno; /* close reports its own, bind's is the news */
        ereport(
            ERROR,
            (errcode_for_socket_access(),
             errmsg("walshadow: could not bind \"%s\": %m", path))
        );
    }

    strlcpy(ws_bound_path, path, sizeof(ws_bound_path));
    on_proc_exit(ws_unlink_socket, 0);

    /* Protect Datum reconstruction and unrestricted catalog scans */
    if (chmod(path, S_IRUSR | S_IWUSR) < 0) {
        ereport(
            ERROR,
            (errcode_for_file_access(),
             errmsg("walshadow: could not chmod \"%s\": %m", path))
        );
    }

    if (listen(fd, WS_LISTEN_BACKLOG) < 0) {
        ereport(
            ERROR,
            (errcode_for_socket_access(),
             errmsg("walshadow: could not listen on \"%s\": %m", path))
        );
    }

    if (!pg_set_noblock(fd)) {
        ereport(
            ERROR,
            (errcode_for_socket_access(),
             errmsg("walshadow: could not set socket non-blocking: %m"))
        );
    }

    return fd;
}

static WaitEventSet*
ws_create_wait_set(int nevents) {
#if PG_VERSION_NUM >= 170000
    return CreateWaitEventSet(NULL, nevents);
#else
    return CreateWaitEventSet(TopMemoryContext, nevents);
#endif
}

/*
 * Wait for `event` on one connection, reusing its own wait set. `false`
 * means the caller should abandon the connection: shutdown was requested.
 */
static bool
ws_wait_conn(WsConn* conn, int event, long timeout_ms) {
    ModifyWaitEvent(conn->io, WS_IO_POS_SOCKET, event, NULL);
    WaitEvent events[3];
    int nready = WaitEventSetWait(
        conn->io, timeout_ms, events, lengthof(events), PG_WAIT_EXTENSION
    );
    for (int i = 0; i < nready; i++) {
        if (events[i].pos != WS_IO_POS_LATCH) {
            continue;
        }
        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        if (ConfigReloadPending) {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }
        if (ShutdownRequestPending) {
            return false;
        }
    }
    return true;
}

static bool
ws_read_exact(WsConn* conn, char* buf, size_t len) {
    size_t got  = 0;
    pgsocket fd = conn->fd;
    TimestampTz deadline =
        TimestampTzPlusMilliseconds(GetCurrentTimestamp(), ws_io_timeout_ms);
    while (got < len) {
        ssize_t r = recv(fd, buf + got, len - got, 0);
        if (r > 0) {
            got += (size_t)r;
            continue;
        }
        if (r == 0) {
            return false; /* peer closed */
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            ereport(
                LOG, (errcode_for_socket_access(), errmsg("walshadow: recv failed: %m"))
            );
            return false;
        }

        long wait_ms = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline);
        if (wait_ms <= 0) {
            ereport(
                LOG, (errmsg("walshadow: read timed out after %d ms", ws_io_timeout_ms))
            );
            return false;
        }
        if (!ws_wait_conn(conn, WL_SOCKET_READABLE, wait_ms)) {
            return false;
        }
    }
    return true;
}

static bool
ws_write_all(WsConn* conn, const char* buf, size_t len) {
    size_t sent = 0;
    pgsocket fd = conn->fd;
    TimestampTz deadline =
        TimestampTzPlusMilliseconds(GetCurrentTimestamp(), ws_io_timeout_ms);
    while (sent < len) {
        ssize_t w = send(fd, buf + sent, len - sent, 0);
        if (w > 0) {
            sent += (size_t)w;
            continue;
        }
        if (w == 0) {
            return false; /* len > 0, so no progress and errno is stale */
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            ereport(
                LOG, (errcode_for_socket_access(), errmsg("walshadow: send failed: %m"))
            );
            return false;
        }

        long wait_ms = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline);
        if (wait_ms <= 0) {
            ereport(
                LOG,
                (errmsg("walshadow: write timed out after %d ms", ws_io_timeout_ms))
            );
            return false;
        }
        if (!ws_wait_conn(conn, WL_SOCKET_WRITEABLE, wait_ms)) {
            return false;
        }
    }
    return true;
}

/* -------------------------------------------------------------------------
 * request handlers
 * ------------------------------------------------------------------------- */

static void
ws_put_lenstr(StringInfo out, const char* s) {
    int len = (int)strlen(s);

    pq_sendint32(out, (uint32)len);
    pq_sendbytes(out, s, len);
}

static void
ws_handle_scan(StringInfo req, StringInfo resp) {
    WsCatalog cat     = (WsCatalog)pq_getmsgbyte(req);
    TransactionId top = (TransactionId)pq_getmsgint(req, 4);
    /* Replay position the caller parked at, 0 when it has not parked one */
    uint64 boundary = pq_getmsgint64(req);
    uint32 noids    = pq_getmsgint(req, 4);
    Oid* oids       = NULL;

    if (noids > WS_MAX_SCAN_OIDS) {
        ereport(
            ERROR,
            (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
             errmsg(
                 "walshadow scan oid list of %u exceeds %d", noids, WS_MAX_SCAN_OIDS
             ))
        );
    }

    if (noids > 0) {
        oids = palloc_array(Oid, noids);
        for (uint32 i = 0; i < noids; i++) {
            oids[i] = (Oid)pq_getmsgint(req, 4);
        }
    }

    /*
     * Both LSNs go back for the caller to check against the boundary it parked
     * replay at. Equal but wrong is impossible: replay cannot rewind, and the
     * daemon holds the successor bytes.
     *
     * The pre-scan sample also decides how the scan may treat the catalog's
     * lock: reading without it needs replay to actually be where the caller
     * says, and that cannot be judged from the response.
     */
    uint64 lsn_start = (uint64)GetXLogReplayRecPtr(NULL);
    WsScanLock lock;
    if (boundary == 0) {
        lock = WS_SCAN_LOCK_WAIT;
    } else if (lsn_start == boundary) {
        lock = WS_SCAN_LOCK_PINNED;
    } else {
        lock = WS_SCAN_LOCK_NOWAIT;
    }
    StringInfoData rows;
    initStringInfo(&rows);
    WsScanStats stats = { 0 };
    ws_overlay_scan(cat, top, oids, (int)noids, lock, &rows, &stats);
    uint64 lsn_end = (uint64)GetXLogReplayRecPtr(NULL);

    pq_sendbyte(resp, WS_STATUS_OK);
    pq_sendint64(resp, lsn_start);
    pq_sendint64(resp, lsn_end);
    pq_sendint32(resp, stats.scanned);
    pq_sendint32(resp, stats.subtrans_mismatch);
    pq_sendint32(resp, stats.emitted);
    pq_sendint16(resp, (uint16)stats.ncols);
    pq_sendbytes(resp, rows.data, rows.len);
}

static void
ws_dispatch(StringInfo req, StringInfo resp) {
    MemoryContext oldctx = CurrentMemoryContext;
    /* written after PG_TRY, read after siglongjmp: must be volatile */
    volatile bool in_xact = false;

    PG_TRY();
    {
        uint8 op = pq_getmsgbyte(req);

        if (ws_replay_only && op != WS_OP_HELLO && op != WS_OP_REPLAY_LSN) {
            ereport(
                ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("walshadow replay worker does not serve opcode %u", op))
            );
        }

        if (op == WS_OP_ENCODE_NATIVE || op == WS_OP_SCAN || op == WS_OP_FETCH_TOAST) {
            SetCurrentStatementStartTimestamp();
            StartTransactionCommand();
            PushActiveSnapshot(GetTransactionSnapshot());
            in_xact = true;
        }

        switch (op) {
        case WS_OP_HELLO:
            pq_sendbyte(resp, WS_STATUS_OK);
            pq_sendint32(resp, WS_PROTO_VERSION);
            pq_sendint32(resp, WS_PROJECTION_VERSION);
            pq_sendint32(resp, PG_VERSION_NUM);
            pq_sendbyte(resp, RecoveryInProgress() ? 1 : 0);
            pq_sendint32(resp, (uint32)MyDatabaseId);
            break;
        case WS_OP_REPLAY_LSN:
            pq_sendbyte(resp, WS_STATUS_OK);
            pq_sendint64(resp, (uint64)GetXLogReplayRecPtr(NULL));
            pq_sendbyte(resp, GetRecoveryPauseState() != RECOVERY_NOT_PAUSED);
            break;
        case WS_OP_ENCODE_NATIVE:
            ws_handle_encode_native(req, resp);
            break;
        case WS_OP_SCAN:
            ws_handle_scan(req, resp);
            break;
        case WS_OP_FETCH_TOAST:
            ws_handle_fetch_toast(req, resp);
            break;
        default:
            ereport(
                ERROR,
                (errcode(ERRCODE_PROTOCOL_VIOLATION),
                 errmsg("unknown walshadow opcode %u", op))
            );
        }

        /* trailing bytes mean the peer framed a different request */
        pq_getmsgend(req);

        if (in_xact) {
            PopActiveSnapshot();
            CommitTransactionCommand();
            in_xact = false;
        }
    }
    PG_CATCH();
    {
        HOLD_INTERRUPTS();
        MemoryContextSwitchTo(oldctx);
        ErrorData* edata = CopyErrorData();
        FlushErrorState();
        if (in_xact) {
            AbortCurrentTransaction();
        }

        resetStringInfo(resp);
        pq_sendbyte(resp, WS_STATUS_ERROR);
        if (edata->context) {
            /* Preserve cell coordinates carried by error context */
            char* msg = psprintf("%s (%s)", edata->message, edata->context);

            ws_put_lenstr(resp, msg);
            pfree(msg);
        } else {
            ws_put_lenstr(resp, edata->message);
        }
        FreeErrorData(edata);
        RESUME_INTERRUPTS();
    }
    PG_END_TRY();

    MemoryContextSwitchTo(oldctx);
}

/*
 * Read one framed request, answer it, write one framed response.
 * `false` closes the connection.
 */
static bool
ws_serve_request(WsConn* conn) {
    uint32 hdr;
    if (!ws_read_exact(conn, (char*)&hdr, sizeof(hdr))) {
        return false;
    }
    uint32 len = pg_ntoh32(hdr);

    /* enlargeStringInfo ERRORs at MaxAllocSize, and that would happen outside
     * the request catch; reject before allocating */
    StaticAssertStmt(
        WS_MAX_REQUEST_BYTES < MaxAllocSize,
        "request ceiling must leave StringInfo room"
    );
    if (len < 1 || (Size)len > (Size)WS_MAX_REQUEST_BYTES) {
        ereport(LOG, (errmsg("walshadow: rejecting request frame of %u bytes", len)));
        return false;
    }

    MemoryContext oldctx = MemoryContextSwitchTo(ws_request_ctx);

    StringInfoData req;
    initStringInfo(&req);
    enlargeStringInfo(&req, (int)len);
    bool ok = false;
    if (ws_read_exact(conn, req.data, len)) {
        req.len       = (int)len;
        req.data[len] = '\0';

        /* resp is payload only; the dispatcher may reset it wholesale on
         * error, so the frame prefix cannot live in the same buffer */
        StringInfoData resp;
        initStringInfo(&resp);
        ws_dispatch(&req, &resp);

        hdr = pg_hton32((uint32)resp.len);
        ok  = ws_write_all(conn, (char*)&hdr, sizeof(hdr)) &&
              ws_write_all(conn, resp.data, (size_t)resp.len);
    }

    MemoryContextSwitchTo(oldctx);
    MemoryContextReset(ws_request_ctx);
    return ok;
}

/* -------------------------------------------------------------------------
 * worker main
 * ------------------------------------------------------------------------- */

/*
 * The wait-set API has no portable event removal, so the set is rebuilt on
 * a membership change and reused across every iteration in between. Under
 * load that is one epoll set per connect/disconnect rather than per request.
 */
static WaitEventSet*
ws_build_wait_set(pgsocket listen_fd, const WsConn* conns, int nconns) {
    WaitEventSet* set = ws_create_wait_set(nconns + WS_POS_CONN0);

    AddWaitEventToSet(set, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
    AddWaitEventToSet(set, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
    AddWaitEventToSet(set, WL_SOCKET_READABLE, listen_fd, NULL, NULL);
    for (int i = 0; i < nconns; i++) {
        AddWaitEventToSet(set, WL_SOCKET_READABLE, conns[i].fd, NULL, NULL);
    }
    return set;
}

/*
 * Widen the socket buffers so a multi-megabyte frame crosses in a handful
 * of syscalls. Advisory: a kernel that refuses leaves the default, which
 * only costs more EAGAIN waits.
 */
static void
ws_widen_sockbufs(pgsocket fd) {
    int want = WS_SOCKBUF_BYTES;

    if (setsockopt(fd, SOL_SOCKET, SO_RCVBUF, (char*)&want, sizeof(want)) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDBUF, (char*)&want, sizeof(want)) < 0) {
        ereport(
            DEBUG1,
            (errcode_for_socket_access(),
             errmsg("walshadow: could not widen socket buffers: %m"))
        );
    }
}

/*
 * Membership generation, bumped on every accept and drop. The serve loop
 * keys its cached wait set off this, not off nconns: an accept and a drop
 * in the same iteration leave nconns unchanged over a different fd set,
 * and a stale set would then poll a closed fd and miss the new one.
 */
static uint64 ws_conn_gen = 0;

static bool
ws_accept(pgsocket listen_fd, WsConn* conns, int* nconns) {
    pgsocket fd = accept(listen_fd, NULL, NULL);
    if (fd == PGINVALID_SOCKET) {
        if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
            ereport(
                LOG,
                (errcode_for_socket_access(), errmsg("walshadow: accept failed: %m"))
            );
        }
        return false;
    }
    if (*nconns >= WS_MAX_CONNS) {
        ereport(
            LOG,
            (errmsg("walshadow: refusing connection, %d already open", WS_MAX_CONNS))
        );
        closesocket(fd);
        return false;
    }
    if (!pg_set_noblock(fd)) {
        ereport(
            LOG,
            (errcode_for_socket_access(),
             errmsg("walshadow: could not set client socket non-blocking: %m"))
        );
        closesocket(fd);
        return false;
    }
    ws_widen_sockbufs(fd);

    WsConn* conn = &conns[(*nconns)++];
    ws_conn_gen++;
    conn->fd = fd;
    conn->io = ws_create_wait_set(3);
    AddWaitEventToSet(conn->io, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
    AddWaitEventToSet(conn->io, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
    AddWaitEventToSet(conn->io, WL_SOCKET_READABLE, fd, NULL, NULL);
    return true;
}

static void
ws_drop_conn(WsConn* conns, int* nconns, int idx) {
    FreeWaitEventSet(conns[idx].io);
    closesocket(conns[idx].fd);
    conns[idx] = conns[--*nconns];
    ws_conn_gen++;
}

static void
ws_serve_loop(pgsocket listen_fd) {
    WsConn conns[WS_MAX_CONNS];
    int nconns        = 0;
    WaitEventSet* set = NULL;
    uint64 set_gen    = 0;

    ws_request_ctx = AllocSetContextCreate(
        TopMemoryContext, "walshadow request", ALLOCSET_DEFAULT_SIZES
    );

    for (;;) {
        CHECK_FOR_INTERRUPTS();
        if (ConfigReloadPending) {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }
        if (ShutdownRequestPending) {
            break;
        }

        if (set == NULL || set_gen != ws_conn_gen) {
            if (set != NULL) {
                FreeWaitEventSet(set);
            }
            set     = ws_build_wait_set(listen_fd, conns, nconns);
            set_gen = ws_conn_gen;
        }
        WaitEvent events[WS_MAX_CONNS + WS_POS_CONN0];
        int nready = WaitEventSetWait(
            set, WS_IDLE_POLL_MS, events, lengthof(events), PG_WAIT_EXTENSION
        );

        int serve = -1;
        for (int i = 0; i < nready; i++) {
            int pos = events[i].pos;

            if (pos == WS_POS_LATCH) {
                ResetLatch(MyLatch);
            } else if (pos == WS_POS_LISTEN) {
                ws_accept(listen_fd, conns, &nconns);
            } else if (serve < 0) {
                serve = pos - WS_POS_CONN0;
            }
        }

        /*
         * One request per iteration. Dropping a connection reorders the
         * array, so any other ready position from this round is stale; they
         * stay readable and are picked up next time round.
         */
        if (serve >= 0) {
            Assert(serve < nconns);
            pgstat_report_activity(STATE_RUNNING, "walshadow request");
            if (!ws_serve_request(&conns[serve])) {
                ws_drop_conn(conns, &nconns, serve);
            }
            pgstat_report_activity(STATE_IDLE, NULL);
        }
    }

    if (set != NULL) {
        FreeWaitEventSet(set);
    }
    while (nconns > 0) {
        ws_drop_conn(conns, &nconns, 0);
    }
    closesocket(listen_fd);
}

void
ws_worker_main(Datum main_arg) {
    int idx = DatumGetInt32(main_arg);
    /* Use registered database name across worker restarts */
    const char* dbname = MyBgworkerEntry->bgw_extra;

    pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();

    BackgroundWorkerInitializeConnection(dbname, NULL, 0);

    /*
     * The replaying transaction holds AccessExclusiveLock on its own
     * relations, and standby lock replay is the startup process. A catalog
     * lock we cannot get is a hang against recovery, so bound it.
     */
    char buf[32];
    snprintf(buf, sizeof(buf), "%d", ws_lock_timeout_ms);
    SetConfigOption("lock_timeout", buf, PGC_SUSET, PGC_S_OVERRIDE);

    /*
     * typoutput is not a pure function of the bytes: timestamptz follows
     * TimeZone, dates DateStyle, interval IntervalStyle, bytea bytea_output,
     * floats extra_float_digits. The connection inherits whatever database and
     * role defaults replicated from source, so pin a canonical environment;
     * PGC_S_OVERRIDE outranks any SIGHUP reload.
     */
    SetConfigOption("TimeZone", "UTC", PGC_SUSET, PGC_S_OVERRIDE);
    SetConfigOption("DateStyle", "ISO,MDY", PGC_SUSET, PGC_S_OVERRIDE);
    SetConfigOption("IntervalStyle", "postgres", PGC_SUSET, PGC_S_OVERRIDE);
    SetConfigOption("extra_float_digits", "1", PGC_SUSET, PGC_S_OVERRIDE);
    SetConfigOption("bytea_output", "hex", PGC_SUSET, PGC_S_OVERRIDE);

    char path[MAXPGPATH];
    if (idx == 0) {
        strlcpy(path, ws_socket_path, sizeof(path));
    } else {
        snprintf(path, sizeof(path), "%s.%d", ws_socket_path, idx);
    }
    pgsocket listen_fd = ws_listen("walshadow.socket_path", path);
    ereport(
        LOG,
        (errmsg(
            "walshadow bridge for \"%s\" listening on \"%s\" (proto %d)",
            dbname,
            path,
            WS_PROTO_VERSION
        ))
    );

    ws_serve_loop(listen_fd);

    /*
     * Postmaster reads exit 0 as "terminate, forget this worker" and exit 1 as
     * FATAL, which bgw_restart_time then covers (CleanupBackgroundWorker).
     * pg_terminate_backend and a recovery conflict both arrive as SIGTERM, and
     * neither should cost the bridge until the next cluster restart. Nothing
     * restarts during postmaster shutdown, so this only costs a LOG line there.
     */
    proc_exit(1);
}

/*
 * Replay position lives in shared memory, so this worker starts with
 * postmaster and answers through archive recovery, before consistency lets
 * bridge workers connect
 */
void
ws_replay_main(Datum main_arg) {
    pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();

    ws_replay_only = true;
    pgsocket listen_fd =
        ws_listen("walshadow.replay_socket_path", ws_replay_socket_path);
    ereport(
        LOG,
        (errmsg(
            "walshadow replay worker listening on \"%s\" (proto %d)",
            ws_replay_socket_path,
            WS_PROTO_VERSION
        ))
    );

    ws_serve_loop(listen_fd);
    /* Exit 1 for restart, as in ws_worker_main */
    proc_exit(1);
}

void
_PG_init(void) {
    /*
     * Worker registration and its postmaster-scoped GUCs are only legal
     * during preload; a bare LOAD gets nothing.
     */
    if (!process_shared_preload_libraries_in_progress) {
        return;
    }

    DefineCustomStringVariable(
        "walshadow.socket_path",
        "Bridge Unix socket path",
        "Empty disables bridge workers",
        &ws_socket_path,
        "",
        PGC_POSTMASTER,
        0,
        NULL,
        NULL,
        NULL
    );
    DefineCustomStringVariable(
        "walshadow.replay_socket_path",
        "Replay position Unix socket path",
        "Empty disables replay worker",
        &ws_replay_socket_path,
        "",
        PGC_POSTMASTER,
        0,
        NULL,
        NULL,
        NULL
    );
    DefineCustomStringVariable(
        "walshadow.databases",
        "Bridge databases",
        NULL,
        &ws_databases,
        "\"postgres\"",
        PGC_POSTMASTER,
        GUC_LIST_INPUT,
        NULL,
        NULL,
        NULL
    );
    DefineCustomIntVariable(
        "walshadow.io_timeout_ms",
        "Bridge connection timeout",
        NULL,
        &ws_io_timeout_ms,
        30000,
        100,
        INT_MAX,
        PGC_SIGHUP,
        GUC_UNIT_MS,
        NULL,
        NULL,
        NULL
    );
    DefineCustomIntVariable(
        "walshadow.lock_timeout_ms",
        "Bridge catalog lock timeout",
        NULL,
        &ws_lock_timeout_ms,
        1000,
        0,
        INT_MAX,
        PGC_POSTMASTER,
        GUC_UNIT_MS,
        NULL,
        NULL,
        NULL
    );
    DefineCustomIntVariable(
        "walshadow.bridge_workers",
        "Bridge workers per database",
        NULL,
        &ws_bridge_workers,
        1,
        1,
        WS_MAX_WORKERS,
        PGC_POSTMASTER,
        0,
        NULL,
        NULL,
        NULL
    );

    MarkGUCPrefixReserved("walshadow");

    if (ws_replay_socket_path[0] != '\0') {
        BackgroundWorker worker = {
            .bgw_flags        = BGWORKER_SHMEM_ACCESS,
            .bgw_start_time   = BgWorkerStart_PostmasterStart,
            .bgw_restart_time = 5,
        };
        strlcpy(worker.bgw_library_name, "walshadow", BGW_MAXLEN);
        strlcpy(worker.bgw_function_name, "ws_replay_main", BGW_MAXLEN);
        strlcpy(worker.bgw_name, "walshadow replay", BGW_MAXLEN);
        strlcpy(worker.bgw_type, "walshadow replay", BGW_MAXLEN);
        RegisterBackgroundWorker(&worker);
    }

    if (ws_socket_path[0] == '\0') {
        return;
    }

    char* raw = pstrdup(ws_databases);
    List* databases;
    if (!SplitIdentifierString(raw, ',', &databases)) {
        ereport(
            ERROR,
            (errcode(ERRCODE_CONFIG_FILE_ERROR),
             errmsg("walshadow.databases is not a comma-separated list"))
        );
    }
    if (databases == NIL) {
        ereport(
            ERROR,
            (errcode(ERRCODE_CONFIG_FILE_ERROR),
             errmsg("walshadow.databases must name at least one database"))
        );
    }
    if (list_length(databases) * ws_bridge_workers > WS_MAX_SOCKETS) {
        ereport(
            ERROR,
            (errcode(ERRCODE_CONFIG_FILE_ERROR),
             errmsg(
                 "walshadow: %d databases x %d bridge workers exceeds %d sockets",
                 list_length(databases),
                 ws_bridge_workers,
                 WS_MAX_SOCKETS
             ))
        );
    }

    int i = 0;
    ListCell* cell;
    foreach (cell, databases) {
        const char* dbname = (const char*)lfirst(cell);

        for (int w = 0; w < ws_bridge_workers; w++, i++) {
            BackgroundWorker worker = {
                .bgw_flags =
                    BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION,
                /* Catalog reads need a database connection, so wait for consistency */
                .bgw_start_time   = BgWorkerStart_ConsistentState,
                .bgw_restart_time = 5,
                .bgw_main_arg     = Int32GetDatum(i),
            };
            strlcpy(worker.bgw_library_name, "walshadow", BGW_MAXLEN);
            strlcpy(worker.bgw_function_name, "ws_worker_main", BGW_MAXLEN);
            /* Preserve database name across worker restarts */
            strlcpy(worker.bgw_extra, dbname, BGW_EXTRALEN);
            snprintf(
                worker.bgw_name, BGW_MAXLEN, "walshadow bridge %d (%s)", i, dbname
            );
            strlcpy(worker.bgw_type, "walshadow bridge", BGW_MAXLEN);
            RegisterBackgroundWorker(&worker);
        }
    }
}
