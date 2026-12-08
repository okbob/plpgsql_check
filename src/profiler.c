/*-------------------------------------------------------------------------
 *
 * profiler.c
 *
 *			  profiler accessories code
 *
 * by Pavel Stehule 2013-2026
 *
 *-------------------------------------------------------------------------
 */
#include "plpgsql_check.h"
#include "plpgsql_check_builtins.h"

#include "access/htup_details.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/dbcommands.h"
#include "nodes/pg_list.h"
#include "optimizer/optimizer.h"
#include "parser/analyze.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "tcop/tcopprot.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/lsyscache.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/float.h"

#include <math.h>

/*
 * It is unique for function with same oid. For function statistic
 * We don't want to have multiple stats per every update of any
 * function.
 */
typedef struct func_hk
{
	Oid			fn_oid;
	Oid			db_oid;
} func_hk;

typedef struct FuncStats
{
	func_hk		hk;
	slock_t		mutex;
	uint64		exec_count;
	uint64		exec_count_err;
	uint64		raised_errors;
	uint64		total_time;
	double		total_time_mean;
	double		total_time_m2;
	uint64		min_time;
	uint64		max_time;
} FuncStats;

/*
 * This is used as cache for types of expressions of USING clause
 * (EXECUTE like statements).
 */
typedef struct QParams
{
	int			nparams;
	Oid			paramtypes[FLEXIBLE_ARRAY_MEMBER];
} QParams;

/*
 * PLpgSQL statement instrumentation
 * Attention - the commands that can contain nested commands
 * has attached own time and nested statements time too.
 *
 * The exec_count_err contains a number of abort_stmt executions.
 * The err_count counter is incremented only if the error was
 * raised directly in this statement. err_count counts every
 * raised exception - regardless of whether the exception was
 * caught or not
 */
typedef struct StmtInstr
{
	bool		has_queryid;
	pc_queryid	queryid;
	uint64		us_max;
	uint64		us_total;
	uint64		rows;
	uint64		exec_count;
	uint64		exec_count_err;
	uint64		exec_count_cond_err;
	uint64		raised_errors;
	instr_time	start_time;
	instr_time	total;
	QParams    *qparams;
	char	   *dynquery;		/* query string evaluated before the
								 * statement */
} StmtInstr;

typedef struct StmtStats
{
	bool		has_queryid;
	pc_queryid	queryid;
	uint64		us_max;
	uint64		us_total;
	uint64		rows;
	uint64		exec_count;
	uint64		exec_count_err;
	uint64		exec_count_cond_err;
	uint64		raised_errors;
} StmtStats;

#define		FUNC_STATS_COUNT				20000

typedef struct FuncStmtsStats
{
	plch_fidentity_hk hk;
	int			nstatements;
	slock_t		mutex;
	StmtStats  *sstats;
	int			shared_sstats_offset;
} FuncStmtsStats;

typedef struct ProfilerSharedState
{
	LWLock	   *func_stats_lock;
	LWLock	   *func_stmts_stats_lock;
	int			stmt_stats_count;
	int			used_stmt_stats_count;
	int			starttime_max_stat_size;	/* used only in warning message */
} ProfilerSharedState;

/*
 * local transactional cache - instead update shared stats
 * after every execution, stats are updated at end of transaction.
 * Attention - the transactions can be ended inside procedures, so
 * sometimes transactions are shorter than functions, sometimes are
 * longer.
 */
typedef struct LXCache
{
	plch_fidentity_hk hk;
	FuncStats	fstats;
	StmtStats  *sstats;
	int			nstatements;
} LXCache;

/*
 * This structure is used as plpgsql extension parameter
 */
typedef struct profiler_info
{
	StmtInstr  *sinstrs;
	StmtStats  *sstats;
	int			nstatements;
	instr_time	start_time;
	PLpgSQL_function *func;

	uint64		raised_errors;

	MemoryContext mcxt;

	/* reduce second searching lxcache when se update fstats */
	LXCache    *lxcache;
	LocalTransactionId lxcache_lxid;
	MemoryContextCallback er_mcb;
} profiler_info;

enum
{
	COVERAGE_STATEMENTS,
	COVERAGE_BRANCHES
};

/*
 * lxcache_ht is created in top memory context, but the content
 * is transactional. This is necessary, because we want to use
 * lxcache_ht from lxcache mcx reset callback. Sometimes can be
 * problem who is responsible for destroying this table. We can
 * do this at lxcache reset callback. Then this table cannot be
 * orphaned. This structure will be used as a arg of MemoryContext
 * reset callback;
 */
typedef struct LXCache_info
{
	MemoryContext lxcache_mcxt;
	HTAB	   *lxcache_ht;
	MemoryContextCallback lxcache_mcb;
} LXCache_info;

PG_FUNCTION_INFO_V1(plpgsql_check_profiler_ctrl);
PG_FUNCTION_INFO_V1(plpgsql_profiler_reset_all);
PG_FUNCTION_INFO_V1(plpgsql_profiler_reset);
PG_FUNCTION_INFO_V1(plpgsql_coverage_statements);
PG_FUNCTION_INFO_V1(plpgsql_coverage_branches);
PG_FUNCTION_INFO_V1(plpgsql_coverage_statements_name);
PG_FUNCTION_INFO_V1(plpgsql_coverage_branches_name);
PG_FUNCTION_INFO_V1(plpgsql_profiler_install_fake_queryid_hook);
PG_FUNCTION_INFO_V1(plpgsql_profiler_remove_fake_queryid_hook);

static void update_persistent_stmts_stats(profiler_info *pinfo);

#if PG_VERSION_NUM >= 190000

static void profiler_fake_queryid_hook(ParseState *pstate, Query *query, const JumbleState *jstate);

#else

static void profiler_fake_queryid_hook(ParseState *pstate, Query *query, JumbleState *jstate);

#endif

static bool profiler_is_active(PLpgSQL_execstate *estate, PLpgSQL_function *func);
static void profiler_func_setup(PLpgSQL_execstate *estate, PLpgSQL_function *func, plch_fextra *fextra);
static void profiler_func_end(PLpgSQL_execstate *estate, PLpgSQL_function *func, plch_fextra *fextra);
static void profiler_func_abort(PLpgSQL_execstate *estate, PLpgSQL_function *func, plch_fextra *fextra);
static void profiler_stmt_beg(PLpgSQL_execstate *estate, PLpgSQL_stmt *stmt, plch_fextra *fextra);
static void profiler_stmt_end(PLpgSQL_execstate *estate, PLpgSQL_stmt *stmt, plch_fextra *fextra);
static void profiler_stmt_abort(PLpgSQL_execstate *estate, PLpgSQL_stmt *stmt, plch_fextra *fextra);
static void profiler_stmt_error(PLpgSQL_execstate *estate, PLpgSQL_stmt *stmt, plch_fextra *fextra, ErrorData *cur_error);

static plch_plugin profiler_plugin =
{
	.is_active = profiler_is_active,
	.func_setup = profiler_func_setup,
	.func_beg = NULL,
	.func_end = profiler_func_end,
	.func_abort = profiler_func_abort,
	.stmt_beg = profiler_stmt_beg,
	.stmt_end = profiler_stmt_end,
	.stmt_abort = profiler_stmt_abort,
	.stmt_error = profiler_stmt_error,
};

static void init_func_hk(func_hk *hk, Oid fn_oid);
static void proctuple_init_function_identity_hashkey(plch_fidentity_hk *hk, HeapTuple procTuple);
static void init_fstats(FuncStats *fs);

static char *profiler_eval_dynquery(PLpgSQL_execstate *estate, PLpgSQL_stmt *stmt, MemoryContext mcxt);
static pc_queryid profiler_get_dyn_queryid(const char *query_string, QParams *qparams);
static pc_queryid profiler_get_queryid(PLpgSQL_execstate *estate, PLpgSQL_stmt *stmt,
									   bool *has_queryid, QParams **qparams,
									   MemoryContext mcxt, const char *dynquery);

static void WelfordVarianceAdd(uint64 *count, float8 *mean, float8 *m2, float8 x);
static void WelfordVarianceMerge(uint64 *count, float8 *mean, float8 *m2,
								 uint64 a_count, float8 a_mean, float8 a_m2,
								 uint64 b_count, float8 b_mean, float8 b_m2);

static PLpgSQL_function *cinfo_get_function(plpgsql_check_info *cinfo, FunctionCallInfo fcinfo);
static bool get_plpgsql_expr_type(PLpgSQL_expr *expr, Oid *result_type);
static char *cutline(char *str, char **line);
static HTAB *assign_shared_htab(const char *tabname, Size keysize, Size Entrysize, int nelems);
static void lxcache_reset_callback(void *arg);
static void merge_lxcached_shared_stmts_stats(LXCache *lxcache, bool *raise_warning_fss, bool *raise_warning_sstats);
static void merge_lxcached_shared_fstats(LXCache *lxcache, bool *raise_warning_fs);
static void merge_fstats(FuncStats *a, FuncStats *b);

static HTAB *func_stats_ht = NULL;
static HTAB *shared_func_stats_ht = NULL;
static HTAB *func_stmts_stats_ht = NULL;
static HTAB *shared_func_stmts_stats_ht = NULL;
static HTAB *lxcache_ht = NULL;

static MemoryContext profiler_mcxt = NULL;
static MemoryContext profiler_queryid_mcxt = NULL;
static MemoryContext lxcache_mcxt = NULL;
static LocalTransactionId lxcache_lxid = InvalidLocalTransactionId;

static post_parse_analyze_hook_type prev_post_parse_analyze_hook = NULL;

bool		plpgsql_check_profiler = false;
bool		plch_use_shared_stats_when_it_possible = true;
bool		plch_use_lxcache = true;
int			plch_max_stat_size = 20480;
bool		plch_report_dynquery_queryid = false;

static int	used_stmt_stats_count = 0;
static int	estimated_stmt_stats_count = 0;
static int	starttime_max_stat_size = 0;

/*
 * plpgsql_profiler_reset_all destroys lxcache_mcxt. It emits
 * execution of lxcache_reset_callback. But in this case, we
 * don't want to persist the content of lxcache.
 * A flag skip_current_lxcache signalize this case.
 */
static bool skip_current_lxcache = false;

static ProfilerSharedState *profiler_ss = NULL;
static StmtStats *SharedStmtStatsArray = NULL;

#define		USE_SHARED_FUNC_STATS			(shared_func_stats_ht && plch_use_shared_stats_when_it_possible)
#define		USE_SHARED_FUNC_STMTS_STATS		(shared_func_stmts_stats_ht && plch_use_shared_stats_when_it_possible)


/***************************************
 *
 * Profiler initialization
 *
 ***************************************
 */

/*
 * Calculate shared memory for profiler state, hash tables, and statement stats.
 *
 */
Size
plpgsql_check_shmem_size(void)
{
	Size		num_bytes = 0;

	num_bytes = MAXALIGN(sizeof(ProfilerSharedState));

	starttime_max_stat_size = plch_max_stat_size;
	estimated_stmt_stats_count = (((Size) plch_max_stat_size) * 1024) / sizeof(StmtStats);

	num_bytes = add_size(num_bytes, mul_size(estimated_stmt_stats_count, sizeof(StmtStats)));
	num_bytes = add_size(num_bytes, hash_estimate_size(20000, sizeof(FuncStmtsStats)));
	num_bytes = add_size(num_bytes, hash_estimate_size(20000, sizeof(FuncStats)));

	return num_bytes;
}

/*
 * Request additional shared memory resources.
 *
 * If you change code here, don't forget to also report the modifications in
 * _PG_init() for pg14 and below.
 */
#if PG_VERSION_NUM >= 150000

void
plpgsql_check_profiler_shmem_request(void)
{
	if (plpgsql_check_prev_shmem_request_hook)
		plpgsql_check_prev_shmem_request_hook();

	RequestAddinShmemSpace(plpgsql_check_shmem_size());

	RequestNamedLWLockTranche("plpgsql_check profiler funcs stats", 1);
	RequestNamedLWLockTranche("plpgsql_check profiler func stmts stats", 1);
}

#endif


/*
 * Initialize shared memory used like permanent profile storage.
 * No other parts use shared memory, so this code is completly here.
 *
 */
void
plpgsql_check_profiler_shmem_startup(void)
{
	bool		found;

	shared_func_stats_ht = NULL;

	if (plpgsql_check_prev_shmem_startup_hook)
		plpgsql_check_prev_shmem_startup_hook();

	/*
	 * Create or attach to the shared memory state, including hash table
	 */
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

	profiler_ss = ShmemInitStruct("plpgsql_check profiler state",
								  sizeof(ProfilerSharedState),
								  &found);

	if (!found)
	{
		profiler_ss->func_stats_lock = &(GetNamedLWLockTranche("plpgsql_check profiler funcs stats"))->lock;
		profiler_ss->func_stmts_stats_lock = &(GetNamedLWLockTranche("plpgsql_check profiler func stmts stats"))->lock;
		profiler_ss->stmt_stats_count = estimated_stmt_stats_count;
		profiler_ss->used_stmt_stats_count = 0;
		profiler_ss->starttime_max_stat_size = starttime_max_stat_size;
	}

	SharedStmtStatsArray = ShmemInitStruct("plpgsql_check profiler shared statements stats",
										   mul_size(sizeof(StmtStats), estimated_stmt_stats_count),
										   &found);

	shared_func_stats_ht = assign_shared_htab("plpgsql_check profiler func stats",
											  sizeof(func_hk), sizeof(FuncStats),
											  FUNC_STATS_COUNT);

	shared_func_stmts_stats_ht = assign_shared_htab("plpgsql_check profiler func stmts stats",
													sizeof(plch_fidentity_hk), sizeof(FuncStmtsStats),
													FUNC_STATS_COUNT);

	LWLockRelease(AddinShmemInitLock);
}

/*
 * Register plpgsql plugin2 for profiler
 */
void
plpgsql_check_profiler_init(void)
{
	plch_register_plugin(&profiler_plugin);
}


/***************************************
 *
 * Profiler controlling
 *
 ***************************************
 */

/*
 * Enable, disable, show state profiler
 */
Datum
plpgsql_check_profiler_ctrl(PG_FUNCTION_ARGS)
{
	char	   *optstr;
	bool		result;

#define OPTNAME		"plpgsql_check.profiler"

	if (!PG_ARGISNULL(0))
	{
		bool		optval = PG_GETARG_BOOL(0);

		(void) set_config_option(OPTNAME, optval ? "on" : "off",
								 (superuser() ? PGC_SUSET : PGC_USERSET),
								 PGC_S_SESSION, GUC_ACTION_SET,
								 true, 0, false);
	}

	optstr = GetConfigOptionByName(OPTNAME, NULL, false);

	if (strcmp(optstr, "on") == 0)
	{
		elog(NOTICE, "profiler is active");
		result = true;
	}
	else
	{
		elog(NOTICE, "profiler is not active");
		result = false;
	};

	if (PG_ARGISNULL(0))
	{
		if (result)
		{
			if (shared_func_stats_ht)
			{
				if (plch_use_shared_stats_when_it_possible)
					elog(NOTICE, "shared memory is preallocated and used now");
				else
					elog(NOTICE, "shared memory is preallocated and not used now");
			}
			else
				elog(NOTICE, "shared memory is not preallocated");
		}
		else
		{
			if (shared_func_stats_ht)
				elog(NOTICE, "shared memory is preallocated");
			else
				elog(NOTICE, "shared memory is not preallocated");
		}

		if (profiler_ss)
			elog(NOTICE, "allocated stats: %d (%ldkB), used stats: %d",
				 profiler_ss->stmt_stats_count,
				 (mul_size(sizeof(StmtStats), estimated_stmt_stats_count) / 1024),
				 profiler_ss->used_stmt_stats_count);
	}

	PG_RETURN_BOOL(result);
}

/*
 * Reset all local and shared profiler statistics.
 *
 * Against pg_stat_statements, the persistent profile is not protected,
 * and anybody can access these data. We don't see strong reason to implement
 * some protection, because source code is usually accessable in pg_proc.
 * The profiler data cannot be used for auditing - the profiler doesn't
 * ensure storing profile in all cases - so there is not a reason to allow
 * the reset profiler statistics only to superuser.
 */
Datum
plpgsql_profiler_reset_all(PG_FUNCTION_ARGS)
{
	/* keep compiler quiet */
	(void) fcinfo;

	if (shared_func_stats_ht)
	{
		HASH_SEQ_STATUS hash_seq;
		FuncStats  *fs;

		LWLockAcquire(profiler_ss->func_stats_lock, LW_EXCLUSIVE);

		hash_seq_init(&hash_seq, shared_func_stats_ht);

		while ((fs = hash_seq_search(&hash_seq)) != NULL)
		{
			hash_search(shared_func_stats_ht,
						&(fs->hk),
						HASH_REMOVE, NULL);
		}

		LWLockRelease(profiler_ss->func_stats_lock);
	}

	if (shared_func_stmts_stats_ht)
	{
		HASH_SEQ_STATUS hash_seq;
		FuncStmtsStats *fss;

		LWLockAcquire(profiler_ss->func_stmts_stats_lock, LW_EXCLUSIVE);

		hash_seq_init(&hash_seq, shared_func_stmts_stats_ht);

		while ((fss = hash_seq_search(&hash_seq)) != NULL)
		{
			hash_search(shared_func_stmts_stats_ht,
						&(fss->hk),
						HASH_REMOVE, NULL);
		}

		profiler_ss->used_stmt_stats_count = 0;

		LWLockRelease(profiler_ss->func_stmts_stats_lock);
	}

	if (lxcache_mcxt)
	{
		/*
		 * More robust solution can be remove MemoryContextResetCallback and
		 * destroy context locally. But this possibility is not on available
		 * on all supported releases.
		 */
		skip_current_lxcache = true;

		/*
		 * In this case only hash_destroy -> MemoryContextDelete are executed.
		 * No exception can be throw, so we don't need to wrap this call to
		 * PG_TRY
		 */
		MemoryContextDelete(lxcache_mcxt);
		skip_current_lxcache = false;

		Assert(lxcache_mcxt == NULL);
		Assert(lxcache_lxid == InvalidLocalTransactionId);
	}

	plch_profiler_init_local_hash_tables();

	PG_RETURN_VOID();
}

/*
 * Remove a function's aggregate statistics and current statement profile.
 */
Datum
plpgsql_profiler_reset(PG_FUNCTION_ARGS)
{
	Oid			funcoid = PG_GETARG_OID(0);
	func_hk		fhk;
	plch_fidentity_hk hk;
	HeapTuple	procTuple;
	FuncStmtsStats *fss;
	bool		found;

	init_func_hk(&fhk, funcoid);
	hash_search(func_stats_ht, (void *) &fhk, HASH_REMOVE, NULL);

	if (shared_func_stats_ht)
	{
		LWLockAcquire(profiler_ss->func_stats_lock, LW_EXCLUSIVE);
		hash_search(shared_func_stats_ht, (void *) &fhk, HASH_REMOVE, NULL);
		LWLockRelease(profiler_ss->func_stats_lock);
	}

	procTuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(funcoid));
	if (!HeapTupleIsValid(procTuple))
		elog(ERROR, "cache lookup failed for function %u", funcoid);

	proctuple_init_function_identity_hashkey(&hk, procTuple);

	ReleaseSysCache(procTuple);

	fss = (FuncStmtsStats *) hash_search(func_stmts_stats_ht,
										 (void *) &hk,
										 HASH_FIND,
										 &found);

	if (found)
	{
		used_stmt_stats_count -= fss->nstatements;
		pfree(fss->sstats);
		hash_search(func_stmts_stats_ht, (void *) &hk, HASH_REMOVE, NULL);
	}

	if (shared_func_stmts_stats_ht)
	{
		/*
		 * In this case we don't release memory from SharedStmtStatsArray.
		 * Probably it is possible if we use DSA. But user friendly API for
		 * DSA is in PG 18+. So DSA is not supported now.
		 */
		LWLockAcquire(profiler_ss->func_stmts_stats_lock, LW_EXCLUSIVE);
		hash_search(shared_func_stmts_stats_ht, (void *) &hk, HASH_REMOVE, NULL);
		LWLockRelease(profiler_ss->func_stmts_stats_lock);
	}

	if (lxcache_ht)
	{
		LXCache    *lxcache;

		lxcache = (LXCache *) hash_search(lxcache_ht,
										  (void *) &hk,
										  HASH_FIND,
										  &found);

		if (found)
		{
			pfree(lxcache->sstats);
			hash_search(lxcache_ht, (void *) &hk, HASH_REMOVE, NULL);
		}
	}

	PG_RETURN_VOID();
}

Datum
plpgsql_profiler_install_fake_queryid_hook(PG_FUNCTION_ARGS)
{
	(void) fcinfo;

	/*
	 * This hook overwrites the query identifier of every query executed in
	 * the session, which would corrupt the statistics of pg_stat_statements
	 * and other query id consumers.  It is intended for regression tests
	 * only.
	 */
	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser to install fake queryid hook")));

	if (post_parse_analyze_hook == profiler_fake_queryid_hook)
		PG_RETURN_VOID();

	prev_post_parse_analyze_hook = post_parse_analyze_hook;
	post_parse_analyze_hook = profiler_fake_queryid_hook;

	PG_RETURN_VOID();
}

Datum
plpgsql_profiler_remove_fake_queryid_hook(PG_FUNCTION_ARGS)
{
	(void) fcinfo;

	if (post_parse_analyze_hook == profiler_fake_queryid_hook)
	{
		post_parse_analyze_hook = prev_post_parse_analyze_hook;
		prev_post_parse_analyze_hook = NULL;
	}

	PG_RETURN_VOID();
}

/*
 * Generate simple queryid  for testing purpose.
 * DO NOT USE IN PRODUCTION.
 */
#if PG_VERSION_NUM >= 190000

static void
profiler_fake_queryid_hook(ParseState *pstate, Query *query, const JumbleState *jstate)

#else

static void
profiler_fake_queryid_hook(ParseState *pstate, Query *query, JumbleState *jstate)

#endif

{
	if (prev_post_parse_analyze_hook)
		prev_post_parse_analyze_hook(pstate, query, jstate);

	/*
	 * force fake queryid
	 *
	 * profiler_fake_queryid_hook is active only for one plpgsql_check regress
	 * test. For this case, we can force fake queryid, although it is
	 * possible, so real queryid (computed by pg_stat_statements) is already
	 * computed.
	 *
	 * Because this fake queryid hook is designed only for one test, I don't
	 * check this possibility, and I don't raise any warning (because it
	 * breaks stability of plpgsql_check regress tests - in dependency on
	 * active (or non active) pg_stat_statements).
	 */
	query->queryId = query->commandType;
}


/***************************************
 *
 * Profiler hash tables
 *
 ***************************************
 */
static void
init_func_hk(func_hk *hk, Oid fn_oid)
{
	memset(hk, 0, sizeof(func_hk));

	hk->db_oid = MyDatabaseId;
	hk->fn_oid = fn_oid;
}

static void
func_stats_ht_init(void)
{
	HASHCTL		ctl;

	Assert(func_stats_ht == NULL);

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(func_hk);
	ctl.entrysize = sizeof(FuncStats);
	ctl.hcxt = profiler_mcxt;
	func_stats_ht = hash_create("plpgsql_check function execution statistics",
								FUNCS_PER_USER,
								&ctl,
								HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

static void
proctuple_init_function_identity_hashkey(plch_fidentity_hk *hk, HeapTuple procTuple)
{
	Form_pg_proc proc = (Form_pg_proc) GETSTRUCT(procTuple);

	memset(hk, 0, sizeof(plch_fidentity_hk));

	hk->db_oid = MyDatabaseId;
	hk->fn_oid = proc->oid;

	hk->fn_xmin = HeapTupleHeaderGetRawXmin(procTuple->t_data);
	hk->fn_tid = procTuple->t_self;

}

static void
func_stmts_stats_ht_init(void)
{
	HASHCTL		ctl;

	Assert(func_stmts_stats_ht == NULL);

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(plch_fidentity_hk);
	ctl.entrysize = sizeof(FuncStmtsStats);
	ctl.hcxt = profiler_mcxt;
	func_stmts_stats_ht = hash_create("plpgsql_check function execution statistics",
									  FUNCS_PER_USER,
									  &ctl,
									  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

void
plch_profiler_init_local_hash_tables(void)
{
	if (profiler_mcxt)
	{
		MemoryContextReset(profiler_mcxt);

		func_stats_ht = NULL;
		func_stmts_stats_ht = NULL;
	}
	else
	{
		profiler_mcxt = AllocSetContextCreate(TopMemoryContext,
											  "plpgsql_check - profiler context",
											  ALLOCSET_DEFAULT_MINSIZE,
											  ALLOCSET_DEFAULT_INITSIZE,
											  ALLOCSET_DEFAULT_MAXSIZE);
	}

	func_stats_ht_init();
	func_stmts_stats_ht_init();

	used_stmt_stats_count = 0;
}

static void
lxcache_ht_init(void)
{
	HASHCTL		ctl;
	LocalTransactionId thislxid = CURRENT_LXID;
	LXCache_info *lxcinfo;

	Assert(thislxid != InvalidLocalTransactionId);

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(plch_fidentity_hk);
	ctl.entrysize = sizeof(LXCache);

	/*
	 * Originally I used lxcache_mcxt for hashtable. Unfortunately it doesn't
	 * work, because hashtable creates and uses always own child context, that
	 * is destroyed before lxcache_mcxt. Because I need to access lxcache_ht
	 * at transaction end, then I need to use TopMemoryContext, and then
	 * destroy hashtab explicitly.
	 */
	ctl.hcxt = TopMemoryContext;

	lxcache_ht = hash_create("plpgsql_check function lxcache",
							 FUNCS_PER_USER,
							 &ctl,
							 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	lxcache_mcxt = AllocSetContextCreate(TopTransactionContext,
										 "plpgsql_check - lxcache context",
										 ALLOCSET_DEFAULT_MINSIZE,
										 ALLOCSET_DEFAULT_INITSIZE,
										 ALLOCSET_DEFAULT_MAXSIZE);

	lxcinfo = MemoryContextAlloc(lxcache_mcxt, sizeof(LXCache_info));

	lxcinfo->lxcache_mcxt = lxcache_mcxt;
	lxcinfo->lxcache_ht = lxcache_ht;

	lxcinfo->lxcache_mcb.func = lxcache_reset_callback;
	lxcinfo->lxcache_mcb.arg = lxcinfo;

	MemoryContextRegisterResetCallback(lxcache_mcxt, &lxcinfo->lxcache_mcb);

	lxcache_lxid = thislxid;
}

/*
 * can return NULL, when it is called transaction cleanup.
 */
static LXCache *
get_lxcache(profiler_info *pinfo)
{
	bool		found;
	plch_fidentity_hk hk;
	LXCache    *lxcache;
	LocalTransactionId thislxid = CURRENT_LXID;

	if (pinfo->lxcache && pinfo->lxcache_lxid == thislxid)
		return pinfo->lxcache;

	/*
	 * When we lost current lxid (due aborted state), we it is better don't
	 * create new lxcache - in this moment nothing new can be executed.
	 */
	if (thislxid == InvalidLocalTransactionId)
		return NULL;

	if (!lxcache_ht || lxcache_lxid != thislxid)
		lxcache_ht_init();

	plch_init_fidentity_hk(&hk, pinfo->func);

#if PG_VERSION_NUM >= 160000

	lxcache = (LXCache *) hash_search(lxcache_ht,
									  (void *) &hk,
									  HASH_ENTER_NULL,
									  &found);

	/*
	 * When there is not a memory for new lxcache entry, do nothing. It is
	 * probably best thing what can be possible, with minimal impact on
	 * profiled code. In this case, we just lose statistics from last run, but
	 * we don't break possibly ending transaction.
	 */
	if (!lxcache)
		return NULL;

#else

	/* pg 15- doesn't support HASH_ENTER_NULL on palloc-based allocators */
	lxcache = (LXCache *) hash_search(lxcache_ht,
									  (void *) &hk,
									  HASH_ENTER,
									  &found);

#endif

	if (!found)
	{
		init_fstats(&lxcache->fstats);
		lxcache->nstatements = pinfo->func->nstatements;
		lxcache->sstats = MemoryContextAllocExtended(lxcache_mcxt,
													 lxcache->nstatements * sizeof(StmtStats),
													 MCXT_ALLOC_NO_OOM);
		if (!lxcache->sstats)
		{
			/* remove invalid lxcache entry */
			hash_search(lxcache_ht, (void *) &hk, HASH_REMOVE, NULL);
			return NULL;
		}

		memset(lxcache->sstats, 0, lxcache->nstatements * sizeof(StmtStats));
	}

	pinfo->lxcache = lxcache;
	pinfo->lxcache_lxid = thislxid;

	return pinfo->lxcache;
}

/*
 * This callback is called at transaction end, when Top transaction context
 * is released. In this time we save lxcache to shared memory.
 */
static void
lxcache_reset_callback(void *arg)
{
	HASH_SEQ_STATUS seqstatus;
	LXCache    *lxcache;
	bool		raise_warning_fs = true;
	bool		raise_warning_fss = true;
	bool		raise_warning_sstats = true;
	LXCache_info *lxcinfo = (LXCache_info *) arg;

	if (skip_current_lxcache && lxcache_mcxt == lxcinfo->lxcache_mcxt)
	{
		/*
		 * when the callback is from plpgsql_profiler_reset_all, we just clean
		 * memory.
		 */
		hash_destroy(lxcinfo->lxcache_ht);

		lxcache_mcxt = NULL;
		lxcache_ht = NULL;
		lxcache_lxid = InvalidLocalTransactionId;

		return;
	}

	hash_seq_init(&seqstatus, lxcinfo->lxcache_ht);

	LWLockAcquire(profiler_ss->func_stmts_stats_lock, LW_EXCLUSIVE);
	LWLockAcquire(profiler_ss->func_stats_lock, LW_EXCLUSIVE);

	PG_TRY();
	{
		while ((lxcache = (LXCache *) hash_seq_search(&seqstatus)) != NULL)
		{
			/* don't repeat warning for every lxcached stats */
			merge_lxcached_shared_stmts_stats(lxcache,
											  &raise_warning_fss, &raise_warning_sstats);
			merge_lxcached_shared_fstats(lxcache, &raise_warning_fs);
		}
	}
	PG_FINALLY();
	{
		LWLockRelease(profiler_ss->func_stmts_stats_lock);
		LWLockRelease(profiler_ss->func_stats_lock);

		hash_destroy(lxcinfo->lxcache_ht);

		/*
		 * Invalidate static variables if referenced to currently reset
		 * (released) lxcache.
		 */
		if (lxcache_mcxt == lxcinfo->lxcache_mcxt)
		{
			/*
			 * Invalidate static variables if referenced to currently reset
			 * (released) lxcache.
			 */
			lxcache_mcxt = NULL;
			lxcache_ht = NULL;
			lxcache_lxid = InvalidLocalTransactionId;
		}
	}
	PG_END_TRY();
}

/***************************************
 *
 * Merging statistics to persistent memory
 *
 ***************************************
 */
static void
init_fstats(FuncStats *fs)
{

	SpinLockInit(&fs->mutex);

	fs->exec_count = 0;
	fs->exec_count_err = 0;
	fs->raised_errors = 0;
	fs->total_time = 0;
	fs->total_time_mean = 0.0;
	fs->total_time_m2 = 0.0;
	fs->min_time = 0;
	fs->max_time = 0;
}

static void
update_fstats(FuncStats *fs, uint64 elapsed, bool aborted, uint64 raised_errors)
{
	fs->total_time += elapsed;

	/* min_time is not valid before the first execution (it can be zero) */
	if (fs->exec_count == 0 || elapsed < fs->min_time)
		fs->min_time = elapsed;

	fs->max_time = fs->max_time > elapsed ? fs->max_time : elapsed;

	if (aborted)
		fs->exec_count_err += 1;

	fs->raised_errors += raised_errors;

	WelfordVarianceAdd(&fs->exec_count,
					   &fs->total_time_mean, &fs->total_time_m2,
					   ((float8) elapsed));
}

static void
merge_fstats(FuncStats *a, FuncStats *b)
{
	uint64		ab_exec_count;
	float8		ab_total_time_mean;
	float8		ab_total_time_m2;

	/* nothing to merge, and min_time of b is not valid */
	if (b->exec_count == 0)
		return;

	/* min_time of a is not valid before the first execution */
	if (a->exec_count == 0 || b->min_time < a->min_time)
		a->min_time = b->min_time;

	a->max_time = a->max_time > b->max_time ? a->max_time : b->max_time;

	WelfordVarianceMerge(&ab_exec_count, &ab_total_time_mean, &ab_total_time_m2,
						 a->exec_count, a->total_time_mean, a->total_time_m2,
						 b->exec_count, b->total_time_mean, b->total_time_m2);

	a->exec_count = ab_exec_count;
	a->exec_count_err += b->exec_count_err;
	a->raised_errors += b->raised_errors;

	a->total_time += b->total_time;
	a->total_time_mean = ab_total_time_mean;
	a->total_time_m2 = ab_total_time_m2;
}

static void
update_local_persistent_fstats(profiler_info *pinfo,
							   uint64 elapsed,
							   bool aborted,
							   uint64 raised_errors)
{
	func_hk		hk;
	FuncStats  *fs;
	bool		found;

	init_func_hk(&hk, pinfo->func->fn_oid);

#if PG_VERSION_NUM >= 160000

	fs = (FuncStats *) hash_search(func_stats_ht,
								   (void *) &hk,
								   HASH_ENTER_NULL,
								   &found);

	/*
	 * We want to signalize not enough memory for storing statistics. But on
	 * second hand we don't want to needlessly break ending transaction, so we
	 * raise an error, only when transaction is not in aborted state.
	 */
	if (!fs)
	{
		if (CURRENT_LXID == InvalidLocalTransactionId)
			return;

		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not create new FuncStats entry for profiler statistics")));
	}

#else

	fs = (FuncStats *) hash_search(func_stats_ht,
								   (void *) &hk,
								   HASH_ENTER,
								   &found);

#endif

	if (!found)
		init_fstats(fs);

	update_fstats(fs, elapsed, aborted, raised_errors);
}

static void
update_shared_persistent_fstats(profiler_info *pinfo,
								uint64 elapsed,
								bool aborted,
								uint64 raised_errors)
{
	func_hk		hk;
	FuncStats  *fs;
	bool		found;
	bool		unlock_mutex = false;

	/*
	 * current statistics are buffered inside
	 * update_shared_persistent_stmts_stats
	 */
	if (plch_use_lxcache)
	{
		LXCache    *lxcache = get_lxcache(pinfo);

		if (lxcache)
		{
			update_fstats(&lxcache->fstats, elapsed, aborted, raised_errors);
			return;
		}
	}

	init_func_hk(&hk, pinfo->func->fn_oid);

	LWLockAcquire(profiler_ss->func_stats_lock, LW_SHARED);

	fs = (FuncStats *) hash_search(shared_func_stats_ht,
								   (void *) &hk,
								   HASH_FIND,
								   &found);

	if (!found)
	{
		LWLockRelease(profiler_ss->func_stats_lock);
		LWLockAcquire(profiler_ss->func_stats_lock, LW_EXCLUSIVE);

		fs = (FuncStats *) hash_search(shared_func_stats_ht,
									   (void *) &hk,
									   HASH_ENTER_NULL,
									   &found);

		if (!fs)
		{
			ereport(WARNING,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("could not create new FuncStats entry for profiler statistics"),
					 errhint("Statistics can be cleaned by calling function \"plpgsql_profiler_reset_all()\".")));

			LWLockRelease(profiler_ss->func_stats_lock);
			return;
		}
	}

	if (found)
	{
		SpinLockAcquire(&fs->mutex);
		unlock_mutex = true;
	}
	else
	{
		init_fstats(fs);
		SpinLockInit(&fs->mutex);
	}

	update_fstats(fs, elapsed, aborted, raised_errors);

	if (unlock_mutex)
		SpinLockRelease(&fs->mutex);

	LWLockRelease(profiler_ss->func_stats_lock);
}

static void
update_persistent_fstats(profiler_info *pinfo,
						 uint64 elapsed,
						 bool aborted,
						 uint64 raised_errors)
{
	if (USE_SHARED_FUNC_STATS)
		update_shared_persistent_fstats(pinfo, elapsed, aborted, raised_errors);
	else
		update_local_persistent_fstats(pinfo, elapsed, aborted, raised_errors);
}

/* It is executed under exclusive lock */
static void
merge_lxcached_shared_fstats(LXCache *lxcache, bool *raise_warning_fs)
{
	func_hk		hk;
	FuncStats  *fs;
	bool		found;

	init_func_hk(&hk, lxcache->hk.fn_oid);

	fs = (FuncStats *) hash_search(shared_func_stats_ht,
								   (void *) &hk,
								   HASH_ENTER_NULL,
								   &found);

	if (!fs)
	{
		if (*raise_warning_fs)
		{
			ereport(WARNING,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("could not create new FuncStats entry for profiler statistics"),
					 errhint("Statistics can be cleaned by calling function \"plpgsql_profiler_reset_all()\".")));

			*raise_warning_fs = false;
		}

		return;
	}

	if (!found)
		init_fstats(fs);

	merge_fstats(fs, &lxcache->fstats);
}

/*
 * Helper function - reduce repeated code
 */
static void
merge_stmts_sstats(StmtStats *persist_ss, StmtStats *sstats, int nstatements)
{
	int			i;

	/* merge new statistics with persistent statistics */
	for (i = 0; i < nstatements; i++)
	{
		StmtStats  *_t,
				   *_s;

		_t = &persist_ss[i];
		_s = &sstats[i];

		if (_s->has_queryid)
		{
			_t->queryid = _s->queryid;
			_t->has_queryid = _s->has_queryid;
		}

		if (_t->us_max < _s->us_max)
			_t->us_max = _s->us_max;

		_t->us_total += _s->us_total;
		_t->rows += _s->rows;
		_t->exec_count += _s->exec_count;
		_t->exec_count_err += _s->exec_count_err;
		_t->exec_count_cond_err += _s->exec_count_cond_err;
		_t->raised_errors += _s->raised_errors;
	}
}

static void
init_stmts_sstats(StmtStats *sstats, int nstatements)
{
	int			i;

	/* merge new statistics with persistent statistics */
	for (i = 0; i < nstatements; i++)
	{
		StmtStats  *_s;

		_s = &sstats[i];

		_s->queryid = NOQUERYID;
		_s->has_queryid = false;

		_s->us_max = 0;
		_s->us_total = 0;
		_s->rows = 0;
		_s->exec_count = 0;
		_s->exec_count_err = 0;
		_s->exec_count_cond_err = 0;
		_s->raised_errors = 0;
	}
}

static void
update_local_persistent_stmts_stats(profiler_info *pinfo)
{
	plch_fidentity_hk hk;
	FuncStmtsStats *fss;
	bool		found;

	plch_init_fidentity_hk(&hk, pinfo->func);

#if PG_VERSION_NUM >= 160000

	/* don't need too strong lock for reading local memory */
	fss = (FuncStmtsStats *) hash_search(func_stmts_stats_ht,
										 (void *) &hk,
										 HASH_ENTER_NULL,
										 &found);

	if (!fss)
	{
		if (CURRENT_LXID == InvalidLocalTransactionId)
			return;

		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not create new FuncStmtStats entry for profiler statistics")));
	}

#else

	fss = (FuncStmtsStats *) hash_search(func_stmts_stats_ht,
										 (void *) &hk,
										 HASH_ENTER,
										 &found);

#endif

	if (!found)
	{
		fss->nstatements = pinfo->func->nstatements;

		if (((used_stmt_stats_count + fss->nstatements) * sizeof(StmtStats)) > (plch_max_stat_size * 1024))
		{
			/* remove invalid current func_stmts_stats */
			hash_search(func_stmts_stats_ht, &(fss->hk), HASH_REMOVE, NULL);

			ereport(WARNING,
					(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
					 errmsg("cannot allocate local memory for profiler statistics"),
					 errdetail("the used memory exceeds \"plpgsql_check.max_stats_size\" (%dkB)",
							   plch_max_stat_size),
					 errhint("Statistics can be cleaned by calling function \"plpgsql_profiler_reset_all()\".")));

			return;
		}

		fss->sstats = MemoryContextAllocExtended(profiler_mcxt,
												 pinfo->func->nstatements * sizeof(StmtStats),
												 MCXT_ALLOC_NO_OOM);
		if (unlikely(fss->sstats == NULL))
		{
			/* remove invalid current func_stmts_stats */
			hash_search(func_stmts_stats_ht, &(fss->hk), HASH_REMOVE, NULL);

			if (CURRENT_LXID == InvalidLocalTransactionId)
				return;

			ereport(ERROR,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("Cannot to allocate memory for profiler statement statistics")));
		}

		memcpy(fss->sstats,
			   pinfo->sstats,
			   pinfo->func->nstatements * sizeof(StmtStats));

		fss->shared_sstats_offset = -1;

		used_stmt_stats_count += fss->nstatements;

		return;
	}

	merge_stmts_sstats(fss->sstats, pinfo->sstats, fss->nstatements);
}


static void
update_shared_persistent_stmts_stats(profiler_info *pinfo)
{
	plch_fidentity_hk hk;
	FuncStmtsStats *fss;
	bool		found;

	if (plch_use_lxcache)
	{
		LXCache    *lxcache = get_lxcache(pinfo);

		if (lxcache)
		{
			merge_stmts_sstats(lxcache->sstats, pinfo->sstats, lxcache->nstatements);
			return;
		}
	}

	plch_init_fidentity_hk(&hk, pinfo->func);

	LWLockAcquire(profiler_ss->func_stmts_stats_lock, LW_SHARED);

	/* don't need too strong lock for reading shared memory */
	fss = (FuncStmtsStats *) hash_search(shared_func_stmts_stats_ht,
										 (void *) &hk,
										 HASH_FIND,
										 &found);

	if (!found)
	{
		LWLockRelease(profiler_ss->func_stmts_stats_lock);
		LWLockAcquire(profiler_ss->func_stmts_stats_lock, LW_EXCLUSIVE);

		fss = (FuncStmtsStats *) hash_search(shared_func_stmts_stats_ht,
											 (void *) &hk,
											 HASH_ENTER_NULL,
											 &found);

		if (!fss)
		{
			ereport(WARNING,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("could not create new FuncStmtsStats entry for profiler statistics"),
					 errhint("Statistics can be cleaned by calling function \"plpgsql_profiler_reset_all()\".")));

			LWLockRelease(profiler_ss->func_stmts_stats_lock);
			return;
		}
	}

	if (!found)
	{
		if (profiler_ss->used_stmt_stats_count + pinfo->func->nstatements > profiler_ss->stmt_stats_count)
		{
			/* remove invalid func stmts stats entry */
			hash_search(shared_func_stmts_stats_ht, (void *) &(fss->hk), HASH_REMOVE, NULL);

			ereport(WARNING,
					(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
					 errmsg("cannot use shared memory for profiler statistics"),
					 errdetail("the used memory exceeds \"plpgsql_check.max_stats_size\" (%dkB)",
							   plch_max_stat_size),
					 errhint("Statistics can be cleaned by calling function \"plpgsql_profiler_reset_all()\".")));

			LWLockRelease(profiler_ss->func_stmts_stats_lock);

			return;
		}

		SpinLockInit(&fss->mutex);

		fss->sstats = NULL;
		fss->nstatements = pinfo->func->nstatements;
		fss->shared_sstats_offset = profiler_ss->used_stmt_stats_count;

		profiler_ss->used_stmt_stats_count += fss->nstatements;

		init_stmts_sstats(&SharedStmtStatsArray[fss->shared_sstats_offset],
						  fss->nstatements);

		merge_stmts_sstats(&SharedStmtStatsArray[fss->shared_sstats_offset],
						   pinfo->sstats,
						   fss->nstatements);
	}
	else
	{
		SpinLockAcquire(&fss->mutex);

		merge_stmts_sstats(&SharedStmtStatsArray[fss->shared_sstats_offset],
						   pinfo->sstats,
						   fss->nstatements);

		SpinLockRelease(&fss->mutex);
	}

	LWLockRelease(profiler_ss->func_stmts_stats_lock);
}

static void
update_persistent_stmts_stats(profiler_info *pinfo)
{
	if (USE_SHARED_FUNC_STMTS_STATS)
		update_shared_persistent_stmts_stats(pinfo);
	else
		update_local_persistent_stmts_stats(pinfo);
}

/*
 * It is executed under EXCLUSIVE lock
 */
static void
merge_lxcached_shared_stmts_stats(LXCache *lxcache,
								  bool *raise_warning_fss,
								  bool *raise_warning_sstats)
{
	FuncStmtsStats *fss;
	bool		found;

	fss = (FuncStmtsStats *) hash_search(shared_func_stmts_stats_ht,
										 (void *) &lxcache->hk,
										 HASH_ENTER_NULL,
										 &found);

	if (!fss)
	{
		if (*raise_warning_fss)
		{
			/* there are not enough shmem for fss */
			ereport(WARNING,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("could not create new FuncStmtsStats entry for profiler statistics"),
					 errhint("Statistics can be cleaned by calling function \"plpgsql_profiler_reset_all()\".")));

			*raise_warning_fss = false;
		}

		return;
	}

	if (!found)
	{
		if (profiler_ss->used_stmt_stats_count + lxcache->nstatements > profiler_ss->stmt_stats_count)
		{
			/* remove invalid func stmts stats entry */
			hash_search(shared_func_stmts_stats_ht, (void *) &(fss->hk), HASH_REMOVE, NULL);

			if (*raise_warning_sstats)
			{
				ereport(WARNING,
						(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
						 errmsg("cannot use shared memory for profiler statistics"),
						 errdetail("the used memory exceeds \"plpgsql_check.max_stats_size\" (%dkB)",
								   profiler_ss->starttime_max_stat_size),
						 errhint("Statistics can be cleaned by calling function \"plpgsql_profiler_reset_all()\".")));

				*raise_warning_sstats = false;
			}

			return;
		}

		SpinLockInit(&fss->mutex);

		fss->sstats = NULL;
		fss->nstatements = lxcache->nstatements;
		fss->shared_sstats_offset = profiler_ss->used_stmt_stats_count;

		init_stmts_sstats(&SharedStmtStatsArray[fss->shared_sstats_offset],
						  fss->nstatements);

		profiler_ss->used_stmt_stats_count += fss->nstatements;
	}

	merge_stmts_sstats(&SharedStmtStatsArray[fss->shared_sstats_offset],
					   lxcache->sstats,
					   fss->nstatements);
}

/*
 * Calculate statement statistics from statement instrumentation.
 * statement exec time is calculated as statement total exec time
 * minus total exec time of nested statements.
 */
typedef struct count_stmt_exec_time_context
{
	StmtInstr  *sinstrs;
	StmtStats  *sstats;
	int64		nested_us_time;
} count_stmt_exec_time_context;

static void
count_stmt_exec_time_walker(PLpgSQL_stmt *stmt, count_stmt_exec_time_context *context)
{
	count_stmt_exec_time_context loccontext;

	int			stmtid_0 = stmt->stmtid - 1;
	StmtInstr  *sinstr = &context->sinstrs[stmtid_0];
	StmtStats  *sstats = &context->sstats[stmtid_0];

	loccontext.sinstrs = context->sinstrs;
	loccontext.sstats = context->sstats;
	loccontext.nested_us_time = 0;

	plch_statement_tree_walker(stmt, count_stmt_exec_time_walker, NULL, &loccontext);

	context->nested_us_time += sinstr->us_total;

	sstats->has_queryid = sinstr->has_queryid;
	sstats->queryid = sinstr->queryid;
	sstats->us_max = sinstr->us_max;
	sstats->us_total = sinstr->us_total - loccontext.nested_us_time;
	sstats->rows = sinstr->rows;
	sstats->exec_count = sinstr->exec_count;
	sstats->exec_count_err = sinstr->exec_count_err;
	sstats->exec_count_cond_err = sinstr->exec_count_cond_err;
	sstats->raised_errors = sinstr->raised_errors;
}


/***************************************
 *
 * Profiler pldbg3 api plugin
 *
 ***************************************
 */

/*
 * pldebug3 methods
 *
 */
static bool
profiler_is_active(PLpgSQL_execstate *estate, PLpgSQL_function *func)
{
	return plpgsql_check_profiler;
}

static void
profiler_func_setup(PLpgSQL_execstate *estate, PLpgSQL_function *func, plch_fextra *fextra)
{
	if (OidIsValid(func->fn_oid))
	{
		profiler_info *pinfo;

		pinfo = palloc0(sizeof(profiler_info));
		pinfo->mcxt = CurrentMemoryContext;

		pinfo->nstatements = func->nstatements;
		pinfo->sinstrs = palloc0(func->nstatements * sizeof(StmtInstr));
		pinfo->sstats = palloc0(func->nstatements * sizeof(StmtStats));

		INSTR_TIME_SET_CURRENT(pinfo->start_time);

		pinfo->func = func;
		estate->plugin_info = pinfo;
	}
}

static void
_profiler_func_end(profiler_info *pinfo, Oid fn_oid, bool is_aborted, plch_fextra *fextra)
{
	instr_time	end_time;
	uint64		elapsed;
	count_stmt_exec_time_context loccontext;

	Assert(pinfo);
	Assert(pinfo->func);
	Assert(pinfo->func->fn_oid == fn_oid);

	INSTR_TIME_SET_CURRENT(end_time);
	INSTR_TIME_SUBTRACT(end_time, pinfo->start_time);

	elapsed = INSTR_TIME_GET_MICROSEC(end_time);

	/* finalize profile - get result profile */
	loccontext.sinstrs = pinfo->sinstrs;
	loccontext.sstats = pinfo->sstats;
	loccontext.nested_us_time = 0;

	count_stmt_exec_time_walker((PLpgSQL_stmt *) pinfo->func->action, &loccontext);

	update_persistent_stmts_stats(pinfo);
	update_persistent_fstats(pinfo, elapsed, is_aborted, pinfo->raised_errors);
}

static void
profiler_func_end(PLpgSQL_execstate *estate,
				  PLpgSQL_function *func,
				  plch_fextra *fextra)
{
	profiler_info *pinfo = (profiler_info *) estate->plugin_info;

	if (!pinfo)
		return;

	_profiler_func_end(pinfo, func->fn_oid, false, fextra);
}

static void
profiler_func_abort(PLpgSQL_execstate *estate,
					PLpgSQL_function *func,
					plch_fextra *fextra)
{
	profiler_info *pinfo = (profiler_info *) estate->plugin_info;

	if (!pinfo)
		return;

	_profiler_func_end(pinfo, func->fn_oid, true, fextra);
}

static void
profiler_stmt_error(PLpgSQL_execstate *estate,
					PLpgSQL_stmt *stmt,
					plch_fextra *fextra,
					ErrorData *cur_error)
{
	profiler_info *pinfo = (profiler_info *) estate->plugin_info;

	if (pinfo)
	{
		if (stmt)
		{
			StmtInstr  *sinstr = &pinfo->sinstrs[stmt->stmtid - 1];

			sinstr->raised_errors += 1;
		}

		pinfo->raised_errors += 1;
	}
}

static void
profiler_stmt_beg(PLpgSQL_execstate *estate,
				  PLpgSQL_stmt *stmt,
				  plch_fextra *fextra)
{
	profiler_info *pinfo = (profiler_info *) estate->plugin_info;

	if (pinfo)
	{
		StmtInstr  *sinstr = &pinfo->sinstrs[stmt->stmtid - 1];

		INSTR_TIME_SET_CURRENT(sinstr->start_time);

		/*
		 * The query id of a dynamic query requires a second evaluation of
		 * the expression producing the query string. It has to be done
		 * before the statement. The statement can change the inputs of the
		 * expression (so the evaluation could return a different string, or
		 * fail), and the evaluation would release the value of a RETURN
		 * executed inside the statement (FOR IN EXECUTE). The query string
		 * is analyzed after the statement, when the plans of the parameters
		 * are known to be valid (see profiler_get_queryid).
		 */
		if (sinstr->queryid == NOQUERYID && plch_report_dynquery_queryid)
		{
			if (sinstr->dynquery)
			{
				pfree(sinstr->dynquery);
				sinstr->dynquery = NULL;
			}

			sinstr->dynquery = profiler_eval_dynquery(estate, stmt,
													  pinfo->mcxt);
		}
	}
}

static void
_profiler_stmt_end(StmtInstr *sinstr, bool is_aborted)
{
	instr_time	end_time;
	uint64		elapsed;
	instr_time	end_time2;

	INSTR_TIME_SET_CURRENT(end_time);
	end_time2 = end_time;
	INSTR_TIME_ACCUM_DIFF(sinstr->total, end_time, sinstr->start_time);

	INSTR_TIME_SUBTRACT(end_time2, sinstr->start_time);
	elapsed = INSTR_TIME_GET_MICROSEC(end_time2);

	if (elapsed > sinstr->us_max)
		sinstr->us_max = elapsed;

	sinstr->us_total = INSTR_TIME_GET_MICROSEC(sinstr->total);
	sinstr->exec_count_err += is_aborted ? 1 : 0;
	sinstr->exec_count++;
}

/*
 * Cleaning mode is used for closing unfinished statements after an exception.
 */
static void
profiler_stmt_end(PLpgSQL_execstate *estate,
				  PLpgSQL_stmt *stmt,
				  plch_fextra *fextra)
{
	profiler_info *pinfo = (profiler_info *) estate->plugin_info;

	if (pinfo)
	{
		StmtInstr  *sinstr = &pinfo->sinstrs[stmt->stmtid - 1];

		/*
		 * The query id is taken only when the statement was not aborted. The
		 * query string of a dynamic query was evaluated before the statement
		 * (see profiler_stmt_beg).
		 */
		if (sinstr->queryid == NOQUERYID)
			sinstr->queryid = profiler_get_queryid(estate, stmt,
												   &sinstr->has_queryid,
												   &sinstr->qparams,
												   pinfo->mcxt,
												   sinstr->dynquery);

		if (sinstr->dynquery)
		{
			pfree(sinstr->dynquery);
			sinstr->dynquery = NULL;
		}

		/* Only these statements set a fresh processed-row count. */
		switch (stmt->cmd_type)
		{
			case PLPGSQL_STMT_EXECSQL:
			case PLPGSQL_STMT_DYNEXECUTE:
			case PLPGSQL_STMT_PERFORM:
			case PLPGSQL_STMT_RETURN_QUERY:
			case PLPGSQL_STMT_FETCH:
				sinstr->rows += estate->eval_processed;
				break;
			case PLPGSQL_STMT_RETURN_NEXT:
				sinstr->rows++;
				break;
			default:
				break;
		}

		_profiler_stmt_end(sinstr, false);
	}
}

static void
profiler_stmt_abort(PLpgSQL_execstate *estate,
					PLpgSQL_stmt *stmt,
					plch_fextra *fextra)
{
	profiler_info *pinfo = (profiler_info *) estate->plugin_info;

	if (pinfo)
	{
		StmtInstr  *sinstr = &pinfo->sinstrs[stmt->stmtid - 1];

		/* A failing child statement means that a real branch was entered. */
		if (stmt->cmd_type == PLPGSQL_STMT_IF && estate->err_stmt == stmt)
			sinstr->exec_count_cond_err++;

		_profiler_stmt_end(sinstr, true);
	}
}

/*
 * Returns true, when the expression can have side effects, or when its value
 * can differ between two evaluations. Returns true also when the related query
 * is not available, because then we cannot prove the opposite.
 */
static bool
expr_is_volatile(PLpgSQL_expr *expr)
{
	List	   *plan_sources;
	CachedPlanSource *plan_source;

	plan_sources = SPI_plan_get_plan_sources(expr->plan);
	if (!plan_sources)
		return true;

	plan_source = (CachedPlanSource *) linitial(plan_sources);
	if (!plan_source->query_list)
		return true;

	return contain_volatile_functions((Node *) linitial_node(Query, plan_source->query_list));
}

/***************************************
 *
 * queryid and fake queryid functions
 *
 ***************************************
 */

/*
 * Return the first queryid found in the given PLpgSQL_stmt, if any. The query
 * string of a dynamic query has to be evaluated before the statement, and
 * passed as dynquery.
 */
static pc_queryid
profiler_get_queryid(PLpgSQL_execstate *estate, PLpgSQL_stmt *stmt,
					 bool *has_queryid, QParams **qparams,
					 MemoryContext mcxt, const char *dynquery)
{
	PLpgSQL_expr *expr;
	bool		dynamic;
	List	   *params;
	List	   *plan_sources;

	expr = plch_statement_get_expr(stmt, &dynamic, &params, NULL);

	/*
	 * When the query string was not evaluated before the statement (the
	 * expression had no plan yet), the query id is not known, and the
	 * statement is not marked as observed, so the last observed query id is
	 * retained. Volatile expressions are never evaluated (see below).
	 */
	if (dynamic && plch_report_dynquery_queryid && !dynquery &&
		expr->plan && !expr_is_volatile(expr))
		return NOQUERYID;

	*has_queryid = (expr != NULL);

	/* fast leaving, when expression has not assigned plan */
	if (!expr || !expr->plan)
		return NOQUERYID;

	if (dynamic)
	{
		Assert(expr);

		if (!plch_report_dynquery_queryid || !dynquery)
			return NOQUERYID;

		/*
		 * Attention - the expression used in EXECUTE commands is executed 2x.
		 * Unfortunately there is not any other way how to get queryid of
		 * query made by the expression. Usually this is not a problem, but
		 * when volatile function is executed, then some unwanted side effect
		 * can be detected. In this case the computed queryid can be false,
		 * and looks so can be better in this case don't compute queryid.
		 */
		if (expr_is_volatile(expr))
			return NOQUERYID;

		if (params && !*qparams)
		{
			QParams    *qps = NULL;
			int			nparams = list_length(params);
			int			paramno = 0;
			ListCell   *lc;

			/* build array of Oid used like dynamic query parameters */
			qps = (QParams *) MemoryContextAlloc(mcxt,
												 sizeof(Oid) * nparams + sizeof(int));

			foreach(lc, params)
			{
				PLpgSQL_expr *param_expr = (PLpgSQL_expr *) lfirst(lc);

				if (!get_plpgsql_expr_type(param_expr, &qps->paramtypes[paramno++]))
				{
					pfree(qps);
					return NOQUERYID;
				}
			}

			qps->nparams = nparams;
			*qparams = qps;
		}

		return profiler_get_dyn_queryid(dynquery, *qparams);
	}

	plan_sources = SPI_plan_get_plan_sources(expr->plan);

	if (plan_sources)
	{
		CachedPlanSource *plan_source = (CachedPlanSource *) linitial(plan_sources);

		if (plan_source->query_list)
		{
			Query	   *q = linitial_node(Query, plan_source->query_list);

			return q->queryId;
		}
	}

	return NOQUERYID;
}

/*
 * Evaluates the expression producing the query string of a dynamic query
 * (before the statement). Returns a copy of the query string allocated in
 * mcxt, or NULL when the statement is not a dynamic query, or when the
 * expression should not or cannot be evaluated.
 */
static char *
profiler_eval_dynquery(PLpgSQL_execstate *estate, PLpgSQL_stmt *stmt,
					   MemoryContext mcxt)
{
	PLpgSQL_expr *expr;
	bool		dynamic;
	MemoryContext oldcxt;
	PLpgSQL_var result;
	PLpgSQL_type typ;
	char	   *query_string = NULL;
	uint64		save_eval_processed;

	expr = plch_statement_get_expr(stmt, &dynamic, NULL, NULL);

	/*
	 * The expression cannot be evaluated without a plan, so the query id is
	 * not available for the first execution of the statement in a session.
	 * Volatile expressions are not evaluated (see profiler_get_queryid).
	 *
	 * This design is very defensive - but it can be too limitative.
	 * For this moment, we can try to use this design, and we will see.
	 *
	 * There is a possibility to force to build aux plan for volatility
	 * detection. But this plan cannnot be persistent, because there is
	 * not way, how to simply emulate exec_simple_check_plan without
	 * copy lot of plpgsql code. Another possibility is just call
	 * assign_expr for any kind of expressions - and accept possible
	 * risk when the expression is volatile.
	 */
	if (!dynamic || !expr || !expr->plan || expr_is_volatile(expr))
		return NULL;

	Assert(estate->eval_tuptable == NULL);

	memset(&result, 0, sizeof(result));
	memset(&typ, 0, sizeof(typ));

	result.dtype = PLPGSQL_DTYPE_VAR;
	result.refname = "*auxstorage*";
	result.datatype = &typ;

	typ.typoid = TEXTOID;
	typ.ttype = PLPGSQL_TTYPE_SCALAR;
	typ.typlen = -1;
	typ.typbyval = false;
	typ.typtype = 'b';

	if (profiler_queryid_mcxt == NULL)
		profiler_queryid_mcxt = AllocSetContextCreate(TopMemoryContext,
													  "plpgsql_check - profiler queryid context",
													  ALLOCSET_DEFAULT_MINSIZE,
													  ALLOCSET_DEFAULT_INITSIZE,
													  ALLOCSET_DEFAULT_MAXSIZE);

	oldcxt = MemoryContextSwitchTo(profiler_queryid_mcxt);

	/* don't change the result of GET DIAGNOSTICS ROW_COUNT */
	save_eval_processed = estate->eval_processed;
	profiler_plugin.assign_expr(estate, (PLpgSQL_datum *) &result, expr);
	estate->eval_processed = save_eval_processed;

	if (!result.isnull)
	{
		MemoryContextSwitchTo(mcxt);
		query_string = TextDatumGetCString(result.value);
	}

	MemoryContextSwitchTo(oldcxt);
	MemoryContextReset(profiler_queryid_mcxt);

	return query_string;
}

/*
 * Errors of the parser should be reported like errors of SPI, not with
 * position in the top level query.
 */
static void
profiler_dynquery_error_callback(void *arg)
{
	const char *query = (const char *) arg;
	int			syntaxerrposition = geterrposition();

	if (syntaxerrposition > 0)
	{
		errposition(0);
		internalerrposition(syntaxerrposition);
		internalerrquery(query);
	}
	else
		errcontext("SQL statement \"%s\"", query);
}

/*
 * Returns the query id of the query string of a dynamic query, evaluated by
 * profiler_eval_dynquery.
 */
static pc_queryid
profiler_get_dyn_queryid(const char *query_string, QParams *qparams)
{
	MemoryContext oldcxt;
	Query	   *query;
	RawStmt    *parsetree;
	bool		snapshot_set;
	List	   *parsetree_list;
	Oid		   *paramtypes = NULL;
	int			nparams = 0;
	pc_queryid	result_qid;
	ErrorContextCallback errcallback;

	if (qparams)
	{
		paramtypes = qparams->paramtypes;
		nparams = qparams->nparams;
	}

	/* created by profiler_eval_dynquery */
	Assert(profiler_queryid_mcxt);

	oldcxt = MemoryContextSwitchTo(profiler_queryid_mcxt);

	errcallback.callback = profiler_dynquery_error_callback;
	errcallback.arg = unconstify(char *, query_string);
	errcallback.previous = error_context_stack;
	error_context_stack = &errcallback;

	/*
	 * Do basic parsing of the query or queries (this should be safe even if
	 * we are in aborted transaction state!)
	 */
	parsetree_list = pg_parse_query(query_string);

	/* The query can be empty. Returns NOQUERYID is this case. */
	if (!parsetree_list)
	{
		error_context_stack = errcallback.previous;
		MemoryContextSwitchTo(oldcxt);
		MemoryContextReset(profiler_queryid_mcxt);
		return NOQUERYID;
	}

	/*
	 * There should not be more than one query, silently ignore rather than
	 * error out in that case.
	 */
	if (list_length(parsetree_list) > 1)
	{
		error_context_stack = errcallback.previous;
		MemoryContextSwitchTo(oldcxt);
		MemoryContextReset(profiler_queryid_mcxt);
		return NOQUERYID;
	}

	/* Run through the raw parsetree and process it. */
	parsetree = (RawStmt *) linitial(parsetree_list);
	snapshot_set = false;

	/*
	 * Set up a snapshot if parse analysis/planning will need one.
	 */
	if (analyze_requires_snapshot(parsetree))
	{
		PushActiveSnapshot(GetTransactionSnapshot());
		snapshot_set = true;
	}

	query = parse_analyze_fixedparams(parsetree, query_string, paramtypes, nparams, NULL);

	if (snapshot_set)
		PopActiveSnapshot();

	error_context_stack = errcallback.previous;

	result_qid = query->queryId;

	MemoryContextSwitchTo(oldcxt);
	MemoryContextReset(profiler_queryid_mcxt);

	return result_qid;
}


/***************************************
 *
 * Reporting
 *
 ***************************************
 */
static double
fstats_stddev(FuncStats *fs)
{
	/* Use the Welford population variance */
	if (fs->exec_count == 0)
		return get_float8_nan();

	return sqrt(fs->total_time_m2 / fs->exec_count);
}

static void
local_iterate_over_all_profiles(plpgsql_check_result_info *ri)
{
	HASH_SEQ_STATUS seqstatus;
	FuncStats  *fs;

	hash_seq_init(&seqstatus, func_stats_ht);

	while ((fs = (FuncStats *) hash_seq_search(&seqstatus)) != NULL)
	{
		HeapTuple	tp;

		/* skip dropped functions */
		tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(fs->hk.fn_oid));
		if (!HeapTupleIsValid(tp))
			continue;

		ReleaseSysCache(tp);

		plpgsql_check_put_profiler_functions_all_tb(ri,
													fs->hk.fn_oid,
													fs->exec_count,
													fs->exec_count_err,
													fs->raised_errors,
													(double) fs->total_time,
													ceil(fs->total_time_mean),
													ceil(fstats_stddev(fs)),
													(double) fs->min_time,
													(double) fs->max_time);
	}
}

static void
shared_iterate_over_all_profiles(plpgsql_check_result_info *ri)
{
	HASH_SEQ_STATUS seqstatus;
	FuncStats  *fs;
	FuncStats	locfs;

	LWLockAcquire(profiler_ss->func_stats_lock, LW_SHARED);

	hash_seq_init(&seqstatus, shared_func_stats_ht);

	while ((fs = (FuncStats *) hash_seq_search(&seqstatus)) != NULL)
	{
		HeapTuple	tp;

		/*
		 * only function's statistics for current database can be displayed
		 * here, Oid of functions from other databases has unassigned oids to
		 * current system catalogue.
		 */
		if (fs->hk.db_oid != MyDatabaseId)
			continue;

		/* Don't hold spin lock long time */
		SpinLockAcquire(&fs->mutex);
		memcpy(&locfs, fs, sizeof(FuncStats));
		SpinLockRelease(&fs->mutex);

		fs = &locfs;

		/* check if function still exists */
		tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(fs->hk.fn_oid));
		if (HeapTupleIsValid(tp))
		{
			plpgsql_check_put_profiler_functions_all_tb(ri,
														fs->hk.fn_oid,
														fs->exec_count,
														fs->exec_count_err,
														fs->raised_errors,
														(double) fs->total_time,
														ceil(fs->total_time_mean),
														ceil(fstats_stddev(fs)),
														(double) fs->min_time,
														(double) fs->max_time);

			ReleaseSysCache(tp);
		}
	}

	LWLockRelease(profiler_ss->func_stats_lock);
}

/*
 * Reports all persistent function's statistics
 */
void
plpgsql_check_profiler_iterate_over_all_profiles(plpgsql_check_result_info *ri)
{
	if (USE_SHARED_FUNC_STATS)
		shared_iterate_over_all_profiles(ri);
	else
		local_iterate_over_all_profiles(ri);
}


/*
 * Working horse for  plch_statements_stats_report.
 * Wrapped by SQL  plpgsql_profiler_function_statements_tb function
 *
 * Iterate over statement tree and fill tuplestore
 *
 * Use the cached natural statement IDs from fextra.
 */
typedef struct statement_stats_report_context
{
	plpgsql_check_result_info *ri;
	plch_fextra *fextra;
	StmtStats  *sstats;
	PLpgSQL_stmt *parent_stmt;
	int			stmt_counter;	/* used for block_num */
} statement_stats_report_context;

static void
statement_stats_report_walker(PLpgSQL_stmt *stmt, statement_stats_report_context *context)
{
	statement_stats_report_context loccontext;

	int		   *naturalids = context->fextra->naturalids;

	if (stmt->lineno > 0)
	{
		int			parent_natural_stmtid = -1;

		if (context->parent_stmt && context->parent_stmt->lineno > 0)
			parent_natural_stmtid = naturalids[context->parent_stmt->stmtid];
		else
			parent_natural_stmtid = -1;

		if (context->sstats)
		{
			StmtStats  *sstats = &context->sstats[stmt->stmtid - 1];

			plpgsql_check_put_profile_statement(context->ri,
												sstats->queryid,
												naturalids[stmt->stmtid],
												parent_natural_stmtid,
												context->stmt_counter++,
												stmt->lineno,
												sstats->exec_count,
												sstats->exec_count_err,
												sstats->raised_errors,
												sstats->us_total,
												sstats->us_max,
												sstats->rows,
												plpgsql_check__stmt_typename_p(stmt));
		}
		else
		{
			plpgsql_check_put_profile_statement_no_stats(context->ri,
														 naturalids[stmt->stmtid],
														 parent_natural_stmtid,
														 context->stmt_counter++,
														 stmt->lineno,
														 plpgsql_check__stmt_typename_p(stmt));
		}
	}

	loccontext.ri = context->ri;
	loccontext.fextra = context->fextra;
	loccontext.sstats = context->sstats;
	loccontext.parent_stmt = stmt;
	loccontext.stmt_counter = 1;

	plch_statement_tree_walker(stmt, statement_stats_report_walker, NULL, &loccontext);
}

/*
 * the work with local statistics are primitive, we don't need to play with locks
 */
static void
local_statements_stats_report(plch_fidentity_hk *hk,
							  PLpgSQL_stmt *stmt,
							  statement_stats_report_context *context)
{
	FuncStmtsStats *fss;
	bool		found;

	fss = (FuncStmtsStats *) hash_search(func_stmts_stats_ht,
										 (void *) hk,
										 HASH_FIND,
										 &found);

	if (found)
		context->sstats = fss->sstats;

	statement_stats_report_walker(stmt, context);
}

/*
 * do local copy of shared statement statistics
 */
static StmtStats *
statement_stats_local_copy(FuncStmtsStats *fss)
{
	size_t		ss_size = fss->nstatements * sizeof(StmtStats);
	StmtStats  *result;

	result = palloc(ss_size);

	SpinLockAcquire(&fss->mutex);

	memcpy(result, &SharedStmtStatsArray[fss->shared_sstats_offset], ss_size);

	SpinLockRelease(&fss->mutex);

	return result;
}

/*
 * shared variant is more complex, we need to protect against race condition
 */
static void
shared_statements_stats_report(plch_fidentity_hk *hk,
							   PLpgSQL_stmt *stmt,
							   statement_stats_report_context *context)
{
	FuncStmtsStats *fss;
	bool		found;
	StmtStats  *loc_sstats = NULL;

	LWLockAcquire(profiler_ss->func_stmts_stats_lock, LW_SHARED);

	fss = (FuncStmtsStats *) hash_search(shared_func_stmts_stats_ht,
										 (void *) hk,
										 HASH_FIND,
										 &found);

	if (found)
	{
		loc_sstats = statement_stats_local_copy(fss);
		context->sstats = loc_sstats;
	}

	statement_stats_report_walker(stmt, context);

	if (loc_sstats)
		pfree(loc_sstats);

	LWLockRelease(profiler_ss->func_stmts_stats_lock);
}

/*
 * Build simple statement statistics report (statement profile)
 *
 * This is simple report - one statement, one line (and then there is not any
 * cumulation per lines).
 */
void
plch_statements_stats_report(plpgsql_check_info *cinfo,
							 plpgsql_check_result_info *ri)
{
	LOCAL_FCINFO(fake_fcinfo, 0);
	statement_stats_report_context loccontext;
	plch_fidentity_hk hk;
	PLpgSQL_function *func;
	PLpgSQL_stmt *stmt;

	func = cinfo_get_function(cinfo, fake_fcinfo);
	plch_init_fidentity_hk(&hk, func);

	loccontext.ri = ri;
	loccontext.fextra = plch_get_fextra(func);
	loccontext.parent_stmt = NULL;
	loccontext.stmt_counter = 1;
	loccontext.sstats = NULL;

	stmt = (PLpgSQL_stmt *) func->action;

	PG_TRY();
	{
		if (USE_SHARED_FUNC_STMTS_STATS)
			shared_statements_stats_report(&hk, stmt, &loccontext);
		else
			local_statements_stats_report(&hk, stmt, &loccontext);
	}
	PG_FINALLY();
	{
		plch_release_fextra(loccontext.fextra);
	}
	PG_END_TRY();
}

/*
 * Profiler report is more complicated because maps statements to lines, and because
 * more statements can be placed on one line, then some stats are merged in an arrays.
 * Next complication is synchronization reported stats with function source code.
 */
typedef struct profiler_report_context
{
	plpgsql_check_result_info *ri;
	StmtStats  *sstats;
	MemoryContext tmp_cxt;
	ArrayBuildState *queryids_abs;
	ArrayBuildState *exec_count_abs;
	ArrayBuildState *exec_count_err_abs;
	ArrayBuildState *raised_errors_abs;
	ArrayBuildState *total_time_abs;
	ArrayBuildState *avg_time_abs;
	ArrayBuildState *max_time_abs;
	ArrayBuildState *processed_rows_abs;
	bool		queryid_on_row;
	int			buffered_stmt_lineno;
	int			lineno;
	int			cmds_on_row;
	char	   *src;
} profiler_report_context;

/*
 * Makes arrays from builders, push row and cleans context
 */
static void
put_profiler_report_row(profiler_report_context *context)
{
	char	   *srcrow = NULL;

	if (context->buffered_stmt_lineno < 0)
		return;

	while (context->lineno < context->buffered_stmt_lineno)
	{
		context->src = cutline(context->src, &srcrow);
		context->lineno++;

		if (context->lineno < context->buffered_stmt_lineno)
		{
			plpgsql_check_put_profile(context->ri,
									  (Datum) 0, context->lineno, -1, -1, (Datum) 0, (Datum) 0, (Datum) 0,
									  (Datum) 0, (Datum) 0, (Datum) 0, (Datum) 0, srcrow);
		}
	}

#define NullableArray(context, abs) \
	(((context)->abs) ? makeArrayResult((context)->abs, (context)->tmp_cxt) : (Datum) 0)

	if (context->cmds_on_row > 0)
	{
		plpgsql_check_put_profile(context->ri,
								  NullableArray(context, queryids_abs),
								  context->lineno,
								  context->buffered_stmt_lineno,
								  context->cmds_on_row,
								  NullableArray(context, exec_count_abs),
								  NullableArray(context, exec_count_err_abs),
								  NullableArray(context, raised_errors_abs),
								  NullableArray(context, total_time_abs),
								  NullableArray(context, avg_time_abs),
								  NullableArray(context, max_time_abs),
								  NullableArray(context, processed_rows_abs),
								  srcrow);

		MemoryContextReset(context->tmp_cxt);

		context->queryids_abs = NULL;
		context->exec_count_abs = NULL;
		context->exec_count_err_abs = NULL;
		context->raised_errors_abs = NULL;
		context->total_time_abs = NULL;
		context->avg_time_abs = NULL;
		context->max_time_abs = NULL;
		context->processed_rows_abs = NULL;
		context->buffered_stmt_lineno = -1;
		context->cmds_on_row = 0;
	}
	else
	{
		plpgsql_check_put_profile(context->ri,
								  (Datum) 0, context->lineno, -1, -1, (Datum) 0, (Datum) 0, (Datum) 0,
								  (Datum) 0, (Datum) 0, (Datum) 0, (Datum) 0, srcrow);
	}
}

static void
profiler_report_walker(PLpgSQL_stmt *stmt, profiler_report_context *context)
{
	if (stmt->lineno > 0 && stmt->lineno != context->buffered_stmt_lineno)
	{
		put_profiler_report_row(context);
		context->buffered_stmt_lineno = stmt->lineno;
	}

#define accum_int64(context, abs, value)	accumArrayResult(context->abs, \
															 Int64GetDatum((int64) (value)), \
															 false, \
															 INT8OID, \
															 context->tmp_cxt)

#define accum_float8(context, abs, value)	accumArrayResult(context->abs, \
															 Float8GetDatum((value)), \
															 false, \
															 FLOAT8OID, \
															 context->tmp_cxt)

	if (stmt->lineno > 0)
	{
		context->cmds_on_row += 1;

		if (context->sstats)
		{
			StmtStats  *sstats = &context->sstats[stmt->stmtid - 1];
			uint64		total_exec_count;
			float8		avg_time_us;

			if (sstats->has_queryid)
				context->queryids_abs = accumArrayResult(context->queryids_abs,
														 Int64GetDatum((int64) sstats->queryid),
														 sstats->queryid == NOQUERYID,
														 INT8OID,
														 context->tmp_cxt);

			context->exec_count_abs = accum_int64(context, exec_count_abs, sstats->exec_count);
			context->exec_count_err_abs = accum_int64(context, exec_count_err_abs, sstats->exec_count_err);
			context->raised_errors_abs = accum_int64(context, raised_errors_abs, sstats->raised_errors);

			context->total_time_abs = accum_float8(context, total_time_abs, sstats->us_total / 1000.0);

			total_exec_count = sstats->exec_count;
			if (total_exec_count > 0)
				avg_time_us = ceil(((float8) sstats->us_total) / total_exec_count);
			else
				avg_time_us = 0.0;

			context->avg_time_abs = accum_float8(context, avg_time_abs, avg_time_us / 1000.0);
			context->max_time_abs = accum_float8(context, max_time_abs, sstats->us_max / 1000.0);
			context->processed_rows_abs = accum_int64(context, processed_rows_abs, sstats->rows);
		}
	}

	plch_statement_tree_walker(stmt, profiler_report_walker, NULL, context);
}

/*
 * Common part for reporting local or shared profile
 */
static void
show_profile(PLpgSQL_function *func, profiler_report_context *context)
{
	profiler_report_walker((PLpgSQL_stmt *) func->action, context);

	/* send unsent buffered statistics */
	put_profiler_report_row(context);

	/* send unprocessed source code rows */
	if (context->src)
	{
		char	   *srcrow;

		while (context->src)
		{
			context->src = cutline(context->src, &srcrow);
			context->lineno++;
			plpgsql_check_put_profile(context->ri,
									  (Datum) 0, context->lineno, -1, -1, (Datum) 0, (Datum) 0, (Datum) 0,
									  (Datum) 0, (Datum) 0, (Datum) 0, (Datum) 0, srcrow);
		}
	}
}

/*
 * simple - no locks for access to local stats
 */
static void
show_local_profile(PLpgSQL_function *func,
				   plch_fidentity_hk *hk,
				   profiler_report_context *context)
{
	FuncStmtsStats *fss;
	bool		found;

	fss = (FuncStmtsStats *) hash_search(func_stmts_stats_ht,
										 (void *) hk,
										 HASH_FIND,
										 &found);

	if (found)
		context->sstats = fss->sstats;

	show_profile(func, context);
}

static void
show_shared_profile(PLpgSQL_function *func,
					plch_fidentity_hk *hk,
					profiler_report_context *context)
{
	FuncStmtsStats *fss;
	bool		found;
	StmtStats  *loc_sstats = NULL;

	LWLockAcquire(profiler_ss->func_stmts_stats_lock, LW_SHARED);

	fss = (FuncStmtsStats *) hash_search(shared_func_stmts_stats_ht,
										 (void *) hk,
										 HASH_FIND,
										 &found);

	/*
	 * The report has one row per line of the source code, so building it can
	 * take a long time. Don't hold the spinlock (and the LWLock) all this
	 * time - the backends updating the statistics of the function would spin
	 * on the spinlock (and eventually fail with "stuck spinlock" PANIC).
	 * Build the report from a local copy of the statistics instead.
	 */
	if (found)
		loc_sstats = statement_stats_local_copy(fss);

	LWLockRelease(profiler_ss->func_stmts_stats_lock);

	context->sstats = loc_sstats;

	show_profile(func, context);

	if (loc_sstats)
		pfree(loc_sstats);
}

/*
 * Prepare tuplestore with function profile
 *
 */
void
plpgsql_check_profiler_show_profile(plpgsql_check_result_info *ri,
									plpgsql_check_info *cinfo)
{
	LOCAL_FCINFO(fake_fcinfo, 0);
	profiler_report_context loccontext;
	plch_fidentity_hk hk;
	PLpgSQL_function *func;

	memset(&loccontext, 0, sizeof(profiler_report_context));

	loccontext.ri = ri;
	loccontext.tmp_cxt = AllocSetContextCreate(CurrentMemoryContext,
											   "profiler report temporary cxt",
											   ALLOCSET_DEFAULT_SIZES);
	loccontext.buffered_stmt_lineno = -1;

	/* attention cinfo->src will be modified */
	loccontext.src = cinfo->src;

	func = cinfo_get_function(cinfo, fake_fcinfo);
	plch_init_fidentity_hk(&hk, func);

	if (USE_SHARED_FUNC_STMTS_STATS)
		show_shared_profile(func, &hk, &loccontext);
	else
		show_local_profile(func, &hk, &loccontext);

	MemoryContextDelete(loccontext.tmp_cxt);
}


/***************************************

 * Coverage calculation
 *
 ***************************************
 */
typedef struct coverage_statements_context
{
	int			nstatements;
	int			nexecuted_statements;
	StmtStats  *sstats;
} coverage_statements_context;

/*
 * Coverage statement metric is simple, just count statements and executed
 * statements.
 */
static void
coverage_statements_walker(PLpgSQL_stmt *stmt, coverage_statements_context *context)
{
	/* calculate only visible statements */
	if (stmt->lineno > 0)
	{
		context->nstatements += 1;

		if (context->sstats && context->sstats[stmt->stmtid - 1].exec_count > 0)
			context->nexecuted_statements += 1;
	}

	plch_statement_tree_walker(stmt, coverage_statements_walker, NULL, context);
}

/*
 * Coverage branches is more difficult, because we have not branch walker.
 * Any branch is a list of statements, and we can check of number of execution
 * of first statement in the list.
 *
 * When ri is not NULL, then every counted branch is stored to the result too
 * (plpgsql_profiler_function_branches_tb), so the branch coverage metric and
 * the branches report are calculated by one walk.
 */
typedef struct coverage_branches_context
{
	int			nbranches;
	int			nexecuted_branches;
	StmtStats  *sstats;
	plpgsql_check_result_info *ri;
	int		   *naturalids;
} coverage_branches_context;

/*
 * Returns number of executions of the branch - it is number of execution
 * of the first statement of the branch. Empty branch is never executed.
 */
static int64
branch_exec_count(coverage_branches_context *context, List *stmts)
{
	if (stmts && context->sstats)
	{
		PLpgSQL_stmt *stmt = (PLpgSQL_stmt *) linitial(stmts);

		return context->sstats[stmt->stmtid - 1].exec_count;
	}

	return 0;
}

static void
increment_branch_counters(coverage_branches_context *context,
						  PLpgSQL_stmt *stmt,
						  int branch_num,
						  const char *branch_kind,
						  int64 exec_count)
{
	context->nbranches += 1;

	if (exec_count > 0)
		context->nexecuted_branches += 1;

	if (context->ri)
		plpgsql_check_put_profile_branch(context->ri,
										 context->naturalids[stmt->stmtid],
										 branch_num,
										 branch_kind,
										 exec_count);
}

static void
coverage_branches_walker(PLpgSQL_stmt *stmt, coverage_branches_context *context)
{
	List	   *stmts;
	ListCell   *lc;
	int			branch_num = 0;

#define IS_PLPGSQL_STMT(stmt, typ)		(stmt->cmd_type == typ)

	if (plch_statement_is_loop(stmt))
	{
		stmts = plch_statement_get_loop_body(stmt);
		increment_branch_counters(context, stmt, ++branch_num, "loop",
								  branch_exec_count(context, stmts));
	}
	else if (IS_PLPGSQL_STMT(stmt, PLPGSQL_STMT_IF))
	{
		PLpgSQL_stmt_if *stmt_if = (PLpgSQL_stmt_if *) stmt;
		int64		exec_count;
		int64		sum_exec_count = 0;

		exec_count = branch_exec_count(context, stmt_if->then_body);
		increment_branch_counters(context, stmt, ++branch_num, "then", exec_count);
		sum_exec_count += exec_count;

		foreach(lc, stmt_if->elsif_list)
		{
			stmts = ((PLpgSQL_if_elsif *) lfirst(lc))->stmts;

			exec_count = branch_exec_count(context, stmts);
			increment_branch_counters(context, stmt, ++branch_num, "elsif", exec_count);
			sum_exec_count += exec_count;
		}

		if (stmt_if->else_body)
		{
			increment_branch_counters(context, stmt, ++branch_num, "else",
									  branch_exec_count(context, stmt_if->else_body));
		}
		else
		{
			/*
			 * When IF has not ELSE branch, we have to calculate it with
			 * hypothetical else branch. In this case we have a little problem
			 * how to detect if this branch was executed. We can derived it
			 * from IF statements execution and all real branch execution,
			 * excluding attempts that failed while evaluating a condition.
			 */
			exec_count = 0;

			if (context->sstats)
			{
				StmtStats  *sstats = &context->sstats[stmt->stmtid - 1];

				exec_count = sstats->exec_count - sstats->exec_count_cond_err - sum_exec_count;
			}

			increment_branch_counters(context, stmt, ++branch_num, "implicit else", exec_count);
		}
	}
	else if (IS_PLPGSQL_STMT(stmt, PLPGSQL_STMT_CASE))
	{
		PLpgSQL_stmt_case *stmt_case = (PLpgSQL_stmt_case *) stmt;

		foreach(lc, stmt_case->case_when_list)
		{
			stmts = ((PLpgSQL_case_when *) lfirst(lc))->stmts;
			increment_branch_counters(context, stmt, ++branch_num, "when",
									  branch_exec_count(context, stmts));
		}

		/*
		 * The CASE in PL/pgSQL statement has not implicit ELSE path, because
		 * when no one path is used, then the exception is raised. Example, if
		 * we used a enum type, and if we write paths for all values in enums,
		 * then all paths are covered - and we no able to to write legal code,
		 * that can execute implicit else paths.
		 */
		if (stmt_case->have_else)
			increment_branch_counters(context, stmt, ++branch_num, "case else",
				    branch_exec_count(context, stmt_case->else_stmts));

		/*
		 * CASE has not hypothetical else branch. In this case an exception is
		 * raised.
		 */
	}
	else if (IS_PLPGSQL_STMT(stmt, PLPGSQL_STMT_BLOCK))
	{
		PLpgSQL_stmt_block *stmt_block = (PLpgSQL_stmt_block *) stmt;

		if (stmt_block->exceptions)
		{
			/*
			 * block without exception handling doesn't make branches, in this
			 * case the check of execution of first statement from the list is
			 * maybe not accurate - but it is consistent with the variant
			 * without the exception handling. We check only first statement.
			 */
			increment_branch_counters(context, stmt, ++branch_num, "block",
									  branch_exec_count(context, stmt_block->body));

			foreach(lc, stmt_block->exceptions->exc_list)
			{
				stmts = ((PLpgSQL_exception *) lfirst(lc))->action;
				increment_branch_counters(context, stmt, ++branch_num, "exception",
										  branch_exec_count(context, stmts));
			}
		}
	}

	plch_statement_tree_walker(stmt, coverage_branches_walker, NULL, context);
}

/*
 * Calculate coverage metric. When ri is not NULL, then the branches are
 * stored to ri too (it is used only for branches coverage).
 */
static double
coverage_compute(PLpgSQL_stmt *stmt, StmtStats *sstats, int ct,
				 plpgsql_check_result_info *ri, int *naturalids)
{
	if (ct == COVERAGE_STATEMENTS)
	{
		coverage_statements_context loccontext;

		loccontext.nstatements = 0;
		loccontext.nexecuted_statements = 0;
		loccontext.sstats = sstats;

		coverage_statements_walker(stmt, &loccontext);

		if (loccontext.nstatements > 0)
			return (double) loccontext.nexecuted_statements / (double) loccontext.nstatements;
		else
			return (double) 1.0;
	}
	else
	{
		coverage_branches_context loccontext;

		loccontext.nbranches = 0;
		loccontext.nexecuted_branches = 0;
		loccontext.sstats = sstats;
		loccontext.ri = ri;
		loccontext.naturalids = naturalids;

		coverage_branches_walker(stmt, &loccontext);

		if (loccontext.nbranches > 0)
			return (double) loccontext.nexecuted_branches / (double) loccontext.nbranches;
		else
			return (double) 1.0;
	}
}

static double
local_coverage_compute(plch_fidentity_hk *hk, PLpgSQL_stmt *stmt, int ct,
					   plpgsql_check_result_info *ri, int *naturalids)
{
	FuncStmtsStats *fss;
	bool		found;

	fss = (FuncStmtsStats *) hash_search(func_stmts_stats_ht,
										 (void *) hk,
										 HASH_FIND,
										 &found);

	return coverage_compute(stmt, found ? fss->sstats : NULL, ct, ri, naturalids);
}

static double
shared_coverage_compute(plch_fidentity_hk *hk, PLpgSQL_stmt *stmt, int ct,
						plpgsql_check_result_info *ri, int *naturalids)
{
	FuncStmtsStats *fss;
	StmtStats  *sstats = NULL;
	bool		found;
	double		result;

	LWLockAcquire(profiler_ss->func_stmts_stats_lock, LW_SHARED);

	fss = (FuncStmtsStats *) hash_search(shared_func_stmts_stats_ht,
										 (void *) hk,
										 HASH_FIND,
										 &found);

	if (found)
		sstats = statement_stats_local_copy(fss);

	result = coverage_compute(stmt, sstats, ct, ri, naturalids);

	if (sstats)
		pfree(sstats);

	LWLockRelease(profiler_ss->func_stmts_stats_lock);

	return result;
}

/*
 * Prepare environment for reading profile and calculation of coverage metric
 */
static double
coverage_internal(Oid fnoid, int ct)
{
	LOCAL_FCINFO(fake_fcinfo, 0);
	plpgsql_check_info cinfo;
	PLpgSQL_function *func;
	plch_fidentity_hk hk;

	plpgsql_check_info_init(&cinfo, fnoid);

	cinfo.proctuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(cinfo.fn_oid));
	if (!HeapTupleIsValid(cinfo.proctuple))
		elog(ERROR, "cache lookup failed for function %u", cinfo.fn_oid);

	plpgsql_check_get_function_info(&cinfo);

	/*
	 * show_profile on reduces checks - we don't need to specify relations for
	 * triggers, because we use statements profile without type deduction
	 * (from expressions).
	 */
	cinfo.show_profile = true;

	plpgsql_check_precheck_conditions(&cinfo);

	func = cinfo_get_function(&cinfo, fake_fcinfo);

	ReleaseSysCache(cinfo.proctuple);

	plch_init_fidentity_hk(&hk, func);

	if (USE_SHARED_FUNC_STMTS_STATS)
		return shared_coverage_compute(&hk, (PLpgSQL_stmt *) func->action, ct,
									   NULL, NULL);
	else
		return local_coverage_compute(&hk, (PLpgSQL_stmt *) func->action, ct,
									  NULL, NULL);
}

/*
 * Working horse for plpgsql_profiler_function_branches_tb.
 *
 * Store any branch counted by branch coverage metric to result. It uses
 * same walker like plpgsql_coverage_branches, so the result is consistent
 * with this metric. The branches are identified by natural statement IDs
 * like statements in plpgsql_profiler_function_statements_tb.
 */
void
plch_branches_stats_report(plpgsql_check_info *cinfo,
						   plpgsql_check_result_info *ri)
{
	LOCAL_FCINFO(fake_fcinfo, 0);
	plch_fidentity_hk hk;
	PLpgSQL_function *func;
	PLpgSQL_stmt *stmt;
	plch_fextra *fextra;

	func = cinfo_get_function(cinfo, fake_fcinfo);
	plch_init_fidentity_hk(&hk, func);

	fextra = plch_get_fextra(func);

	stmt = (PLpgSQL_stmt *) func->action;

	PG_TRY();
	{
		if (USE_SHARED_FUNC_STMTS_STATS)
			(void) shared_coverage_compute(&hk, stmt, COVERAGE_BRANCHES,
										   ri, fextra->naturalids);
		else
			(void) local_coverage_compute(&hk, stmt, COVERAGE_BRANCHES,
										  ri, fextra->naturalids);
	}
	PG_FINALLY();
	{
		plch_release_fextra(fextra);
	}
	PG_END_TRY();
}

Datum
plpgsql_coverage_statements_name(PG_FUNCTION_ARGS)
{
	Oid			fnoid;
	char	   *name_or_signature;

	if (PG_ARGISNULL(0))
		elog(ERROR, "the first argument should not be null");

	name_or_signature = text_to_cstring(PG_GETARG_TEXT_PP(0));
	fnoid = plpgsql_check_parse_name_or_signature(name_or_signature);

	PG_RETURN_FLOAT8(coverage_internal(fnoid, COVERAGE_STATEMENTS));
}

Datum
plpgsql_coverage_branches_name(PG_FUNCTION_ARGS)
{
	Oid			fnoid;
	char	   *name_or_signature;

	if (PG_ARGISNULL(0))
		elog(ERROR, "the first argument should not be null");

	name_or_signature = text_to_cstring(PG_GETARG_TEXT_PP(0));
	fnoid = plpgsql_check_parse_name_or_signature(name_or_signature);

	PG_RETURN_FLOAT8(coverage_internal(fnoid, COVERAGE_BRANCHES));
}

Datum
plpgsql_coverage_statements(PG_FUNCTION_ARGS)
{
	Oid			fnoid;

	if (PG_ARGISNULL(0))
		elog(ERROR, "the first argument should not be null");

	fnoid = PG_GETARG_OID(0);

	PG_RETURN_FLOAT8(coverage_internal(fnoid, COVERAGE_STATEMENTS));
}

Datum
plpgsql_coverage_branches(PG_FUNCTION_ARGS)
{
	Oid			fnoid;

	if (PG_ARGISNULL(0))
		elog(ERROR, "the first argument should not be null");

	fnoid = PG_GETARG_OID(0);

	PG_RETURN_FLOAT8(coverage_internal(fnoid, COVERAGE_BRANCHES));
}

/***************************************
 *
 * Helper functionality
 *
 ***************************************
 */
static void
WelfordVarianceAdd(uint64 *count, float8 *mean, float8 *m2, float8 x)
{
	float8		old_mean = *mean;

	*count += 1;
	*mean += (x - *mean) / ((float8) *count);
	*m2 += (x - old_mean) * (x - *mean);

	if (isinf(*m2))
		*m2 = get_float8_nan();
}

static void
WelfordVarianceMerge(uint64 *count, float8 *mean, float8 *m2,
					 uint64 a_count, float8 a_mean, float8 a_m2,
					 uint64 b_count, float8 b_mean, float8 b_m2)
{
	float8		delta = b_mean - a_mean;

	*count = a_count + b_count;
	*mean = (((float8) a_count) * a_mean + ((float8) b_count) * b_mean) / ((float8) *count);
	*m2 = a_m2 + b_m2 + delta * delta * ((float8) a_count) * ((float8) b_count) / ((float8) *count);
}

/*
 * helper function that returns compiled statement tree
 */
static PLpgSQL_function *
cinfo_get_function(plpgsql_check_info *cinfo, FunctionCallInfo fcinfo)
{
	FmgrInfo	flinfo;
	TriggerData trigdata;
	EventTriggerData etrigdata;
	Trigger		tg_trigger;
	ReturnSetInfo rsinfo;
	bool		fake_rtd;

	plpgsql_check_setup_fcinfo(cinfo,
							   &flinfo,
							   fcinfo,
							   &rsinfo,
							   &trigdata,
							   &etrigdata,
							   &tg_trigger,
							   &fake_rtd);

	return plpgsql_check__compile_p(fcinfo, false);
}

/*
 * Assigned result type of already executed (has assigned plan) expression.
 *
 * Returns false when expression was not executed or when plpgsql expression
 * is not an expression (has more plans or returns more columns).
 */
static bool
get_plpgsql_expr_type(PLpgSQL_expr *expr, Oid *result_type)
{
	if (expr)
	{
		SPIPlanPtr	ptr = expr->plan;

		if (ptr)
		{
			List	   *plan_sources = SPI_plan_get_plan_sources(ptr);

			if (plan_sources && list_length(plan_sources) == 1)
			{
				CachedPlanSource *plan_source;
				TupleDesc	tupdesc;

				plan_source = (CachedPlanSource *) linitial(plan_sources);
				tupdesc = plan_source->resultDesc;

				if (tupdesc->natts == 1)
				{
					*result_type = TupleDescAttr(tupdesc, 0)->atttypid;

					return true;
				}
			}
		}
	}

	return false;
}

/*
 * returns pointer in to next line in text or null, when there is not next line.
 * It modify input text.
 */
static char *
cutline(char *str, char **line)
{
	if (!str)
	{
		*line = NULL;

		return NULL;
	}

	*line = str;

	if (*str)
	{
		char	   *ptr = str;

		while (*ptr != '\0' && *ptr != '\n')
			ptr++;

		if (*ptr == '\n')
		{
			*ptr++ = '\0';

			/*
			 * ignore last empty rows, reduce garbage row. We cannot to skip
			 * first usually empty row, because we don't want to break
			 * relation between lineno and statement's lineno. Last empty line
			 * we can throw without any impact.
			 */
			if (*ptr == '\0')
				return NULL;

			return ptr;
		}
	}

	return NULL;
}

static HTAB *
assign_shared_htab(const char *tabname,
				   Size keysize,
				   Size entrysize,
				   int nelems)
{
	HASHCTL		info;

	memset(&info, 0, sizeof(info));
	info.keysize = keysize;
	info.entrysize = entrysize;


#if PG_VERSION_NUM >= 190000

	return ShmemInitHash(tabname, nelems, &info, HASH_ELEM | HASH_BLOBS);

#else

	return ShmemInitHash(tabname, nelems, nelems, &info, HASH_ELEM | HASH_BLOBS);

#endif

}
